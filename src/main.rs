//! ==============================================================================
//! ZERO-ALLOCATION L2 HFT ENGINE (Entry Point & Hardware Topology)
//! ==============================================================================
//!
//! The main initialization vector for the quantitative trading engine. It 
//! enforces strict hardware isolation by pinning discrete engine subsystems to 
//! dedicated L1/L2 CPU caches, eliminating thread context-switching overhead.
//!
//! # ARCHITECTURAL TOPOLOGY:
//! 
//! * **Core 2 (Hot Path):** Deterministic execution core. Spins infinitely on 
//!   the lock-free queue, updates the L2 order book, and evaluates alpha.
//! * **Core 3 (Egress):** Network outbound core. Handles IOC serialization and 
//!   epoll non-blocking TCP egress (currently stubbed to Paper Trading).
//! * **Core 4 (Ingress):** Asynchronous network core. Runs a localized Tokio 
//!   runtime to drain the Binance WebSocket into the lock-free boundary.
//! * **Core 5 (Recovery):** Dormant out-of-band core. Awakens only during 
//!   sequence gaps to download TCP snapshots and allocate fresh HugePages.
//! * **Unpinned (Telemetry):** Cold-path thread handling Prometheus exports.
//! 
//! ==============================================================================

mod memory;
mod engine;
mod queue;
mod network;
mod telemetry;

use network::binance_ws::BinanceIngestion;
use memory::arena::HugePageArena;
use engine::orderbook::FastOrderBook;
use engine::strategy::SpreadCaptureStrategy;
use engine::orchestrator::EngineOrchestrator;
use queue::lock_free::SpscQueue;
use network::tcp_outbound::IocOrder;
use network::tcp_recovery::{RecoveryListener, RecoveryPayload};
use telemetry::reporter::{TelemetryColdPath, TelemetryPayload};

use std::thread;
use std::sync::Arc;
use std::sync::mpsc;
use std::hint::spin_loop;
use std::time::Instant;

#[derive(Clone, Copy)]
pub struct MarketUpdate {
    pub seq_num: u64,
    pub first_seq: u64,
    pub is_bid: bool,
    pub price_cents: usize,
    pub vol: u32,
    pub orders: u32,
    pub is_end_of_batch: bool, 
}

fn main() {
    println!("==========================================");
    println!(" INITIATING ZERO-COPY L2 ENGINE ");
    println!("==========================================");

    let c_ids = core_affinity::get_core_ids().expect("Failed to retrieve CPU cores");
    let c_eng = c_ids[2];
    let c_exe = c_ids[3];
    let c_ing = c_ids[4];
    let c_rec = c_ids[5];

    println!("[*] Hardware Topology Locked:");
    println!("    -> Orchestrator pinned to Core {}", c_eng.id);
    println!("    -> EMS Outbound pinned to Core {}", c_exe.id);
    println!("    -> UDP Ingestion pinned to Core {}", c_ing.id);
    println!("    -> TCP Recovery pinned to Core {}", c_rec.id);

    let udp_q = Arc::new(SpscQueue::<MarketUpdate, 4096>::new());
    let c_udp = Arc::clone(&udp_q);

    let out_q = Arc::new(SpscQueue::<IocOrder, 1024>::new());
    let c_exe_q = Arc::clone(&out_q);

    let tel_q = Arc::new(SpscQueue::<TelemetryPayload, 65536>::new());
    let c_tel = Arc::clone(&tel_q);

    let (tr_tx, tr_rx) = mpsc::channel::<()>();
    let (dl_tx, dl_rx) = mpsc::channel::<RecoveryPayload>();

    let c_path = TelemetryColdPath::new(tel_q);
    c_path.spawn_background_reporter();

    thread::spawn(move || {
        core_affinity::set_for_current(c_rec);
        let mut lsn = RecoveryListener::new("127.0.0.1:8081", tr_rx, dl_tx);
        lsn.listen();
    });

    thread::spawn(move || {
        core_affinity::set_for_current(c_exe);
        println!("[+] Core {}: EMS running in PAPER TRADING mode.", c_exe.id);

        loop {
            match c_exe_q.pop() {
                Some(ord) => {
                    let s = if ord.is_buy { "BUY" } else { "SELL" };
                    let p = ord.price_cents as f64 / 100.0;
                    println!("\x1b[32m[PAPER] {} {} @ ${:.2}\x1b[0m", s, ord.qty, p);
                }
                None => { spin_loop(); }
            }
        }
    });

    let eng_h = thread::spawn(move || {
        core_affinity::set_for_current(c_eng);

        let mut arn = HugePageArena::new_2mb();
        let bk = FastOrderBook::new(&mut arn);
        let strat = SpreadCaptureStrategy::new();

        let mut orch = EngineOrchestrator::new(bk, strat, &out_q, tr_tx);

        let mut pkts = 0u64;
        let mut t_tmr = Instant::now();

        println!("[+] Core {}: Orchestrator initialized and spinning...", c_eng.id);

        loop {
            if orch.is_recovering() && let Ok(pld) = dl_rx.try_recv() {
                orch.apply_snapshot(pld.snapshot_seq, pld.new_book, pld.arena);
            }

            match c_udp.pop() {
                Some(u) => {
                    let t0 = Instant::now();
                    orch.process_packet(u);
                    let lat_ns = t0.elapsed().as_nanos() as u64;

                    let _ = c_tel.push(TelemetryPayload {
                        lat_ns,
                        pos: orch.strategy.current_position,
                        cash_c: orch.strategy.cash_balance_cents,
                        imbalance: orch.strategy.get_avg_imbalance(),
                        eval: u.is_end_of_batch, 
                    });

                    pkts += 1;
                    if pkts.is_multiple_of(100_000) {
                        let elp = t_tmr.elapsed().as_secs_f64();
                        println!("    -> Processed 100k packets | Throughput: {:.2} pkts/sec", 100_000.0 / elp);
                        t_tmr = Instant::now();
                    }
                }
                None => { spin_loop(); }
            }
        }
    });

    thread::sleep(std::time::Duration::from_millis(50));

    let _prod_h = thread::spawn(move || {
        core_affinity::set_for_current(c_ing);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let bin = BinanceIngestion::new(udp_q);
            bin.run().await;
        });
    });

    eng_h.join().unwrap();
}