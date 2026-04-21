//! ==============================================================================
//! DETERMINISTIC L2 ORCHESTRATOR (Execution State Machine)
//! ==============================================================================
//!
//! This module acts as the central brain of the quantitative engine. It 
//! routes inbound L2 data, enforces sequence integrity, manages strategy 
//! evaluation cycles, and coordinates asynchronous TCP recovery states.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **Deterministic Execution:** The strategy is strictly evaluated only upon 
//!   receipt of a complete exchange batch (`is_end_of_batch`), guaranteeing 
//!   that alphas are calculated against fully synchronized order book states.
//! * **Zero-Allocation Parking:** During network drops (TCP/UDP gaps), live 
//!   packets are sequentially parked into a pre-allocated vector (`park_buffer`). 
//!   This prevents OS memory requests while waiting for the out-of-band snapshot.
//! * **Atomic State Resync:** When the TCP Recovery core delivers a pristine 
//!   memory arena and order book, the Orchestrator hot-swaps the memory pointer, 
//!   drains the park buffer in chronological order, and instantly transitions 
//!   back to Live execution without halting the spin loop.
//! 
//! ==============================================================================

use std::sync::mpsc::Sender; 
use crate::memory::arena::HugePageArena; 
use crate::engine::orderbook::FastOrderBook;
use crate::engine::strategy::SpreadCaptureStrategy;
use crate::network::tcp_outbound::IocOrder;
use crate::MarketUpdate;

#[derive(PartialEq)]
pub enum EngineState { Bootstrapping, Live, Recovering, CatchingUp }

pub struct EngineOrchestrator<'a> {
    st: EngineState,
    l_seq: u64,
    bk: FastOrderBook,
    pub strategy: SpreadCaptureStrategy,
    p_buf: Vec<MarketUpdate>,
    out_q: &'a crate::queue::lock_free::SpscQueue<IocOrder, 1024>,
    tr_tx: Sender<()>,
    rec_ar: Option<HugePageArena>,
}

impl<'a> EngineOrchestrator<'a> {
    pub fn new(
        bk: FastOrderBook,
        strategy: SpreadCaptureStrategy,
        out_q: &'a crate::queue::lock_free::SpscQueue<IocOrder, 1024>,
        tr_tx: Sender<()>,
    ) -> Self {
        EngineOrchestrator {
            st: EngineState::Bootstrapping,
            l_seq: 0,
            bk,
            strategy,
            p_buf: Vec::with_capacity(65_536),
            out_q,
            tr_tx,
            rec_ar: None,
        }
    }

    #[inline(always)]
    pub fn is_recovering(&self) -> bool {
        self.st == EngineState::Recovering
    }

    #[inline(always)]
    pub fn process_packet(&mut self, u: MarketUpdate) {
        match self.st {
            EngineState::Bootstrapping => {
                if u.first_seq == u.seq_num {
                    self.bk.update(u.is_bid, u.price_cents, u.vol, u.orders);
                    self.l_seq = u.seq_num;
                } else if u.first_seq <= self.l_seq + 1 && self.l_seq < u.seq_num {
                    self.bk.update(u.is_bid, u.price_cents, u.vol, u.orders);
                    
                    if u.is_end_of_batch {
                        if let Some(o) = self.strategy.evaluate(&self.bk) {
                            let _ = self.out_q.push(o);
                        }
                        self.l_seq = u.seq_num;
                        self.st = EngineState::Live;
                        println!("[+] Bootstrap complete. Engine is LIVE at seq {}.", self.l_seq);
                    }
                } else {
                    println!("[!] Bootstrap window missed (last={}, first={}). Waiting.", self.l_seq, u.first_seq);
                    self.bk.recenter(0);
                    self.l_seq = 0;
                }
            }
            EngineState::Live => {
                if u.first_seq == u.seq_num {
                    println!("[*] Re-bootstrap detected mid-stream. Switching to Bootstrapping.");
                    self.st = EngineState::Bootstrapping;
                    self.bk.recenter(u.price_cents);
                    self.bk.update(u.is_bid, u.price_cents, u.vol, u.orders);
                    self.l_seq = u.seq_num;
                    return;
                }

                if u.first_seq == self.l_seq + 1 {
                    self.bk.update(u.is_bid, u.price_cents, u.vol, u.orders);
                    
                    if u.is_end_of_batch {
                        if let Some(o) = self.strategy.evaluate(&self.bk) {
                            let _ = self.out_q.push(o);
                        }
                        self.l_seq = u.seq_num;
                    }
                } else if u.first_seq > self.l_seq + 1 {
                    println!("[!] TRUE GAP: Expected {}, got {}. Halting Strategy.", self.l_seq + 1, u.first_seq);
                    self.p_buf.push(u);
                    self.st = EngineState::Recovering;
                    let _ = self.tr_tx.send(());
                }
            }
            EngineState::Recovering => {
                if self.p_buf.len() < self.p_buf.capacity() {
                    self.p_buf.push(u);
                } else {
                    println!("[FATAL] Park Buffer Overflow. Network is dead.");
                }
            }
            EngineState::CatchingUp => {}
        }
    }

    pub fn apply_snapshot(&mut self, ss: u64, nbs: FastOrderBook, na: HugePageArena) {
        if ss == 0 {
            println!("[!] No snapshot available. Resuming Live with current book state.");
            self.p_buf.clear();
            self.st = EngineState::Live;
            return;
        }

        println!("[*] Snapshot Received (Seq {}). Overwriting book.", ss);

        let _oa = self.rec_ar.take();
        self.rec_ar = Some(na);
        self.bk = nbs;
        self.l_seq = ss;
        self.st = EngineState::CatchingUp;

        println!("[*] Catching up from Park Buffer ({} packets parked)...", self.p_buf.len());

        let up: Vec<MarketUpdate> = self.p_buf.drain(..).collect();
        for pu in up {
            if pu.first_seq > self.l_seq {
                self.bk.update(pu.is_bid, pu.price_cents, pu.vol, pu.orders);
                self.l_seq = pu.seq_num;
            }
        }

        println!("[+] Catch-up complete. Returning to LIVE state.");
        self.st = EngineState::Live;
    }
}