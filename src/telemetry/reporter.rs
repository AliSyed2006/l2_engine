//! ==============================================================================
//! COLD-PATH TELEMETRY EXPORT (Out-of-Band I/O)
//! ==============================================================================
//!
//! This module isolates all monitoring and observability overhead from the 
//! deterministic execution engine.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **Total Hot-Path Isolation:** The execution core simply writes a tiny binary 
//!   payload to a lock-free queue and immediately returns to spinning. It never 
//!   formats strings or waits for network ACKs.
//! * **Dedicated I/O Runtime:** Spawns a localized Tokio runtime on a non-critical 
//!   thread solely to serve the Prometheus `/metrics` HTTP endpoint.
//! * **Spin-Wait Drain:** The consumer thread actively spins on the queue, 
//!   ensuring metrics are flushed to the atomic registry within nanoseconds of 
//!   execution without invoking OS sleep states.
//! 
//! ==============================================================================

use std::sync::Arc;
use std::thread;
use std::hint::spin_loop;
use warp::Filter;
use prometheus::Encoder;

use super::metrics::{register_metrics, TP, SE, HPL, CP, CB, OFI, REG};
use crate::queue::lock_free::SpscQueue;

#[derive(Clone, Copy)]
pub struct TelemetryPayload {
    pub lat_ns: u64,
    pub pos: i32,
    pub cash_c: i64,
    pub imbalance: f32,
    pub eval: bool, 
}

pub struct TelemetryColdPath {
    q: Arc<SpscQueue<TelemetryPayload, 65536>>,
}

impl TelemetryColdPath {
    pub fn new(q: Arc<SpscQueue<TelemetryPayload, 65536>>) -> Self {
        register_metrics();
        TelemetryColdPath { q }
    }

    pub fn spawn_background_reporter(&self) {
        let qc = Arc::clone(&self.q);

        thread::spawn(|| {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let mr = warp::path!("metrics").map(|| {
                    let mut b = vec![];
                    let e = prometheus::TextEncoder::new();
                    let mf = REG.gather();
                    e.encode(&mf, &mut b).unwrap();
                    String::from_utf8(b).unwrap()
                });

                println!("[+] Cold Path: Prometheus endpoint live on http://127.0.0.1:9090/metrics");
                warp::serve(mr).run(([0, 0, 0, 0], 9090)).await;
            });
        });

        thread::spawn(move || {
            loop {
                match qc.pop() {
                    Some(p) => {
                        TP.inc();
                        if p.eval { SE.inc(); }
                        HPL.observe(p.lat_ns as f64);
                        CP.set(p.pos as i64);
                        CB.set(p.cash_c);
                        OFI.set(p.imbalance as f64);
                    }
                    None => { spin_loop(); }
                }
            }
        });
    }
}