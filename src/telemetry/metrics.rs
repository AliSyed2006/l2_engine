//! ==============================================================================
//! STATIC TELEMETRY REGISTRY (Prometheus)
//! ==============================================================================
//!
//! Defines the globally accessible, thread-safe metric counters and gauges.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **Lazy Initialization:** Metrics are instantiated exactly once at runtime 
//!   startup, preventing duplicate registry panics.
//! * **Lock-Free Updates:** Underlying Prometheus types use atomic hardware 
//!   instructions, allowing the Cold Path thread to increment counters without 
//!   blocking the Warp HTTP scraping thread.
//! 
//! ==============================================================================

use prometheus::{Histogram, IntCounter, IntGauge, Gauge, Registry};
use lazy_static::lazy_static;

lazy_static! {
    pub static ref REG: Registry = Registry::new();

    pub static ref TP: IntCounter = IntCounter::new(
        "l2_engine_throughput_total",
        "Total market updates processed" 
    ).unwrap();

    pub static ref SE: IntCounter = IntCounter::new(
        "l2_engine_strategy_evaluations_total",
        "Total strategy evaluations completed" 
    ).unwrap();

    pub static ref HPL: Histogram = Histogram::with_opts(
        prometheus::HistogramOpts::new(
            "l2_engine_hot_path_latency_ns",
            "Nanoseconds taken to process a packet" 
        )
        .buckets(vec![10.0, 20.0, 30.0, 50.0, 100.0, 250.0, 500.0, 1000.0])
    ).unwrap();

    pub static ref CP: IntGauge = IntGauge::new(
        "l2_engine_current_position",
        "Current open inventory in shares" 
    ).unwrap();

    pub static ref CB: IntGauge = IntGauge::new(
        "l2_engine_cash_balance_cents",
        "Running cash balance in cents" 
    ).unwrap();

    pub static ref OFI: Gauge = Gauge::new(
        "l2_engine_ofi",
        "Smoothed Book Imbalance" 
    ).unwrap();
}

pub fn register_metrics() {
    REG.register(Box::new(TP.clone())).unwrap();
    REG.register(Box::new(SE.clone())).unwrap();
    REG.register(Box::new(HPL.clone())).unwrap();
    REG.register(Box::new(CP.clone())).unwrap();
    REG.register(Box::new(CB.clone())).unwrap();
    REG.register(Box::new(OFI.clone())).unwrap();
}