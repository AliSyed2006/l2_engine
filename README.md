# Zero-Allocation L2 Execution Engine ⚡

A high-frequency quantitative trading engine built in Rust, optimized for sub-microsecond tick-to-trade latency. Designed to bypass the Linux kernel memory manager and eliminate all hot-path allocations.

## Latency & Hardware Topology
The engine relies on strict CPU core pinning to ensure the L1/L2 caches remain hot and context-switching is completely eliminated. 

* **Core 2 (Orchestrator):** Deterministic execution core. Evaluates the microstructure model.
* **Core 3 (Egress):** Epoll-based non-blocking TCP outbound routing.
* **Core 4 (Ingress):** Asynchronous Tokio runtime for WebSocket draining.
* **Core 5 (Recovery):** Dormant out-of-band core for UDP/TCP sequence gap recovery.

**Benchmark Target:** `< 200ns` queue-to-execution latency.

## Memory Architecture
To achieve extreme determinism, the engine completely opts out of the standard `glibc`/`jemalloc` heap.

1. **TLB Bypass:** Uses a custom bump allocator mapping directly to 2MB Linux HugePages (`MAP_HUGETLB`), eliminating Page Table walk latency.
2. **Zero-Copy Queues:** Thread boundaries are crossed using a custom wait-free SPSC (Single Producer Single Consumer) ring buffer padded to 64-byte boundaries to prevent false sharing.
3. **O(1) Order Book:** The limit order book translates price levels directly into flat-array indices, utilizing bitwise operations against a chunked bitmap to eliminate tree-traversal overhead.

## Quantitative Model
The current strategy is a predictive Microstructure Spread Capture model:
* **Smoothed Top-10 Imbalance:** Filters order book spoofing via a fixed-size ring buffer.
* **Volume-Weighted Microprice:** Detects sub-tick directional momentum prior to arithmetic mid-price movement.
* **Alpha Fade-Out:** Actively monitors alpha decay, preemptively exiting positions to preserve capital before hard stops are triggered.

> **Note on Execution:** This repository is currently tuned for theoretical alpha generation using Immediate-or-Cancel (IOC) taker orders. In a live production environment, the displayed theoretical edge would be absorbed by exchange Taker fees. Future iterations will pivot the execution logic to Maker (Limit) orders to capture exchange rebates.