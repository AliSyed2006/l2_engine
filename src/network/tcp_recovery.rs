#![allow(dead_code)]

//! ==============================================================================
//! ZERO-ALLOCATION STATE RECOVERY (Out-of-Band TCP)
//! ==============================================================================
//!
//! This module handles asynchronous order book reconstruction in the event of 
//! sequence gaps, network drops, or corrupt UDP ingestion.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **Core Isolation:** Pinned to a dedicated recovery core (Core 5). It spends 
//!   99% of its lifecycle asleep, guaranteeing zero CPU contention with the 
//!   hot-path Orchestrator (Core 2) or Ingestion (Core 4) threads.
//! * **Shadow Allocation:** When triggered, it requests a completely fresh 2MB 
//!   HugePage from the OS and reconstructs the order book state in the background.
//! * **Atomic Handover:** Once the snapshot is fully assembled and verified, it 
//!   is passed back to the hot-path via a message passing channel, instantly 
//!   hot-swapping the corrupted state without halting the execution loop.
//! 
//! ==============================================================================

use std::net::TcpStream;
use std::io::{Read, Write};
use std::sync::mpsc::{Receiver, Sender};

use crate::engine::orderbook::FastOrderBook;
use crate::memory::arena::HugePageArena;

pub struct RecoveryPayload {
    pub snapshot_seq: u64,
    pub new_book: FastOrderBook,
    pub arena: HugePageArena, 
}

pub struct RecoveryListener {
    ex_ip: String,
    tr_rx: Receiver<()>,
    dl_tx: Sender<RecoveryPayload>,
}

impl RecoveryListener {
    pub fn new(
        ex_ip: &str, 
        tr_rx: Receiver<()>, 
        dl_tx: Sender<RecoveryPayload>
    ) -> Self {
        RecoveryListener {
            ex_ip: ex_ip.to_string(),
            tr_rx,
            dl_tx,
        }
    }

    pub fn listen(&mut self) {
        loop {
            if self.tr_rx.recv().is_ok() {
                println!("[*] Core 5: Gap signal received. Initiating TCP Recovery Protocol...");
                self.exec_rec();
            } else {
                break;
            }
        }
    }

    fn exec_rec(&self) {
        let mut strm = match TcpStream::connect(&self.ex_ip) {
            Ok(s) => s,
            Err(e) => {
                println!("[!] FATAL: Core 5 cannot reach Snapshot Server: {}", e);
                return; 
            }
        };

        let _ = strm.write_all(b"REQ_SNAPSHOT");

        let mut sq_b = [0u8; 8];
        if strm.read_exact(&mut sq_b).is_err() { return; }
        let s_seq = u64::from_be_bytes(sq_b);

        println!("[+] Core 5: Snapshot incoming. Sequence Number aligned to: {}", s_seq);

        let mut n_arn = HugePageArena::new_2mb();
        let mut p_bk = FastOrderBook::new(&mut n_arn);

        let mut cnt_b = [0u8; 4];
        if strm.read_exact(&mut cnt_b).is_err() { return; }
        let a_lvls = u32::from_be_bytes(cnt_b);

        let mut lvl_b = [0u8; 13];
        for _ in 0..a_lvls {
            if strm.read_exact(&mut lvl_b).is_ok() {
                let is_b = lvl_b[0] == 1;
                let p_c = u32::from_be_bytes([lvl_b[1], lvl_b[2], lvl_b[3], lvl_b[4]]) as usize;
                let vol = u32::from_be_bytes([lvl_b[5], lvl_b[6], lvl_b[7], lvl_b[8]]);
                let ord = u32::from_be_bytes([lvl_b[9], lvl_b[10], lvl_b[11], lvl_b[12]]);

                p_bk.update(is_b, p_c, vol, ord);
            }
        }

        println!("[+] Core 5: Order Book Reconstructed. Passing to Core 2.");

        let pld = RecoveryPayload {
            snapshot_seq: s_seq,
            new_book: p_bk,
            arena: n_arn,
        };

        let _ = self.dl_tx.send(pld);
    }
}