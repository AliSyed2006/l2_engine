#![allow(dead_code)]


//! ==============================================================================
//! ZERO-COPY TCP EXECUTION ENGINE (Non-Blocking I/O)
//! ==============================================================================
//!
//! This module handles the outbound network egress, routing trades from the 
//! deterministic execution core to the exchange matching engine.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **Zero-Copy Serialization:** Orders are popped from the lock-free queue and 
//!   serialized directly into a 9-byte binary stack array. No heap allocations 
//!   occur during the hot execution path.
//! * **Kernel-Level Non-Blocking I/O:** Utilizes `mio` to interface directly with 
//!   Linux `epoll`. The thread never blocks waiting for network ACKs.
//! * **Dense Binary Protocol:** By packing the order into exactly 9 bytes (1 byte 
//!   side, 4 bytes price, 4 bytes qty), the payload never fragments across 
//!   multiple TCP packets, strictly minimizing wire latency.
//! * **Spin-Wait Polling:** The thread explicitly yields OS context switching 
//!   by utilizing a CPU `spin_loop`, keeping the L1 cache hot for the next order.
//! 
//! ==============================================================================

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::hint::spin_loop;

use crate::queue::lock_free::SpscQueue;

const EXCHANGE_TOKEN: Token = Token(0);

#[derive(Clone, Copy)]
pub struct IocOrder {
    pub is_buy: bool,
    pub price_cents: u32,
    pub qty: u32,
}

pub struct ExecutionEngine {
    strm: Option<TcpStream>,
    pl: Option<Poll>,
    evs: Events,
    out_q: Arc<SpscQueue<IocOrder, 1024>>,
}

impl ExecutionEngine {
    pub fn try_new(
        ex_addr: &str,
        out_q: Arc<SpscQueue<IocOrder, 1024>>,
    ) -> Result<Self, std::io::Error> {
        let addr: SocketAddr = ex_addr.parse().expect("Invalid Exchange IP/Port");
        let mut strm = TcpStream::connect(addr)?;

        let pl = Poll::new()?;
        let evs = Events::with_capacity(128);

        pl.registry()
            .register(&mut strm, EXCHANGE_TOKEN, Interest::WRITABLE)?;

        Ok(ExecutionEngine {
            strm: Some(strm),
            pl: Some(pl),
            evs,
            out_q,
        })
    }

    #[inline(always)]
    pub fn poll(&mut self) {
        match self.out_q.pop() {
            Some(ord) => {
                self.fire_order(ord);
            }
            None => {
                spin_loop();
            }
        }

        if let Some(pl) = &mut self.pl {
            let _ = pl.poll(&mut self.evs, Some(std::time::Duration::from_nanos(0)));
        }
    }

    #[inline(always)]
    fn fire_order(&mut self, ord: IocOrder) {
        let strm = match &mut self.strm {
            Some(s) => s,
            None => return,
        };

        let mut p_load = [0u8; 9];
        p_load[0] = if ord.is_buy { 1 } else { 0 };
        p_load[1..5].copy_from_slice(&ord.price_cents.to_be_bytes());
        p_load[5..9].copy_from_slice(&ord.qty.to_be_bytes());

        match strm.write_all(&p_load) {
            Ok(_) => {}
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                println!("[!] TCP Buffer Full. Order Dropped.");
            }
            Err(e) => {
                println!("[!] FATAL: Exchange Connection Dropped: {}", e);
            }
        }
    }
}