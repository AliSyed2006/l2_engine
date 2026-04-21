//! ==============================================================================
//! ZERO-ALLOCATION QUANTITATIVE EXECUTION (Microstructure Model)
//! ==============================================================================
//!
//! This module evaluates live L2 Order Book state against a predictive 
//! microstructure model to execute Immediate-or-Cancel (IOC) taker orders.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **O(1) Evaluation Path:** The strategy evaluates top-of-book and depth 
//!   state using pure stack-allocated arithmetic. Zero heap allocations.
//! * **Predictive Microprice:** Calculates volume-weighted mid-price to detect 
//!   sub-tick directional momentum prior to arithmetic mid-price movement.
//! * **Smoothed Imbalance:** Uses a fixed-size ring buffer to smooth top-10 
//!   depth imbalance, filtering out spoofing and micro-burst noise.
//! * **Fade-Out Risk Management:** Actively monitors alpha decay. If the depth 
//!   imbalance neutralizes, it preemptively exits the position to save capital 
//!   before the hard stop-loss is triggered.
//! 
//! ==============================================================================

use crate::engine::orderbook::{FastOrderBook, MAX_TICKS};
use crate::network::tcp_outbound::IocOrder;

const D_LVLS: usize = 10;
const SP_MAX: usize = 150;
const IMB_L: f32 = 0.65;
const IMB_S: f32 = 0.35;
const IMB_X: f32 = 0.52;
const TP_C: i64 = 300;
const SL_C: i64 = 400;
const CD_TKS: u32 = 15;
const MIN_DU: u64 = 500;
const IMB_W: usize = 5;

pub struct SpreadCaptureStrategy {
    pub current_position: i32,
    pub cash_balance_cents: i64,
    pub entry_price: usize,
    pub trade_count: u32,
    pub win_count: u32,
    pub loss_count: u32,
    pub total_pnl_cents: i64,

    cd_tks: u32,
    imb_b: [f32; IMB_W],
    imb_idx: usize,
    imb_f: bool,
    p_mp: f64,
    mp_b: [f64; 3],
    mp_idx: usize,
}

impl SpreadCaptureStrategy {
    pub fn new() -> Self {
        SpreadCaptureStrategy {
            current_position: 0,
            cash_balance_cents: 0,
            entry_price: 0,
            trade_count: 0,
            win_count: 0,
            loss_count: 0,
            total_pnl_cents: 0,
            cd_tks: 0,
            imb_b: [0.5; IMB_W],
            imb_idx: 0,
            imb_f: false,
            p_mp: 0.0,
            mp_b: [0.0; 3],
            mp_idx: 0,
        }
    }

    #[inline(always)]
    pub fn evaluate(&mut self, bk: &FastOrderBook) -> Option<IocOrder> {
        let b_s = bk.best_bid;
        let a_s = bk.best_ask;

        if b_s == 0 || a_s >= MAX_TICKS || b_s >= a_s { return None; }

        let bb = bk.slot_to_price(b_s);
        let ba = bk.slot_to_price(a_s);

        let (b_v, b_o) = unsafe { let e = *bk.bids.add(b_s); (e.volume, e.orders) };
        let (a_v, a_o) = unsafe { let e = *bk.asks.add(a_s); (e.volume, e.orders) };

        if b_v == 0 || a_v == 0 { return None; }

        let sp = ba - bb;
        if sp > SP_MAX || sp == 0 { return None; }

        let mut b_d: u64 = 0;
        let mut a_d: u64 = 0;

        unsafe {
            for i in 0..D_LVLS {
                if b_s >= i { b_d += (*bk.bids.add(b_s - i)).volume as u64; }
                if a_s + i < MAX_TICKS { a_d += (*bk.asks.add(a_s + i)).volume as u64; }
            }
        }

        let t_d = b_d + a_d;
        if t_d < MIN_DU { return None; }

        let imb = b_d as f32 / t_d as f32;

        self.imb_b[self.imb_idx % IMB_W] = imb;
        self.imb_idx += 1;
        if self.imb_idx >= IMB_W { self.imb_f = true; }

        if !self.imb_f { return None; }

        let a_imb = self.imb_b.iter().sum::<f32>() / IMB_W as f32;

        let t_v = (b_v + a_v) as f64;
        let m_p = (bb as f64 * a_v as f64 + ba as f64 * b_v as f64) / t_v;

        self.mp_b[self.mp_idx % 3] = m_p;
        self.mp_idx += 1;
        let m_tr = m_p - self.p_mp;
        self.p_mp = m_p;

        let b_spf = b_v > 3_000 && b_o < 3;
        let a_spf = a_v > 3_000 && a_o < 3;
        if b_spf || a_spf { return None; }

        if self.cd_tks > 0 { self.cd_tks -= 1; }

        if self.current_position > 0 {
            let c_pnl = bb as i64 - self.entry_price as i64;
            let tp = c_pnl >= TP_C;
            let sl = c_pnl <= -SL_C;
            let fo = a_imb < IMB_X; 

            if tp || sl || fo {
                let x_p = bb;
                let t_pnl = x_p as i64 - self.entry_price as i64;

                self.current_position = 0;
                self.cash_balance_cents += (x_p as i64) * 100;
                self.total_pnl_cents += t_pnl * 100;
                self.trade_count += 1;

                if t_pnl > 0 { self.win_count += 1; } else { self.loss_count += 1; }

                let w_r = if self.trade_count > 0 {
                    self.win_count as f32 / self.trade_count as f32 * 100.0
                } else { 0.0 };

                println!(
                    "[EXIT LONG ] PnL: {:+}¢ | Total: ${:.2} | W/L: {}/{} ({:.0}%)",
                    t_pnl, self.total_pnl_cents as f64 / 100.0, self.win_count, self.loss_count, w_r
                );

                self.cd_tks = CD_TKS;
                self.entry_price = 0;

                return Some(IocOrder { is_buy: false, price_cents: x_p as u32, qty: 100 });
            }
        }

        if self.current_position < 0 {
            let c_pnl = self.entry_price as i64 - ba as i64;
            let tp = c_pnl >= TP_C;
            let sl = c_pnl <= -SL_C;
            let fo = a_imb > (1.0 - IMB_X); 

            if tp || sl || fo {
                let x_p = ba;
                let t_pnl = self.entry_price as i64 - x_p as i64;

                self.current_position = 0;
                self.cash_balance_cents -= (x_p as i64) * 100;
                self.total_pnl_cents += t_pnl * 100;
                self.trade_count += 1;

                if t_pnl > 0 { self.win_count += 1; } else { self.loss_count += 1; }

                let w_r = if self.trade_count > 0 {
                    self.win_count as f32 / self.trade_count as f32 * 100.0
                } else { 0.0 };

                println!(
                    "[EXIT SHORT] PnL: {:+}¢ | Total: ${:.2} | W/L: {}/{} ({:.0}%)",
                    t_pnl, self.total_pnl_cents as f64 / 100.0, self.win_count, self.loss_count, w_r
                );

                self.cd_tks = CD_TKS;
                self.entry_price = 0;

                return Some(IocOrder { is_buy: true, price_cents: x_p as u32, qty: 100 });
            }
        }

        if self.current_position == 0 && self.cd_tks == 0 {
            let m_up = m_tr > 1.0;  
            let m_dn = m_tr < -1.0;

            if a_imb > IMB_L && m_up {
                self.current_position = 1;
                self.entry_price = ba; 
                self.cash_balance_cents -= (ba as i64) * 100;

                println!("[ENTER LONG ] @ ${:.2} | Imb: {:.2} | Spread: {}¢", ba as f64 / 100.0, a_imb, sp);
                return Some(IocOrder { is_buy: true, price_cents: ba as u32, qty: 100 });

            } else if a_imb < IMB_S && m_dn {
                self.current_position = -1;
                self.entry_price = bb; 
                self.cash_balance_cents += (bb as i64) * 100;

                println!("[ENTER SHORT] @ ${:.2} | Imb: {:.2} | Spread: {}¢", bb as f64 / 100.0, a_imb, sp);
                return Some(IocOrder { is_buy: false, price_cents: bb as u32, qty: 100 });
            }
        }

        None
    }

    pub fn get_avg_imbalance(&self) -> f32 {
        if !self.imb_f && self.imb_idx == 0 {
            return 0.5; 
        }
        self.imb_b.iter().sum::<f32>() / IMB_W as f32
    }
}