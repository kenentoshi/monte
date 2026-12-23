//! How often a trade shows up in the book before its own time.
//!
//! Lowering an estimate by a trade assumes that a frame with content time `T`
//! reflects the trades up to `T` and none after. A best-level frame that shows
//! less than the one before it, by exactly one trade's quantity, probably
//! reflects that trade; if the trade is later than the frame, the assumption
//! is wrong. Cancels pair by chance too, so only the rate means anything.

use super::{BookRowChange, RowLevels};
use crate::Side;
use crate::book_content::BookContent;
use smallvec::SmallVec;

/// The depth that publishes the best level alone, at every change.
const BEST_LEVEL_DEPTH: u16 = 1;
const REMEMBERED: usize = 16;
/// How far past a frame a trade can be and still pair with it.
const MAX_LEAD_MS: i64 = 100;

#[derive(Clone, Copy)]
struct Frame {
    px_bits: u64,
    qty: f64,
    ts_ms: i64,
}

#[derive(Clone, Copy)]
struct Drop {
    px_bits: u64,
    qty: f64,
    after_ms: i64,
    by_ms: i64,
}

#[derive(Clone, Copy)]
struct Trade {
    px_bits: u64,
    qty: f64,
    ts_ms: i64,
}

#[derive(Default)]
struct BestLevel {
    last: Option<Frame>,
    drops: SmallVec<[Drop; REMEMBERED]>,
    trades: SmallVec<[Trade; REMEMBERED]>,
}

/// Pairs decreases of the best level with trades, whichever arrives first.
/// Each returned pair counts one match, and one early match if the trade is
/// later than the frame.
#[derive(Default)]
pub(super) struct EarlyMatches {
    bid: BestLevel,
    ask: BestLevel,
}

impl EarlyMatches {
    pub fn clear(&mut self) {
        for side in [&mut self.bid, &mut self.ask] {
            side.last = None;
            side.drops.clear();
            side.trades.clear();
        }
    }

    pub fn on_book_row(
        &mut self,
        content: &BookContent,
        change: BookRowChange<'_>,
        half_step: f64,
    ) -> (u64, u64) {
        let mut found = (0, 0);
        for side in [Side::Buy, Side::Sell] {
            let bands = match side {
                Side::Buy => &content.bid_bands,
                Side::Sell => &content.ask_bands,
            };
            // The depth's only level is the outermost price it supplies.
            let best = bands.first().and_then(|band| {
                let depth = content.depths.get(usize::from(band.depth))?;
                (depth.depth_id == BEST_LEVEL_DEPTH).then_some((band.limit_px_bits, *depth))
            });
            let level = self.side(side);
            let Some((px_bits, depth)) = best else {
                level.last = None;
                continue;
            };
            let last = level.last.filter(|last| last.px_bits == px_bits);
            if last.is_some_and(|last| last.ts_ms == depth.content_ts_ms)
                && change.levels().is_empty()
            {
                continue;
            }
            let qty = levels_qty(change.levels(), side, px_bits).or(last.map(|last| last.qty));
            level.last = qty.map(|qty| Frame {
                px_bits,
                qty,
                ts_ms: depth.content_ts_ms,
            });
            if let (Some(last), Some(qty)) = (last, qty)
                && last.qty - qty > half_step
            {
                let pair = level.on_drop(
                    Drop {
                        px_bits,
                        qty: last.qty - qty,
                        after_ms: last.ts_ms,
                        by_ms: depth.content_ts_ms,
                    },
                    half_step,
                );
                add(&mut found, pair);
            }
        }
        found
    }

    pub fn on_trade(
        &mut self,
        aggressor: Side,
        px: f64,
        qty: f64,
        ts_ms: i64,
        half_step: f64,
    ) -> (u64, u64) {
        let resting = match aggressor {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let trade = Trade {
            px_bits: px.to_bits(),
            qty,
            ts_ms,
        };
        let mut found = (0, 0);
        let pair = self.side(resting).on_trade(trade, half_step);
        add(&mut found, pair);
        found
    }

    fn side(&mut self, side: Side) -> &mut BestLevel {
        match side {
            Side::Buy => &mut self.bid,
            Side::Sell => &mut self.ask,
        }
    }
}

fn levels_qty(levels: &dyn RowLevels, side: Side, px_bits: u64) -> Option<f64> {
    levels.qty_after(side, f64::from_bits(px_bits))
}

fn add(found: &mut (u64, u64), pair: Option<bool>) {
    if let Some(early) = pair {
        found.0 += 1;
        found.1 += u64::from(early);
    }
}

impl BestLevel {
    /// Pairs the decrease with a remembered trade, or remembers it. Returns
    /// whether the pair's trade is later than its frame.
    fn on_drop(&mut self, drop: Drop, half_step: f64) -> Option<bool> {
        let pair = self
            .trades
            .iter()
            .position(|trade| pairs(&drop, trade, half_step));
        match pair {
            Some(index) => Some(self.trades.remove(index).ts_ms > drop.by_ms),
            None => {
                push(&mut self.drops, drop);
                None
            }
        }
    }

    fn on_trade(&mut self, trade: Trade, half_step: f64) -> Option<bool> {
        let pair = self
            .drops
            .iter()
            .position(|drop| pairs(drop, &trade, half_step));
        match pair {
            Some(index) => Some(trade.ts_ms > self.drops.remove(index).by_ms),
            None => {
                push(&mut self.trades, trade);
                None
            }
        }
    }
}

fn pairs(drop: &Drop, trade: &Trade, half_step: f64) -> bool {
    drop.px_bits == trade.px_bits
        && (drop.qty - trade.qty).abs() <= half_step.max(trade.qty * 1e-9)
        && trade.ts_ms > drop.after_ms
        && trade.ts_ms <= drop.by_ms + MAX_LEAD_MS
}

fn push<T>(recent: &mut SmallVec<[T; REMEMBERED]>, item: T) {
    if recent.len() == REMEMBERED {
        recent.remove(0);
    }
    recent.push(item);
}
