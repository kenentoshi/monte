//! An upper bound on the quantity resting ahead of our orders.
//!
//! [`QueueTracker`] watches one instrument on a venue that matches by price
//! and then time. For each of our resting orders it keeps `upper`, which must
//! never be below the quantity really ahead of us, however book rows, trades,
//! and order reports are delayed or interleaved.
//!
//! The bound comes from one fact: once our order is on the book, nothing can
//! join ahead of it. So the level's quantity at any venue time after our
//! entry, less what we certainly hold in it, bounds the quantity ahead from
//! then on. Two things make that harder than it sounds:
//!
//! - A row's timestamp is not when its quantities were true. A price that
//!   passes from one merged depth to another is published with the other
//!   depth's older quantity. Every comparison therefore uses the content time
//!   of the depth that supplies the price ([`BookContent::owner`]).
//! - What was shown before our entry bounds nothing, since the book can grow
//!   between two frames. It is kept for diagnosis only.
//!
//! Anything that could leave the remembered level quantity out of step with
//! the publisher's book (a sequence gap, a depth that lost its place, a price
//! outside every depth) clears it, and the order has no estimate until a row
//! supplies it again.

use crate::book_content::BookContent;
use crate::{InternalOrderId, Side, Timestamp};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::VecDeque;

mod early_match;
mod slot;

use early_match::EarlyMatches;
use slot::{Settled, Slot, SlotRowOutcome};

/// Orders tracked on each side. A further order gets no estimate rather than
/// displacing an older one.
const SLOTS_PER_SIDE: usize = 8;
/// Trades remembered to recognize one delivered twice.
const REMEMBERED_TRADES: usize = 128;
/// How long a contradiction waits for the order report that would explain it.
pub const CONFIRM_NS: Timestamp = 2_000_000_000;

/// The state of the depth that supplied a price. Sequences of different
/// depths do not compare, so this has no order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BookStamp {
    pub conn_epoch: u32,
    pub depth_id: u16,
    pub seq: u64,
    pub content_ts_ms: i64,
}

/// Whether an order's queue position is bounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueQuality {
    /// No row from after the order's entry has shown its level yet.
    AwaitingBook,
    Bounded,
    /// The book lost continuity while the order rested. Only a whole-book
    /// snapshot can restore it.
    Stale,
}

/// The quantity ahead of one of our orders. Only a `Bounded` order has one.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueEstimate {
    /// Never below the quantity really ahead. The only field a safety
    /// decision may read.
    pub ahead_qty_upper: f64,
    /// Takes cancels from the whole level in proportion. For diagnosis only.
    pub ahead_qty_est: f64,
    /// Also takes trades between two frames off for good. Recorded to compare
    /// with `ahead_qty_upper`; no decision may read it.
    pub ahead_qty_upper_tight: f64,
    /// The level's published quantity, ours included.
    pub level_qty: f64,
    /// Since when the order has been `Bounded`, on our clock.
    pub since_ns: Timestamp,
    pub quality: QueueQuality,
}

/// What an amendment does to an order's place in the queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueOnAmend {
    KeepsQueue,
    LosesQueue,
    /// Not established for the venue; treated as losing it.
    Unknown,
}

/// The levels of a book row, by exact price.
pub trait RowLevels {
    /// The quantity the row leaves at `px`, or `None` when it does not
    /// mention the price.
    fn qty_after(&self, side: Side, px: f64) -> Option<f64>;
    /// Whether the row has no level on either side.
    fn is_empty(&self) -> bool;
}

/// How a book row changes the book.
#[derive(Clone, Copy)]
pub enum BookRowChange<'a> {
    /// The row is the whole book: a price it omits is empty.
    Snapshot(&'a dyn RowLevels),
    /// The row changes the levels it mentions.
    Delta(&'a dyn RowLevels),
}

impl<'a> BookRowChange<'a> {
    fn levels(self) -> &'a dyn RowLevels {
        match self {
            Self::Snapshot(levels) | Self::Delta(levels) => levels,
        }
    }

    fn is_snapshot(self) -> bool {
        matches!(self, Self::Snapshot(_))
    }
}

/// What a tracker has counted since it was created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueCounters {
    /// Orders given a slot.
    pub tracked_orders_total: u64,
    /// Orders not tracked because their side was full.
    pub untracked_total: u64,
    /// Rows ignored because a depth's sequence or content time went back.
    pub regressed_rows_total: u64,
    /// Rows that showed less than we held after the entry time we were given,
    /// with no order report to explain it.
    pub upper_gate_falsified_total: u64,
    /// Frames that already reflected one of our fills from after their
    /// content time.
    pub trade_book_order_falsified_total: u64,
    /// Trades that equal a decrease between two adjacent best-level frames,
    pub trade_match_total: u64,
    /// and those of them later than the second frame's content time.
    pub trade_early_match_total: u64,
    /// Public trades proved the bound too low.
    pub upper_breach_total: u64,
    /// Breach samples that could not be judged,
    pub upper_breach_void_total: u64,
    /// and those of them void because a trade had no venue time.
    pub void_missing_trade_ts_total: u64,
    /// Times an order without a bound got one, by the order's side.
    pub bounded_entries_buy_total: u64,
    pub bounded_entries_sell_total: u64,
    /// Breach windows that held a trade and ended with nothing to void them:
    /// the sample that a zero in `upper_breach_total` rests on.
    pub settled_windows_total: u64,
    /// Rows after which an order was `Bounded`, over all orders,
    pub bounded_rows_total: u64,
    /// and rows in which no depth had the order's price.
    pub unowned_rows_total: u64,
    /// Orders that lost their bound to a gap in the book and got one again
    /// from a whole-book snapshot.
    pub recovered_restarts_total: u64,
}

/// What a tracker has to say about itself, as of one moment.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueTrackerSnapshot {
    pub counters: QueueCounters,
    /// How often each depth gave an order without a bound one.
    pub bounded_entries_by_depth: SmallVec<[(u16, u64); 4]>,
    pub upper_disabled: bool,
    pub trades_disabled: bool,
}

/// The last frame seen from one depth.
#[derive(Clone, Copy)]
struct DepthRecord {
    depth_id: u16,
    seq: u64,
    content_ts_ms: i64,
}

#[derive(Clone, Copy, PartialEq)]
enum TradeKey {
    Id(u64),
    Print {
        exch_ms: i64,
        px_bits: u64,
        qty_bits: u64,
        aggressor: Side,
    },
}

/// A public trade as the slots see it.
#[derive(Clone, Copy)]
struct Print {
    px: f64,
    qty: f64,
    exch_ms: Option<i64>,
}

/// Bounds the queue position of our resting orders on one instrument.
///
/// An order keeps its slot, under the ID it was submitted with, through every
/// amendment. All prices must be ones the venue can quote; they are compared
/// exactly after rounding away floating-point noise.
pub struct QueueTracker {
    conn_epoch: u32,
    now_ns: Timestamp,
    packet: u64,
    half_step: f64,
    slots: Vec<Slot>,
    depths: SmallVec<[DepthRecord; 4]>,
    trades_seen: VecDeque<(u64, TradeKey)>,
    early_matches: EarlyMatches,
    counters: QueueCounters,
    bounded_entries_by_depth: SmallVec<[(u16, u64); 4]>,
    upper_disabled: bool,
    trades_disabled: bool,
}

impl QueueTracker {
    /// `step_size` is the venue's quantity step, or `0.0` if unknown.
    pub fn new(step_size: f64) -> Self {
        Self {
            conn_epoch: 0,
            now_ns: 0,
            packet: 0,
            half_step: step_size / 2.0,
            slots: Vec::with_capacity(2 * SLOTS_PER_SIDE),
            depths: SmallVec::new(),
            trades_seen: VecDeque::with_capacity(REMEMBERED_TRADES),
            early_matches: EarlyMatches::default(),
            counters: QueueCounters::default(),
            bounded_entries_by_depth: SmallVec::new(),
            upper_disabled: false,
            trades_disabled: false,
        }
    }

    pub fn counters(&self) -> QueueCounters {
        self.counters
    }

    /// Allocates nothing while no more than four depths feed the book.
    pub fn snapshot(&self) -> QueueTrackerSnapshot {
        QueueTrackerSnapshot {
            counters: self.counters,
            bounded_entries_by_depth: self.bounded_entries_by_depth.clone(),
            upper_disabled: self.upper_disabled,
            trades_disabled: self.trades_disabled,
        }
    }

    /// Whether a contradiction has withdrawn the instrument's estimates.
    pub fn upper_disabled(&self) -> bool {
        self.upper_disabled
    }

    /// Whether a contradiction has stopped trades from lowering estimates.
    /// Breaches are then unassessed, not absent.
    pub fn trades_disabled(&self) -> bool {
        self.trades_disabled
    }

    pub fn conn_epoch(&self) -> u32 {
        self.conn_epoch
    }

    /// Whether no order is tracked.
    pub fn is_idle(&self) -> bool {
        self.slots.is_empty()
    }

    /// Starts a market data packet received at `now`, and settles the
    /// contradictions that have waited long enough for an explanation.
    pub fn on_packet(&mut self, now: Timestamp) {
        self.packet += 1;
        self.now_ns = self.now_ns.max(now);
        for index in 0..self.slots.len() {
            let settled =
                self.slots[index].settle_due(self.now_ns, self.half_step, !self.trades_disabled);
            self.count(settled);
        }
    }

    /// We sent an order.
    pub fn on_submit(
        &mut self,
        id: InternalOrderId,
        side: Side,
        px: f64,
        own: f64,
        now: Timestamp,
    ) {
        self.now_ns = self.now_ns.max(now);
        if self.slot(&id).is_some() {
            return;
        }
        if self.slots.iter().filter(|slot| slot.side == side).count() >= SLOTS_PER_SIDE {
            self.counters.untracked_total += 1;
            return;
        }
        self.slots.push(Slot::new(id, side, venue_price(px), own));
        self.counters.tracked_orders_total += 1;
    }

    /// The venue reported when the order entered the book: `createdTime` of a
    /// private order or fill row, or its `updatedTime` where that is missing.
    /// An acknowledgement's time is not evidence of entry and must not be
    /// passed. Ignored once an entry time is known, and for the order an
    /// amendment has already moved.
    pub fn on_accepted(&mut self, id: &InternalOrderId, created_time_ms: i64) {
        if let Some(slot) = self.slot_mut(id) {
            slot.on_accepted(created_time_ms);
        }
    }

    /// Our remaining quantity changed, or how much of it the book certainly
    /// still holds (`floor`) did. A cancel in flight makes the floor `0.0`.
    pub fn on_own_qty_changed(&mut self, id: &InternalOrderId, remaining: f64, floor: f64) {
        let half_step = self.half_step;
        if let Some(slot) = self.slot_mut(id) {
            slot.set_own(remaining, floor);
            slot.recheck(half_step);
        }
    }

    /// We were filled for `qty` at venue time `exec_ms`; without that time,
    /// the order's breaches go unassessed from then on. `remaining` and
    /// `floor` are as in [`Self::on_own_qty_changed`]. A fill already applied
    /// must not be passed again.
    pub fn on_own_fill(
        &mut self,
        id: &InternalOrderId,
        qty: f64,
        exec_ms: Option<i64>,
        remaining: f64,
        floor: f64,
    ) {
        let half_step = self.half_step;
        let Some(slot) = self.slot_mut(id) else {
            return;
        };
        let voided = slot.on_fill(qty, exec_ms, remaining, floor);
        slot.recheck(half_step);
        self.counters.upper_breach_void_total += u64::from(voided);
    }

    /// We sent an amendment of the order to `new_px` and `new_rem`.
    pub fn on_amended(
        &mut self,
        id: &InternalOrderId,
        new_px: f64,
        new_rem: f64,
        effect: QueueOnAmend,
    ) {
        let Some(slot) = self.slot_mut(id) else {
            return;
        };
        let voided = slot.on_amended(venue_price(new_px), new_rem, effect);
        self.counters.upper_breach_void_total += u64::from(voided);
    }

    /// A private report or a REST read first showed the order at the
    /// amendment's price and quantity; `updated_time_ms` is that row's
    /// `updatedTime`. A later report does not move the entry time.
    pub fn on_amend_effective(&mut self, id: &InternalOrderId, updated_time_ms: i64) {
        if let Some(slot) = self.slot_mut(id) {
            slot.on_amend_effective(updated_time_ms);
        }
    }

    /// The last amendment failed and the order rests as it did before.
    pub fn on_amend_rejected(&mut self, id: &InternalOrderId) {
        let half_step = self.half_step;
        if let Some(slot) = self.slot_mut(id) {
            slot.on_amend_rejected();
            slot.recheck(half_step);
        }
    }

    /// The order is no longer on the book.
    pub fn on_removed(&mut self, id: &InternalOrderId) {
        let Some(index) = self.slots.iter().position(|slot| &slot.root == id) else {
            return;
        };
        let settled = self.slots[index].settle_removed(self.half_step);
        self.slots.swap_remove(index);
        self.count(settled);
    }

    /// The publisher's book may have changed without our seeing it: a missing
    /// envelope or a new session. Must be called before the packet that
    /// revealed it is applied.
    pub fn on_gap(&mut self, new_epoch: u32) {
        self.conn_epoch = new_epoch;
        self.depths.clear();
        self.early_matches.clear();
        self.make_stale();
    }

    /// Applies one book row, in arrival order. `content` is `None` when the
    /// publisher did not say when the row's quantities are from.
    pub fn on_book_row(&mut self, content: Option<&BookContent>, change: BookRowChange<'_>) {
        let Some(content) = content else {
            self.early_matches.clear();
            for slot in &mut self.slots {
                self.counters.upper_breach_void_total += u64::from(slot.lose_content());
            }
            return;
        };
        if content.is_synthetic_image {
            return;
        }
        let restarts = content.is_full_snapshot && change.is_snapshot();
        let lost_depth = self
            .depths
            .iter()
            .any(|record| content.depth(record.depth_id).is_none());
        let emptied =
            content.depths.is_empty() || (change.is_snapshot() && change.levels().is_empty());
        if content.is_depth_invalidation || emptied || lost_depth {
            self.early_matches.clear();
            self.make_stale();
        }
        if restarts {
            self.depths.clear();
        } else if self.regresses(content) {
            self.counters.regressed_rows_total += 1;
            self.early_matches.clear();
            for slot in &mut self.slots {
                if change.is_snapshot() || change.levels().qty_after(slot.side, slot.px).is_some() {
                    slot.level_qty = None;
                }
            }
            return;
        }
        self.depths.clear();
        self.depths
            .extend(content.depths.iter().map(|depth| DepthRecord {
                depth_id: depth.depth_id,
                seq: depth.seq,
                content_ts_ms: depth.content_ts_ms,
            }));
        if content.is_depth_invalidation || emptied {
            return;
        }
        let (matched, early) = self
            .early_matches
            .on_book_row(content, change, self.half_step);
        self.counters.trade_match_total += matched;
        self.counters.trade_early_match_total += early;
        let row = slot::Row {
            content,
            change,
            conn_epoch: self.conn_epoch,
            now_ns: self.now_ns,
            half_step: self.half_step,
            restarts,
            use_trades: !self.trades_disabled,
        };
        for index in 0..self.slots.len() {
            let outcome = self.slots[index].on_row(&row);
            self.count_row(self.slots[index].side, outcome);
        }
    }

    /// Applies one public trade. `trade_id` and `exch_ms` are the venue's own;
    /// `exch_ms` must be the matching engine's time of this trade, never a
    /// receive time or an envelope's.
    pub fn on_trade(
        &mut self,
        trade_id: Option<u64>,
        px: f64,
        qty: f64,
        aggressor: Side,
        exch_ms: Option<i64>,
    ) {
        if self.trades_disabled {
            return;
        }
        if let Some(exch_ms) = exch_ms {
            let (matched, early) =
                self.early_matches
                    .on_trade(aggressor, px, qty, exch_ms, self.half_step);
            self.counters.trade_match_total += matched;
            self.counters.trade_early_match_total += early;
        }
        let reaches =
            |slot: &Slot| slot.side != aggressor && slot::trade_reach(slot.side, slot.px, px) >= 0;
        if !self.slots.iter().any(reaches) {
            return;
        }
        // A trade with no venue time lowers nothing, so it needs no key.
        let key = match (trade_id, exch_ms) {
            (Some(id), _) => Some(TradeKey::Id(id)),
            (None, Some(exch_ms)) => Some(TradeKey::Print {
                exch_ms,
                px_bits: px.to_bits(),
                qty_bits: qty.to_bits(),
                aggressor,
            }),
            (None, None) => None,
        };
        if key.is_some_and(|key| self.is_repeat(key)) {
            return;
        }
        let print = Print { px, qty, exch_ms };
        for index in 0..self.slots.len() {
            if !reaches(&self.slots[index]) {
                continue;
            }
            if self.slots[index].on_trade(print, self.now_ns, self.half_step) {
                self.counters.upper_breach_void_total += 1;
                self.counters.void_missing_trade_ts_total += 1;
            }
        }
    }

    /// The order's estimate, or `None` unless it is `Bounded`.
    pub fn get(&self, id: &InternalOrderId) -> Option<QueueEstimate> {
        if self.upper_disabled {
            return None;
        }
        self.slot(id)?.estimate(!self.trades_disabled)
    }

    /// The order's state, or `None` if it is not tracked.
    pub fn quality(&self, id: &InternalOrderId) -> Option<QueueQuality> {
        self.slot(id).map(|slot| slot.quality)
    }

    /// The bound before trades that lead the book are taken off it.
    pub fn base_upper(&self, id: &InternalOrderId) -> Option<f64> {
        let slot = self.slot(id)?;
        (slot.quality == QueueQuality::Bounded && !self.upper_disabled).then_some(slot.base_upper)
    }

    /// The depth state `base_upper` was last taken from.
    pub fn base_stamp(&self, id: &InternalOrderId) -> Option<BookStamp> {
        self.slot(id)?.base_stamp
    }

    /// The largest quantity shown at the level before the order entered it.
    /// Not a bound: the book can grow between two frames.
    pub fn pre_entry_max(&self, id: &InternalOrderId) -> Option<f64> {
        self.slot(id).map(|slot| slot.pre_entry_max)
    }

    /// Runs for every order at every packet. An order's ID is mostly the very
    /// string its slot holds, which is found without comparing the others.
    fn slot(&self, id: &InternalOrderId) -> Option<&Slot> {
        let same = |slot: &&Slot| std::ptr::eq(slot.root.as_str(), id.as_str());
        let by_string = || self.slots.iter().find(|slot| &slot.root == id);
        self.slots.iter().find(same).or_else(by_string)
    }

    fn slot_mut(&mut self, id: &InternalOrderId) -> Option<&mut Slot> {
        self.slots.iter_mut().find(|slot| &slot.root == id)
    }

    fn make_stale(&mut self) {
        for slot in &mut self.slots {
            self.counters.upper_breach_void_total += u64::from(slot.make_stale());
        }
    }

    fn regresses(&self, content: &BookContent) -> bool {
        self.depths.iter().any(|record| {
            content.depth(record.depth_id).is_some_and(|depth| {
                depth.seq < record.seq || depth.content_ts_ms < record.content_ts_ms
            })
        })
    }

    /// Whether the trade was delivered before. Prints without an ID that are
    /// alike in every way are told apart by their order within a packet.
    fn is_repeat(&mut self, key: TradeKey) -> bool {
        let (mut here, mut before) = (0_usize, 0_usize);
        for (packet, seen) in &self.trades_seen {
            if *seen == key {
                if *packet == self.packet {
                    here += 1;
                } else {
                    before += 1;
                }
            }
        }
        if self.trades_seen.len() == REMEMBERED_TRADES {
            self.trades_seen.pop_front();
        }
        self.trades_seen.push_back((self.packet, key));
        match key {
            TradeKey::Id(_) => here + before > 0,
            TradeKey::Print { .. } => here < before,
        }
    }

    fn count_row(&mut self, side: Side, outcome: SlotRowOutcome) {
        let counters = &mut self.counters;
        counters.settled_windows_total += u64::from(outcome.settled_window);
        counters.bounded_rows_total += u64::from(outcome.row_bounded);
        counters.unowned_rows_total += u64::from(outcome.row_unowned);
        counters.recovered_restarts_total += u64::from(outcome.recovered_from_stale);
        let Some(depth_id) = outcome.entered_bounded_depth else {
            return;
        };
        match side {
            Side::Buy => counters.bounded_entries_buy_total += 1,
            Side::Sell => counters.bounded_entries_sell_total += 1,
        }
        let by_depth = &mut self.bounded_entries_by_depth;
        match by_depth.iter_mut().find(|(id, _)| *id == depth_id) {
            Some((_, entries)) => *entries += 1,
            None => by_depth.push((depth_id, 1)),
        }
    }

    fn count(&mut self, settled: Settled) {
        self.counters.settled_windows_total += u64::from(settled.settled_window);
        self.counters.upper_breach_void_total += u64::from(settled.void);
        if settled.breach {
            self.counters.upper_breach_total += 1;
            self.upper_disabled = true;
        }
        if settled.gate_falsified {
            self.counters.upper_gate_falsified_total += 1;
            self.upper_disabled = true;
        }
        if settled.order_falsified {
            self.counters.trade_book_order_falsified_total += 1;
            self.trades_disabled = true;
        }
    }
}

/// `px` as the venue's decimal string parses. A price computed from a tick
/// size can differ from it in the last bits, and levels match exactly.
fn venue_price(px: f64) -> f64 {
    use std::fmt::Write;

    struct Digits {
        bytes: [u8; 32],
        len: usize,
    }
    impl Write for Digits {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            let end = self.len + text.len();
            self.bytes
                .get_mut(self.len..end)
                .ok_or(std::fmt::Error)?
                .copy_from_slice(text.as_bytes());
            self.len = end;
            Ok(())
        }
    }

    let mut digits = Digits {
        bytes: [0; 32],
        len: 0,
    };
    if write!(digits, "{px:.11e}").is_err() {
        return px;
    }
    std::str::from_utf8(&digits.bytes[..digits.len])
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(px)
}

#[cfg(test)]
mod tests;
