//! One tracked order: its level, what we certainly hold in it, and the bound.

use super::{
    BookRowChange, BookStamp, CONFIRM_NS, Print, QueueEstimate, QueueOnAmend, QueueQuality,
};
use crate::book_content::{BookContent, DepthStamp};
use crate::{InternalOrderId, Side, Timestamp};
use smallvec::SmallVec;

/// Trades kept to take off `tight` and to carry over to the next breach
/// window. Losing the oldest only makes both miss something.
const RECENT_TRADES: usize = 32;
const RECENT_FILLS: usize = 16;
/// Amendments that can still be refused; an older one has been answered.
const PENDING_AMENDS: usize = 8;

/// Quantities by venue time, oldest arrival first.
struct Recent<const N: usize>(SmallVec<[(i64, f64); N]>);

impl<const N: usize> Recent<N> {
    fn new() -> Self {
        Self(SmallVec::new())
    }

    /// Adds an entry, and returns the time of the one it displaced.
    fn push(&mut self, ts_ms: i64, qty: f64) -> Option<i64> {
        let displaced = (self.0.len() == N).then(|| self.0.remove(0).0);
        self.0.push((ts_ms, qty));
        displaced
    }

    fn sum(&self, within: impl Fn(i64) -> bool) -> f64 {
        self.0
            .iter()
            .filter(|(ts_ms, _)| within(*ts_ms))
            .map(|(_, qty)| qty)
            .sum()
    }
}

/// A row, and what applies to every slot it is judged for.
pub(super) struct Row<'a> {
    pub content: &'a BookContent,
    pub change: BookRowChange<'a>,
    pub conn_epoch: u32,
    pub now_ns: Timestamp,
    pub half_step: f64,
    /// The row is a snapshot that restores continuity.
    pub restarts: bool,
    pub use_trades: bool,
}

/// The order as it was before an amendment still in flight.
struct Before {
    px: f64,
    gate_ts_ms: Option<i64>,
    remaining: f64,
    lost_queue: bool,
    stale: bool,
}

/// More traded at our price since `t0` than was ahead of us.
struct Breach {
    deadline_ns: Timestamp,
    u0: f64,
    t0: i64,
    traded: f64,
    through: bool,
}

/// A row from venue time `t` showed less than we then held.
struct Contradiction {
    deadline_ns: Timestamp,
    t: i64,
    shown: f64,
}

#[derive(Default)]
pub(super) struct Settled {
    pub breach: bool,
    pub void: bool,
    pub gate_falsified: bool,
    pub order_falsified: bool,
    /// The order's last breach window held a trade and could be judged.
    pub settled_window: bool,
}

/// What a row did to a slot, for the tracker to count.
#[derive(Clone, Copy, Default)]
pub(super) struct SlotRowOutcome {
    /// The depth the bound was taken from, if the row gave the order one it
    /// did not have.
    pub entered_bounded_depth: Option<u16>,
    /// The row ended a breach window that held a trade and could be judged.
    pub settled_window: bool,
    /// The order is `Bounded` and a depth has its price.
    pub row_bounded: bool,
    /// No depth has the order's price.
    pub row_unowned: bool,
    /// The row gave a bound to an order that a snapshot brought back from
    /// `Stale`.
    pub recovered_from_stale: bool,
}

pub(super) struct Slot {
    /// The ID the order was submitted with; amendments keep it.
    pub root: InternalOrderId,
    pub side: Side,
    pub px: f64,
    pub quality: QueueQuality,
    /// Venue time by which the order was at `px`; no row from up to then
    /// contains it.
    gate_ts_ms: Option<i64>,
    pub pre_entry_max: f64,
    /// The merged book's quantity at `px`, while it is known to be in step.
    pub level_qty: Option<f64>,
    own_remaining: f64,
    own_floor_in_book: f64,
    /// `own_floor_in_book` once the amendment in flight has taken effect.
    settled_floor: f64,
    /// A cancel is in flight.
    leaving: bool,
    pub base_upper: f64,
    pub base_stamp: Option<BookStamp>,
    /// Traded at `px` since the content time of `base_stamp`.
    unshown_trades: f64,
    since_ns: Timestamp,
    est: f64,
    est_level: f64,
    tight: f64,
    trades: Recent<RECENT_TRADES>,
    fills: Recent<RECENT_FILLS>,
    /// The breach sample since `base_stamp` cannot be judged.
    window_void: bool,
    breach: Option<Breach>,
    contradiction: Option<Contradiction>,
    /// A fill came with no venue time, so what traded can no longer be split
    /// into ours and others'.
    fills_incomplete: bool,
    before_amend: SmallVec<[Before; PENDING_AMENDS]>,
    /// An amendment has moved the order, so its creation time says nothing
    /// about its place.
    moved: bool,
    /// A snapshot brought the order back from `Stale` and it has not been
    /// `Bounded` since.
    recovered_pending: bool,
}

/// How a trade at `trade_px` meets an order resting at `px`: `1` when it
/// traded past it, `0` at the same price, `-1` short of it.
pub(super) fn trade_reach(side: Side, px: f64, trade_px: f64) -> i8 {
    let past = match side {
        Side::Buy => trade_px < px,
        Side::Sell => trade_px > px,
    };
    if past { 1 } else { -i8::from(trade_px != px) }
}

impl Slot {
    pub fn new(root: InternalOrderId, side: Side, px: f64, own: f64) -> Self {
        Self {
            root,
            side,
            px,
            quality: QueueQuality::AwaitingBook,
            gate_ts_ms: None,
            pre_entry_max: 0.0,
            level_qty: None,
            own_remaining: own,
            own_floor_in_book: own,
            settled_floor: own,
            leaving: false,
            base_upper: 0.0,
            base_stamp: None,
            unshown_trades: 0.0,
            since_ns: 0,
            est: 0.0,
            est_level: 0.0,
            tight: 0.0,
            trades: Recent::new(),
            fills: Recent::new(),
            window_void: false,
            breach: None,
            contradiction: None,
            fills_incomplete: false,
            before_amend: SmallVec::new(),
            moved: false,
            recovered_pending: false,
        }
    }

    fn losing_queue(&self) -> bool {
        self.before_amend.iter().any(|before| before.lost_queue)
    }

    pub fn on_accepted(&mut self, created_time_ms: i64) {
        if self.moved {
            return;
        }
        for before in &mut self.before_amend {
            before.gate_ts_ms.get_or_insert(created_time_ms);
            if before.lost_queue {
                return;
            }
        }
        self.gate_ts_ms.get_or_insert(created_time_ms);
    }

    pub fn set_own(&mut self, remaining: f64, floor: f64) {
        self.take_own(self.own_remaining - remaining, remaining, floor);
    }

    /// `gone` of the order left the book. An amendment in flight can leave
    /// less to take it from than the order it would replace.
    fn take_own(&mut self, gone: f64, remaining: f64, floor: f64) {
        let gone = gone.max(0.0);
        for before in &mut self.before_amend {
            before.remaining = (before.remaining - gone).max(0.0);
        }
        self.own_remaining = remaining;
        self.settled_floor = floor;
        self.leaving = floor < remaining;
        self.own_floor_in_book = if self.losing_queue() {
            0.0
        } else if self.before_amend.is_empty() {
            floor
        } else {
            self.own_floor_in_book.min(floor)
        };
    }

    /// Returns whether the fill voided a breach sample.
    pub fn on_fill(
        &mut self,
        qty: f64,
        exec_ms: Option<i64>,
        remaining: f64,
        floor: f64,
    ) -> bool {
        self.take_own(qty, remaining, floor);
        let Some(exec_ms) = exec_ms else {
            self.fills_incomplete = true;
            self.contradiction = None;
            return self.breach.take().is_some();
        };
        if let Some(displaced) = self.fills.push(exec_ms, qty) {
            // Without the displaced fill, neither sum can be completed.
            if self.base_stamp.is_some_and(|base| displaced > base.content_ts_ms) {
                self.window_void = true;
            }
            self.contradiction = None;
        }
        false
    }

    /// Returns whether the amendment voided a breach sample.
    pub fn on_amended(&mut self, new_px: f64, new_rem: f64, effect: QueueOnAmend) -> bool {
        let lost_queue = effect != QueueOnAmend::KeepsQueue;
        if self.before_amend.len() == PENDING_AMENDS {
            self.before_amend.remove(0);
        }
        self.before_amend.push(Before {
            px: self.px,
            gate_ts_ms: self.gate_ts_ms,
            remaining: self.own_remaining,
            lost_queue,
            stale: self.quality == QueueQuality::Stale,
        });
        self.own_remaining = new_rem;
        self.settled_floor = new_rem;
        self.contradiction = None;
        if !lost_queue {
            self.own_floor_in_book = self.own_floor_in_book.min(new_rem);
            return false;
        }
        self.own_floor_in_book = 0.0;
        self.await_book_at(new_px, None);
        self.breach.take().is_some()
    }

    fn await_book_at(&mut self, px: f64, gate_ts_ms: Option<i64>) {
        self.px = px;
        self.gate_ts_ms = gate_ts_ms;
        self.pre_entry_max = 0.0;
        self.level_qty = None;
        self.quality = QueueQuality::AwaitingBook;
        self.base_stamp = None;
        self.start_window();
    }

    pub fn on_amend_effective(&mut self, updated_time_ms: i64) {
        if self.before_amend.is_empty() {
            return;
        }
        self.moved |= self.losing_queue();
        self.before_amend.clear();
        self.gate_ts_ms.get_or_insert(updated_time_ms);
        self.own_floor_in_book = self.settled_floor;
    }

    pub fn on_amend_rejected(&mut self) {
        let Some(before) = self.before_amend.pop() else {
            return;
        };
        self.own_remaining = before.remaining;
        self.settled_floor = if self.leaving {
            before.remaining.min(self.settled_floor)
        } else {
            before.remaining
        };
        if before.lost_queue {
            self.await_book_at(before.px, before.gate_ts_ms);
            if before.stale {
                self.quality = QueueQuality::Stale;
                self.recovered_pending = false;
            }
        }
        self.own_floor_in_book = if self.losing_queue() {
            0.0
        } else if self.before_amend.is_empty() {
            self.settled_floor
        } else {
            self.own_floor_in_book.min(self.settled_floor)
        };
    }

    /// Returns whether a breach sample was voided.
    pub fn make_stale(&mut self) -> bool {
        self.quality = QueueQuality::Stale;
        self.recovered_pending = false;
        self.level_qty = None;
        self.base_stamp = None;
        self.start_window();
        for before in &mut self.before_amend {
            before.stale = true;
        }
        self.breach.take().is_some()
    }

    /// The publisher sent a row without content times. Returns whether a
    /// breach sample was voided.
    pub fn lose_content(&mut self) -> bool {
        if self.quality == QueueQuality::Bounded {
            return self.make_stale();
        }
        self.level_qty = None;
        false
    }

    /// Forgets the trades since `base_stamp`.
    fn start_window(&mut self) {
        self.unshown_trades = 0.0;
        self.trades.0.clear();
        self.window_void = false;
    }

    pub fn on_row(&mut self, row: &Row<'_>) -> SlotRowOutcome {
        if row.restarts && self.quality == QueueQuality::Stale {
            self.quality = QueueQuality::AwaitingBook;
            self.recovered_pending = true;
        }
        let was_bounded = self.quality == QueueQuality::Bounded;
        let Some(owner) = row.content.owner(self.side, self.px) else {
            self.level_qty = None;
            if was_bounded {
                self.quality = QueueQuality::AwaitingBook;
            }
            return SlotRowOutcome {
                row_unowned: true,
                ..SlotRowOutcome::default()
            };
        };
        let settled_window = self.on_owned_row(row, &owner);
        let row_bounded = self.quality == QueueQuality::Bounded;
        let entered = row_bounded && !was_bounded;
        SlotRowOutcome {
            entered_bounded_depth: entered.then_some(owner.depth_id),
            settled_window,
            row_bounded,
            row_unowned: false,
            recovered_from_stale: entered && std::mem::take(&mut self.recovered_pending),
        }
    }

    /// Applies a row in which `owner` has the order's price. Returns whether
    /// it ended a breach window that held a trade and could be judged.
    fn on_owned_row(&mut self, row: &Row<'_>, owner: &DepthStamp) -> bool {
        if self.quality == QueueQuality::Stale {
            return false;
        }
        match row.change.levels().qty_after(self.side, self.px) {
            Some(qty) => self.level_qty = Some(qty),
            None if row.change.is_snapshot() => self.level_qty = Some(0.0),
            None => {}
        }
        let Some(level) = self.level_qty else {
            return false;
        };
        let t = owner.content_ts_ms;
        if self.gate_ts_ms.is_none_or(|gate| t <= gate) {
            self.pre_entry_max = self.pre_entry_max.max(level);
            return false;
        }
        if level + row.half_step < self.own_floor_in_book {
            self.quality = QueueQuality::AwaitingBook;
            self.contradict(t, level, row.now_ns);
            return false;
        }
        if row.use_trades && level + row.half_step < self.held_at(t) {
            self.contradict(t, level, row.now_ns);
        }
        let stamp = BookStamp {
            conn_epoch: row.conn_epoch,
            depth_id: owner.depth_id,
            seq: owner.seq,
            content_ts_ms: t,
        };
        let bound = (level - self.own_floor_in_book).max(0.0);
        match self.base_stamp {
            Some(base) if self.quality == QueueQuality::Bounded => {
                let settled_window = self.lower_to(bound, level, base, stamp);
                self.check_breach(false, row.now_ns, row.half_step);
                settled_window
            }
            _ => {
                self.quality = QueueQuality::Bounded;
                self.since_ns = row.now_ns;
                self.base_upper = bound;
                self.tight = bound;
                self.est = bound;
                self.est_level = level;
                self.base_stamp = Some(stamp);
                self.start_window();
                false
            }
        }
    }

    /// Returns whether the frame ended a breach window that held a trade and
    /// could be judged.
    fn lower_to(&mut self, bound: f64, level: f64, base: BookStamp, stamp: BookStamp) -> bool {
        let mut settled_window = false;
        self.base_upper = self.base_upper.min(bound);
        let (from, to) = (base.content_ts_ms, stamp.content_ts_ms);
        if to > from {
            // A trade in the new frame's own millisecond may not be in it.
            self.tight -= self.trades.sum(|ts_ms| ts_ms < to);
            let traded = self.trades.sum(|ts_ms| ts_ms <= to);
            self.est -= traded;
            let canceled = self.est_level - traded - level;
            if canceled > 0.0 {
                let others = self.est_level - traded - self.own_floor_in_book;
                self.est *= 1.0 - canceled / others.max(canceled);
            }
            self.base_stamp = Some(stamp);
            settled_window = self.window_is_judged();
            self.unshown_trades = 0.0;
            self.trades.0.retain(|(ts_ms, _)| *ts_ms > to);
            self.window_void = false;
        }
        self.est_level = level;
        self.tight = self.tight.clamp(0.0, bound);
        self.est = self.est.clamp(0.0, self.base_upper);
        settled_window
    }

    /// Whether the trades since `base_stamp` put the bound to the test. A
    /// window without a trade says nothing about it.
    fn window_is_judged(&self) -> bool {
        self.unshown_trades > 0.0 && !self.window_void && !self.fills_incomplete && !self.leaving
    }

    /// Returns whether the trade voided the breach window.
    pub fn on_trade(&mut self, print: Print, now_ns: Timestamp, half_step: f64) -> bool {
        let Some(base) = self
            .base_stamp
            .filter(|_| self.quality == QueueQuality::Bounded)
        else {
            return false;
        };
        let Some(exch_ms) = print.exch_ms else {
            // What the window had already shown still counts.
            let voided = self.breach.is_none() && !self.window_void;
            self.window_void |= voided;
            return voided;
        };
        if exch_ms <= base.content_ts_ms {
            return false;
        }
        let through = trade_reach(self.side, self.px, print.px) > 0;
        if !through {
            self.unshown_trades += print.qty;
            self.trades.push(exch_ms, print.qty);
        }
        self.check_breach(through, now_ns, half_step);
        false
    }

    fn check_breach(&mut self, through: bool, now_ns: Timestamp, half_step: f64) {
        let Some(base) = self.base_stamp else {
            return;
        };
        if self.breach.is_some()
            || self.window_void
            || self.fills_incomplete
            || self.leaving
        {
            return;
        }
        let breach = Breach {
            deadline_ns: now_ns + CONFIRM_NS,
            u0: self.base_upper,
            t0: base.content_ts_ms,
            traded: self.trades.sum(|_| true),
            through,
        };
        if self.breached(&breach, half_step) {
            self.breach = Some(breach);
        }
    }

    fn breached(&self, breach: &Breach, half_step: f64) -> bool {
        let filled = self.fills.sum(|exec_ms| exec_ms > breach.t0);
        breach.through || breach.traded - filled > breach.u0 + 2.0 * half_step
    }

    /// What we certainly held in the level at venue time `t`, judged by the
    /// fills reported so far.
    fn held_at(&self, t: i64) -> f64 {
        if self.leaving || !self.before_amend.is_empty() {
            return 0.0;
        }
        self.own_floor_in_book + self.fills.sum(|exec_ms| exec_ms > t)
    }

    fn contradict(&mut self, t: i64, shown: f64, now_ns: Timestamp) {
        if self.contradiction.is_none() {
            self.contradiction = Some(Contradiction {
                deadline_ns: now_ns + CONFIRM_NS,
                t,
                shown,
            });
        }
    }

    /// Drops the contradiction if an order report since explains it.
    pub fn recheck(&mut self, half_step: f64) {
        if let Some(found) = &self.contradiction
            && found.shown + half_step >= self.held_at(found.t)
        {
            self.contradiction = None;
        }
    }

    pub fn settle_due(&mut self, now_ns: Timestamp, half_step: f64, use_trades: bool) -> Settled {
        let mut settled = Settled::default();
        if let Some(breach) = self.breach.take_if(|breach| breach.deadline_ns <= now_ns) {
            if self.leaving || !use_trades {
                settled.void = true;
            } else {
                settled.breach =
                    self.own_remaining > half_step && self.breached(&breach, half_step);
            }
        }
        if let Some(found) = self
            .contradiction
            .take_if(|found| found.deadline_ns <= now_ns)
        {
            // Our fills account for the shortfall, but from after the frame.
            settled.order_falsified = found.shown + half_step >= self.own_floor_in_book;
            settled.gate_falsified = !settled.order_falsified;
        }
        settled
    }

    /// The order left the book, so every report that could explain anything
    /// is in: a filled order's contradiction stands, a canceled one's does not.
    pub fn settle_removed(&mut self, half_step: f64) -> Settled {
        let filled = self.own_remaining <= half_step;
        Settled {
            void: self.breach.is_some() && !filled,
            order_falsified: self.contradiction.is_some() && filled,
            settled_window: filled && self.base_stamp.is_some() && self.window_is_judged(),
            ..Settled::default()
        }
    }

    pub fn estimate(&self, use_trades: bool) -> Option<QueueEstimate> {
        if self.quality != QueueQuality::Bounded {
            return None;
        }
        let level_qty = self.level_qty?;
        let unshown = if use_trades { self.unshown_trades } else { 0.0 };
        let upper = (self.base_upper - unshown).max(0.0);
        Some(QueueEstimate {
            ahead_qty_upper: upper,
            ahead_qty_est: (self.est - unshown).max(0.0),
            ahead_qty_upper_tight: if use_trades {
                (self.tight - unshown).max(0.0)
            } else {
                upper
            },
            level_qty,
            since_ns: self.since_ns,
            quality: self.quality,
        })
    }
}
