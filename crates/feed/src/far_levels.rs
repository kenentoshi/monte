//! The far part of a side whose strategy reads only its first levels.
//!
//! A deep venue's book changes all the way down several times a second, and
//! keeping thousands of levels in order for a reader of five is most of what
//! such a packet costs. A side kept this way holds its first levels as any
//! side does. The rest are here, one quantity for each price step in a ring:
//! setting one is a store, with nothing searched for and nothing moved. The
//! first levels are topped up from here before they run short, so they are
//! always the whole side's first ones, bit for bit.
//!
//! A snapshot lists the whole side at once, and moving thousands of levels
//! into the ring as it lands would make that one packet pay for all of them.
//! So the levels it lists past the first ones stay as it left them, in order:
//! the side's base. Each change after it moves a few hundred of them into the
//! ring, until none is left. Until then a price is looked for in the base and
//! in the ring. A level the base holds is changed where it is, and one it
//! loses is marked gone there; a new one goes into the ring. A price is held
//! in one of the two at the most, so the two together are the far part.
//!
//! A venue also sends levels far past the depth cap, which a side takes in only
//! to trim them off again. Here they wait aside until the next trim, which ends
//! nearly every change, and stay only if it keeps them.
//!
//! What a ring cannot hold (a price off the venue's grid, a curve, a level
//! that names its orders or holds nothing, a side wider than the ring) puts the side back in
//! order whole until the next snapshot. Nothing is ever dropped for it.

use crate::FeedBookLevel;
use crate::level_batch_fast::within_depth;
use std::collections::VecDeque;

/// The fewest levels a side can be asked to keep in order: half of them have
/// to be no fewer than a depth cap always leaves.
pub const MIN_NEAR_LEVELS: usize = 64;
const MIN_RING: usize = 1 << 12;
const MAX_RING: usize = 1 << 18;
/// Levels that wait, on a book that goes on untrimmed (one-sided, crossed),
/// before its side is put back whole.
const MAX_STRAYS: usize = 4096;
/// The base's levels a change moves into the ring, at the most.
const DRAIN_LEVELS: usize = 256;

/// How a feed keeps a book whose strategy reads only its first levels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NearBook {
    /// The levels a side is topped up or cut back to. `Feed::buy_book` and
    /// `Feed::sell_book` always show the first half of them at the least, or
    /// the whole side if it is shorter.
    pub levels: usize,
    /// The decimal places of the venue's prices.
    pub price_decimals: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FarLevels {
    near: NearBook,
    /// Steps in 1.0 of price: a power of ten, so that a step over it is the
    /// very number the venue's decimal price parses to.
    scale: f64,
    /// By step, wrapped; 0.0 is no level. Zero outside `low..=high`.
    ring: Vec<f64>,
    count: usize,
    low: i64,
    high: i64,
    /// The side is in order whole, until the next snapshot.
    whole: bool,
    buys: bool,
    /// About where the depth cap last fell, as a step.
    fence: i64,
    /// Levels set past the fence or the ring since the last trim, by step.
    strays: Vec<(i64, f64)>,
    /// What the ring does not hold yet of the levels the last snapshot listed
    /// past the first ones, in book order. Only ever taken from at either end,
    /// so it is never parted. A level gone from it keeps its place.
    base: VecDeque<FeedBookLevel>,
    /// A bit for each level the snapshot left in the base, from its first;
    /// set for one gone.
    gone: Vec<u64>,
    /// The levels taken from the base's front: where `gone` counts from now.
    taken: usize,
    /// The base's levels not gone.
    live: usize,
    /// Where in the base the last change looked, for the next to look from:
    /// a venue lists a side's changes in order, either way round.
    cursor: usize,
    /// The base's levels a drain moves; `DRAIN_LEVELS` but in tests.
    per_drain: usize,
}

/// Whether a price and a quantity are all there is to a level. One of no
/// quantity, which a snapshot can list, would read as no level in the ring.
fn plain(level: &FeedBookLevel) -> bool {
    level.orders.is_none() & level.order_count.is_none() & (level.quantity != 0.0)
}

fn no_fence(buys: bool) -> i64 {
    if buys { i64::MIN } else { i64::MAX }
}

/// The step `price` is at, `scale` steps in 1.0; `None` off the grid.
#[inline(always)]
fn step_at(scale: f64, price: f64) -> Option<i64> {
    let scaled = price * scale + 0.5;
    if !(1.0..4e15).contains(&scaled) {
        return None;
    }
    let step = scaled as i64;
    (step as f64 / scale == price).then_some(step)
}

#[inline(always)]
fn is_set(bits: &[u64], at: usize) -> bool {
    (bits[at / 64] >> (at % 64)) & 1 == 1
}

impl FarLevels {
    pub(crate) fn new(near: NearBook, buys: bool) -> Self {
        let near = NearBook {
            levels: near.levels.max(MIN_NEAR_LEVELS),
            ..near
        };
        Self {
            near,
            scale: 10f64.powi(near.price_decimals as i32),
            ring: vec![0.0; MIN_RING],
            count: 0,
            low: 1,
            high: 0,
            whole: false,
            buys,
            fence: no_fence(buys),
            strays: Vec::new(),
            base: VecDeque::new(),
            gone: Vec::new(),
            taken: 0,
            live: 0,
            cursor: 0,
            per_drain: DRAIN_LEVELS,
        }
    }

    pub(crate) fn near(&self) -> NearBook {
        self.near
    }

    pub(crate) fn is_whole(&self) -> bool {
        self.whole
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.count == 0 && self.live == 0 && self.strays.is_empty()
    }

    pub(crate) fn has_strays(&self) -> bool {
        !self.strays.is_empty()
    }

    pub(crate) fn has_too_many_strays(&self) -> bool {
        self.strays.len() > MAX_STRAYS
    }

    /// Whether the last snapshot's levels are not all in the ring yet.
    #[inline(always)]
    pub(crate) fn has_base(&self) -> bool {
        !self.base.is_empty()
    }

    /// The base's levels, still to be moved into the ring.
    pub(crate) fn pending(&self) -> usize {
        self.live
    }

    #[cfg(test)]
    pub(crate) fn set_per_drain(&mut self, levels: usize) {
        self.per_drain = levels.max(1);
    }

    #[inline(always)]
    fn step(&self, price: f64) -> Option<i64> {
        step_at(self.scale, price)
    }

    fn price(&self, step: i64) -> f64 {
        step as f64 / self.scale
    }

    #[inline(always)]
    fn slot(&self, step: i64) -> usize {
        step as usize & (self.ring.len() - 1)
    }

    /// Whether a level at `price` rests behind `level` in book order.
    #[inline(always)]
    fn behind(&self, level: &FeedBookLevel, price: f64) -> bool {
        if self.buys {
            level.price > price
        } else {
            level.price < price
        }
    }

    fn base_levels(&self) -> &[FeedBookLevel] {
        let (levels, rest) = self.base.as_slices();
        debug_assert!(rest.is_empty(), "the base is never parted");
        levels
    }

    #[inline(always)]
    fn is_gone(&self, at: usize) -> bool {
        is_set(&self.gone, self.taken + at)
    }

    /// The first of the base's levels `price` does not rest behind, looked for
    /// from `from`, which way it lies, by steps that double.
    fn base_point(&self, price: f64, from: usize) -> usize {
        let levels = self.base_levels();
        let len = levels.len();
        let behind = |level: &FeedBookLevel| self.behind(level, price);
        let from = from.min(len);
        let (low, high) = if from < len && behind(&levels[from]) {
            let (mut low, mut high, mut by) = (from + 1, from + 1, 1);
            while high < len && behind(&levels[high]) {
                low = high + 1;
                high = low + by;
                by <<= 1;
            }
            (low, high.min(len))
        } else {
            let (mut high, mut by) = (from, 1);
            let low = loop {
                if high == 0 {
                    break 0;
                }
                let probe = high.saturating_sub(by);
                if behind(&levels[probe]) {
                    break probe + 1;
                }
                high = probe;
                by <<= 1;
            };
            (low, high)
        };
        low + levels[low..high].partition_point(behind)
    }

    /// Where the base holds a level at `price`, if it does and it is not gone.
    fn base_at(&self, price: f64, point: usize) -> Option<usize> {
        let levels = self.base_levels();
        (point < levels.len() && levels[point].price == price && !self.is_gone(point))
            .then_some(point)
    }

    /// Whether `price` lies within the base's first and last levels.
    #[inline(always)]
    fn within_base(&self, price: f64) -> bool {
        let (Some(first), Some(last)) = (self.base.front(), self.base.back()) else {
            return false;
        };
        !self.behind(last, price) && (first.price == price || self.behind(first, price))
    }

    /// The level at `price` the base holds, looked for from the last change.
    fn base_seek(&mut self, price: f64) -> Option<usize> {
        if !self.within_base(price) {
            return None;
        }
        let point = self.base_point(price, self.cursor);
        self.cursor = point;
        self.base_at(price, point)
    }

    /// [`Self::base_seek`] for a reader.
    fn base_find(&self, price: f64) -> Option<usize> {
        if !self.within_base(price) {
            return None;
        }
        let point = self
            .base_levels()
            .partition_point(|level| self.behind(level, price));
        self.base_at(price, point)
    }

    /// Takes the base's first level, gone or not.
    fn take_base(&mut self) -> Option<FeedBookLevel> {
        let level = self.base.pop_front()?;
        self.taken += 1;
        self.cursor = self.cursor.saturating_sub(1);
        Some(level)
    }

    /// Sets the level at `price`; what it held before. `None`, and nothing is
    /// changed, when the ring cannot hold it.
    pub(crate) fn set(&mut self, price: f64, quantity: f64) -> Option<f64> {
        // No stray waits at a price the base holds.
        if self.has_base()
            && let Some(before) = self.set_in_base(price, quantity)
        {
            return Some(before);
        }
        let waited = match self.strays.is_empty() {
            true => None,
            false => self.step(price).and_then(|step| {
                let at = self.strays.iter().position(|stray| stray.0 == step)?;
                Some(self.strays.swap_remove(at).1)
            }),
        };
        let before = self.set_in_ring(price, quantity);
        if before.is_none()
            && let (Some(quantity), Some(step)) = (waited, self.step(price))
        {
            self.strays.push((step, quantity));
        }
        before.map(|before| waited.unwrap_or(before))
    }

    /// [`Self::set`] for a price no stray waits at.
    #[inline(always)]
    pub(crate) fn set_distinct(&mut self, price: f64, quantity: f64) -> Option<f64> {
        if self.has_base()
            && let Some(before) = self.set_in_base(price, quantity)
        {
            return Some(before);
        }
        self.set_in_ring(price, quantity)
    }

    /// Sets a level the base holds where it is, as a whole side sets it: of
    /// any quantity, it is a level of that quantity alone; of none, it is gone.
    /// `None` when the base holds no level at `price`.
    #[inline(never)]
    fn set_in_base(&mut self, price: f64, quantity: f64) -> Option<f64> {
        let at = self.base_seek(price)?;
        let before = self.base[at].quantity();
        if quantity <= 0.0 {
            let bit = self.taken + at;
            self.gone[bit / 64] |= 1 << (bit % 64);
            self.live -= 1;
        } else {
            self.base[at].set_aggregate_quantity(quantity);
        }
        Some(before)
    }

    /// [`Self::set_distinct`] for a price the base holds no level at.
    #[inline(always)]
    fn set_in_ring(&mut self, price: f64, quantity: f64) -> Option<f64> {
        let keep = !(quantity <= 0.0);
        let Some(step) = self.step(price) else {
            // No level rests at such a price here.
            return (!keep).then_some(0.0);
        };
        if step < self.low || step > self.high {
            return self.set_past_ends(step, keep.then_some(quantity));
        }
        let slot = self.slot(step);
        let before = std::mem::replace(&mut self.ring[slot], if keep { quantity } else { 0.0 });
        self.count += usize::from(keep);
        self.count -= usize::from(before != 0.0);
        Some(before)
    }

    /// [`Self::set`] where no level is held: `None` empties it.
    fn set_past_ends(&mut self, step: i64, quantity: Option<f64>) -> Option<f64> {
        let Some(quantity) = quantity else {
            return Some(0.0);
        };
        let (past_fence, worst) = match self.buys {
            true => (step < self.fence, step < self.low),
            false => (step > self.fence, step > self.high),
        };
        if past_fence || !self.put(step, quantity) {
            if !(past_fence || worst) {
                return None;
            }
            self.strays.push((step, quantity));
        }
        Some(0.0)
    }

    /// Holds a level at `step`, however far out, if the ring reaches.
    fn put(&mut self, step: i64, quantity: f64) -> bool {
        let (low, high) = match self.low > self.high {
            true => (step, step),
            false => (self.low.min(step), self.high.max(step)),
        };
        if (high - low) as usize >= self.ring.len() {
            return false;
        }
        (self.low, self.high) = (low, high);
        let slot = self.slot(step);
        let before = std::mem::replace(&mut self.ring[slot], quantity);
        self.count += usize::from(before == 0.0);
        true
    }

    /// Ends the wait of the strays: those the cap keeps, by `cut`'s midpoint
    /// and basis points, are levels like the rest, and all are without one.
    /// Each price waits once.
    /// `false` when the ring does not reach one of them, which still waits.
    pub(crate) fn settle_strays(&mut self, cut: Option<(f64, f64)>) -> bool {
        if self.strays.is_empty() {
            return true;
        }
        let mut strays = std::mem::take(&mut self.strays);
        strays.retain(|(step, quantity)| {
            let stays = cut.is_none_or(|(midpoint, max_bps)| {
                within_depth(self.price(*step), midpoint, max_bps)
            });
            stays && !self.put(*step, *quantity)
        });
        self.strays = strays;
        self.strays.is_empty()
    }

    /// The strays still waiting, by price.
    pub(crate) fn take_strays(&mut self) -> Vec<(f64, f64)> {
        let strays = std::mem::take(&mut self.strays);
        strays
            .into_iter()
            .map(|(step, quantity)| (self.price(step), quantity))
            .collect()
    }

    pub(crate) fn get(&self, price: f64) -> f64 {
        if self.has_base()
            && let Some(at) = self.base_find(price)
        {
            return self.base[at].quantity();
        }
        match self.step(price) {
            Some(step) => match self.strays.iter().find(|stray| stray.0 == step) {
                Some(stray) => stray.1,
                None if (self.low..=self.high).contains(&step) => self.ring[self.slot(step)],
                None => 0.0,
            },
            None => 0.0,
        }
    }

    /// Where the steps `low..=high` lie in the ring.
    fn slots(&self, low: i64, high: i64) -> [std::ops::Range<usize>; 2] {
        let (start, len) = (self.slot(low), (high - low + 1).max(0) as usize);
        let ahead = len.min(self.ring.len() - start);
        [start..start + ahead, 0..len - ahead]
    }

    /// Empties the steps `low..=high`; how many levels they held.
    fn empty(&mut self, low: i64, high: i64) -> usize {
        let mut held = 0;
        for range in self.slots(low, high) {
            let slots = &mut self.ring[range];
            held += slots.iter().filter(|quantity| **quantity != 0.0).count();
            slots.fill(0.0);
        }
        held
    }

    /// Empties the ring.
    fn forget(&mut self) {
        if self.low <= self.high {
            for range in self.slots(self.low, self.high) {
                self.ring[range].fill(0.0);
            }
        }
        (self.count, self.low, self.high) = (0, 1, 0);
    }

    /// Empty, and no longer whole.
    pub(crate) fn reset(&mut self) {
        self.forget();
        self.strays.clear();
        self.fence = no_fence(self.buys);
        self.whole = false;
        self.base = VecDeque::new();
        (self.taken, self.live, self.cursor) = (0, 0, 0);
    }

    /// Drops what is further than `max_bps` from `midpoint`, as the side's own
    /// tail is. Distance only grows away from the touch, so that is one end.
    pub(crate) fn clip<const IS_BUY: bool>(&mut self, midpoint: f64, max_bps: f64) {
        let reach = midpoint * max_bps / 10_000.0;
        let edge = if IS_BUY {
            midpoint - reach
        } else {
            midpoint + reach
        };
        self.fence = (edge * self.scale) as i64;
        while let Some(last) = self.base.back()
            && !within_depth(last.price, midpoint, max_bps)
        {
            let at = self.base.len() - 1;
            self.live -= usize::from(!self.is_gone(at));
            self.base.pop_back();
        }
        self.cursor = self.cursor.min(self.base.len());
        if self.count == 0 {
            return;
        }
        let within = |far: &Self, step: i64| within_depth(far.price(step), midpoint, max_bps);
        if within(self, if IS_BUY { self.low } else { self.high }) {
            return;
        }
        let (low, high) = (self.low, self.high);
        if IS_BUY {
            let mut first = self.fence.clamp(low, high + 1);
            while first > low && within(self, first - 1) {
                first -= 1;
            }
            while first <= high && !within(self, first) {
                first += 1;
            }
            self.count -= self.empty(low, first - 1);
            self.low = first;
        } else {
            let mut last = self.fence.clamp(low - 1, high);
            while last < high && within(self, last + 1) {
                last += 1;
            }
            while last >= low && !within(self, last) {
                last -= 1;
            }
            self.count -= self.empty(last + 1, high);
            self.high = last;
        }
    }

    /// Moves the best levels here onto the end of `levels`, from the ring and
    /// the base as their prices fall, until it holds `until` or none is left.
    fn move_onto<const IS_BUY: bool>(
        &mut self,
        levels: &mut VecDeque<FeedBookLevel>,
        until: usize,
    ) {
        let toward: i64 = if IS_BUY { -1 } else { 1 };
        let mut step = if IS_BUY { self.high } else { self.low };
        while levels.len() < until {
            while self.has_base() && self.is_gone(0) {
                self.take_base();
            }
            if self.count > 0 {
                while self.ring[self.slot(step)] == 0.0 {
                    step += toward;
                }
            }
            let ring = (self.count > 0).then(|| self.price(step));
            let from_ring = match (ring, self.base.front()) {
                (None, None) => break,
                (Some(ring), Some(base)) => match IS_BUY {
                    true => ring > base.price,
                    false => ring < base.price,
                },
                (ring, _) => ring.is_some(),
            };
            if from_ring {
                let slot = self.slot(step);
                let quantity = std::mem::replace(&mut self.ring[slot], 0.0);
                levels.push_back(FeedBookLevel::aggregate(self.price(step), quantity));
                self.count -= 1;
                step += toward;
            } else if let Some(level) = self.take_base() {
                self.live -= 1;
                levels.push_back(level);
            }
        }
        match (self.count, IS_BUY) {
            (0, _) => (self.low, self.high) = (1, 0),
            (_, true) => self.high = step,
            (_, false) => self.low = step,
        }
    }

    pub(crate) fn runs_short(&self, len: usize) -> bool {
        (self.count > 0 || self.live > 0) && len < self.near.levels / 2
    }

    pub(crate) fn runs_over(&self, len: usize) -> bool {
        !self.whole && len > self.near.levels * 2
    }

    pub(crate) fn top_up<const IS_BUY: bool>(&mut self, levels: &mut VecDeque<FeedBookLevel>) {
        self.move_onto::<IS_BUY>(levels, self.near.levels);
    }

    /// Puts every level here back on the side, in order.
    pub(crate) fn give_back<const IS_BUY: bool>(&mut self, levels: &mut VecDeque<FeedBookLevel>) {
        self.move_onto::<IS_BUY>(levels, usize::MAX);
        self.whole = true;
    }

    /// Fills the empty ring with a run of levels in book order, as they are
    /// checked. `false`, and it is empty still, when one cannot be held.
    fn fill(&mut self, far: [&[FeedBookLevel]; 2]) -> bool {
        self.forget();
        let first = far[0].first().or(far[1].first());
        let last = far[1].last().or(far[0].last());
        let step_of =
            |level: Option<&FeedBookLevel>| level.and_then(|level| self.step(level.price));
        let (Some(first), Some(last)) = (step_of(first), step_of(last)) else {
            return false;
        };
        let (low, high) = (first.min(last), first.max(last));
        if (high - low) as usize >= self.ring.len() {
            return false;
        }
        // No branch a level: thousands come at once, and all of them pass.
        let (scale, mask) = (self.scale, self.ring.len() - 1);
        let mut held = true;
        for level in far.into_iter().flatten() {
            let step = (level.price * scale + 0.5) as i64;
            held &= (step as f64 / scale == level.price)
                & (step >= low)
                & (step <= high)
                & plain(level);
            self.ring[step as usize & mask] = level.quantity;
        }
        if !held {
            self.ring.fill(0.0);
            return false;
        }
        (self.low, self.high) = (low, high);
        self.count = far[0].len() + far[1].len();
        true
    }

    /// Takes the levels past the first `near.levels`. `false`, and both are as
    /// they were, when one cannot be held.
    pub(crate) fn cut_back(&mut self, levels: &mut VecDeque<FeedBookLevel>) -> bool {
        let near = self.near.levels;
        if levels.len() <= near {
            return true;
        }
        if self.count == 0 {
            let (front, back) = levels.as_slices();
            let split = front.len();
            let far = [
                &front[near.min(split)..],
                &back[near.saturating_sub(split)..],
            ];
            if !self.fill(far) {
                return false;
            }
        } else {
            let mut ends = (self.low, self.high);
            for level in levels.range(near..) {
                let Some(step) = self.step(level.price).filter(|_| plain(level)) else {
                    return false;
                };
                ends = (ends.0.min(step), ends.1.max(step));
            }
            if (ends.1 - ends.0) as usize >= self.ring.len() {
                return false;
            }
            for level in levels.range(near..) {
                let held = self
                    .step(level.price)
                    .is_some_and(|step| self.put(step, level.quantity));
                debug_assert!(held, "checked just above");
            }
        }
        levels.truncate(near);
        true
    }

    /// Moves the base's next levels into the ring. `false` when one of them
    /// cannot be held there, and then the base is as it was.
    pub(crate) fn drain(&mut self) -> bool {
        let (levels, _) = self.base.as_slices();
        let take = levels.len().min(self.per_drain);
        let (scale, taken) = (self.scale, self.taken);
        let (mut low, mut high, mut moved) = (self.low, self.high, 0);
        for (at, level) in levels[..take].iter().enumerate() {
            if is_set(&self.gone, taken + at) {
                continue;
            }
            let Some(step) = step_at(scale, level.price).filter(|_| plain(level)) else {
                return false;
            };
            (low, high) = match low > high {
                true => (step, step),
                false => (low.min(step), high.max(step)),
            };
            moved += 1;
        }
        if moved > 0 && (high - low) as usize >= self.ring.len() {
            return false;
        }
        let mask = self.ring.len() - 1;
        for (at, level) in levels[..take].iter().enumerate() {
            if !is_set(&self.gone, taken + at) {
                let slot = (level.price * scale + 0.5) as i64 as usize & mask;
                debug_assert!(self.ring[slot] == 0.0, "a price is held once");
                self.ring[slot] = level.quantity;
            }
        }
        if moved > 0 {
            (self.low, self.high) = (low, high);
        }
        self.count += moved;
        self.live -= moved;
        self.base.drain(..take);
        self.taken += take;
        self.cursor = self.cursor.saturating_sub(take);
        true
    }

    /// Starts, empty, on a side a snapshot built, with a ring wide enough for
    /// it to move by as much again. The levels past the first `near.levels`
    /// become the base, to go into the ring a drain at a time; or at once,
    /// unless `lazily`. `false` when the side has to stay whole.
    pub(crate) fn start(&mut self, levels: &mut VecDeque<FeedBookLevel>, lazily: bool) -> bool {
        if let (Some(first), Some(last)) = (levels.get(self.near.levels), levels.back()) {
            let width = (first.price - last.price).abs() * self.scale * 2.0;
            if !(width < MAX_RING as f64) {
                return false;
            }
            let ring = (width as usize).next_power_of_two().max(MIN_RING);
            if self.ring.len() < ring {
                self.ring = vec![0.0; ring];
            }
        }
        // The snapshot is trimmed already: what comes past its last level waits
        // for the next trim to say whether the cap takes it in.
        if let Some(step) = levels.back().and_then(|last| self.step(last.price)) {
            self.fence = step;
        }
        let near = self.near.levels;
        if levels.len() <= near {
            return true;
        }
        // Nothing past the first levels is read or moved: they stay where the
        // snapshot put them, and the side takes its first levels anew.
        let mut base = std::mem::replace(levels, VecDeque::with_capacity(2 * near + 1));
        base.make_contiguous();
        levels.extend(base.drain(..near));
        self.gone.clear();
        self.gone.resize(base.len().div_ceil(64), 0);
        (self.taken, self.live, self.cursor) = (0, base.len(), 0);
        self.base = base;
        while !lazily && self.has_base() {
            if !self.drain() {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests;
