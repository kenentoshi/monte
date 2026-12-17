//! Flat sorted `Vec<(u64, f64)>` storage and O(1)-uncrossed batch merge for
//! [`LevelBook`].
//!
//! Replaces `BTreeMap<LevelKey, f64>` inside private `LevelBook` with two
//! L1-cache-resident flat `Vec<(u64, f64)>` arrays sorted by `LevelKey`'s
//! order-preserving `u64` key, eliminating per-node heap churn, pointer
//! chasing, and uncrossed `CrossingEvidence` allocations. 100% safe Rust.

use super::LevelKey;
use super::level_queue::LevelBook;
use crate::util::QTY_EPSILON;
use monte_core::{Side, Timestamp};
use monte_feed::{BookUpdate, CrossingEvidence, evidence_crosses_itself};
use std::ops::Bound;

const MAX_RETAINED_SCRATCH_CAP: usize = 8192;

/// Drop-in flat sorted replacement for `BTreeMap<LevelKey, f64>` inside `LevelBook`.
/// Each side's entries are stored in strictly ascending `LevelKey.price` (`u64`) order,
/// identical to `BTreeMap<LevelKey, f64>` iteration order.
#[derive(Clone, Debug, Default)]
pub(super) struct LevelQuantities {
    bids: Vec<(u64, f64)>,
    asks: Vec<(u64, f64)>,
    scratch: Vec<(u64, f64)>,
}

impl LevelQuantities {
    pub(super) fn new() -> Self {
        Self::default()
    }

    #[inline(always)]
    fn side_vec(&self, side: Side) -> &Vec<(u64, f64)> {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    #[inline(always)]
    fn side_vec_mut(&mut self, side: Side) -> &mut Vec<(u64, f64)> {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    #[inline]
    pub(super) fn get(&self, key: &LevelKey) -> Option<&f64> {
        let vec = self.side_vec(key.side());
        let pk = key.price_key();
        vec.binary_search_by_key(&pk, |&(k, _)| k)
            .ok()
            .map(|idx| &vec[idx].1)
    }

    #[inline]
    pub(super) fn contains_key(&self, key: &LevelKey) -> bool {
        let vec = self.side_vec(key.side());
        let pk = key.price_key();
        vec.binary_search_by_key(&pk, |&(k, _)| k).is_ok()
    }

    #[inline]
    pub(super) fn insert(&mut self, key: LevelKey, qty: f64) {
        let vec = self.side_vec_mut(key.side());
        let pk = key.price_key();
        match vec.binary_search_by_key(&pk, |&(k, _)| k) {
            Ok(idx) => vec[idx].1 = qty,
            Err(idx) => vec.insert(idx, (pk, qty)),
        }
    }

    #[inline]
    pub(super) fn remove(&mut self, key: &LevelKey) -> Option<f64> {
        let vec = self.side_vec_mut(key.side());
        let pk = key.price_key();
        vec.binary_search_by_key(&pk, |&(k, _)| k)
            .ok()
            .map(|idx| vec.remove(idx).1)
    }

    /// O(1) best price on `side` (highest bid / lowest ask).
    #[inline(always)]
    pub(super) fn best_price(&self, side: Side) -> Option<f64> {
        match side {
            Side::Buy => self.bids.last().map(|&(k, _)| LevelKey::price_from_key(k)),
            Side::Sell => self.asks.first().map(|&(k, _)| LevelKey::price_from_key(k)),
        }
    }

    /// O(1) deepest price on `side` (lowest bid / highest ask).
    #[inline(always)]
    pub(super) fn deepest_price(&self, side: Side) -> Option<f64> {
        match side {
            Side::Buy => self.bids.first().map(|&(k, _)| LevelKey::price_from_key(k)),
            Side::Sell => self.asks.last().map(|&(k, _)| LevelKey::price_from_key(k)),
        }
    }

    /// Compute slice bounds `[lo..hi)` on `side` for `(low, high)` price bounds.
    #[inline]
    fn side_bounds(&self, side: Side, bounds: (Bound<f64>, Bound<f64>)) -> (usize, usize) {
        let vec = self.side_vec(side);
        let lo = match bounds.0 {
            Bound::Unbounded => 0,
            Bound::Included(p) => {
                let pk = LevelKey::new(side, p).price_key();
                vec.partition_point(|&(k, _)| k < pk)
            }
            Bound::Excluded(p) => {
                let pk = LevelKey::new(side, p).price_key();
                vec.partition_point(|&(k, _)| k <= pk)
            }
        };
        let hi = match bounds.1 {
            Bound::Unbounded => vec.len(),
            Bound::Included(p) => {
                let pk = LevelKey::new(side, p).price_key();
                vec.partition_point(|&(k, _)| k <= pk)
            }
            Bound::Excluded(p) => {
                let pk = LevelKey::new(side, p).price_key();
                vec.partition_point(|&(k, _)| k < pk)
            }
        };
        if lo >= hi { (0, 0) } else { (lo, hi) }
    }

    /// Iterate `(LevelKey, f64)` on `side` within `(low, high)` in ascending price order.
    #[inline]
    pub(super) fn range_side(
        &self,
        side: Side,
        bounds: (Bound<f64>, Bound<f64>),
    ) -> impl DoubleEndedIterator<Item = (LevelKey, f64)> + '_ {
        let (lo, hi) = self.side_bounds(side, bounds);
        let slice = &self.side_vec(side)[lo..hi];
        slice
            .iter()
            .map(move |&(pk, qty)| (LevelKey::from_side_key(side, pk), qty))
    }

    /// Iterate all `(LevelKey, f64)` across Buy then Sell in ascending order.
    pub(super) fn iter_all(&self) -> impl Iterator<Item = (LevelKey, f64)> + '_ {
        self.bids
            .iter()
            .map(|&(pk, qty)| (LevelKey::from_side_key(Side::Buy, pk), qty))
            .chain(
                self.asks
                    .iter()
                    .map(|&(pk, qty)| (LevelKey::from_side_key(Side::Sell, pk), qty)),
            )
    }

    /// Remove all entries on `side` within `bounds`, calling `on_removed` for each removed key.
    pub(super) fn drain_range_side(
        &mut self,
        side: Side,
        bounds: (Bound<f64>, Bound<f64>),
        mut on_removed: impl FnMut(LevelKey),
    ) {
        let (lo, hi) = self.side_bounds(side, bounds);
        if lo < hi {
            for (pk, _) in self.side_vec_mut(side).drain(lo..hi) {
                on_removed(LevelKey::from_side_key(side, pk));
            }
        }
    }

    /// Replace covered portion of `side` with `shown_side` (already sorted ascending).
    pub(super) fn replace_side_with_image(
        &mut self,
        side: Side,
        shown: Vec<(u64, f64)>,
        deepest: Option<f64>,
        images: bool,
    ) {
        if !images {
            *self.side_vec_mut(side) = shown;
            return;
        }
        let Some(deepest) = deepest else {
            // An empty image side covers every price on that side (identical to
            // upstream `covered_side_range(side, None) == (Unbounded, Unbounded)`).
            self.side_vec_mut(side).clear();
            return;
        };
        let old = self.side_vec_mut(side);
        let pk_edge = LevelKey::new(side, deepest).price_key();
        match side {
            Side::Buy => {
                // Past the edge for bids: prices strictly < deepest (prefix 0..split).
                let split = old.partition_point(|&(k, _)| k < pk_edge);
                old.truncate(split);
                old.extend_from_slice(&shown);
            }
            Side::Sell => {
                // Past the edge for asks: prices strictly > deepest (suffix split..).
                let split = old.partition_point(|&(k, _)| k <= pk_edge);
                let mut merged = shown;
                merged.extend_from_slice(&old[split..]);
                *old = merged;
            }
        }
    }

    /// Apply strictly ascending `(u64, f64)` changes to `side` in one O(N + K)
    /// safe-Rust `extend_from_slice` merge using thread-local scratch.
    fn merge_sorted_side(
        &mut self,
        side: Side,
        changes: impl Iterator<Item = (u64, f64)>,
        count_hint: usize,
    ) {
        let (vec, out) = match side {
            Side::Buy => (&mut self.bids, &mut self.scratch),
            Side::Sell => (&mut self.asks, &mut self.scratch),
        };
        let needed = vec.len() + count_hint;
        out.clear();
        if out.capacity() < needed {
            out.reserve(needed);
        }
        let slice = vec.as_slice();
        let mut oi = 0usize;
        let olen = slice.len();

        for (pk, qty) in changes {
            // Gallop past untouched entries strictly < pk.
            if oi < olen && slice[oi].0 < pk {
                let start = oi;
                let mut low = oi + 1;
                let mut high = oi + 1;
                let mut step = 1usize;
                while high < olen && slice[high].0 < pk {
                    low = high + 1;
                    high = low + step;
                    step <<= 1;
                }
                let mut high = high.min(olen);
                while low < high {
                    let mid = low + ((high - low) >> 1);
                    if slice[mid].0 < pk {
                        low = mid + 1;
                    } else {
                        high = mid;
                    }
                }
                out.extend_from_slice(&slice[start..low]);
                oi = low;
            }
            if oi < olen && slice[oi].0 == pk {
                oi += 1;
            }
            if qty > QTY_EPSILON {
                out.push((pk, qty));
            }
        }
        if oi < olen {
            out.extend_from_slice(&slice[oi..]);
        }

        std::mem::swap(vec, out);
        if out.capacity() > MAX_RETAINED_SCRATCH_CAP {
            *out = Vec::new();
        } else {
            out.clear();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SideOrder {
    Asc,
    Desc,
    Unordered,
}

impl LevelBook {
    pub(super) fn apply_changes_fast(&mut self, timestamp: Timestamp, changes: &[BookUpdate]) {
        self.feed.images = false;
        self.expire(timestamp);
        if changes.is_empty() {
            self.debug_check_bounds();
            return;
        }

        let book_lead = self.feed.book_lead_ns > 0;
        let mut has_traded = !self.traded.is_empty();
        let mut has_aggressed = !self.aggressed.is_empty();

        // Single pass: classify per-side key ordering first so ordered batches
        // can batch side effects cleanly, while unordered batches on
        // `book_lead_ns > 0` feeds preserve exact per-update `record_drop` order
        // even when a single batch repeats a `(side, price)`.
        let mut prev_pk: [Option<u64>; 2] = [None, None];
        let mut ord_opt: [Option<SideOrder>; 2] = [None, None];
        let mut counts: [usize; 2] = [0, 0];
        let mut first_idx: [usize; 2] = [0, 0];
        let mut last_idx: [usize; 2] = [0, 0];

        for (idx, change) in changes.iter().enumerate() {
            let key = LevelKey::new(change.side, change.price);
            let s = match change.side {
                Side::Buy => 0,
                Side::Sell => 1,
            };
            if counts[s] == 0 {
                first_idx[s] = idx;
            }
            last_idx[s] = idx;
            counts[s] += 1;
            if ord_opt[s] != Some(SideOrder::Unordered) {
                let pk = key.price_key();
                if let Some(prev) = prev_pk[s] {
                    let step = if prev < pk {
                        SideOrder::Asc
                    } else if prev > pk {
                        SideOrder::Desc
                    } else {
                        SideOrder::Unordered
                    };
                    if *ord_opt[s].get_or_insert(step) != step {
                        ord_opt[s] = Some(SideOrder::Unordered);
                    }
                }
                prev_pk[s] = Some(pk);
            }
        }

        let any_unordered =
            ord_opt[0] == Some(SideOrder::Unordered) || ord_opt[1] == Some(SideOrder::Unordered);
        if book_lead && any_unordered {
            // Exact sequential semantics when a book-lead batch may repeat a price.
            for change in changes {
                let key = LevelKey::new(change.side, change.price);
                self.record_drop(timestamp, key, change.qty_after);
                if has_traded && self.traded.remove(&key).is_some() && self.traded.is_empty() {
                    self.earliest_traded_ts = None;
                    has_traded = false;
                }
                if has_aggressed {
                    if let Some(aggressed) = self.aggressed.get_mut(&key) {
                        *aggressed = aggressed.min(change.qty_after);
                        if *aggressed <= QTY_EPSILON {
                            self.aggressed.remove(&key);
                            if self.aggressed.is_empty() {
                                has_aggressed = false;
                            }
                        }
                    }
                }
                if change.qty_after > QTY_EPSILON {
                    self.quantities.insert(key, change.qty_after);
                } else {
                    self.quantities.remove(&key);
                }
            }
        } else {
            for change in changes {
                let key = LevelKey::new(change.side, change.price);
                if book_lead {
                    self.record_drop(timestamp, key, change.qty_after);
                }
                if has_traded && self.traded.remove(&key).is_some() && self.traded.is_empty() {
                    self.earliest_traded_ts = None;
                    has_traded = false;
                }
                if has_aggressed {
                    if let Some(aggressed) = self.aggressed.get_mut(&key) {
                        *aggressed = aggressed.min(change.qty_after);
                        if *aggressed <= QTY_EPSILON {
                            self.aggressed.remove(&key);
                            if self.aggressed.is_empty() {
                                has_aggressed = false;
                            }
                        }
                    }
                }
            }

            for (s, side) in [(0usize, Side::Buy), (1usize, Side::Sell)] {
                if counts[s] == 0 {
                    continue;
                }
                let sub = &changes[first_idx[s]..=last_idx[s]];
                let contiguous = sub.len() == counts[s];
                let order = ord_opt[s].unwrap_or(SideOrder::Asc);
                if counts[s] <= 3 || order == SideOrder::Unordered {
                    for change in sub {
                        if contiguous || change.side == side {
                            let key = LevelKey::new(side, change.price);
                            if change.qty_after > QTY_EPSILON {
                                self.quantities.insert(key, change.qty_after);
                            } else {
                                self.quantities.remove(&key);
                            }
                        }
                    }
                } else if order == SideOrder::Asc {
                    if contiguous {
                        self.quantities.merge_sorted_side(
                            side,
                            sub.iter()
                                .map(|c| (LevelKey::new(side, c.price).price_key(), c.qty_after)),
                            counts[s],
                        );
                    } else {
                        self.quantities.merge_sorted_side(
                            side,
                            sub.iter()
                                .filter(|c| c.side == side)
                                .map(|c| (LevelKey::new(side, c.price).price_key(), c.qty_after)),
                            counts[s],
                        );
                    }
                } else if contiguous {
                    self.quantities.merge_sorted_side(
                        side,
                        sub.iter()
                            .rev()
                            .map(|c| (LevelKey::new(side, c.price).price_key(), c.qty_after)),
                        counts[s],
                    );
                } else {
                    self.quantities.merge_sorted_side(
                        side,
                        sub.iter()
                            .rev()
                            .filter(|c| c.side == side)
                            .map(|c| (LevelKey::new(side, c.price).price_key(), c.qty_after)),
                        counts[s],
                    );
                }
            }
        }

        // O(1) exact best bid/ask from flat sorted Vecs!
        let best_bid = self.quantities.best_price(Side::Buy);
        let best_ask = self.quantities.best_price(Side::Sell);
        self.best_bid_bound = best_bid;
        self.best_ask_bound = best_ask;
        let may_cross = match (best_bid, best_ask) {
            (Some(b), Some(a)) => !(b <= a),
            _ => false,
        };
        if !may_cross {
            self.debug_check_bounds();
            return;
        }

        // Slow path: genuinely crossed book -> exact upstream semantics.
        let evidence = changes
            .iter()
            .filter(|change| {
                self.quantities
                    .contains_key(&LevelKey::new(change.side, change.price))
            })
            .map(|change| CrossingEvidence::RestingOrder {
                side: change.side,
                price: change.price,
            })
            .collect::<Vec<_>>();
        if evidence_crosses_itself(&evidence) {
            self.debug_check_bounds();
            return;
        }
        for evidence in evidence {
            for side in [Side::Buy, Side::Sell] {
                let Some(prices) = evidence.crossed_prices(side) else {
                    continue;
                };
                self.quantities.drain_range_side(side, prices, |key| {
                    self.traded.remove(&key);
                    self.aggressed.remove(&key);
                });
                if self.traded.is_empty() {
                    self.earliest_traded_ts = None;
                }
            }
        }
        self.best_bid_bound = self.quantities.best_price(Side::Buy);
        self.best_ask_bound = self.quantities.best_price(Side::Sell);
        self.debug_check_bounds();
    }
}
