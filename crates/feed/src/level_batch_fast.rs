//! Zero-allocation O(N + K) L2 batch fast path for [`Feed::apply_level_batch`].
//!
//! Uses optimistic in-place flat-slice updates when no level is inserted/deleted,
//! and a single-pass O(N + K) galloping bulk-move merge into a ping-pong scratch
//! `Vec` when structural edits occur (avoiding both `VecDeque` O(K * N) shifts
//! and element-by-element `Drain::next()` overhead).

use crate::level_batch::{ListedOrder, side_index};
use crate::{
    BookUpdate, Feed, FeedBookLevel, MIN_RETAINED_LEVELS, MultiLevelBookUpdate,
    set_found_level_quantity,
};
use monte_core::Side;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::ptr;

const MAX_RETAINED_SCRATCH_CAP: usize = 131_072;

thread_local! {
    static MERGE_SCRATCH: RefCell<Vec<FeedBookLevel>> = const { RefCell::new(Vec::new()) };
}

#[inline(always)]
fn cmp_price<const IS_BUY: bool>(level_price: f64, target_price: f64) -> Ordering {
    if IS_BUY {
        if level_price > target_price {
            Ordering::Less
        } else if level_price < target_price {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    } else if level_price < target_price {
        Ordering::Less
    } else if level_price > target_price {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

#[inline(always)]
fn slice_search_from<const IS_BUY: bool>(
    levels: &[FeedBookLevel],
    price: f64,
    from: usize,
) -> Result<usize, usize> {
    let len = levels.len();
    let mut low = from;
    let mut high = from;
    let mut step = 1usize;
    while high < len {
        match cmp_price::<IS_BUY>(levels[high].price, price) {
            Ordering::Less => {
                low = high + 1;
                high = low + step;
                step <<= 1;
            }
            Ordering::Equal => return Ok(high),
            Ordering::Greater => break,
        }
    }
    let mut high = high.min(len);
    while low < high {
        let middle = low + ((high - low) >> 1);
        match cmp_price::<IS_BUY>(levels[middle].price, price) {
            Ordering::Less => low = middle + 1,
            Ordering::Equal => return Ok(middle),
            Ordering::Greater => high = middle,
        }
    }
    Err(low)
}

#[inline(always)]
fn deque_search_from<const IS_BUY: bool>(
    levels: &VecDeque<FeedBookLevel>,
    price: f64,
    from: usize,
) -> Result<usize, usize> {
    let (front, back) = levels.as_slices();
    if back.is_empty() {
        return slice_search_from::<IS_BUY>(front, price, from);
    }
    let len = levels.len();
    let mut low = from;
    let mut high = from;
    let mut step = 1usize;
    while high < len {
        match cmp_price::<IS_BUY>(levels[high].price, price) {
            Ordering::Less => {
                low = high + 1;
                high = low + step;
                step <<= 1;
            }
            Ordering::Equal => return Ok(high),
            Ordering::Greater => break,
        }
    }
    let mut high = high.min(len);
    while low < high {
        let middle = low + ((high - low) >> 1);
        match cmp_price::<IS_BUY>(levels[middle].price, price) {
            Ordering::Less => low = middle + 1,
            Ordering::Equal => return Ok(middle),
            Ordering::Greater => high = middle,
        }
    }
    Err(low)
}

#[inline(always)]
fn gallop_prefix_less<const IS_BUY: bool>(rem: &[FeedBookLevel], price: f64) -> usize {
    let len = rem.len();
    if len == 0 || cmp_price::<IS_BUY>(rem[0].price, price) != Ordering::Less {
        return 0;
    }
    let mut low = 1usize;
    let mut high = 1usize;
    let mut step = 1usize;
    while high < len {
        if cmp_price::<IS_BUY>(rem[high].price, price) == Ordering::Less {
            low = high + 1;
            high = low + step;
            step <<= 1;
        } else {
            break;
        }
    }
    let mut high = high.min(len);
    while low < high {
        let mid = low + ((high - low) >> 1);
        if cmp_price::<IS_BUY>(rem[mid].price, price) == Ordering::Less {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

/// Panic-safe raw bulk-mover from an owned `Vec<FeedBookLevel>` (`old`) into a
/// pre-reserved `Vec<FeedBookLevel>` (`out`) using `ptr::copy_nonoverlapping`.
///
/// Ownership of `old[0..old_len]` is taken on creation (`old.set_len(0)`), and
/// any unconsumed tail `old[pos..old_len]` is dropped if `Drop` runs early.
struct RawMoveCursor<'a> {
    ptr: *mut FeedBookLevel,
    pos: usize,
    len: usize,
    _owner: &'a mut Vec<FeedBookLevel>,
}

impl<'a> RawMoveCursor<'a> {
    #[inline(always)]
    fn new(old: &'a mut Vec<FeedBookLevel>) -> Self {
        let len = old.len();
        let ptr = old.as_mut_ptr();
        // SAFETY: `RawMoveCursor` owns initializing/dropping `ptr[pos..len]`
        // while `old` retains its backing allocation with `len == 0`.
        unsafe {
            old.set_len(0);
        }
        Self {
            ptr,
            pos: 0,
            len,
            _owner: old,
        }
    }

    #[inline(always)]
    fn remaining_slice(&self) -> &[FeedBookLevel] {
        // SAFETY: `pos <= len` and `ptr[pos..len]` holds initialized elements.
        unsafe { std::slice::from_raw_parts(self.ptr.add(self.pos), self.len - self.pos) }
    }

    #[inline(always)]
    fn move_n_into(&mut self, n: usize, out: &mut Vec<FeedBookLevel>) {
        debug_assert!(n <= self.len - self.pos);
        if n == 0 {
            return;
        }
        out.reserve(n);
        let out_len = out.len();
        // SAFETY: `ptr + pos` and `out.as_mut_ptr() + out_len` are disjoint
        // allocations; `n <= self.len - self.pos` elements are initialized and
        // `out` has reserved capacity for `out_len + n`. Ownership transfers
        // bitwise from `self` to `out`.
        unsafe {
            ptr::copy_nonoverlapping(self.ptr.add(self.pos), out.as_mut_ptr().add(out_len), n);
            out.set_len(out_len + n);
        }
        self.pos += n;
    }

    #[inline(always)]
    fn take_one(&mut self) -> FeedBookLevel {
        debug_assert!(self.pos < self.len);
        // SAFETY: `self.pos < self.len` holds an initialized element; advancing
        // `self.pos` transfers ownership out so it will not be dropped again.
        let val = unsafe { ptr::read(self.ptr.add(self.pos)) };
        self.pos += 1;
        val
    }

    #[inline(always)]
    fn drop_one(&mut self) {
        debug_assert!(self.pos < self.len);
        // SAFETY: `self.pos < self.len` holds an initialized element; advancing
        // `self.pos` before `drop_in_place` guarantees single drop even on unwind.
        let p = unsafe { self.ptr.add(self.pos) };
        self.pos += 1;
        unsafe {
            ptr::drop_in_place(p);
        }
    }

    #[inline(always)]
    fn move_rest_into(&mut self, out: &mut Vec<FeedBookLevel>) {
        let rem = self.len - self.pos;
        self.move_n_into(rem, out);
    }
}

impl Drop for RawMoveCursor<'_> {
    fn drop(&mut self) {
        if self.pos < self.len {
            let rem = self.len - self.pos;
            // SAFETY: remaining `ptr[pos..len]` are still owned by this cursor.
            unsafe {
                ptr::drop_in_place(ptr::slice_from_raw_parts_mut(self.ptr.add(self.pos), rem));
            }
            self.pos = self.len;
        }
    }
}

pub(crate) fn apply_level_batch_fast(
    feed: &mut Feed,
    update: &MultiLevelBookUpdate,
) -> [ListedOrder; 2] {
    let updates = &update.updates;
    let n = updates.len();
    if n == 0 {
        // Upstream seeds after every batch, an empty one included: a runtime
        // `set_seeding` down to 1 can make a feed with book data valid here.
        feed.maybe_seed_after_level_updates();
        return [ListedOrder::BookOrder, ListedOrder::BookOrder];
    }

    let mut previous: [Option<f64>; 2] = [None, None];
    let mut listed_opt: [Option<ListedOrder>; 2] = [None, None];
    let mut counts: [usize; 2] = [0, 0];
    let mut non_delete_counts: [usize; 2] = [0, 0];
    let mut first_idx: [usize; 2] = [0, 0];
    let mut last_idx: [usize; 2] = [0, 0];
    let mut any_curve: [bool; 2] = [false, false];
    let mut any_nan: [bool; 2] = [false, false];
    let mut last_attrs_idx: Option<usize> = None;

    for (idx, u) in updates.iter().enumerate() {
        let s = side_index(u.side);
        if counts[s] == 0 {
            first_idx[s] = idx;
        }
        last_idx[s] = idx;
        counts[s] += 1;
        if !(u.qty_after <= 0.0) {
            non_delete_counts[s] += 1;
        }
        if u.curve.is_some() {
            any_curve[s] = true;
        }
        if u.blockchain_attrs.is_some() {
            last_attrs_idx = Some(idx);
        }
        any_nan[s] |= u.price.is_nan();
        if listed_opt[s] == Some(ListedOrder::Unordered) {
            continue;
        }
        let price = u.price;
        if let Some(prev) = previous[s] {
            let step = match if s == 0 {
                cmp_price::<true>(prev, price)
            } else {
                cmp_price::<false>(prev, price)
            } {
                Ordering::Less => ListedOrder::BookOrder,
                Ordering::Greater => ListedOrder::ReverseBookOrder,
                Ordering::Equal => ListedOrder::Unordered,
            };
            if *listed_opt[s].get_or_insert(step) != step {
                listed_opt[s] = Some(ListedOrder::Unordered);
            }
        } else if price.is_nan() {
            listed_opt[s] = Some(ListedOrder::Unordered);
        }
        previous[s] = Some(price);
    }

    let listed = listed_opt.map(|o| o.unwrap_or(ListedOrder::BookOrder));

    // `record_level_update` once per change, folded: the count only grows, so
    // it reaches the threshold within the batch exactly when it ends there,
    // and the book's time is the last change's.
    feed.book_data_received = true;
    feed.last_book_timestamp = Some(updates[n - 1].timestamp);
    feed.level_updates = feed
        .level_updates
        .saturating_add(u32::try_from(n).unwrap_or(u32::MAX));
    if feed.level_updates_seed
        && feed.level_updates_to_seed > 1
        && feed.level_updates >= feed.level_updates_to_seed
    {
        feed.valid = true;
    }
    if let Some(idx) = last_attrs_idx {
        feed.blockchain_attrs = updates[idx].blockchain_attrs.clone();
    }

    if counts[0] > 0 {
        let sub = &updates[first_idx[0]..=last_idx[0]];
        let contiguous = sub.len() == counts[0];
        match listed[0] {
            ListedOrder::Unordered => {
                for u in sub {
                    if contiguous || u.side == Side::Buy {
                        feed.buy_book.set_level(u.price, u.qty_after, u.curve);
                    }
                }
            }
            ListedOrder::BookOrder => {
                if !feed.buy_book.curves.is_empty() || any_curve[0] {
                    for u in sub {
                        if contiguous || u.side == Side::Buy {
                            feed.buy_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        counts[0],
                        non_delete_counts[0],
                        sub.iter(),
                    );
                } else {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        counts[0],
                        non_delete_counts[0],
                        sub.iter().filter(|u| u.side == Side::Buy),
                    );
                }
            }
            ListedOrder::ReverseBookOrder => {
                if !feed.buy_book.curves.is_empty() || any_curve[0] {
                    for u in sub {
                        if contiguous || u.side == Side::Buy {
                            feed.buy_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        counts[0],
                        non_delete_counts[0],
                        sub.iter().rev(),
                    );
                } else {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        counts[0],
                        non_delete_counts[0],
                        sub.iter().rev().filter(|u| u.side == Side::Buy),
                    );
                }
            }
        }
    }

    if counts[1] > 0 {
        let sub = &updates[first_idx[1]..=last_idx[1]];
        let contiguous = sub.len() == counts[1];
        match listed[1] {
            ListedOrder::Unordered => {
                for u in sub {
                    if contiguous || u.side == Side::Sell {
                        feed.sell_book.set_level(u.price, u.qty_after, u.curve);
                    }
                }
            }
            ListedOrder::BookOrder => {
                if !feed.sell_book.curves.is_empty() || any_curve[1] {
                    for u in sub {
                        if contiguous || u.side == Side::Sell {
                            feed.sell_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        counts[1],
                        non_delete_counts[1],
                        sub.iter(),
                    );
                } else {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        counts[1],
                        non_delete_counts[1],
                        sub.iter().filter(|u| u.side == Side::Sell),
                    );
                }
            }
            ListedOrder::ReverseBookOrder => {
                if !feed.sell_book.curves.is_empty() || any_curve[1] {
                    for u in sub {
                        if contiguous || u.side == Side::Sell {
                            feed.sell_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        counts[1],
                        non_delete_counts[1],
                        sub.iter().rev(),
                    );
                } else {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        counts[1],
                        non_delete_counts[1],
                        sub.iter().rev().filter(|u| u.side == Side::Sell),
                    );
                }
            }
        }
    }

    feed.maybe_seed_after_level_updates();
    listed
}

fn set_in_book_order_fast<'a, const IS_BUY: bool>(
    levels: &mut VecDeque<FeedBookLevel>,
    total_changes: usize,
    non_delete_changes: usize,
    mut changes: impl Iterator<Item = &'a BookUpdate>,
) {
    let mut cursor = 0usize;
    let mut remaining = total_changes;
    let mut remaining_inserts = non_delete_changes;
    let mut first_structural: Option<(Result<usize, usize>, &'a BookUpdate)> = None;

    // Never call `levels.make_contiguous()` on the in-place path: preserving
    // `VecDeque`'s ring-buffer segmentation keeps front inserts/deletes O(1) on
    // deep books and keeps `binary_search_by` / `partition_point` segmentation
    // bit-exact with upstream.
    for change in changes.by_ref() {
        remaining -= 1;
        let keep = !(change.qty_after <= 0.0);
        if keep {
            remaining_inserts -= 1;
        }
        let found = deque_search_from::<IS_BUY>(levels, change.price, cursor);
        match found {
            Ok(idx) if keep => {
                levels[idx].set_aggregate_quantity(change.qty_after);
                // Match upstream's `cursor = idx` so an existing NaN level in a
                // `from_levels` snapshot keeps identical probe positions.
                cursor = idx;
            }
            Err(idx) if !keep => {
                cursor = idx;
            }
            other => {
                if keep {
                    // This structural insert still needs a slot in `out`.
                    remaining_inserts += 1;
                }
                first_structural = Some((other, change));
                break;
            }
        }
    }

    let Some((first_found, first_change)) = first_structural else {
        return;
    };

    let first_idx = match first_found {
        Ok(idx) | Err(idx) => idx,
    };

    // Stay on the in-place VecDeque path (without calling `make_contiguous()`)
    // when the tail is tiny, when a small near-front batch hits a deep book
    // (avoiding copying thousands of untouched tail levels when VecDeque front
    // edits are O(1)), or when the existing book contains a NaN price from
    // `from_levels` whose probe order depends on exact cursor/segment layout.
    let use_inplace = remaining <= 2
        || (levels.len() >= 1024 && first_idx <= 4 && remaining <= 8)
        || levels.iter().any(|level| level.price.is_nan());
    if use_inplace {
        let mut cursor = first_idx;
        set_found_level_quantity(
            levels,
            first_found,
            first_change.price,
            first_change.qty_after,
        );
        for change in changes {
            let found = deque_search_from::<IS_BUY>(levels, change.price, cursor);
            cursor = match found {
                Ok(idx) | Err(idx) => idx,
            };
            set_found_level_quantity(levels, found, change.price, change.qty_after);
        }
        return;
    }

    // Single-pass O(N + K) zero-allocation galloping bulk-move merge (AVX2 memcpy).
    let mut old: Vec<FeedBookLevel> = Vec::from(std::mem::take(levels));
    // Cap initial over-reservation at +64 so batches that mostly modify
    // existing levels on a deep book (e.g. 9,000 levels: delete best + modify
    // 8,999 existing levels) do not reserve 2x the book size; actual growth
    // beyond +64 is handled on demand by `out.reserve(n)` / `out.push`.
    let needed = old.len().saturating_add(remaining_inserts.min(64));
    let mut out = MERGE_SCRATCH.with(|cell| {
        let mut out = std::mem::take(&mut *cell.borrow_mut());
        out.clear();
        if out.capacity() < needed {
            out.reserve(needed);
        }
        out
    });

    {
        let mut src = RawMoveCursor::new(&mut old);
        src.move_n_into(first_idx, &mut out);

        match first_found {
            Ok(_) => src.drop_one(),
            Err(_) => out.push(FeedBookLevel::aggregate(
                first_change.price,
                first_change.qty_after,
            )),
        }

        for change in changes {
            let keep = !(change.qty_after <= 0.0);
            let skip = gallop_prefix_less::<IS_BUY>(src.remaining_slice(), change.price);
            src.move_n_into(skip, &mut out);
            let matched = src
                .remaining_slice()
                .first()
                .is_some_and(|lvl| cmp_price::<IS_BUY>(lvl.price, change.price) == Ordering::Equal);
            if matched {
                if keep {
                    let mut lvl = src.take_one();
                    lvl.set_aggregate_quantity(change.qty_after);
                    out.push(lvl);
                } else {
                    src.drop_one();
                }
            } else if keep {
                out.push(FeedBookLevel::aggregate(change.price, change.qty_after));
            }
        }

        src.move_rest_into(&mut out);
    }

    // Prevent a large thread-local scratch buffer (from a deep book on the same
    // thread) from migrating into a shallow book: keep the large scratch in TLS
    // and move the few resulting levels back into the shallow book's own `old`.
    let max_reasonable_cap = out.len().max(64).saturating_mul(4);
    if out.capacity() > max_reasonable_cap {
        old.clear();
        old.reserve(out.len());
        old.append(&mut out);
        if out.capacity() <= MAX_RETAINED_SCRATCH_CAP {
            MERGE_SCRATCH.with(|cell| {
                *cell.borrow_mut() = out;
            });
        }
        *levels = VecDeque::from(old);
    } else {
        if old.capacity() <= MAX_RETAINED_SCRATCH_CAP {
            MERGE_SCRATCH.with(|cell| {
                *cell.borrow_mut() = old;
            });
        }
        *levels = VecDeque::from(out);
    }
}

/// Whether `price` is within `max_bps` of `midpoint`: the one form of the
/// test, so that no two callers round it differently.
#[inline(always)]
pub(crate) fn within_depth(price: f64, midpoint: f64, max_bps: f64) -> bool {
    ((price - midpoint).abs() / midpoint) * 10_000.0 <= max_bps
}

#[inline(always)]
pub(crate) fn retained_level_count_fast(
    levels: &VecDeque<FeedBookLevel>,
    midpoint: f64,
    max_bps: f64,
) -> usize {
    let len = levels.len();
    if len <= MIN_RETAINED_LEVELS {
        return len;
    }
    let (front, back) = levels.as_slices();
    if back.is_empty() {
        front
            .partition_point(|level| within_depth(level.price, midpoint, max_bps))
            .max(MIN_RETAINED_LEVELS)
    } else {
        levels
            .partition_point(|level| within_depth(level.price, midpoint, max_bps))
            .max(MIN_RETAINED_LEVELS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Feed, FeedBookLevel, LEVEL_UPDATES_TO_SEED, MultiLevelBookUpdate};

    fn levels_bits(levels: &VecDeque<FeedBookLevel>) -> Vec<(u64, u64)> {
        levels
            .iter()
            .map(|l| (l.price.to_bits(), l.quantity.to_bits()))
            .collect()
    }

    /// Upstream's `apply_level_batch` from its own helpers: `record_level_update`
    /// for every change, each side set as listed, then one
    /// `maybe_seed_after_level_updates` for the batch.
    fn apply_upstream_ref(feed: &mut Feed, update: &MultiLevelBookUpdate) {
        let listed = crate::level_batch::listed_orders(&update.updates);
        for u in &update.updates {
            feed.record_level_update(u);
        }
        for (side, order) in [(Side::Buy, listed[0]), (Side::Sell, listed[1])] {
            let book = match side {
                Side::Buy => &mut feed.buy_book.levels,
                Side::Sell => &mut feed.sell_book.levels,
            };
            match order {
                ListedOrder::Unordered => {
                    for u in update.updates.iter().filter(|u| u.side == side) {
                        match side {
                            Side::Buy => {
                                feed.buy_book.set_level(u.price, u.qty_after, u.curve);
                            }
                            Side::Sell => {
                                feed.sell_book.set_level(u.price, u.qty_after, u.curve);
                            }
                        }
                    }
                }
                ListedOrder::BookOrder => {
                    crate::level_batch::set_in_book_order(
                        book.levels_mut(),
                        side,
                        update.updates.iter().filter(|u| u.side == side),
                    );
                }
                ListedOrder::ReverseBookOrder => {
                    crate::level_batch::set_in_book_order(
                        book.levels_mut(),
                        side,
                        update.updates.iter().rev().filter(|u| u.side == side),
                    );
                }
            }
        }
        feed.maybe_seed_after_level_updates();
    }

    fn assert_batch_parity(mut fast: Feed, mut ref_feed: Feed, batch: &MultiLevelBookUpdate) {
        fast.apply_multi_level_book_update(batch);
        apply_upstream_ref(&mut ref_feed, batch);
        assert_eq!(
            levels_bits(fast.buy_book().levels()),
            levels_bits(ref_feed.buy_book().levels()),
            "buy side bit-exact mismatch"
        );
        assert_eq!(
            levels_bits(fast.sell_book().levels()),
            levels_bits(ref_feed.sell_book().levels()),
            "sell side bit-exact mismatch"
        );
        assert_eq!(
            fast.level_updates, ref_feed.level_updates,
            "level_updates mismatch"
        );
        assert_eq!(fast.valid, ref_feed.valid, "valid mismatch");
        assert_eq!(
            fast.book_data_received, ref_feed.book_data_received,
            "book_data_received mismatch"
        );
        assert_eq!(
            fast.last_book_timestamp, ref_feed.last_book_timestamp,
            "last_book_timestamp mismatch"
        );
        assert_eq!(
            fast.blockchain_attrs, ref_feed.blockchain_attrs,
            "blockchain_attrs mismatch"
        );
    }

    /// `nan_price_seen` unset is a promise that no price on the side is NaN.
    #[track_caller]
    fn assert_flags_hold(feed: &Feed, context: &str) {
        let holds = |seen: bool, levels: &VecDeque<FeedBookLevel>| {
            seen || levels.iter().all(|level| !level.price.is_nan())
        };
        assert!(
            holds(feed.buy_book.levels.nan_price_seen(), feed.buy_book().levels())
                && holds(feed.sell_book.levels.nan_price_seen(), feed.sell_book().levels()),
            "a NaN price rests unnoted: {context}"
        );
    }

    #[test]
    fn a_nan_price_is_noted_whichever_way_it_comes_to_rest() {
        let nan = || vec![FeedBookLevel::aggregate(f64::NAN, 1.0)];
        let built = Feed::from_levels("TEST", nan(), nan());
        assert_flags_hold(&built, "a snapshot");
        assert!(built.buy_book.levels.nan_price_seen() && built.sell_book.levels.nan_price_seen());
        for side in [Side::Buy, Side::Sell] {
            let mut feed = Feed::new("TEST");
            feed.apply_book_update(&BookUpdate::new(1, side, f64::NAN, 0.0, 1.0));
            assert_flags_hold(&feed, "a level");
            let mut feed = Feed::new("TEST");
            feed.update_order_quantity(1, side, f64::NAN, "a", 1.0);
            assert_flags_hold(&feed, "an order");
            for others in 0..4 {
                let mut updates = vec![BookUpdate::new(1, side, f64::NAN, 0.0, 1.0)];
                updates.extend((0..others).map(|i| BookUpdate::new(1, side, 100.0 + f64::from(i), 0.0, 1.0)));
                let mut feed = Feed::new("TEST");
                feed.apply_multi_level_book_update(&MultiLevelBookUpdate::new(1, updates));
                assert_flags_hold(&feed, "a batch");
            }
        }
    }

    /// The fast routes are only worth having if ordinary books stay on them.
    #[test]
    fn ordinary_changes_leave_a_side_known_to_hold_no_nan() {
        let side = |from: f64, step: f64| -> Vec<FeedBookLevel> {
            (0..60).map(|i| FeedBookLevel::aggregate(from + step * f64::from(i), 1.0)).collect()
        };
        let mut feed = Feed::from_levels("TEST", side(100.0, -0.5), side(101.0, 0.5))
            .with_max_book_depth_bps(Some(2_000.0));
        let clean = |feed: &Feed| {
            !feed.buy_book.levels.nan_price_seen() && !feed.sell_book.levels.nan_price_seen()
        };
        assert!(clean(&feed), "a snapshot");
        for (side, best, away) in [(Side::Buy, 100.0, -1.0), (Side::Sell, 101.0, 1.0)] {
            feed.apply_book_update(&BookUpdate::new(1, side, best + away * 0.25, 0.0, 1.0));
            assert!(clean(&feed), "a level");
            feed.update_order_quantity(1, side, best + away * 0.75, "a", 1.0);
            assert!(clean(&feed), "an order");
            let batch: Vec<BookUpdate> = (0..8)
                .map(|i| BookUpdate::new(1, side, best + away * (1.1 + f64::from(i)), 0.0, 1.0))
                .collect();
            let both = batch.iter().cloned().chain([BookUpdate::new(1, if side == Side::Buy { Side::Sell } else { Side::Buy }, 50.5, 0.0, 0.0)]);
            for updates in [batch.clone(), batch.iter().rev().cloned().collect(), both.collect()] {
                feed.apply_multi_level_book_update(&MultiLevelBookUpdate::new(1, updates));
                assert!(clean(&feed), "a batch");
            }
        }
        feed.remove_stale_orders(1, crate::CrossingEvidence::Trade { price: 102.0 });
        feed.remove_stale_orders(1, crate::CrossingEvidence::Trade { price: 99.0 });
        feed.set_max_book_depth_bps(Some(100.0));
        assert!(clean(&feed), "stale orders and the depth cap");
    }

    /// Seeding after a batch against upstream's helpers, over every kind of
    /// threshold (immediate `1`, small, the default), seeding on and off, a
    /// feed with and without book data or earlier updates, and a batch that
    /// is empty, deletes on an empty side, or adds levels (the runtime
    /// `set_seeding` and the batch-level seed of #774).
    #[test]
    fn seeding_after_a_batch_matches_upstream_for_every_threshold() {
        let batches = [
            vec![],
            vec![BookUpdate::new(1, Side::Buy, 98.0, 1.0, 0.0)],
            vec![
                BookUpdate::new(1, Side::Buy, 98.0, 0.0, 1.0),
                BookUpdate::new(1, Side::Sell, 103.0, 0.0, 2.0),
            ],
        ];
        let mut cases = 0;
        for to_seed in [1, 2, 3, LEVEL_UPDATES_TO_SEED] {
            for seed in [true, false] {
                for with_book in [false, true] {
                    for prior in [0u32, 1, 2, LEVEL_UPDATES_TO_SEED - 1] {
                        for updates in &batches {
                            let make = || {
                                let (bids, asks) = if with_book {
                                    (
                                        vec![FeedBookLevel::aggregate(99.0, 1.0)],
                                        vec![FeedBookLevel::aggregate(101.0, 1.0)],
                                    )
                                } else {
                                    (vec![], vec![])
                                };
                                let mut feed = Feed::from_levels("TEST", bids, asks);
                                feed.set_seeding(seed, to_seed);
                                feed.level_updates = prior;
                                feed.valid = false;
                                feed
                            };
                            let batch = MultiLevelBookUpdate::new(1, updates.clone());
                            assert_batch_parity(make(), make(), &batch);
                            cases += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(cases, 4 * 2 * 2 * 4 * 3);
    }

    #[test]
    fn nan_quantity_parity_across_existing_new_and_batch_boundaries() {
        // ask 100, updates (100, NaN), (101, 1), (102, 1), (103, 1).
        for batch_len in 1..=6usize {
            let init_sells = vec![FeedBookLevel::aggregate(100.0, 5.0)];
            let fast = Feed::from_levels("TEST", vec![], init_sells.clone());
            let ref_feed = Feed::from_levels("TEST", vec![], init_sells);
            let mut updates = vec![BookUpdate::new(1, Side::Sell, 100.0, 5.0, f64::NAN)];
            for i in 1..batch_len {
                updates.push(BookUpdate::new(
                    1,
                    Side::Sell,
                    100.0 + i as f64,
                    0.0,
                    if i == batch_len - 1 { f64::NAN } else { 1.0 },
                ));
            }
            assert_batch_parity(fast, ref_feed, &MultiLevelBookUpdate::new(1, updates));
        }

        // First structural change is inserting a new level with NaN qty, followed by bulk merge.
        let init_sells = vec![
            FeedBookLevel::aggregate(100.0, 5.0),
            FeedBookLevel::aggregate(105.0, 5.0),
        ];
        let fast = Feed::from_levels("TEST", vec![], init_sells.clone());
        let ref_feed = Feed::from_levels("TEST", vec![], init_sells);
        let updates = vec![
            BookUpdate::new(1, Side::Sell, 101.0, 0.0, f64::NAN),
            BookUpdate::new(1, Side::Sell, 102.0, 0.0, 2.0),
            BookUpdate::new(1, Side::Sell, 103.0, 0.0, f64::NAN),
            BookUpdate::new(1, Side::Sell, 104.0, 0.0, 3.0),
            BookUpdate::new(1, Side::Sell, 105.0, 5.0, f64::NAN),
        ];
        assert_batch_parity(fast, ref_feed, &MultiLevelBookUpdate::new(1, updates));
    }

    #[test]
    fn existing_nan_price_in_snapshot_matches_upstream_cursor_semantics() {
        // snapshot with a single NaN ask level + finite updates (100, 2), (101, 3).
        let init_sells = vec![FeedBookLevel::aggregate(f64::NAN, 1.0)];
        let fast = Feed::from_levels("TEST", vec![], init_sells.clone());
        let ref_feed = Feed::from_levels("TEST", vec![], init_sells);
        let updates = vec![
            BookUpdate::new(1, Side::Sell, 100.0, 0.0, 2.0),
            BookUpdate::new(1, Side::Sell, 101.0, 0.0, 3.0),
        ];
        assert_batch_parity(fast, ref_feed, &MultiLevelBookUpdate::new(1, updates));

        // Larger batch triggering structural branch when snapshot contains a NaN price.
        let init_sells = vec![
            FeedBookLevel::aggregate(100.0, 1.0),
            FeedBookLevel::aggregate(f64::NAN, 1.0),
            FeedBookLevel::aggregate(102.0, 1.0),
        ];
        let fast = Feed::from_levels("TEST", vec![], init_sells.clone());
        let ref_feed = Feed::from_levels("TEST", vec![], init_sells);
        let updates = vec![
            BookUpdate::new(1, Side::Sell, 99.0, 0.0, 4.0),
            BookUpdate::new(1, Side::Sell, 101.0, 0.0, 2.0),
            BookUpdate::new(1, Side::Sell, 103.0, 0.0, 3.0),
            BookUpdate::new(1, Side::Sell, 104.0, 0.0, 5.0),
            BookUpdate::new(1, Side::Sell, 105.0, 0.0, 6.0),
        ];
        assert_batch_parity(fast, ref_feed, &MultiLevelBookUpdate::new(1, updates));
    }

    #[test]
    fn depth_pruning_with_interior_nan_prices_matches_upstream_partition_point() {
        // bid 99, sells [100, NaN x 39, 101], max_depth_bps = 200.
        let mut sells = Vec::with_capacity(41);
        sells.push(FeedBookLevel::aggregate(100.0, 1.0));
        for _ in 0..39 {
            sells.push(FeedBookLevel::aggregate(f64::NAN, 1.0));
        }
        sells.push(FeedBookLevel::aggregate(101.0, 1.0));
        let bids = vec![FeedBookLevel::aggregate(99.0, 1.0)];

        let feed = Feed::from_levels("TEST", bids, sells).with_max_book_depth_bps(Some(200.0));
        let expected_len = {
            let mut sells_ref = VecDeque::new();
            sells_ref.push_back(FeedBookLevel::aggregate(100.0, 1.0));
            for _ in 0..39 {
                sells_ref.push_back(FeedBookLevel::aggregate(f64::NAN, 1.0));
            }
            sells_ref.push_back(FeedBookLevel::aggregate(101.0, 1.0));
            let mid = 99.5_f64;
            sells_ref
                .partition_point(|l| ((l.price - mid).abs() / mid) * 10_000.0 <= 200.0)
                .max(MIN_RETAINED_LEVELS)
        };
        assert_eq!(feed.sell_book().levels().len(), expected_len);
        assert_eq!(feed.sell_book().levels().len(), MIN_RETAINED_LEVELS);
        assert_eq!(
            feed.sell_book().levels()[0].price.to_bits(),
            100.0_f64.to_bits()
        );
        assert!(
            feed.sell_book()
                .levels()
                .iter()
                .skip(1)
                .all(|l| l.price.is_nan())
        );
    }

    #[test]
    fn delete_heavy_batch_does_not_over_reserve_and_deep_book_front_delete_is_exact() {
        // 1-level book receiving 512 deletes for missing prices must not grow capacity to 513.
        let mut feed =
            Feed::from_levels("TEST", vec![], vec![FeedBookLevel::aggregate(100.0, 1.0)]);
        let mut updates = Vec::with_capacity(513);
        updates.push(BookUpdate::new(1, Side::Sell, 99.0, 0.0, 1.0));
        for i in 0..512 {
            updates.push(BookUpdate::new(1, Side::Sell, 101.0 + i as f64, 0.0, 0.0));
        }
        feed.apply_multi_level_book_update(&MultiLevelBookUpdate::new(1, updates));
        assert_eq!(feed.sell_book().levels().len(), 2);
        assert!(
            feed.sell_book().levels().capacity() <= 16,
            "delete-heavy batch over-reserved capacity={}",
            feed.sell_book().levels().capacity()
        );

        // Deep 5,000-level book: delete best ask + 3 in-place modifies stays bit-exact.
        let init: Vec<FeedBookLevel> = (0..5000)
            .map(|i| FeedBookLevel::aggregate(100.0 + i as f64 * 0.01, 1.0))
            .collect();
        let fast = Feed::from_levels("TEST", vec![], init.clone());
        let ref_feed = Feed::from_levels("TEST", vec![], init);
        let batch = MultiLevelBookUpdate::new(
            1,
            vec![
                BookUpdate::new(1, Side::Sell, 100.00, 1.0, 0.0),
                BookUpdate::new(1, Side::Sell, 100.01, 1.0, 2.0),
                BookUpdate::new(1, Side::Sell, 100.02, 1.0, 3.0),
                BookUpdate::new(1, Side::Sell, 100.03, 1.0, 4.0),
            ],
        );
        assert_batch_parity(fast, ref_feed, &batch);
    }

    #[test]
    fn deep_book_steady_state_retains_scratch_capacity_without_churn() {
        // 5,000-level book with repeated large structural batches (>= 500 levels):
        // after warmup, capacity stabilizes and never exceeds MAX_RETAINED_SCRATCH_CAP.
        let init: Vec<FeedBookLevel> = (0..5000)
            .map(|i| FeedBookLevel::aggregate(100.0 + i as f64 * 0.01, 1.0))
            .collect();
        let mut feed = Feed::from_levels("TEST", vec![], init);
        let mut insert_batch = Vec::with_capacity(400);
        let mut delete_batch = Vec::with_capacity(400);
        for i in 0..400 {
            let p = 100.005 + i as f64 * 0.1;
            insert_batch.push(BookUpdate::new(1, Side::Sell, p, 0.0, 2.5));
            delete_batch.push(BookUpdate::new(2, Side::Sell, p, 2.5, 0.0));
        }
        let ins = MultiLevelBookUpdate::new(1, insert_batch);
        let del = MultiLevelBookUpdate::new(2, delete_batch);

        // Warm up both ping-pong buffers.
        for _ in 0..3 {
            feed.apply_multi_level_book_update(&ins);
            feed.apply_multi_level_book_update(&del);
        }
        let cap_after_warmup = feed.sell_book().levels().capacity();
        assert!((5400..=MAX_RETAINED_SCRATCH_CAP).contains(&cap_after_warmup));
        let ptr_after_warmup = feed.sell_book().levels().as_slices().0.as_ptr();
        let mut seen_ptrs = std::collections::HashSet::new();
        seen_ptrs.insert(ptr_after_warmup);
        for _ in 0..20 {
            feed.apply_multi_level_book_update(&ins);
            seen_ptrs.insert(feed.sell_book().levels().as_slices().0.as_ptr());
            feed.apply_multi_level_book_update(&del);
            seen_ptrs.insert(feed.sell_book().levels().as_slices().0.as_ptr());
        }
        // Ping-pong reuses strictly the same 2 backing allocations (0 heap allocations in steady state).
        assert!(
            seen_ptrs.len() <= 2,
            "expected <= 2 ping-pong buffers in steady state, got {}",
            seen_ptrs.len()
        );
    }

    #[test]
    fn consecutive_batches_with_nan_delete_match_upstream_segmentation() {
        // sells [100, 101, 102] with cap 8 -> batch1 (99,1),(100,2)
        // -> batch2 (NaN, 0). Preserving VecDeque segmentation avoids deleting a different level.
        let make_sells = || {
            let mut v = Vec::with_capacity(8);
            v.push(FeedBookLevel::aggregate(100.0, 1.0));
            v.push(FeedBookLevel::aggregate(101.0, 1.0));
            v.push(FeedBookLevel::aggregate(102.0, 1.0));
            v
        };
        let mut fast = Feed::from_levels("TEST", vec![], make_sells());
        let mut ref_feed = Feed::from_levels("TEST", vec![], make_sells());
        let batch1 = MultiLevelBookUpdate::new(
            1,
            vec![
                BookUpdate::new(1, Side::Sell, 99.0, 0.0, 1.0),
                BookUpdate::new(1, Side::Sell, 100.0, 1.0, 2.0),
            ],
        );
        let batch2 =
            MultiLevelBookUpdate::new(2, vec![BookUpdate::new(2, Side::Sell, f64::NAN, 0.0, 0.0)]);
        fast.apply_multi_level_book_update(&batch1);
        apply_upstream_ref(&mut ref_feed, &batch1);
        fast.apply_multi_level_book_update(&batch2);
        apply_upstream_ref(&mut ref_feed, &batch2);
        assert_eq!(
            levels_bits(fast.sell_book().levels()),
            levels_bits(ref_feed.sell_book().levels()),
            "consecutive batch with NaN delete must match upstream bit-for-bit"
        );
    }

    #[test]
    fn wrapped_deque_depth_pruning_with_interior_nan_matches_upstream() {
        // bid 97, sells 100..=140 (cap 64) with 120 replaced by NaN,
        // 3 single-item batches (insert 99, insert 98, modify 98), then max_book_depth_bps = 10,000.
        let make_sells = || {
            let mut v = Vec::with_capacity(64);
            for p in 100..=140 {
                let price = if p == 120 { f64::NAN } else { p as f64 };
                v.push(FeedBookLevel::aggregate(price, 1.0));
            }
            v
        };
        let mut fast = Feed::from_levels(
            "TEST",
            vec![FeedBookLevel::aggregate(97.0, 1.0)],
            make_sells(),
        );
        let mut ref_feed = Feed::from_levels(
            "TEST",
            vec![FeedBookLevel::aggregate(97.0, 1.0)],
            make_sells(),
        );
        for (ts, p, q) in [(1, 99.0, 1.0), (2, 98.0, 1.0), (3, 98.0, 2.0)] {
            let b = MultiLevelBookUpdate::new(ts, vec![BookUpdate::new(ts, Side::Sell, p, 0.0, q)]);
            fast.apply_multi_level_book_update(&b);
            apply_upstream_ref(&mut ref_feed, &b);
        }
        let fast = fast.with_max_book_depth_bps(Some(10_000.0));
        let mid = (97.0 + 98.0) / 2.0;
        let expected_keep = ref_feed
            .sell_book()
            .levels()
            .partition_point(|l| ((l.price - mid).abs() / mid) * 10_000.0 <= 10_000.0)
            .max(MIN_RETAINED_LEVELS);
        let expected: Vec<(u64, u64)> = ref_feed
            .sell_book()
            .levels()
            .iter()
            .take(expected_keep)
            .map(|l| (l.price.to_bits(), l.quantity.to_bits()))
            .collect();
        assert_eq!(levels_bits(fast.sell_book().levels()), expected);
    }

    #[test]
    fn deep_front_insert_and_same_thread_deep_to_shallow_isolation_and_20k_steady_state() {
        // 5,000-level book front-insert + 3 adjacent modifies.
        let mut init_5k = Vec::with_capacity(5008);
        for i in 0..5000 {
            init_5k.push(FeedBookLevel::aggregate(1000.0 + i as f64, 1.0));
        }
        let fast_front = Feed::from_levels("TEST", vec![], init_5k.clone());
        let ref_front = Feed::from_levels("TEST", vec![], init_5k);
        let front_ins_batch = MultiLevelBookUpdate::new(
            1,
            vec![
                BookUpdate::new(1, Side::Sell, 999.0, 0.0, 1.0),
                BookUpdate::new(1, Side::Sell, 1000.0, 1.0, 2.0),
                BookUpdate::new(1, Side::Sell, 1001.0, 1.0, 3.0),
                BookUpdate::new(1, Side::Sell, 1002.0, 1.0, 4.0),
            ],
        );
        assert_batch_parity(fast_front, ref_front, &front_ins_batch);

        // 9,000-level book delete best ask + modify remaining 8,999 levels
        // must not over-reserve >= 17,999.
        let init_9k: Vec<FeedBookLevel> = (0..9000)
            .map(|i| FeedBookLevel::aggregate(1000.0 + i as f64, 1.0))
            .collect();
        let mut feed_9k = Feed::from_levels("TEST", vec![], init_9k);
        let mut mod_9k = Vec::with_capacity(9000);
        mod_9k.push(BookUpdate::new(1, Side::Sell, 1000.0, 1.0, 0.0));
        for i in 1..9000 {
            mod_9k.push(BookUpdate::new(1, Side::Sell, 1000.0 + i as f64, 1.0, 2.0));
        }
        feed_9k.apply_multi_level_book_update(&MultiLevelBookUpdate::new(1, mod_9k));
        assert_eq!(feed_9k.sell_book().levels().len(), 8999);
        assert!(
            feed_9k.sell_book().levels().capacity() < 17_000,
            "9k delete+modify over-reserved cap={}",
            feed_9k.sell_book().levels().capacity()
        );

        // 20,000-level book alternating 400-level inserts/deletes
        // achieves steady-state 0 heap allocations (<= 2 ping-pong buffers).
        let init_20k: Vec<FeedBookLevel> = (0..20_000)
            .map(|i| FeedBookLevel::aggregate(10_000.0 + i as f64, 1.0))
            .collect();
        let mut feed_20k = Feed::from_levels("TEST", vec![], init_20k);
        let ins_20k = MultiLevelBookUpdate::new(
            1,
            (0..400)
                .map(|i| BookUpdate::new(1, Side::Sell, 10_000.5 + i as f64 * 10.0, 0.0, 2.5))
                .collect(),
        );
        let del_20k = MultiLevelBookUpdate::new(
            2,
            (0..400)
                .map(|i| BookUpdate::new(2, Side::Sell, 10_000.5 + i as f64 * 10.0, 2.5, 0.0))
                .collect(),
        );
        for _ in 0..3 {
            feed_20k.apply_multi_level_book_update(&ins_20k);
            feed_20k.apply_multi_level_book_update(&del_20k);
        }
        let mut ptrs_20k = std::collections::HashSet::new();
        for _ in 0..10 {
            feed_20k.apply_multi_level_book_update(&ins_20k);
            ptrs_20k.insert(feed_20k.sell_book().levels().as_slices().0.as_ptr());
            feed_20k.apply_multi_level_book_update(&del_20k);
            ptrs_20k.insert(feed_20k.sell_book().levels().as_slices().0.as_ptr());
        }
        assert!(
            ptrs_20k.len() <= 2,
            "20k book churned buffers: {}",
            ptrs_20k.len()
        );

        // on the SAME thread right after a 20,000-level bulk merge,
        // a 1-level shallow book + 1 insert + 512 missing deletes must NOT inherit the 20k buffer.
        let mut shallow = Feed::from_levels(
            "SHALLOW",
            vec![],
            vec![FeedBookLevel::aggregate(100.0, 1.0)],
        );
        let mut del_512 = Vec::with_capacity(513);
        del_512.push(BookUpdate::new(1, Side::Sell, 99.0, 0.0, 1.0));
        for i in 0..512 {
            del_512.push(BookUpdate::new(1, Side::Sell, 101.0 + i as f64, 0.0, 0.0));
        }
        shallow.apply_multi_level_book_update(&MultiLevelBookUpdate::new(1, del_512));
        assert_eq!(shallow.sell_book().levels().len(), 2);
        assert!(
            shallow.sell_book().levels().capacity() <= 16,
            "shallow book inherited deep TLS buffer: cap={}",
            shallow.sell_book().levels().capacity()
        );
    }
}
