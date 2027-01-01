//! Zero-allocation L2 batch fast path for [`Feed::apply_level_batch`].
//!
//! One search cursor moves down the side. Quantities are set where they rest;
//! levels made and emptied are gathered. A few of them move only the levels
//! that change place, each stretch once, against whichever end of the side
//! moves fewer; many make the side anew in a ping-pong scratch `Vec`, each
//! stretch copied whole.

use crate::level_batch::{ListedOrder, side_index};
use crate::{
    BookUpdate, Feed, FeedBookLevel, MIN_RETAINED_LEVELS, MultiLevelBookUpdate, SideBook,
    set_found_level_quantity,
};
use monte_core::Side;
use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::ops::Range;
use std::ptr;

const MAX_RETAINED_SCRATCH_CAP: usize = 131_072;

/// A level a batch makes or empties, `at` its index before the batch.
#[derive(Clone, Copy)]
struct Structural {
    at: usize,
    /// The level made, by price and quantity; `None` for one emptied.
    made: Option<(f64, f64)>,
}

thread_local! {
    static STRUCTURAL: Cell<Vec<Structural>> = const { Cell::new(Vec::new()) };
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

/// How many levels past the last change are looked at one by one before the
/// search gallops. A batch that reaches across a side changes every few levels
/// of it, and levels read in a row cost less than a gallop's guesses.
const NEAR: usize = 32;

/// `slice_search_from` for a side that holds no NaN price.
#[inline(always)]
fn near_search_from<const IS_BUY: bool>(
    levels: &[FeedBookLevel],
    price: f64,
    from: usize,
) -> Result<usize, usize> {
    let near = levels.len().min(from + NEAR);
    let mut at = from;
    while at < near {
        match cmp_price::<IS_BUY>(levels[at].price, price) {
            Ordering::Less => at += 1,
            Ordering::Equal => return Ok(at),
            Ordering::Greater => return Err(at),
        }
    }
    slice_search_from::<IS_BUY>(levels, price, at)
}

/// [`near_search_from`] over the two halves of a side's ring.
#[inline(always)]
fn search_both_from<const IS_BUY: bool>(
    front: &[FeedBookLevel],
    back: &[FeedBookLevel],
    price: f64,
    from: usize,
) -> Result<usize, usize> {
    let split = front.len();
    if from < split {
        let found = near_search_from::<IS_BUY>(front, price, from);
        if found != Err(split) {
            return found;
        }
    }
    near_search_from::<IS_BUY>(back, price, from.saturating_sub(split))
        .map(|at| at + split)
        .map_err(|at| at + split)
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
    update: &mut MultiLevelBookUpdate,
) -> [ListedOrder; 2] {
    let updates = &mut update.updates[..];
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

    let whole = |s: usize| first_idx[s]..=last_idx[s];
    let odd = [0, 1].map(|s| any_curve[s] || any_nan[s]);
    if counts[0] > 0
        && !set_near_and_far(
            &mut feed.buy_book,
            &mut updates[whole(0)],
            counts[0],
            listed[0],
            odd[0],
        )
    {
        let nan = any_nan[0] || feed.buy_book.levels.nan_price_seen();
        let sub = &mut updates[whole(0)];
        let contiguous = sub.len() == counts[0];
        match listed[0] {
            ListedOrder::Unordered => {
                for u in sub {
                    if contiguous || u.side == Side::Buy {
                        (u.qty_before, _) = feed.buy_book.set_level(u.price, u.qty_after, u.curve);
                    }
                }
            }
            ListedOrder::BookOrder => {
                if !feed.buy_book.curves.is_empty() || any_curve[0] {
                    for u in sub.iter() {
                        if contiguous || u.side == Side::Buy {
                            feed.buy_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        nan,
                        sub.iter_mut(),
                    );
                } else {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        nan,
                        sub.iter_mut().filter(|u| u.side == Side::Buy),
                    );
                }
            }
            ListedOrder::ReverseBookOrder => {
                if !feed.buy_book.curves.is_empty() || any_curve[0] {
                    for u in sub.iter() {
                        if contiguous || u.side == Side::Buy {
                            feed.buy_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        nan,
                        sub.iter_mut().rev(),
                    );
                } else {
                    set_in_book_order_fast::<true>(
                        feed.buy_book.levels.levels_mut_noting(any_nan[0]),
                        nan,
                        sub.iter_mut().rev().filter(|u| u.side == Side::Buy),
                    );
                }
            }
        }
    }

    if counts[1] > 0
        && !set_near_and_far(
            &mut feed.sell_book,
            &mut updates[whole(1)],
            counts[1],
            listed[1],
            odd[1],
        )
    {
        let nan = any_nan[1] || feed.sell_book.levels.nan_price_seen();
        let sub = &mut updates[whole(1)];
        let contiguous = sub.len() == counts[1];
        match listed[1] {
            ListedOrder::Unordered => {
                for u in sub {
                    if contiguous || u.side == Side::Sell {
                        (u.qty_before, _) = feed.sell_book.set_level(u.price, u.qty_after, u.curve);
                    }
                }
            }
            ListedOrder::BookOrder => {
                if !feed.sell_book.curves.is_empty() || any_curve[1] {
                    for u in sub.iter() {
                        if contiguous || u.side == Side::Sell {
                            feed.sell_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        nan,
                        sub.iter_mut(),
                    );
                } else {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        nan,
                        sub.iter_mut().filter(|u| u.side == Side::Sell),
                    );
                }
            }
            ListedOrder::ReverseBookOrder => {
                if !feed.sell_book.curves.is_empty() || any_curve[1] {
                    for u in sub.iter() {
                        if contiguous || u.side == Side::Sell {
                            feed.sell_book.curves.set(u.price, u.qty_after, u.curve);
                        }
                    }
                }
                if contiguous {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        nan,
                        sub.iter_mut().rev(),
                    );
                } else {
                    set_in_book_order_fast::<false>(
                        feed.sell_book.levels.levels_mut_noting(any_nan[1]),
                        nan,
                        sub.iter_mut().rev().filter(|u| u.side == Side::Sell),
                    );
                }
            }
        }
    }

    feed.maybe_seed_after_level_updates();
    listed
}

/// Sets `count` changes of one side, listed in `updates` as `listed` says, on a
/// side that keeps its far levels apart: the first ones in order as any side's,
/// the rest each in its place. `false`, with nothing set, for any other side.
/// Each change it sets is given the quantity that rested at its price before.
#[inline(always)]
fn set_near_and_far<const IS_BUY: bool>(
    book: &mut SideBook<IS_BUY>,
    updates: &mut [BookUpdate],
    count: usize,
    listed: ListedOrder,
    odd: bool,
) -> bool {
    book.keeps_far() && split_batch(book, updates, count, listed, odd)
}

#[inline(never)]
fn split_batch<const IS_BUY: bool>(
    book: &mut SideBook<IS_BUY>,
    updates: &mut [BookUpdate],
    count: usize,
    listed: ListedOrder,
    odd: bool,
) -> bool {
    if odd {
        book.hold_whole();
        return false;
    }
    let ours = |update: &BookUpdate| (update.side == Side::Buy) == IS_BUY;
    let far = book.far.as_ref().expect("a side that keeps far levels");
    let last = match book.levels.levels().back() {
        Some(last) if listed != ListedOrder::Unordered => last.price,
        // With none past them, the levels in order are the whole side.
        Some(_) | None if far.is_empty() && listed != ListedOrder::Unordered => return false,
        _ => {
            for update in updates.iter_mut().filter(|update| ours(update)) {
                (update.qty_before, _) = book.set_level(update.price, update.qty_after, None);
            }
            return true;
        }
    };
    if far.is_empty() && book.levels.levels().len() < far.near().levels {
        return false;
    }
    let is_near = |update: &BookUpdate| match IS_BUY {
        true => update.price >= last,
        false => update.price <= last,
    };
    let levels = book.levels.levels_mut_noting(false);
    // One side's changes in a row, as venues list them, part in one place.
    let len = updates.len();
    let (near, past) = match (len == count, listed) {
        (true, ListedOrder::BookOrder) => {
            let at = updates.partition_point(is_near);
            (0..at, at..len)
        }
        (true, _) => {
            let at = updates.partition_point(|update| !is_near(update));
            (at..len, 0..at)
        }
        (false, _) => (0..len, 0..len),
    };
    let first = updates[near]
        .iter_mut()
        .filter(|update| ours(update) && is_near(update));
    match listed {
        ListedOrder::BookOrder => set_in_book_order_fast::<IS_BUY>(levels, false, first),
        _ => set_in_book_order_fast::<IS_BUY>(levels, false, first.rev()),
    }
    let past = &mut updates[past];
    let far = book.far.as_mut().expect("a side that keeps far levels");
    let strays = far.has_strays();
    let mut set = 0;
    let held = past
        .iter_mut()
        .filter(|update| ours(update) && !is_near(update))
        .all(|update| {
            let before = match strays {
                false => far.set_distinct(update.price, update.qty_after),
                true => far.set(update.price, update.qty_after),
            };
            if let Some(before) = before {
                update.qty_before = before;
                set += 1;
            }
            before.is_some()
        });
    if !held {
        // Each change names its own price: set again, it is the same level.
        // What rested there before is known already for the ones set above.
        book.hold_whole();
        let past = past
            .iter_mut()
            .filter(|update| ours(update) && !is_near(update));
        for (at, update) in past.enumerate() {
            let (before, _) = book.set_level(update.price, update.qty_after, None);
            if at >= set {
                update.qty_before = before;
            }
        }
    }
    true
}

/// Sets `changes`, distinct prices in book order, on one side, and gives each
/// the quantity that rested at its price before.
///
/// `nan` is whether a NaN price may rest on the side or be among `changes`.
/// What a search finds beside one depends on where it probes, so such a side
/// is changed one change at a time, as listed.
fn set_in_book_order_fast<'a, const IS_BUY: bool>(
    levels: &mut VecDeque<FeedBookLevel>,
    nan: bool,
    changes: impl Iterator<Item = &'a mut BookUpdate>,
) {
    let mut cursor = 0usize;
    if nan {
        for change in changes {
            let found = deque_search_from::<IS_BUY>(levels, change.price, cursor);
            cursor = match found {
                Ok(index) | Err(index) => index,
            };
            change.qty_before =
                set_found_level_quantity(levels, found, change.price, change.qty_after);
        }
        return;
    }

    // Nothing moves until every change has been searched for, so each index
    // is one into the side as it was.
    let (front, back) = levels.as_mut_slices();
    let mut structural: Vec<Structural> = Vec::new();
    for change in changes {
        let keep = !(change.qty_after <= 0.0);
        let found = search_both_from::<IS_BUY>(front, back, change.price, cursor);
        let (Ok(at) | Err(at)) = found;
        cursor = at;
        change.qty_before = 0.0;
        if found.is_ok() {
            let level = match at.checked_sub(front.len()) {
                None => &mut front[at],
                Some(at) => &mut back[at],
            };
            change.qty_before = level.quantity();
            if keep {
                level.set_aggregate_quantity(change.qty_after);
            }
        }
        if found.is_ok() == keep {
            continue;
        }
        if structural.capacity() == 0 {
            structural = take_structural();
        }
        structural.push(Structural {
            at,
            made: keep.then_some((change.price, change.qty_after)),
        });
    }
    if structural.is_empty() {
        return;
    }
    move_levels(levels, &structural);
    give_back_structural(structural);
}

/// An empty list for a batch's structural changes, the kept one if there is
/// one. A thread that is already dropping its locals gets a new one.
fn take_structural() -> Vec<Structural> {
    let structural = STRUCTURAL.try_with(Cell::take).unwrap_or_default();
    debug_assert!(structural.is_empty(), "a kept list still holds changes");
    structural
}

/// Empties `structural` and keeps it for the next batch, unless it is too
/// large to keep or one is kept already. The only place a list is cleared, so
/// the slot only ever holds an empty one.
fn give_back_structural(mut structural: Vec<Structural>) {
    structural.clear();
    if structural.capacity() > MAX_RETAINED_SCRATCH_CAP {
        return;
    }
    let _ = STRUCTURAL.try_with(|slot| {
        let held = slot.take();
        slot.set(if held.capacity() == 0 {
            structural
        } else {
            held
        });
    });
}

/// Makes and empties the levels `structural` lists, by index before any of it.
///
/// The levels between two of them form a stretch that moves as one, by how
/// many more were made than emptied ahead of it. Seen from the other end of
/// the side that is how many more were emptied than made behind it, so either
/// end can be the one that stays, and the one that leaves more levels where
/// they are does.
fn move_levels(levels: &mut VecDeque<FeedBookLevel>, structural: &[Structural]) {
    if let [only] = structural {
        match only.made {
            Some((price, quantity)) => {
                levels.insert(only.at, FeedBookLevel::aggregate(price, quantity));
            }
            None => {
                levels.remove(only.at);
            }
        }
        return;
    }
    let len = levels.len();
    let made = structural
        .iter()
        .filter(|change| change.made.is_some())
        .count();
    let net = made as isize - (structural.len() - made) as isize;
    let (mut from_front, mut from_back) = (0, 0);
    each_stretch(len, structural, |stretch, by| {
        from_front += if by == 0 { 0 } else { stretch.len() };
        from_back += if by == net { 0 } else { stretch.len() };
    });

    let front_stays = from_front <= from_back;
    // Moving a stretch costs about what copying this many levels does.
    const STRETCH: usize = 32;
    if from_front.min(from_back) + STRETCH * structural.len() > len {
        return make_anew(levels, structural, made);
    }
    let spare = || FeedBookLevel::aggregate(0.0, 0.0);
    let grown = net.max(0) as usize;
    levels.reserve(grown);
    for _ in 0..grown {
        match front_stays {
            true => levels.push_back(spare()),
            false => levels.push_front(spare()),
        }
    }
    let (ahead, stays) = match front_stays {
        true => (0, 0),
        false => (grown, net),
    };
    // A stretch can only land on one further the way it goes, which goes that
    // way too: so each direction starts from its own end, and what a stretch
    // lands on is always spare or emptied.
    each_stretch(len, structural, |stretch, by| {
        if by < stays {
            let by = (stays - by) as usize;
            towards_front(levels, stretch.start + ahead..stretch.end + ahead, by);
        }
    });
    each_stretch_from_back(len, structural, net, |stretch, by| {
        if by > stays {
            let by = (by - stays) as usize;
            towards_back(levels, stretch.start + ahead..stretch.end + ahead, by);
        }
    });
    let mut by = -stays;
    for change in structural {
        match change.made {
            Some((price, quantity)) => {
                let at = (change.at + ahead) as isize + by;
                levels[at as usize] = FeedBookLevel::aggregate(price, quantity);
                by += 1;
            }
            None => by -= 1,
        }
    }
    let shrunk = (-net).max(0) as usize;
    match front_stays {
        true => levels.truncate(len + grown - shrunk),
        false => drop(levels.drain(..shrunk)),
    }
}

/// The side with every change in `structural` made, `made` of them levels, as a
/// single pass over it: each stretch is copied whole into the scratch buffer,
/// which then trades places with the side's own.
fn make_anew(levels: &mut VecDeque<FeedBookLevel>, structural: &[Structural], made: usize) {
    let mut old: Vec<FeedBookLevel> = Vec::from(std::mem::take(levels));
    let needed = old.len() + made;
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
        let mut at = 0;
        for change in structural {
            src.move_n_into(change.at - at, &mut out);
            at = change.at;
            match change.made {
                Some((price, quantity)) => out.push(FeedBookLevel::aggregate(price, quantity)),
                None => {
                    src.drop_one();
                    at += 1;
                }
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

/// Each stretch of levels between structural changes, best first, with how
/// many more levels were made than emptied ahead of it.
#[inline]
fn each_stretch(len: usize, structural: &[Structural], mut take: impl FnMut(Range<usize>, isize)) {
    let (mut start, mut by) = (0, 0);
    for change in structural {
        take(start..change.at, by);
        start = change.at + usize::from(change.made.is_none());
        by += if change.made.is_some() { 1 } else { -1 };
    }
    take(start..len, by);
}

/// [`each_stretch`], worst first; `net` is the last stretch's count.
#[inline]
fn each_stretch_from_back(
    len: usize,
    structural: &[Structural],
    net: isize,
    mut take: impl FnMut(Range<usize>, isize),
) {
    let (mut end, mut by) = (len, net);
    for change in structural.iter().rev() {
        take(change.at + usize::from(change.made.is_none())..end, by);
        end = change.at;
        by -= if change.made.is_some() { 1 } else { -1 };
    }
    take(0..end, by);
}

/// Moves `stretch` `by` places towards the front, over levels of no use.
fn towards_front(levels: &mut VecDeque<FeedBookLevel>, stretch: Range<usize>, by: usize) {
    let Range { start, end } = stretch;
    if start == end {
        return;
    }
    let split = levels.as_slices().0.len();
    if start < split {
        let end = end.min(split);
        levels.as_mut_slices().0[start - by..end].rotate_left(by);
    }
    // Those whose places lie across the split of the ring.
    for at in start.max(split)..end.min(split + by) {
        levels.swap(at, at - by);
    }
    let start = start.max(split + by);
    if start < end {
        levels.as_mut_slices().1[start - by - split..end - split].rotate_left(by);
    }
}

/// Moves `stretch` `by` places towards the back, over levels of no use.
fn towards_back(levels: &mut VecDeque<FeedBookLevel>, stretch: Range<usize>, by: usize) {
    let Range { start, end } = stretch;
    if start == end {
        return;
    }
    let split = levels.as_slices().0.len();
    if end > split {
        let start = start.max(split);
        levels.as_mut_slices().1[start - split..end + by - split].rotate_right(by);
    }
    // Those whose places lie across the split of the ring.
    for at in (start.max(split.saturating_sub(by))..end.min(split)).rev() {
        levels.swap(at, at + by);
    }
    let end = end.min(split.saturating_sub(by));
    if start < end {
        levels.as_mut_slices().0[start..end + by].rotate_right(by);
    }
}

/// Whether each level is strictly ahead of the next in book order. No NaN
/// price passes: it is ahead of nothing, and alone it is refused.
pub(crate) fn in_strict_book_order<const IS_BUY: bool>(levels: &[FeedBookLevel]) -> bool {
    match levels {
        [] => true,
        [only] => !only.price.is_nan(),
        _ => levels
            .windows(2)
            .all(|pair| cmp_price::<IS_BUY>(pair[0].price, pair[1].price) == Ordering::Less),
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
    fn apply_upstream_ref(feed: &mut Feed, update: &mut MultiLevelBookUpdate) {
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
                    for u in update.updates.iter_mut().filter(|u| u.side == side) {
                        match side {
                            Side::Buy => {
                                (u.qty_before, _) =
                                    feed.buy_book.set_level(u.price, u.qty_after, u.curve);
                            }
                            Side::Sell => {
                                (u.qty_before, _) =
                                    feed.sell_book.set_level(u.price, u.qty_after, u.curve);
                            }
                        }
                    }
                }
                ListedOrder::BookOrder => {
                    crate::level_batch::set_in_book_order(
                        book.levels_mut(),
                        side,
                        update.updates.iter_mut().filter(|u| u.side == side),
                    );
                }
                ListedOrder::ReverseBookOrder => {
                    crate::level_batch::set_in_book_order(
                        book.levels_mut(),
                        side,
                        update.updates.iter_mut().rev().filter(|u| u.side == side),
                    );
                }
            }
        }
        feed.maybe_seed_after_level_updates();
    }

    fn assert_batch_parity(mut fast: Feed, mut ref_feed: Feed, batch: &MultiLevelBookUpdate) {
        let (mut filled, mut expected) = (batch.clone(), batch.clone());
        // What a source sent as the earlier quantity must not survive.
        for update in filled.updates.iter_mut().chain(&mut expected.updates) {
            update.qty_before = -1.0;
        }
        fast.apply_multi_level_book_update(&mut filled);
        apply_upstream_ref(&mut ref_feed, &mut expected);
        let before = |batch: &MultiLevelBookUpdate| -> Vec<u64> {
            batch
                .updates
                .iter()
                .map(|update| update.qty_before.to_bits())
                .collect()
        };
        assert_eq!(before(&filled), before(&expected), "qty_before mismatch");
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
            holds(
                feed.buy_book.levels.nan_price_seen(),
                feed.buy_book().levels()
            ) && holds(
                feed.sell_book.levels.nan_price_seen(),
                feed.sell_book().levels()
            ),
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
                updates.extend(
                    (0..others).map(|i| BookUpdate::new(1, side, 100.0 + f64::from(i), 0.0, 1.0)),
                );
                let mut feed = Feed::new("TEST");
                feed.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(1, updates));
                assert_flags_hold(&feed, "a batch");
            }
        }
    }

    /// The fast routes are only worth having if ordinary books stay on them.
    #[test]
    fn ordinary_changes_leave_a_side_known_to_hold_no_nan() {
        let side = |from: f64, step: f64| -> Vec<FeedBookLevel> {
            (0..60)
                .map(|i| FeedBookLevel::aggregate(from + step * f64::from(i), 1.0))
                .collect()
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
            let both = batch.iter().cloned().chain([BookUpdate::new(
                1,
                if side == Side::Buy {
                    Side::Sell
                } else {
                    Side::Buy
                },
                50.5,
                0.0,
                0.0,
            )]);
            for updates in [
                batch.clone(),
                batch.iter().rev().cloned().collect(),
                both.collect(),
            ] {
                feed.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(1, updates));
                assert!(clean(&feed), "a batch");
            }
        }
        feed.remove_stale_orders(1, crate::CrossingEvidence::Trade { price: 102.0 });
        feed.remove_stale_orders(1, crate::CrossingEvidence::Trade { price: 99.0 });
        feed.set_max_book_depth_bps(Some(100.0));
        assert!(clean(&feed), "stale orders and the depth cap");
    }

    /// Batches of every mix of made, emptied, changed and missing levels, near
    /// the touch, deep and across the side, one after another on the same
    /// books, so that the ring wraps wherever it will; some on a book a clone
    /// still shares, some with levels that name their orders.
    #[test]
    fn long_runs_of_random_batches_match_upstream_at_every_step() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut draw = move |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below as u64) as usize
        };
        let mut wrapped = 0;
        for (depth, steps) in [
            (0, 400),
            (1, 400),
            (3, 400),
            (25, 400),
            (300, 900),
            (3000, 400),
        ] {
            let price = |buy: bool, at: usize| match buy {
                true => 10_000.0 - at as f64 * 0.5,
                false => 10_001.0 + at as f64 * 0.5,
            };
            let side = |buy: bool| -> Vec<FeedBookLevel> {
                (0..depth)
                    .map(|i| match i % 7 {
                        3 => FeedBookLevel::new(
                            price(buy, 2 * i + 40),
                            vec![
                                crate::BookOrder::new("a", 1.0),
                                crate::BookOrder::new("b", 2.0),
                            ],
                        ),
                        _ => FeedBookLevel::aggregate(price(buy, 2 * i + 40), 1.0 + i as f64),
                    })
                    .collect()
            };
            let mut fast = Feed::from_levels("TEST", side(true), side(false));
            let mut expected = fast.clone();
            let mut shared = None;
            for step in 0..steps {
                let mut updates = Vec::new();
                for buy in [true, false] {
                    let mut at: Vec<usize> = match draw(5) {
                        0 => vec![],
                        1 => (0..1 + draw(4)).map(|_| draw(60)).collect(),
                        2 => (0..1 + draw(40)).map(|_| draw(2 * depth + 80)).collect(),
                        3 => (0..1 + draw(12)).map(|_| 2 * depth + draw(80)).collect(),
                        _ => (0..1 + draw(30)).map(|i| draw(30) + i * 3).collect(),
                    };
                    at.sort_unstable();
                    at.dedup();
                    if draw(2) == 0 {
                        at.reverse();
                    }
                    let emptying = 1 + draw(9);
                    updates.extend(at.into_iter().map(|at| {
                        let quantity = match draw(10) < emptying {
                            true => 0.0,
                            false => 1.0 + draw(1000) as f64,
                        };
                        let side = if buy { Side::Buy } else { Side::Sell };
                        BookUpdate::new(step, side, price(buy, at), 0.0, quantity)
                    }));
                }
                if draw(3) == 0 {
                    shared = Some((fast.clone(), expected.clone()));
                }
                let batch = MultiLevelBookUpdate::new(step, updates);
                fast.apply_level_batch(&mut batch.clone());
                apply_upstream_ref(&mut expected, &mut batch.clone());
                for (ours, theirs) in [
                    (fast.buy_book().levels(), expected.buy_book().levels()),
                    (fast.sell_book().levels(), expected.sell_book().levels()),
                ] {
                    assert!(ours == theirs, "depth {depth} step {step}");
                    assert_eq!(levels_bits(ours), levels_bits(theirs));
                    wrapped += usize::from(!ours.as_slices().1.is_empty());
                }
                if let Some((ours, theirs)) = &shared {
                    assert!(
                        ours == theirs,
                        "a shared copy changed: depth {depth} step {step}"
                    );
                }
            }
        }
        assert!(wrapped > 500, "only {wrapped} wrapped sides");
    }

    /// What is found beside a NaN price depends on where the search probes, so
    /// a side that holds one is searched exactly as upstream searches it.
    #[test]
    fn a_side_holding_nan_prices_is_changed_as_upstream_changes_it() {
        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        let mut draw = move |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below as u64) as usize
        };
        for case in 0..3_000 {
            // At most 20 levels: the standard sort refuses a longer list that
            // NaN leaves without an order.
            let held = 2 + draw(19);
            let mut levels: Vec<FeedBookLevel> = (0..held)
                .map(|i| FeedBookLevel::aggregate(100.0 + 2.0 * i as f64, 1.0 + i as f64))
                .collect();
            for _ in 0..1 + draw(3) {
                levels[draw(held)].price = f64::NAN;
            }
            let mut fast = Feed::from_levels("TEST", levels.clone(), levels);
            let mut expected = fast.clone();
            for step in 0..4 {
                let mut updates = Vec::new();
                for side in [Side::Buy, Side::Sell] {
                    let mut at: Vec<usize> = (0..1 + draw(8)).map(|_| draw(44)).collect();
                    at.sort_unstable();
                    at.dedup();
                    if draw(2) == 0 {
                        at.reverse();
                    }
                    updates.extend(at.into_iter().map(|at| {
                        let quantity = draw(3) as f64;
                        BookUpdate::new(step, side, 98.0 + at as f64, 0.0, quantity)
                    }));
                }
                let batch = MultiLevelBookUpdate::new(step, updates);
                fast.apply_level_batch(&mut batch.clone());
                apply_upstream_ref(&mut expected, &mut batch.clone());
                assert_eq!(
                    levels_bits(fast.buy_book().levels()),
                    levels_bits(expected.buy_book().levels()),
                    "case {case} step {step}"
                );
                assert_eq!(
                    levels_bits(fast.sell_book().levels()),
                    levels_bits(expected.sell_book().levels()),
                    "case {case} step {step}"
                );
                assert_flags_hold(&fast, "a side that held one");
            }
        }
    }

    /// What a search finds beside a NaN price depends on how the side's ring is
    /// split, and this module splits it otherwise than changing one level at a
    /// time does. So a NaN price that reaches a side after such a batch can take
    /// another level than upstream's helpers take, until the side is built anew.
    /// That is known and accepted: neither answer is the right one, and no live
    /// feed carries a NaN price. This pins which level it is, on the toolchain
    /// this crate is built with. Should a later standard library search or grow
    /// a ring differently, work the levels out again; do not bend the code to
    /// them.
    #[test]
    fn a_nan_price_after_a_batch_takes_a_known_level() {
        struct Case {
            held: Vec<f64>,
            batch: Vec<(f64, f64)>,
            after: Vec<f64>,
            /// How many levels the ring's first half holds: ours, upstream's.
            first_half: [usize; 2],
            /// The level the NaN price takes: ours, upstream's.
            taken: [f64; 2],
        }
        let whole = |from: i32, to: i32| (from..=to).map(f64::from);
        let mut deep: Vec<f64> = whole(98, 299).chain([100.5, 101.5]).collect();
        deep.sort_by(f64::total_cmp);
        let cases = [
            // Made anew as one run here; upstream's insert goes around the end.
            Case {
                held: whole(100, 104).collect(),
                batch: vec![(99.0, 1.0), (104.0, 0.0)],
                after: whole(99, 103).collect(),
                first_half: [5, 1],
                taken: [103.0, 100.0],
            },
            // Moved in place, one level across the split.
            Case {
                held: whole(100, 299).collect(),
                batch: vec![(98.0, 1.0), (99.0, 1.0), (100.5, 1.0), (101.5, 1.0)],
                after: deep,
                first_half: [4, 4],
                taken: [101.0, 101.0],
            },
        ];
        for (number, case) in cases.iter().enumerate() {
            for side in [Side::Sell, Side::Buy] {
                for quantity in [0.0, 2.0] {
                    let what = format!("case {number} {side:?} quantity {quantity}");
                    // The buy side is the same prices mirrored.
                    let at = |price: f64| {
                        if side == Side::Buy {
                            400.0 - price
                        } else {
                            price
                        }
                    };
                    let levels: Vec<FeedBookLevel> = case
                        .held
                        .iter()
                        .map(|price| FeedBookLevel::aggregate(at(*price), 1.0))
                        .collect();
                    let built = || match side {
                        Side::Buy => Feed::from_levels("TEST", levels.clone(), vec![]),
                        Side::Sell => Feed::from_levels("TEST", vec![], levels.clone()),
                    };
                    let batch = |updates: &[(f64, f64)]| {
                        let updates = updates.iter().map(|(price, quantity)| {
                            BookUpdate::new(1, side, at(*price), 0.0, *quantity)
                        });
                        MultiLevelBookUpdate::new(1, updates.collect())
                    };
                    // Neither feed is cloned on the way: that would lay its
                    // levels out as one run.
                    let mut feeds = [built(), built()];
                    let apply = |feeds: &mut [Feed; 2], batch: &MultiLevelBookUpdate| {
                        feeds[0].apply_level_batch(&mut batch.clone());
                        apply_upstream_ref(&mut feeds[1], &mut batch.clone());
                    };
                    let held = |feed: &Feed| -> Vec<(f64, f64)> {
                        let levels = match side {
                            Side::Buy => feed.buy_book().levels(),
                            Side::Sell => feed.sell_book().levels(),
                        };
                        levels
                            .iter()
                            .map(|level| (level.price, level.quantity()))
                            .collect()
                    };
                    let seen = |feed: &Feed| match side {
                        Side::Buy => feed.buy_book.levels.nan_price_seen(),
                        Side::Sell => feed.sell_book.levels.nan_price_seen(),
                    };

                    apply(&mut feeds, &batch(&case.batch));
                    let after: Vec<(f64, f64)> =
                        case.after.iter().map(|price| (at(*price), 1.0)).collect();
                    for (feed, first_half) in feeds.iter().zip(case.first_half) {
                        assert_eq!(held(feed), after, "{what}");
                        let levels = match side {
                            Side::Buy => feed.buy_book().levels(),
                            Side::Sell => feed.sell_book().levels(),
                        };
                        assert_eq!(levels.as_slices().0.len(), first_half, "{what}: the split");
                    }
                    assert!(!seen(&feeds[0]), "{what}: marked by the batch");

                    apply(&mut feeds, &batch(&[(f64::NAN, quantity)]));
                    for (feed, taken) in feeds.iter().zip(case.taken) {
                        let expected: Vec<(f64, f64)> = after
                            .iter()
                            .map(|(price, was)| {
                                (*price, if *price == at(taken) { quantity } else { *was })
                            })
                            .filter(|(_, quantity)| *quantity > 0.0)
                            .collect();
                        assert_eq!(held(feed), expected, "{what}");
                        assert_eq!(
                            expected.len(),
                            after.len() - usize::from(quantity == 0.0),
                            "{what}"
                        );
                    }
                    // No NaN price came to rest. The mark only says one might.
                    assert!(seen(&feeds[0]), "{what}: not marked by the NaN price");
                    feeds[0].buy_book = crate::BuyBook::new(levels.clone());
                    feeds[0].sell_book = crate::SellBook::new(levels.clone());
                    assert!(!seen(&feeds[0]), "{what}: marked when built anew");
                }
            }
        }
    }

    /// Runs `test` on a thread that has kept no list yet.
    fn on_a_new_thread(test: impl FnOnce() + Send + 'static) {
        if let Err(panic) = std::thread::spawn(test).join() {
            std::panic::resume_unwind(panic);
        }
    }

    fn some_changes(count: usize) -> Vec<Structural> {
        (0..count).map(|at| Structural { at, made: None }).collect()
    }

    /// The kept list's length and capacity.
    fn kept_structural() -> (usize, usize) {
        STRUCTURAL.with(|slot| {
            let structural = slot.take();
            let kept = (structural.len(), structural.capacity());
            slot.set(structural);
            kept
        })
    }

    #[test]
    fn the_list_of_changes_is_kept_empty_once_and_bounded() {
        on_a_new_thread(|| {
            give_back_structural(some_changes(5));
            let (len, room) = kept_structural();
            assert!(len == 0 && room >= 5, "{len} of {room}");
            give_back_structural(Vec::with_capacity(64));
            assert_eq!(
                kept_structural(),
                (0, room),
                "a second list replaced the first"
            );
            let taken = take_structural();
            assert!(taken.is_empty() && taken.capacity() == room);
            assert_eq!(kept_structural(), (0, 0));
            give_back_structural(Vec::with_capacity(MAX_RETAINED_SCRATCH_CAP + 1));
            assert_eq!(kept_structural(), (0, 0), "kept a list over the cap");
            give_back_structural(Vec::with_capacity(MAX_RETAINED_SCRATCH_CAP));
            assert_eq!(kept_structural(), (0, MAX_RETAINED_SCRATCH_CAP));
        });
    }

    #[test]
    fn a_batch_takes_the_list_only_for_levels_made_or_emptied() {
        on_a_new_thread(|| {
            let levels = |from: f64| {
                (0..100)
                    .map(|i| FeedBookLevel::aggregate(from + f64::from(i), 1.0))
                    .collect::<Vec<_>>()
            };
            let mut feed = Feed::from_levels("TEST", vec![], levels(100.0));
            let batch = |from: f64, quantity: f64| {
                let updates = (0..5)
                    .map(|i| BookUpdate::new(1, Side::Sell, from + f64::from(i), 0.0, quantity));
                MultiLevelBookUpdate::new(1, updates.collect())
            };
            feed.apply_level_batch(&mut batch(110.0, 3.0));
            feed.apply_level_batch(&mut batch(110.5, 0.0));
            assert_eq!(kept_structural(), (0, 0), "taken for quantities alone");
            feed.apply_level_batch(&mut batch(110.5, 3.0));
            let (len, room) = kept_structural();
            assert!(len == 0 && room >= 5, "{len} of {room}");
            feed.apply_level_batch(&mut batch(110.5, 0.0));
            assert_eq!(kept_structural(), (0, room));
            assert_eq!(feed.sell_book().levels().len(), 100);
        });
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "a kept list still holds changes")]
    fn taking_a_list_that_was_not_emptied_is_caught() {
        on_a_new_thread(|| {
            STRUCTURAL.with(|slot| slot.set(some_changes(1)));
            take_structural();
        });
    }

    /// A thread's locals are dropped in an order of the platform's choosing, so
    /// one guard is made before the slot is first used and one after: whichever
    /// way it goes, one of them finds the slot gone.
    #[test]
    fn a_thread_that_is_ending_still_takes_and_gives_back_the_list() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        static RAN: AtomicUsize = AtomicUsize::new(0);
        static UNREACHABLE: AtomicUsize = AtomicUsize::new(0);
        struct AtExit;
        impl Drop for AtExit {
            fn drop(&mut self) {
                UNREACHABLE.fetch_add(usize::from(STRUCTURAL.try_with(|_| ()).is_err()), SeqCst);
                let mut structural = take_structural();
                assert!(structural.is_empty());
                structural.extend(some_changes(3));
                give_back_structural(structural);
                RAN.fetch_add(1, SeqCst);
            }
        }
        thread_local! {
            static BEFORE: AtExit = const { AtExit };
            static AFTER: AtExit = const { AtExit };
        }
        on_a_new_thread(|| {
            BEFORE.with(|_| ());
            give_back_structural(Vec::with_capacity(8));
            AFTER.with(|_| ());
        });
        assert_eq!(RAN.load(SeqCst), 2);
        assert!(
            UNREACHABLE.load(SeqCst) >= 1,
            "neither guard outlived the slot"
        );
    }

    /// Changes near one end of a deep side leave the other where it rests.
    #[test]
    fn a_batch_moves_only_the_nearer_end_of_a_deep_side() {
        let init = (0..4000)
            .map(|i| FeedBookLevel::aggregate(100.0 + f64::from(i), 1.0))
            .collect::<Vec<_>>();
        let mut feed = Feed::from_levels("TEST", vec![], init);
        let batch = |from: f64, made: bool| {
            let quantity = if made { 1.0 } else { 0.0 };
            MultiLevelBookUpdate::new(
                1,
                (0..6)
                    .map(|i| BookUpdate::new(1, Side::Sell, from + f64::from(i), 0.0, quantity))
                    .collect(),
            )
        };
        // Grows the buffer, after which it has room for what follows.
        feed.apply_level_batch(&mut batch(110.5, true));
        feed.apply_level_batch(&mut batch(110.5, false));
        for (from, near_front) in [(110.5, true), (4080.5, false)] {
            for made in [true, false] {
                let place = |feed: &Feed| {
                    let levels = feed.sell_book().levels();
                    let level = if near_front {
                        levels.back()
                    } else {
                        levels.front()
                    };
                    std::ptr::from_ref(level.unwrap())
                };
                let before = place(&feed);
                feed.apply_level_batch(&mut batch(from, made));
                assert_eq!(before, place(&feed), "from {from}, made {made}");
            }
        }
        assert_eq!(feed.sell_book().levels().len(), 4000);
    }

    /// A snapshot comes to the same side whichever way it is taken in: level by
    /// level, to the bit, as sorting it and merging its repeats makes it.
    #[test]
    fn a_snapshot_in_any_order_is_what_sorting_and_merging_makes_it() {
        let level = |price: f64, quantity: f64| FeedBookLevel::aggregate(price, quantity);
        let named =
            |price: f64, id: &str| FeedBookLevel::new(price, vec![crate::BookOrder::new(id, 1.0)]);
        let nan = f64::NAN;
        let rising: Vec<_> = (0..50)
            .map(|i| level(100.0 + f64::from(i), 1.0 + f64::from(i)))
            .collect();
        let falling: Vec<_> = rising.iter().rev().cloned().collect();
        let mut swapped = rising.clone();
        swapped.swap(48, 49);
        let mut cases = vec![
            vec![],
            vec![level(100.0, 1.0)],
            vec![level(nan, 1.0)],
            vec![level(nan, 1.0), level(nan, 2.0)],
            vec![level(0.0, 1.0), level(-0.0, 2.0)],
            vec![level(-0.0, 1.0), level(0.0, 2.0)],
            vec![
                level(f64::NEG_INFINITY, 1.0),
                level(1.0, 1.0),
                level(f64::INFINITY, 1.0),
            ],
            vec![named(100.0, "a"), named(100.0, "b"), named(101.0, "c")],
            vec![level(100.0, 1.0), level(101.0, 1.0), level(101.0, 4.0)],
            rising,
            falling,
            swapped,
        ];
        // Short lists: the standard sort refuses a longer one that NaN leaves
        // without an order, before this change as after it.
        for at in [0, 1, 6, 11] {
            for from in [9, 10] {
                let mut with_nan: Vec<FeedBookLevel> = cases[from][..12].to_vec();
                with_nan[at].price = nan;
                cases.push(with_nan);
            }
        }
        for (case, levels) in cases.into_iter().enumerate() {
            let same = |taken: &VecDeque<FeedBookLevel>, seen: bool, side: Side| {
                let expected = VecDeque::from(crate::sorted_levels(levels.clone(), side));
                assert_eq!(
                    levels_bits(taken),
                    levels_bits(&expected),
                    "case {case} {side:?}"
                );
                let listed =
                    |side: &VecDeque<FeedBookLevel>| -> Vec<(Vec<crate::BookOrder>, Option<u32>)> {
                        side.iter()
                            .map(|l| (l.orders().to_vec(), l.order_count))
                            .collect()
                    };
                assert_eq!(listed(taken), listed(&expected), "case {case} {side:?}");
                assert_eq!(
                    seen,
                    expected.iter().any(|l| l.price.is_nan()),
                    "case {case} {side:?}"
                );
            };
            let feed = Feed::from_levels("TEST", levels.clone(), levels.clone());
            same(
                feed.buy_book().levels(),
                feed.buy_book.levels.nan_price_seen(),
                Side::Buy,
            );
            same(
                feed.sell_book().levels(),
                feed.sell_book.levels.nan_price_seen(),
                Side::Sell,
            );
        }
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
        feed.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(1, updates));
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
        let mut ins = MultiLevelBookUpdate::new(1, insert_batch);
        let mut del = MultiLevelBookUpdate::new(2, delete_batch);

        // Warm up both ping-pong buffers.
        for _ in 0..3 {
            feed.apply_multi_level_book_update(&mut ins);
            feed.apply_multi_level_book_update(&mut del);
        }
        let cap_after_warmup = feed.sell_book().levels().capacity();
        assert!((5400..=MAX_RETAINED_SCRATCH_CAP).contains(&cap_after_warmup));
        let ptr_after_warmup = feed.sell_book().levels().as_slices().0.as_ptr();
        let mut seen_ptrs = std::collections::HashSet::new();
        seen_ptrs.insert(ptr_after_warmup);
        for _ in 0..20 {
            feed.apply_multi_level_book_update(&mut ins);
            seen_ptrs.insert(feed.sell_book().levels().as_slices().0.as_ptr());
            feed.apply_multi_level_book_update(&mut del);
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
        let mut batch1 = MultiLevelBookUpdate::new(
            1,
            vec![
                BookUpdate::new(1, Side::Sell, 99.0, 0.0, 1.0),
                BookUpdate::new(1, Side::Sell, 100.0, 1.0, 2.0),
            ],
        );
        let mut batch2 =
            MultiLevelBookUpdate::new(2, vec![BookUpdate::new(2, Side::Sell, f64::NAN, 0.0, 0.0)]);
        fast.apply_multi_level_book_update(&mut batch1);
        apply_upstream_ref(&mut ref_feed, &mut batch1);
        fast.apply_multi_level_book_update(&mut batch2);
        apply_upstream_ref(&mut ref_feed, &mut batch2);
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
            let mut b =
                MultiLevelBookUpdate::new(ts, vec![BookUpdate::new(ts, Side::Sell, p, 0.0, q)]);
            fast.apply_multi_level_book_update(&mut b);
            apply_upstream_ref(&mut ref_feed, &mut b);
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
        feed_9k.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(1, mod_9k));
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
        let mut ins_20k = MultiLevelBookUpdate::new(
            1,
            (0..400)
                .map(|i| BookUpdate::new(1, Side::Sell, 10_000.5 + i as f64 * 10.0, 0.0, 2.5))
                .collect(),
        );
        let mut del_20k = MultiLevelBookUpdate::new(
            2,
            (0..400)
                .map(|i| BookUpdate::new(2, Side::Sell, 10_000.5 + i as f64 * 10.0, 2.5, 0.0))
                .collect(),
        );
        for _ in 0..3 {
            feed_20k.apply_multi_level_book_update(&mut ins_20k);
            feed_20k.apply_multi_level_book_update(&mut del_20k);
        }
        let mut ptrs_20k = std::collections::HashSet::new();
        for _ in 0..10 {
            feed_20k.apply_multi_level_book_update(&mut ins_20k);
            ptrs_20k.insert(feed_20k.sell_book().levels().as_slices().0.as_ptr());
            feed_20k.apply_multi_level_book_update(&mut del_20k);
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
        shallow.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(1, del_512));
        assert_eq!(shallow.sell_book().levels().len(), 2);
        assert!(
            shallow.sell_book().levels().capacity() <= 16,
            "shallow book inherited deep TLS buffer: cap={}",
            shallow.sell_book().levels().capacity()
        );
    }
}
