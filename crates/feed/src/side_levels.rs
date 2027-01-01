//! One side of a book, with the aggregate view the strategy prices against
//! cached beside it.
//!
//! The cache is dropped whenever the levels change and rebuilt only when
//! something asks for it, so a side nobody prices against is never
//! aggregated, and one read repeatedly between changes is aggregated once.
//!
//! The levels live behind this module's wall so that `levels_mut` is the only
//! way to reach them mutably. That is what keeps a cache from outliving the
//! levels it was built from.

use crate::FeedBookLevel;
use crate::level_batch_fast::within_depth;
use monte_core::BookLevel as AggregateBookLevel;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct SideLevels {
    levels: Arc<VecDeque<FeedBookLevel>>,
    aggregate: RefCell<Option<Arc<Vec<AggregateBookLevel>>>>,
    /// Whether a NaN price may rest here. Set by every mutable access that
    /// does not say otherwise, and cleared only by building the side anew: a
    /// side it is set for is searched in full, never answered wrongly.
    nan_price_seen: bool,
}

/// What the derive printed before `nan_price_seen`, which says nothing about
/// the book, was added.
impl fmt::Debug for SideLevels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SideLevels")
            .field("levels", &self.levels)
            .field("aggregate", &self.aggregate)
            .finish()
    }
}

/// Two sides are equal when their levels are, whatever either has cached.
impl PartialEq for SideLevels {
    fn eq(&self, other: &Self) -> bool {
        self.levels == other.levels
    }
}

impl SideLevels {
    pub(crate) fn new(levels: Vec<FeedBookLevel>) -> Self {
        Self {
            nan_price_seen: levels.iter().any(|level| level.price.is_nan()),
            levels: Arc::new(VecDeque::from(levels)),
            aggregate: RefCell::new(None),
        }
    }

    /// [`Self::new`] for levels known to be in strict book order, which a NaN
    /// price is never in.
    pub(crate) fn in_book_order(levels: Vec<FeedBookLevel>) -> Self {
        Self {
            levels: Arc::new(VecDeque::from(levels)),
            aggregate: RefCell::new(None),
            nan_price_seen: false,
        }
    }

    pub(crate) fn levels(&self) -> &VecDeque<FeedBookLevel> {
        &self.levels
    }

    /// The levels, mutably. Drops the aggregate the caller is about to make
    /// stale.
    ///
    /// Every caller in this crate says what it may insert, through
    /// [`Self::levels_mut_noting`]. One that does not yet is right here too,
    /// only slower: its side is taken to hold a NaN price from then on.
    #[allow(dead_code)]
    pub(crate) fn levels_mut(&mut self) -> &mut VecDeque<FeedBookLevel> {
        self.levels_mut_noting(true)
    }

    /// [`Self::levels_mut`] for a caller that knows whether it may insert a
    /// NaN price.
    #[inline]
    pub(crate) fn levels_mut_noting(
        &mut self,
        may_insert_nan: bool,
    ) -> &mut VecDeque<FeedBookLevel> {
        self.nan_price_seen |= may_insert_nan;
        *self.aggregate.get_mut() = None;
        Arc::make_mut(&mut self.levels)
    }

    /// Whether a NaN price may rest here. `false` is certain.
    #[inline]
    pub(crate) fn nan_price_seen(&self) -> bool {
        self.nan_price_seen
    }

    /// Whether the furthest level is within `max_bps` of `midpoint`, and with
    /// it every level: distance only grows down a side in book order around a
    /// normal midpoint inside the touch. `false` says nothing.
    #[inline]
    pub(crate) fn tail_within_depth(&self, midpoint: f64, max_bps: f64) -> bool {
        !self.nan_price_seen
            && midpoint.is_normal()
            && self
                .levels
                .back()
                .is_some_and(|level| within_depth(level.price, midpoint, max_bps))
    }

    /// Whether two sides rest on the same allocation, not merely equal
    /// levels: what tells a shared clone from a copied one.
    #[cfg(test)]
    pub(crate) fn shares_levels_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.levels, &other.levels)
    }

    pub(crate) fn aggregate(&self) -> Arc<Vec<AggregateBookLevel>> {
        if let Some(cached) = self.aggregate.borrow().as_ref() {
            return Arc::clone(cached);
        }
        let built: Arc<Vec<AggregateBookLevel>> = Arc::new(
            self.levels
                .iter()
                .map(FeedBookLevel::aggregate_level)
                .collect(),
        );
        *self.aggregate.borrow_mut() = Some(Arc::clone(&built));
        built
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BookUpdate, CrossingEvidence, Feed, MIN_RETAINED_LEVELS, MultiLevelBookUpdate, level_order,
        retained_level_count,
    };
    use monte_core::Side;
    use std::cmp::Ordering;

    /// Numbers below what each call asks for, the same ones every run.
    fn draws(mut state: u64) -> impl FnMut(usize) -> usize {
        move |below| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below as u64) as usize
        }
    }

    fn ladder(count: usize, best: f64, step: f64) -> Vec<FeedBookLevel> {
        (0..count)
            .map(|i| FeedBookLevel::aggregate(best + step * i as f64, 1.0 + i as f64))
            .collect()
    }

    /// A side not marked as holding a NaN price holds none, and is strictly in
    /// book order: what answering from its last level rests on.
    #[track_caller]
    fn assert_sound(feed: &Feed, context: &str) {
        for (side, held) in [
            (Side::Buy, &feed.buy_book.levels),
            (Side::Sell, &feed.sell_book.levels),
        ] {
            if held.nan_price_seen {
                continue;
            }
            let prices: Vec<f64> = held.levels().iter().map(|level| level.price).collect();
            assert!(
                prices.iter().all(|price| !price.is_nan()),
                "{context}: {side:?} {prices:?}"
            );
            assert!(
                prices
                    .windows(2)
                    .all(|pair| level_order(side, pair[0], pair[1]) == Ordering::Less),
                "{context}: {side:?} {prices:?}"
            );
        }
    }

    #[test]
    fn a_side_not_marked_is_sound_after_every_kind_of_change() {
        let mut draw = draws(0x9E37_79B9_7F4A_7C15);
        let (mut clean, mut marked) = (0, 0);
        for case in 0..400 {
            let nans = case % 2 == 1;
            let mut feed = Feed::new("TEST");
            for step in 0..60 {
                let price = |draw: &mut dyn FnMut(usize) -> usize| match draw(40) {
                    0 | 1 if nans => f64::NAN,
                    2 => f64::INFINITY,
                    3 => f64::NEG_INFINITY,
                    _ => 90.0 + draw(40) as f64 * 0.5,
                };
                let side = if draw(2) == 0 { Side::Buy } else { Side::Sell };
                let what = match draw(12) {
                    // At most 20 levels: the standard sort refuses a longer
                    // list that NaN leaves without an order.
                    0 => {
                        let mut levels = |count: usize| -> Vec<FeedBookLevel> {
                            (0..count)
                                .map(|_| FeedBookLevel::aggregate(price(&mut draw), 1.0))
                                .collect()
                        };
                        let (bids, asks) = (levels(1 + case % 20), levels(step % 20));
                        feed = Feed::from_levels("TEST", bids, asks);
                        "a snapshot"
                    }
                    1..=3 => {
                        let (price, quantity) = (price(&mut draw), draw(3) as f64);
                        feed.apply_book_update(&BookUpdate::new(1, side, price, 0.0, quantity));
                        "a level"
                    }
                    4 | 5 => {
                        let (price, quantity) = (price(&mut draw), draw(3) as f64);
                        feed.update_order_quantity(
                            1,
                            side,
                            price,
                            if draw(2) == 0 { "a" } else { "b" },
                            quantity,
                        );
                        "an order"
                    }
                    6..=9 => {
                        let mut updates: Vec<BookUpdate> = (0..draw(12))
                            .map(|_| {
                                let side = if draw(2) == 0 { Side::Buy } else { Side::Sell };
                                let (price, quantity) = (price(&mut draw), draw(3) as f64);
                                BookUpdate::new(1, side, price, 0.0, quantity)
                            })
                            .collect();
                        match draw(3) {
                            0 => updates.sort_by(|a, b| a.price.total_cmp(&b.price)),
                            1 => updates.sort_by(|a, b| b.price.total_cmp(&a.price)),
                            _ => {}
                        }
                        feed.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(
                            1, updates,
                        ));
                        "a batch"
                    }
                    10 => {
                        feed.set_max_book_depth_bps([None, Some(50.0), Some(500.0)][draw(3)]);
                        "a depth cap"
                    }
                    _ => {
                        let price = price(&mut draw);
                        feed.remove_stale_orders(1, CrossingEvidence::Trade { price });
                        "stale orders"
                    }
                };
                assert_sound(&feed, what);
                for held in [&feed.buy_book.levels, &feed.sell_book.levels] {
                    match held.nan_price_seen {
                        true => marked += 1,
                        false => clean += 1,
                    }
                }
            }
        }
        assert!(
            clean > 10_000 && marked > 2_000,
            "{clean} clean, {marked} marked"
        );
    }

    /// Each place in this crate that takes a side mutably, on a side with no
    /// NaN price, changing it: the side is still known to hold none.
    #[test]
    fn each_access_that_brings_no_nan_leaves_a_side_unmarked() {
        type Change = Box<dyn Fn(&mut Feed)>;
        let set = |side, price, quantity| BookUpdate::new(1, side, price, 0.0, quantity);
        let mut cases: Vec<(String, Side, Change)> = Vec::new();
        for (side, price) in [(Side::Buy, 98.0), (Side::Sell, 103.0)] {
            cases.push((
                "stale orders".to_owned(),
                side,
                Box::new(move |feed: &mut Feed| {
                    feed.remove_stale_orders(1, CrossingEvidence::Trade { price });
                }),
            ));
        }
        for (side, other, best, away) in [
            (Side::Buy, Side::Sell, 100.0, -1.0),
            (Side::Sell, Side::Buy, 101.0, 1.0),
        ] {
            cases.push((
                "a level".to_owned(),
                side,
                Box::new(move |feed: &mut Feed| {
                    feed.apply_book_update(&set(side, best + away * 0.25, 1.0))
                }),
            ));
            cases.push((
                "an order".to_owned(),
                side,
                Box::new(move |feed: &mut Feed| {
                    feed.update_order_quantity(1, side, best + away * 0.25, "a", 1.0);
                }),
            ));
            cases.push((
                "the depth cap".to_owned(),
                side,
                Box::new(|feed: &mut Feed| feed.set_max_book_depth_bps(Some(100.0))),
            ));
            for reversed in [false, true] {
                for between in [false, true] {
                    let mut listed: Vec<BookUpdate> = (0..4)
                        .map(|i| set(side, best + away * (0.25 + f64::from(i)), 1.0))
                        .collect();
                    if reversed {
                        listed.reverse();
                    }
                    if between {
                        // Nothing rests at 500 on the other side.
                        listed = listed
                            .into_iter()
                            .flat_map(|update| [update, set(other, 500.0, 0.0)])
                            .collect();
                    }
                    let batch = MultiLevelBookUpdate::new(1, listed);
                    cases.push((
                        format!("a batch, reversed {reversed}, the other side between {between}"),
                        side,
                        Box::new(move |feed: &mut Feed| {
                            feed.apply_multi_level_book_update(&mut batch.clone())
                        }),
                    ));
                }
            }
        }
        for (what, side, change) in cases {
            let mut feed =
                Feed::from_levels("TEST", ladder(30, 100.0, -0.5), ladder(30, 101.0, 0.5));
            let before = feed.clone();
            change(&mut feed);
            let of = |feed: &Feed| match side {
                Side::Buy => feed.buy_book().levels().clone(),
                Side::Sell => feed.sell_book().levels().clone(),
            };
            assert!(
                of(&feed) != of(&before),
                "{side:?}, {what}: nothing changed"
            );
            assert!(!feed.buy_book.levels.nan_price_seen, "{side:?}, {what}");
            assert!(!feed.sell_book.levels.nan_price_seen, "{side:?}, {what}");
        }
    }

    #[test]
    fn an_access_that_says_nothing_marks_the_side_until_it_is_built_anew() {
        let mut side = SideLevels::new(ladder(30, 101.0, 0.5));
        assert!(!side.nan_price_seen && side.tail_within_depth(100.5, 10_000.0));
        side.levels_mut();
        assert!(side.nan_price_seen && !side.tail_within_depth(100.5, 10_000.0));
        side.levels_mut_noting(false);
        assert!(side.nan_price_seen, "cleared by a later access");
        assert!(
            side == SideLevels::new(ladder(30, 101.0, 0.5)),
            "the mark is no part of the book"
        );
    }

    /// A cap applied against the search it stands in for, on the very ring it
    /// searches: what a search finds among NaN prices depends on where the
    /// ring is split.
    #[test]
    fn a_depth_cap_keeps_what_searching_the_side_keeps() {
        let mut draw = draws(0x2545_F491_4F6C_DD1D);
        let (mut answered, mut cut, mut wrapped) = (0, 0, 0);
        for case in 0..6_000 {
            let sizes = [0, 1, 2, 19, 20, 21, 22, 60, 400];
            let step = [0.01, 0.1, 5.0][draw(3)];
            // Down to where a midpoint is not a normal number.
            let scale = if draw(8) == 0 { 1e-312 } else { 1.0 };
            let crossed = if draw(12) == 0 { -3.0 } else { 0.5 };
            let mut side = |best: f64, step: f64| {
                let mut levels = ladder(sizes[draw(sizes.len())], best, step);
                levels.iter_mut().for_each(|level| level.price *= scale);
                let ahead = draw(5);
                if let Some(last) = levels.last_mut()
                    && draw(6) == 0
                {
                    last.price = step.signum() * f64::INFINITY;
                }
                if draw(4) == 0 && !levels.is_empty() {
                    let at = [0, levels.len() / 2, levels.len() - 1][draw(3)];
                    levels[at].price = f64::NAN;
                }
                // Straight into the ring, past the sort that a long list with
                // a NaN price in it can make panic.
                let mut held = SideLevels::new(levels);
                for i in 1..=ahead {
                    let price = (best - step * i as f64) * scale;
                    held.levels_mut_noting(false)
                        .push_front(FeedBookLevel::aggregate(price, 1.0));
                }
                held
            };
            let mut feed = Feed::new("TEST");
            feed.buy_book.levels = side(1_000.0, -step);
            feed.sell_book.levels = side(1_000.0 + crossed + 10.0 * step, step);
            let max_bps = [0.0, 1.0, 50.0, 200.0, 1e4, 1e9, f64::INFINITY, f64::NAN][draw(8)];

            let bits = |held: &SideLevels, keep: usize| -> Vec<u64> {
                held.levels()
                    .iter()
                    .take(keep)
                    .map(|level| level.price.to_bits())
                    .collect()
            };
            let (buy, sell) = (&feed.buy_book.levels, &feed.sell_book.levels);
            let midpoint = match (buy.levels().front(), sell.levels().front()) {
                (Some(bid), Some(ask)) if !(bid.price > ask.price) => {
                    Some((bid.price + ask.price) / 2.0)
                }
                _ => None,
            }
            .filter(|midpoint| midpoint.is_finite() && *midpoint > 0.0);
            let expected = [buy, sell].map(|held| {
                let len = held.levels().len();
                let keep = midpoint.map_or(len, |midpoint| {
                    retained_level_count(held.levels(), midpoint, max_bps)
                });
                bits(held, keep)
            });
            if let Some(midpoint) = midpoint {
                for held in [buy, sell] {
                    let within = held.tail_within_depth(midpoint, max_bps);
                    let has_nan = held.levels().iter().any(|level| level.price.is_nan());
                    assert!(!within || (midpoint.is_normal() && !has_nan), "case {case}");
                    answered += usize::from(within && held.levels().len() > MIN_RETAINED_LEVELS);
                    wrapped += usize::from(!held.levels().as_slices().1.is_empty());
                }
                assert!(
                    scale == 1.0 || !midpoint.is_normal(),
                    "case {case}: {midpoint:e}"
                );
            }
            let held = [buy.levels().len(), sell.levels().len()];
            feed.set_max_book_depth_bps(Some(max_bps));
            let kept =
                [&feed.buy_book.levels, &feed.sell_book.levels].map(|held| bits(held, usize::MAX));
            assert_eq!(
                kept, expected,
                "case {case}: {max_bps} bps about {midpoint:?}"
            );
            cut += usize::from(held != [kept[0].len(), kept[1].len()]);
        }
        assert!(
            answered > 300 && cut > 300 && wrapped > 1_000,
            "{answered} {cut} {wrapped}"
        );
    }

    /// `Debug` prints what its derive did before the mark was added, which is
    /// what this struct of the same name and fields derives.
    #[test]
    fn debug_output_does_not_show_the_mark() {
        mod before {
            use super::*;

            #[allow(dead_code)]
            #[derive(Debug)]
            pub struct SideLevels {
                pub levels: Arc<VecDeque<FeedBookLevel>>,
                pub aggregate: RefCell<Option<Arc<Vec<AggregateBookLevel>>>>,
            }
        }
        #[track_caller]
        fn assert_same(side: &SideLevels, shadow: &before::SideLevels) {
            assert_eq!(format!("{side:?}"), format!("{shadow:?}"));
            assert_eq!(format!("{side:#?}"), format!("{shadow:#?}"));
        }
        let mut side = SideLevels::new(ladder(3, 101.0, 0.5));
        side.levels_mut();
        let shadow = before::SideLevels {
            levels: Arc::clone(&side.levels),
            aggregate: RefCell::new(None),
        };
        assert_same(&side, &shadow);
        *shadow.aggregate.borrow_mut() = Some(side.aggregate());
        assert_same(&side, &shadow);
        let _held = (side.aggregate.borrow_mut(), shadow.aggregate.borrow_mut());
        assert_same(&side, &shadow);
    }

    #[cfg(feature = "profiling")]
    #[test]
    fn trims_the_last_level_answers_are_counted() {
        let before = crate::depth_trim_counts();
        let mut feed = Feed::from_levels("TEST", ladder(30, 100.0, -0.01), ladder(30, 101.0, 5.0));
        feed.set_max_book_depth_bps(Some(200.0));
        let after = crate::depth_trim_counts();
        assert_eq!(
            (after.eligible - before.eligible, after.hits - before.hits),
            (2, 1)
        );
        // Down to the fewest a side keeps, the asks have none to lose.
        assert_eq!(feed.sell_book().levels().len(), MIN_RETAINED_LEVELS);
        feed.set_max_book_depth_bps(Some(200.0));
        let again = crate::depth_trim_counts();
        assert_eq!(
            (again.eligible - after.eligible, again.hits - after.hits),
            (1, 1)
        );
    }
}
