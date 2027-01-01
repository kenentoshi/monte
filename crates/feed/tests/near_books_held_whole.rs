//! What puts a book kept near back in order whole, where the module's own
//! tests do not go: a level with a curve, an order named, a level that names
//! or counts its orders, a level no ring reaches, and other settings.
//!
//! Each case builds one snapshot twice, keeps one of the two near, and gives
//! both the same changes. What is held whole is the whole book: once it is no
//! longer kept near the two are equal, with their curves, orders and counts.

use monte_core::Side;
use monte_feed::{
    BookCurves, BookOrder, BookUpdate, CurveRange, Feed, FeedBookLevel, LevelCurve,
    MultiLevelBookUpdate, NearBook, OrderBookUpdate,
};

const NEAR: NearBook = NearBook {
    levels: 64,
    price_decimals: 1,
};

/// A price by its tenths, the very number the venue's text parses to.
fn at(tenths: i64) -> f64 {
    tenths as f64 / 10.0
}

/// A level far down the bids: past the 64 kept in order, inside the cap.
const FAR: i64 = 999_800;

fn side(from: i64, by: i64) -> Vec<FeedBookLevel> {
    (0..300)
        .map(|k| FeedBookLevel::aggregate(at(from + by * k), 1.0 + k as f64))
        .collect()
}

/// 300 levels a side, a tenth apart: bids from 100,000.0, asks from 100,000.1.
fn book(bids: Vec<FeedBookLevel>, curves: Option<&BookCurves>) -> Feed {
    Feed::from_levels("X.Y", bids, side(1_000_001, 1))
        .with_curves(curves)
        .with_max_book_depth_bps(Some(500.0))
}

fn bids() -> Vec<FeedBookLevel> {
    side(1_000_000, -1)
}

/// `whole`, and the same book kept near.
fn pair(whole: Feed) -> (Feed, Feed) {
    let mut near = whole.clone();
    near.set_near_book(Some(NEAR));
    (near, whole)
}

/// Kept near, with levels apart from the ones in order.
#[track_caller]
fn assert_apart(near: &Feed, whole: &Feed) {
    assert!(!near.near_book_suspended());
    let (shown, all) = (near.buy_book().levels(), whole.buy_book().levels());
    assert!(shown.len() < all.len(), "{} of {}", shown.len(), all.len());
}

/// The side is in order whole again, and it is the whole book.
#[track_caller]
fn assert_held_whole(mut near: Feed, whole: &Feed) {
    assert!(near.near_book_suspended(), "still kept near");
    assert_eq!(near.buy_book().levels(), whole.buy_book().levels());
    near.set_near_book(None);
    assert_eq!(near.buy_book(), whole.buy_book());
    assert_eq!(near.sell_book(), whole.sell_book());
}

fn buy(tenths: i64, quantity: f64) -> BookUpdate {
    BookUpdate::new(1, Side::Buy, at(tenths), 0.0, quantity)
}

fn curve(tenths: i64) -> CurveRange {
    CurveRange::new(at(tenths + 1), at(tenths))
}

#[test]
fn a_level_set_with_a_curve_holds_its_side_whole() {
    let (mut near, mut whole) = pair(book(bids(), None));
    assert_apart(&near, &whole);
    let update = buy(FAR, 5.0).with_curve(Some(curve(FAR)));
    let gone = [&mut near, &mut whole].map(|feed| feed.apply_book_update_uncrossed(&update));
    assert_eq!(gone[0], gone[1]);
    assert_eq!(near.buy_book().curves().get(at(FAR)), Some(curve(FAR)));
    assert_held_whole(near, &whole);
}

#[test]
fn a_batch_with_a_curve_holds_its_side_whole() {
    let (mut near, mut whole) = pair(book(bids(), None));
    assert_apart(&near, &whole);
    // The curve is on a level kept in order; the other one is far.
    let batch = MultiLevelBookUpdate::new(
        1,
        vec![
            buy(999_995, 5.0).with_curve(Some(curve(999_995))),
            buy(FAR, 6.0),
        ],
    );
    let gone = [&mut near, &mut whole]
        .map(|feed| feed.apply_multi_level_book_update_uncrossed(&mut batch.clone()));
    assert_eq!(gone[0], gone[1]);
    assert_eq!(
        near.buy_book().curves().get(at(999_995)),
        Some(curve(999_995))
    );
    assert_held_whole(near, &whole);
}

#[test]
fn a_snapshot_with_a_curve_is_held_whole() {
    let curves = BookCurves {
        bids: vec![LevelCurve {
            price: at(FAR),
            curve: curve(FAR),
        }],
        asks: Vec::new(),
    };
    let (mut near, mut whole) = pair(book(bids(), Some(&curves)));
    assert!(near.near_book_suspended());
    // The side without one is kept near all the same.
    assert!(near.sell_book().levels().len() < whole.sell_book().levels().len());
    let update = buy(FAR - 1, 0.0);
    let gone = [&mut near, &mut whole].map(|feed| feed.apply_book_update_uncrossed(&update));
    assert_eq!(gone[0], gone[1]);
    assert_eq!(near.buy_book().curves().get(at(FAR)), Some(curve(FAR)));
    assert_held_whole(near, &whole);
}

#[test]
fn an_order_named_on_a_far_level_holds_its_side_whole() {
    let (mut near, mut whole) = pair(book(bids(), None));
    assert_apart(&near, &whole);
    let told = [&mut near, &mut whole]
        .map(|feed| feed.update_order_quantity(1, Side::Buy, at(FAR), "a", 5.0));
    assert_eq!(told[0], told[1]);
    // The level held 201 before: the book read it, wherever it kept it.
    assert_eq!(told[0].book_update.qty_before, 201.0);
    assert_held_whole(near.clone(), &whole);

    // The same order, moved to the next level that far out.
    let moved = OrderBookUpdate::new(buy(FAR - 100, 5.0), "a", 5.0)
        .with_previous_order_location(Side::Buy, at(FAR));
    for feed in [&mut near, &mut whole] {
        feed.apply_order_book_update(&moved);
    }
    assert_held_whole(near, &whole);
}

#[test]
fn an_order_moved_between_far_levels_holds_its_side_whole() {
    let (mut near, mut whole) = pair(book(bids(), None));
    assert_apart(&near, &whole);
    let moved = OrderBookUpdate::new(buy(FAR - 100, 5.0), "a", 5.0)
        .with_previous_order_location(Side::Buy, at(FAR));
    for feed in [&mut near, &mut whole] {
        feed.apply_order_book_update(&moved);
    }
    assert_held_whole(near, &whole);
}

/// A snapshot whose 120th bid is `level` for its price and quantity.
fn with_the_120th(level: impl Fn(FeedBookLevel) -> FeedBookLevel) -> Vec<FeedBookLevel> {
    let mut bids = bids();
    bids[119] = level(bids[119].clone());
    bids
}

#[test]
fn a_far_level_that_counts_its_orders_is_held_whole_with_its_count() {
    let bids = with_the_120th(|level| level.with_order_count(Some(3)));
    let (mut near, mut whole) = pair(book(bids, None));
    assert!(near.near_book_suspended());
    assert_eq!(near.buy_book().levels()[119].order_count, Some(3));
    let update = buy(FAR, 5.0);
    let gone = [&mut near, &mut whole].map(|feed| feed.apply_book_update_uncrossed(&update));
    assert_eq!(gone[0], gone[1]);
    assert_eq!(near.buy_book().levels()[119].order_count, Some(3));
    assert_held_whole(near, &whole);
}

#[test]
fn a_far_level_that_names_its_order_is_held_whole_with_it() {
    let named = |level: FeedBookLevel| {
        FeedBookLevel::new(level.price, vec![BookOrder::new("a", level.quantity())])
    };
    let (mut near, mut whole) = pair(book(with_the_120th(named), None));
    assert!(near.near_book_suspended());
    let update = buy(FAR, 5.0);
    let gone = [&mut near, &mut whole].map(|feed| feed.apply_book_update_uncrossed(&update));
    assert_eq!(gone[0], gone[1]);
    let level = &near.buy_book().levels()[119];
    assert_eq!(level.orders(), [BookOrder::new("a", 120.0)]);
    assert_held_whole(near, &whole);
}

/// Taken over from the last book, a snapshot's far levels are looked at as
/// they are moved, a few at each change: until the one that counts its orders
/// is reached, the side is kept near.
#[test]
fn a_far_level_that_counts_its_orders_is_held_whole_when_it_is_reached() {
    let (mut last, _) = pair(book(bids(), None));
    let mut counted = bids();
    counted[299] = counted[299].clone().with_order_count(Some(3));
    let mut whole = book(counted, None);
    // 700 more bids than a change moves lie before it.
    let deeper: Vec<_> = (0..700)
        .map(|k| FeedBookLevel::aggregate(at(1_000_700 - k), 1.0))
        .chain(whole.buy_book().levels().iter().cloned())
        .collect();
    whole =
        Feed::from_levels("X.Y", deeper, side(1_000_701, 1)).with_max_book_depth_bps(Some(500.0));
    let mut near = whole.clone().keeping_near_book_of(&mut last);
    assert_apart(&near, &whole);
    let mut changes = 0;
    while !near.near_book_suspended() {
        changes += 1;
        assert!(changes < 10, "never reached");
        assert_eq!(near.buy_book().quantity_at(at(999_701)), 300.0);
        let update = buy(1_000_700, 1.0 + f64::from(changes));
        let gone = [&mut near, &mut whole].map(|feed| feed.apply_book_update_uncrossed(&update));
        assert_eq!(gone[0], gone[1]);
    }
    assert!(changes > 1, "reached by the first change");
    assert_eq!(near.buy_book().levels()[999].order_count, Some(3));
    assert_held_whole(near, &whole);
}

/// A new level better than every one in the ring and too far from its last
/// one: neither past the ring's end, where it would wait for a trim, nor
/// within the ring's reach. No depth cap, so that nothing is trimmed.
#[test]
fn a_new_level_the_ring_does_not_reach_holds_the_side_whole() {
    let whole = Feed::from_levels("X.Y", bids(), side(1_006_000, 1));
    let (mut near, mut whole) = pair(whole);
    // In order are the 64 best, 99,993.7 to 100,000.0; in the ring the rest,
    // down to 99,970.1.
    assert_eq!(near.buy_book().levels().len(), 64);
    let mut set = |near: &mut Feed, tenths: i64, quantity: f64| {
        let update = buy(tenths, quantity);
        let gone = [&mut *near, &mut whole].map(|feed| feed.apply_book_update_uncrossed(&update));
        assert_eq!(gone[0], gone[1]);
    };
    for k in 0..64 {
        set(&mut near, 1_005_000 + k, 1.0);
    }
    for k in 0..64 {
        set(&mut near, 999_937 + k, 0.0);
    }
    // In order are now 100,500.0 to 100,506.3 alone.
    assert!(
        !near.near_book_suspended(),
        "held whole before the level is set"
    );
    assert_eq!(near.buy_book().levels().len(), 64);
    assert_eq!(near.buy_book().levels()[63].price, at(1_005_000));
    set(&mut near, 1_004_000, 2.0);
    assert_eq!(near.buy_book().quantity_at(at(1_004_000)), 2.0);
    assert_held_whole(near, &whole);
}

/// Other settings take the book as it is, whole or not, and lose nothing.
#[test]
fn other_settings_keep_the_same_book() {
    let (mut near, mut whole) = pair(book(bids(), None));
    let mut change = |near: &mut Feed, k: i64| {
        // In order and far, set and emptied, on both sides.
        let tenths = 999_999 - 13 * k;
        let quantity = (k % 3) as f64;
        let updates = vec![
            buy(tenths, quantity),
            BookUpdate::new(1, Side::Sell, at(1_000_002 + 13 * k), 0.0, quantity),
        ];
        let batch = MultiLevelBookUpdate::new(1, updates);
        let gone = [&mut *near, &mut whole]
            .map(|feed| feed.apply_multi_level_book_update_uncrossed(&mut batch.clone()));
        assert_eq!(gone[0], gone[1]);
        for (shown, all) in [
            (near.buy_book().levels(), whole.buy_book().levels()),
            (near.sell_book().levels(), whole.sell_book().levels()),
        ] {
            assert!(shown.iter().eq(all.iter().take(shown.len())), "change {k}");
        }
        near.buy_book()
            .levels()
            .len()
            .min(near.sell_book().levels().len())
    };
    for k in 0..20 {
        assert!(change(&mut near, k) >= NEAR.levels / 2);
    }
    let wider = NearBook {
        levels: 128,
        ..NEAR
    };
    near.set_near_book(Some(wider));
    assert_eq!(near.near_book(), Some(wider));
    for k in 0..20 {
        assert!(change(&mut near, 20 - k) >= wider.levels / 2);
    }
    near.set_near_book(None);
    assert_eq!(near.near_book(), None);
    assert_eq!(near.buy_book(), whole.buy_book());
    assert_eq!(near.sell_book(), whole.sell_book());
}
