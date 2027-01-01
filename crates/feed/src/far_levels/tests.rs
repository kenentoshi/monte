use super::*;
use crate::{BookUpdate, CrossingEvidence, Feed, MultiLevelBookUpdate, TradeUpdate};
use monte_core::Side;

fn draws(mut state: u64) -> impl FnMut(usize) -> usize {
    move |below| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    }
}

const NEAR: NearBook = NearBook {
    levels: 64,
    price_decimals: 1,
};

/// What `near` shows is the whole book's first levels, never fewer than
/// half of what it was asked to keep while the book has them.
#[track_caller]
fn assert_first_levels(near: &Feed, whole: &Feed, context: &str) {
    let sides = [
        (near.buy_book().levels(), whole.buy_book().levels()),
        (near.sell_book().levels(), whole.sell_book().levels()),
    ];
    for (shown, all) in sides {
        assert!(
            shown.len() >= all.len().min(NEAR.levels / 2),
            "{context}: {} of {}",
            shown.len(),
            all.len()
        );
        assert!(
            shown.len() <= all.len(),
            "{context}: {} of {}",
            shown.len(),
            all.len()
        );
        for (a, b) in shown.iter().zip(all) {
            let bits = |level: &FeedBookLevel| (level.price.to_bits(), level.quantity.to_bits());
            assert_eq!(bits(a), bits(b), "{context}");
        }
    }
    assert_eq!(near.is_valid(), whole.is_valid(), "{context}");
}

/// Each of `prices` reads the same from both books, bit for bit.
#[track_caller]
fn assert_same_at(near: &Feed, whole: &Feed, prices: impl IntoIterator<Item = f64>, context: &str) {
    for price in prices {
        for (a, b) in [
            (
                near.buy_book().quantity_at(price),
                whole.buy_book().quantity_at(price),
            ),
            (
                near.sell_book().quantity_at(price),
                whole.sell_book().quantity_at(price),
            ),
        ] {
            assert_eq!(a.to_bits(), b.to_bits(), "{context}: at {price}");
        }
    }
}

/// Every level the whole book holds, and every step from `low` to `high`
/// tenths, read the same from both.
#[track_caller]
fn assert_same_everywhere(near: &Feed, whole: &Feed, low: i64, high: i64, context: &str) {
    let levels = whole
        .buy_book()
        .levels()
        .iter()
        .chain(whole.sell_book().levels());
    assert_same_at(near, whole, levels.map(|level| level.price), context);
    assert_same_at(
        near,
        whole,
        (low..=high).map(|step| step as f64 / 10.0),
        context,
    );
}

fn set_per_drain(feed: &mut Feed, levels: usize) {
    for far in [feed.buy_book.far.as_mut(), feed.sell_book.far.as_mut()]
        .into_iter()
        .flatten()
    {
        far.set_per_drain(levels);
    }
}

/// Both books alike, for the same changes: one kept near, levels past its
/// first ones moved `per_drain` at a time after each snapshot.
fn random_run(seed: u64) {
    let per_drain = [DRAIN_LEVELS, 1, 3, 17, 64][(seed % 5) as usize];
    let mut draw = draws(0x9E37_79B9_7F4A_7C15 ^ (seed << 17));
    let (mut apart, mut suspended, mut removed, mut trimmed) = (0, 0, 0, 0);
    let (mut waiting, mut snapshots_waiting, mut drained, mut read_all) = (0, 0, 0, 0);
    for case in 0..160 {
        let cap = [Some(100.0), Some(200.0), None][case % 3];
        let odd = case % 4 == 3;
        let snapshot = |draw: &mut dyn FnMut(usize) -> usize, centre: i64| {
            let levels = |side: i64, draw: &mut dyn FnMut(usize) -> usize| -> Vec<FeedBookLevel> {
                let mut levels = Vec::new();
                for k in 1..1_500 {
                    if draw(3) > 0 {
                        levels.push(FeedBookLevel::aggregate(
                            (centre + side * k) as f64 / 10.0,
                            1.0 + draw(9) as f64,
                        ));
                    }
                }
                levels
            };
            let (bids, asks) = (levels(-1, draw), levels(1, draw));
            Feed::from_levels("X.Y", bids, asks).with_max_book_depth_bps(cap)
        };
        let mut centre = 60_000i64;
        let mut whole = snapshot(&mut draw, centre);
        let mut near = whole.clone();
        near.set_near_book(Some(NEAR));
        set_per_drain(&mut near, per_drain);
        assert_first_levels(&near, &whole, "a snapshot");
        for step in 0..250 {
            centre += draw(41) as i64 - 20 + if draw(40) == 0 { 300 } else { 0 };
            let change = |draw: &mut dyn FnMut(usize) -> usize| {
                let side = if draw(2) == 0 { Side::Buy } else { Side::Sell };
                // The last is past any cap, and past the ring.
                let reach = [4, 60, 1_400, 50_000][draw(4)];
                let away = draw(reach) as i64 + 1 - i64::from(draw(30) == 0) * 8;
                let price = match side {
                    Side::Buy => centre - away,
                    Side::Sell => centre + away,
                } as f64
                    / 10.0;
                let price = match draw(4_000) {
                    0 if odd => price + 0.03,
                    _ => price,
                };
                BookUpdate::new(1, side, price, 0.0, draw(3) as f64)
            };
            let held = whole.buy_book().levels().len() + whole.sell_book().levels().len();
            let was_suspended = near.near_book_suspended();
            let pending_before = near.near_book_pending();
            let removed_before = removed;
            let what = match draw(12) {
                0..=2 => {
                    let one = change(&mut draw);
                    let gone = [
                        near.apply_book_update_uncrossed(&one),
                        whole.apply_book_update_uncrossed(&one),
                    ];
                    removed += usize::from(gone[1].is_some());
                    assert_eq!(gone[0], gone[1], "case {case} step {step}");
                    "a level"
                }
                3..=9 => {
                    let count = [3, 40, 600][draw(3)];
                    let mut batch: Vec<BookUpdate> =
                        (0..count).map(|_| change(&mut draw)).collect();
                    // One price once a side, as a venue lists them, but for a batch left as drawn.
                    let shape = draw(8);
                    if shape > 0 && batch.iter().all(|update| !update.price.is_nan()) {
                        let key = |update: &BookUpdate| {
                            (update.side == Side::Sell, update.price.to_bits())
                        };
                        batch.sort_by_key(key);
                        batch.dedup_by_key(|update| key(update));
                        if shape > 4 {
                            batch.reverse();
                        }
                        if shape == 3 {
                            // Both sides mixed, each still in order.
                            let (bids, asks): (Vec<_>, Vec<_>) =
                                batch.into_iter().partition(|u| u.side == Side::Buy);
                            let (mut bids, mut asks) = (bids.into_iter(), asks.into_iter());
                            batch = Vec::new();
                            loop {
                                let pair = (bids.next(), asks.next());
                                if pair == (None, None) {
                                    break;
                                }
                                batch.extend(pair.0.into_iter().chain(pair.1));
                            }
                        }
                    }
                    let mut batches = [(); 2].map(|()| MultiLevelBookUpdate::new(1, batch.clone()));
                    let gone = [
                        near.apply_multi_level_book_update_uncrossed(&mut batches[0]),
                        whole.apply_multi_level_book_update_uncrossed(&mut batches[1]),
                    ];
                    assert_eq!(
                        batches[0], batches[1],
                        "earlier quantities, case {case} step {step}"
                    );
                    removed += gone[1].len();
                    assert_eq!(gone[0], gone[1], "case {case} step {step}");
                    "a batch"
                }
                10 => {
                    let side = if draw(2) == 0 { Side::Buy } else { Side::Sell };
                    let through = [0, 5, 500][draw(3)];
                    let price =
                        (centre + if side == Side::Buy { through } else { -through }) as f64 / 10.0;
                    let trade = TradeUpdate::new(1, side, price, 1.0);
                    assert_eq!(
                        near.apply_trade_impact(&trade),
                        whole.apply_trade_impact(&trade)
                    );
                    "a trade"
                }
                _ if draw(3) == 0 => {
                    snapshots_waiting += usize::from(pending_before > 0);
                    whole = snapshot(&mut draw, centre);
                    near = whole.clone().keeping_near_book_of(&mut near);
                    "a snapshot"
                }
                _ => {
                    let price = (centre + draw(21) as i64 - 10) as f64 / 10.0;
                    let evidence = CrossingEvidence::Trade { price };
                    assert_eq!(
                        near.remove_stale_orders(1, evidence),
                        whole.remove_stale_orders(1, evidence)
                    );
                    "stale orders"
                }
            };
            let context = format!("case {case} step {step}: {what}");
            // Only what reaches past the levels in order, or a price off the
            // grid, puts a capped side back whole.
            let cause = odd
                || cap.is_none()
                || removed > removed_before
                || what == "a trade"
                || what == "stale orders";
            assert!(
                cause || was_suspended || !near.near_book_suspended(),
                "{context}: held whole for no reason"
            );
            assert_first_levels(&near, &whole, &context);
            let pending = near.near_book_pending();
            drained += usize::from(pending_before > 0 && pending == 0 && what != "a snapshot");
            let now = whole.buy_book().levels().len() + whole.sell_book().levels().len();
            trimmed += usize::from(now + 20 < held);
            let shown = near.buy_book().levels().len() + near.sell_book().levels().len();
            apart += usize::from(shown < now);
            suspended += usize::from(near.near_book_suspended());
            waiting += usize::from(pending > 0);
            let probes: Vec<f64> = (0..4)
                .map(|_| (centre + draw(2_400) as i64 - 1_200) as f64 / 10.0)
                .collect();
            assert_same_at(&near, &whole, probes, &context);
            if pending > 0 && step % 5 == 0 {
                read_all += 1;
                assert_same_everywhere(&near, &whole, centre - 1_500, centre + 1_500, &context);
            }
        }
        // Put back in order, it is the whole book.
        near.set_near_book(None);
        assert_eq!(near.buy_book(), whole.buy_book(), "case {case}");
        assert_eq!(near.sell_book(), whole.sell_book(), "case {case}");
    }
    assert!(
        apart > 10_000 && suspended > 100 && removed > 100 && trimmed > 20,
        "{apart} {suspended} {removed} {trimmed}"
    );
    // The base is there for a good share of the changes, moved to its end, and met by snapshots.
    assert!(waiting > 300 && read_all > 50, "{waiting} {read_all}");
    if per_drain >= 64 {
        assert!(drained > 20, "{drained}");
    } else {
        assert!(
            waiting > 3_000 && snapshots_waiting > 20,
            "{waiting} {snapshots_waiting}"
        );
    }
}

macro_rules! seeds {
    ($($name:ident = $seed:literal),* $(,)?) => {$(
        #[test]
        fn $name() {
            random_run($seed);
        }
    )*};
}

seeds!(
    the_levels_in_order_are_the_whole_book_s_first_after_every_change = 0,
    random_seed_01 = 1,
    random_seed_02 = 2,
    random_seed_03 = 3,
    random_seed_04 = 4,
    random_seed_05 = 5,
    random_seed_06 = 6,
    random_seed_07 = 7,
    random_seed_08 = 8,
    random_seed_09 = 9,
    random_seed_10 = 10,
    random_seed_11 = 11,
    random_seed_12 = 12,
    random_seed_13 = 13,
    random_seed_14 = 14,
    random_seed_15 = 15,
    random_seed_16 = 16,
    random_seed_17 = 17,
    random_seed_18 = 18,
    random_seed_19 = 19,
    random_seed_20 = 20,
    random_seed_21 = 21,
    random_seed_22 = 22,
    random_seed_23 = 23,
    random_seed_24 = 24,
);

/// A side of `count` levels from `from` tenths, `by` tenths apart; `quantity`
/// says each one's.
fn side(from: i64, by: i64, count: i64, quantity: impl Fn(i64) -> f64) -> Vec<FeedBookLevel> {
    (0..count)
        .map(|k| FeedBookLevel::aggregate((from + by * k) as f64 / 10.0, quantity(k)))
        .collect()
}

/// A snapshot of 300 levels a side, two tenths apart, taken in by a feed kept
/// near that moves `per_drain` levels a change.
fn kept_near(whole: &Feed, per_drain: usize) -> Feed {
    let mut seeded = whole.clone();
    seeded.set_near_book(Some(NEAR));
    set_per_drain(&mut seeded, per_drain);
    whole.clone().keeping_near_book_of(&mut seeded)
}

fn gapped(quantity: impl Fn(i64) -> f64 + Copy) -> Feed {
    Feed::from_levels(
        "X.Y",
        side(1_000_000, -2, 300, quantity),
        side(1_000_002, 2, 300, quantity),
    )
    .with_max_book_depth_bps(Some(500.0))
}

#[track_caller]
fn both(near: &mut Feed, whole: &mut Feed, updates: Vec<BookUpdate>, context: &str) {
    let mut batches = [(); 2].map(|()| MultiLevelBookUpdate::new(1, updates.clone()));
    let gone = [
        near.apply_multi_level_book_update_uncrossed(&mut batches[0]),
        whole.apply_multi_level_book_update_uncrossed(&mut batches[1]),
    ];
    assert_eq!(gone[0], gone[1], "{context}");
    assert_eq!(batches[0], batches[1], "earlier quantities: {context}");
    assert_first_levels(near, whole, context);
    assert_same_everywhere(near, whole, 999_000, 1_001_000, context);
}

fn buy(step: i64, quantity: f64) -> BookUpdate {
    BookUpdate::new(1, Side::Buy, step as f64 / 10.0, 0.0, quantity)
}

fn sell(step: i64, quantity: f64) -> BookUpdate {
    BookUpdate::new(1, Side::Sell, step as f64 / 10.0, 0.0, quantity)
}

#[test]
fn a_snapshot_s_far_levels_wait_in_place_and_read_and_change_as_a_whole_book_s() {
    let mut whole = gapped(|k| 1.0 + k as f64);
    let mut near = kept_near(&whole, 10);
    let far = 2 * (300 - NEAR.levels);
    assert_eq!(
        (
            near.buy_book().levels().len(),
            near.near_book_pending(),
            near.near_book_suspended()
        ),
        (NEAR.levels, far, false)
    );
    assert_first_levels(&near, &whole, "a snapshot");
    assert_same_everywhere(&near, &whole, 999_000, 1_001_000, "a snapshot");
    // The base's bids lie from 999_872 down to 999_402, every other step.
    // A level changed, one taken and set again, one set between two, each
    // where a drain is yet to reach, at a drain's edge, or just past it.
    both(
        &mut near,
        &mut whole,
        vec![buy(999_870, 7.5)],
        "a change of quantity",
    );
    assert_eq!(
        near.near_book_pending(),
        far - 20,
        "each side moved a drain"
    );
    for (k, (at, quantity)) in [
        (999_850, 0.0),
        (999_850, 3.25),
        (999_849, 2.0),
        (999_831, 4.0),
        (999_830, 0.0),
        (999_811, 1.5),
    ]
    .into_iter()
    .enumerate()
    {
        both(
            &mut near,
            &mut whole,
            vec![buy(at, quantity)],
            &format!("change {k} at {at}"),
        );
    }
    // The levels gone at a drain's edge: the next drains start and end on them.
    let edge = 999_872 - 2 * 10 * 8;
    both(
        &mut near,
        &mut whole,
        vec![buy(edge, 0.0), buy(edge - 2, 0.0), buy(edge - 20, 0.0)],
        "gone at an edge",
    );
    // A batch in book order and one the other way round, across what is in
    // order, the base, the gaps in it and past its end.
    let across: Vec<BookUpdate> = (0..120)
        .map(|k| buy(999_990 - 7 * k, (k % 4) as f64))
        .collect();
    both(&mut near, &mut whole, across, "in book order");
    let mut back: Vec<BookUpdate> = (0..120)
        .map(|k| sell(1_000_010 + 7 * k, ((k + 1) % 3) as f64))
        .collect();
    back.reverse();
    both(&mut near, &mut whole, back, "the other way round");
    // The first levels taken: the side is topped up from the ring and the base
    // together, in order.
    let sweep: Vec<BookUpdate> = (0..60).map(|k| buy(1_000_000 - 2 * k, 0.0)).collect();
    both(&mut near, &mut whole, sweep, "the first levels gone");
    assert!(
        near.near_book_pending() > 0,
        "topped up while the base waits"
    );
    let mut changes = 0;
    while near.near_book_pending() > 0 {
        changes += 1;
        both(
            &mut near,
            &mut whole,
            vec![sell(1_000_004 + 2 * (changes % 50), 1.0 + changes as f64)],
            "on to the end",
        );
        assert!(changes < 100, "the base is moved in time");
    }
    assert!(!near.near_book_suspended());
    near.set_near_book(None);
    assert_eq!(
        (near.buy_book(), near.sell_book()),
        (whole.buy_book(), whole.sell_book())
    );
}

#[test]
fn a_snapshot_before_the_base_is_moved_takes_the_new_book_alone() {
    let mut whole = gapped(|k| 1.0 + k as f64);
    let mut near = kept_near(&whole, 3);
    both(
        &mut near,
        &mut whole,
        vec![buy(999_870, 0.0), sell(1_000_200, 9.0)],
        "a change",
    );
    assert!(near.near_book_pending() > 0);
    // Further down, so that nothing of the last book is where this one is.
    let next = || {
        Feed::from_levels(
            "X.Y",
            side(999_999, -2, 280, |k| 2.0 + k as f64),
            side(1_000_003, 2, 280, |_| 5.0),
        )
        .with_max_book_depth_bps(Some(500.0))
    };
    whole = next();
    near = next().keeping_near_book_of(&mut near);
    assert_eq!(near.near_book_pending(), 2 * (280 - NEAR.levels));
    assert_first_levels(&near, &whole, "the second snapshot");
    assert_same_everywhere(&near, &whole, 999_000, 1_001_000, "the second snapshot");
    for k in 0..80 {
        both(
            &mut near,
            &mut whole,
            vec![
                buy(999_999 - 6 * k, (k % 3) as f64),
                sell(1_000_003 + 6 * k, (k % 2) as f64),
            ],
            &format!("change {k}"),
        );
    }
    assert_eq!(near.near_book_pending(), 0);
}

#[test]
fn trades_and_crossing_evidence_reach_into_the_base() {
    for at in [999_990, 999_700, 999_405] {
        let mut whole = gapped(|_| 1.0);
        let mut near = kept_near(&whole, 5);
        both(
            &mut near,
            &mut whole,
            vec![buy(999_869, 4.0)],
            "a level in a gap",
        );
        let evidence = CrossingEvidence::Trade {
            price: at as f64 / 10.0,
        };
        assert_eq!(
            near.remove_stale_orders(1, evidence),
            whole.remove_stale_orders(1, evidence),
            "evidence at {at}"
        );
        assert_first_levels(&near, &whole, "stale orders");
        assert_same_everywhere(&near, &whole, 999_000, 1_001_000, "stale orders");
        let mut whole = gapped(|_| 1.0);
        let mut near = kept_near(&whole, 5);
        let trade = TradeUpdate::new(1, Side::Buy, at as f64 / 10.0, 1.0);
        assert_eq!(
            near.apply_trade_impact(&trade),
            whole.apply_trade_impact(&trade),
            "a trade at {at}"
        );
        assert_first_levels(&near, &whole, "a trade");
        assert_same_everywhere(&near, &whole, 999_000, 1_001_000, "a trade");
    }
}

#[test]
fn a_nan_price_while_the_base_waits_holds_the_side_whole() {
    let whole = gapped(|_| 1.0);
    for batch in [false, true] {
        let mut near = kept_near(&whole, 4);
        let nan = BookUpdate::new(1, Side::Buy, f64::NAN, 0.0, 7.0);
        match batch {
            false => near.apply_book_update(&nan),
            true => near.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(
                1,
                vec![nan.clone()],
            )),
        }
        assert!(near.near_book_suspended() && near.near_book_pending() < 2 * (300 - NEAR.levels));
        assert!(
            near.buy_book().levels().len() >= 300 && near.sell_book().levels().len() == NEAR.levels
        );
        let again = whole.clone().keeping_near_book_of(&mut near);
        assert!(
            !again.near_book_suspended() && again.near_book_pending() == 2 * (300 - NEAR.levels)
        );
        assert_first_levels(&again, &whole, "a snapshot after a NaN price");
    }
}

/// A level of no quantity, or one off the grid, can wait in the base, where it
/// reads as in a whole book; it puts the side back whole once a drain reaches it.
#[test]
fn a_level_the_ring_cannot_hold_waits_in_the_base_until_a_drain_reaches_it() {
    for (k, odd) in [(70, 0.0), (200, 0.0), (299, 0.0), (120, 0.03)] {
        let price = |step: i64| step as f64 / 10.0;
        let mut bids = side(1_000_000, -2, 300, |_| 1.0);
        if odd == 0.0 {
            bids[k as usize].quantity = 0.0;
        } else {
            bids[k as usize].price = price(1_000_000 - 2 * k) - odd;
        }
        let mut whole = Feed::from_levels("X.Y", bids, side(1_000_002, 2, 300, |_| 1.0))
            .with_max_book_depth_bps(Some(500.0));
        let mut near = kept_near(&whole, 6);
        let at = whole.buy_book().levels()[k as usize].price;
        assert!(!near.near_book_suspended());
        assert_same_at(&near, &whole, [at, at - 0.1, at + 0.1], "waiting");
        let mut changes = 0;
        while !near.near_book_suspended() && near.near_book_pending() > 0 {
            changes += 1;
            both(
                &mut near,
                &mut whole,
                vec![sell(1_000_002 + 2 * (changes % 40), 2.0)],
                &format!("level {k}: change {changes}"),
            );
        }
        // Reached, or never past the first levels, it is where a whole book has it.
        assert!(near.near_book_suspended(), "level {k}");
        assert!(
            changes <= (k - NEAR.levels as i64 + 6) / 6 + 1,
            "level {k}: {changes} changes"
        );
        assert_same_at(&near, &whole, [at], "reached");
        let (shown, all) = (near.buy_book().levels(), whole.buy_book().levels());
        assert_eq!(shown.len(), all.len(), "level {k}: the side whole");
    }
}

/// The base is kept to the cap as the side's tail is, as the midpoint moves.
#[test]
fn the_base_is_trimmed_to_the_cap_as_the_book_moves() {
    // 9 basis points of 100_000 is the 900 levels' reach: the bids' furthest are past it once the book moves up.
    let book = || {
        Feed::from_levels(
            "X.Y",
            side(1_000_000, -1, 900, |_| 1.0),
            side(1_000_001, 1, 900, |_| 1.0),
        )
        .with_max_book_depth_bps(Some(9.0))
    };
    let mut whole = book();
    let mut near = kept_near(&whole, 2);
    let start = near.near_book_pending();
    assert!(start > 1_000, "{start}");
    // Up, so that the bids' furthest are past the cap, then down past where it started.
    for k in 0..40 {
        let up: Vec<BookUpdate> = (0..12)
            .map(|j| sell(1_000_001 + 12 * k + j, 0.0))
            .chain((0..12).map(|j| buy(1_000_001 + 12 * k + j, 3.0)))
            .collect();
        both(&mut near, &mut whole, up, &format!("up {k}"));
    }
    assert!(
        near.near_book_pending() + 2 * 40 * 2 < start,
        "the cap reached the base"
    );
    for k in 0..40 {
        let down: Vec<BookUpdate> = (0..24)
            .map(|j| buy(1_000_481 - 24 * k - j, 0.0))
            .chain((0..24).map(|j| sell(1_000_481 - 24 * k - j, 2.0)))
            .collect();
        both(&mut near, &mut whole, down, &format!("down {k}"));
    }
    near.set_near_book(None);
    assert_eq!(
        (near.buy_book(), near.sell_book()),
        (whole.buy_book(), whole.sell_book())
    );
}

#[test]
fn a_price_off_the_grid_or_a_side_too_wide_is_held_whole_until_a_snapshot() {
    let side = |from: f64, by: f64| -> Vec<FeedBookLevel> {
        (0..300)
            .map(|k| FeedBookLevel::aggregate((from + by * k as f64) / 10.0, 1.0))
            .collect()
    };
    let book = || Feed::from_levels("X.Y", side(1_000_000.0, -1.0), side(1_000_001.0, 1.0));
    let mut feed = book();
    feed.set_near_book(Some(NEAR));
    assert_eq!(
        (feed.buy_book().levels().len(), feed.near_book_suspended()),
        (NEAR.levels, false)
    );
    for price in [99_980.05, 10.0] {
        feed.apply_book_update(&BookUpdate::new(1, Side::Buy, price, 0.0, 2.0));
        assert!(feed.near_book_suspended());
        assert_eq!(feed.buy_book().levels().len(), 301);
        assert_eq!(feed.buy_book().quantity_at(price), 2.0);
        feed = book().keeping_near_book_of(&mut feed);
        assert_eq!(
            (feed.buy_book().levels().len(), feed.near_book_suspended()),
            (NEAR.levels, false)
        );
    }
    let wide = Feed::from_levels("X.Y", side(1_000_000.0, -3_000.0), side(1_000_001.0, 1.0));
    let mut wide = wide.keeping_near_book_of(&mut feed);
    assert!(wide.near_book_suspended());
    // A book that cannot be kept so takes none of the last one's levels.
    let mut kept = book().keeping_near_book_of(&mut wide);
    assert!(!kept.near_book_suspended());
    let mut nan = side(1_000_000.0, -1.0);
    nan.truncate(10);
    nan[9].price = f64::NAN;
    let nan = Feed::from_levels("X.Y", nan, side(1_000_001.0, 1.0)).keeping_near_book_of(&mut kept);
    assert!(nan.near_book_suspended());
    assert_eq!(
        (
            nan.buy_book().levels().len(),
            nan.sell_book().levels().len()
        ),
        (10, NEAR.levels)
    );
}

/// A NaN price has no place in a book, and a search for one ends at the first
/// level it looks at. Which one that is depends on how the side's ring lies:
/// two whole books of the same levels part over it. So nothing is promised of
/// one here but that the side is held whole, and starts over at a snapshot.
#[test]
fn a_nan_price_holds_the_side_whole_as_it_moves_even_a_whole_book() {
    let side = |from: i64, by: i64, n: i64| -> Vec<FeedBookLevel> {
        (0..n)
            .map(|k| FeedBookLevel::aggregate((from + by * k) as f64 / 10.0, 1.0))
            .collect()
    };
    let asks = || side(1_000_001, 1, 300);
    let whole = Feed::from_levels("X.Y", side(1_000_000, -1, 300), asks());
    // The same levels, the best ten set one by one ahead of the rest.
    let mut other = Feed::from_levels("X.Y", side(999_990, -1, 290), asks());
    for k in (0..10).rev() {
        other.apply_book_update(&BookUpdate::new(
            1,
            Side::Buy,
            (1_000_000 - k) as f64 / 10.0,
            0.0,
            1.0,
        ));
    }
    assert_eq!(whole.buy_book(), other.buy_book());
    let nan = BookUpdate::new(1, Side::Buy, f64::NAN, 0.0, 7.0);
    let mut one = whole.clone();
    one.apply_book_update(&nan);
    other.apply_book_update(&nan);
    assert!(
        one.buy_book() != other.buy_book(),
        "upstream's search has changed: say more of NaN here"
    );
    for batch in [false, true] {
        let mut near = whole.clone();
        near.set_near_book(Some(NEAR));
        assert!(!near.near_book_suspended() && near.buy_book().levels().len() == NEAR.levels);
        match batch {
            false => near.apply_book_update(&nan),
            true => near.apply_multi_level_book_update(&mut MultiLevelBookUpdate::new(
                1,
                vec![nan.clone()],
            )),
        }
        assert!(near.near_book_suspended());
        assert!(
            near.buy_book().levels().len() >= 300 && near.sell_book().levels().len() == NEAR.levels
        );
        let again = whole.clone().keeping_near_book_of(&mut near);
        assert!(!again.near_book_suspended());
        assert_first_levels(&again, &whole, "a snapshot after a NaN price");
    }
}

/// A snapshot can list a level of no quantity, and a whole book keeps it.
#[test]
fn a_level_of_no_quantity_is_held_whole() {
    for at in [0, 70, 200, 299] {
        let side = |from: i64, by: i64, empty: bool| -> Vec<FeedBookLevel> {
            let quantity = |k: i64| if empty && k == at { 0.0 } else { 1.0 };
            (0..300)
                .map(|k| FeedBookLevel::aggregate((from + by * k) as f64 / 10.0, quantity(k)))
                .collect()
        };
        let mut whole =
            Feed::from_levels("X.Y", side(1_000_000, -1, true), side(1_000_001, 1, false));
        let mut near = whole.clone();
        near.set_near_book(Some(NEAR));
        assert_first_levels(&near, &whole, "a snapshot");
        // Down through the side, so that it is topped up past the empty one.
        for k in 0..290 {
            let gone = BookUpdate::new(1, Side::Buy, (1_000_000 - k) as f64 / 10.0, 1.0, 0.0);
            near.apply_book_update(&gone);
            whole.apply_book_update(&gone);
            assert_first_levels(&near, &whole, "a level gone");
        }
    }
}
