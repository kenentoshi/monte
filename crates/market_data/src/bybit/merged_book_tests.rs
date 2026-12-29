use super::*;
use crate::level_events::LevelChange;
use crate::merged_book::{DepthBook, diff_levels};
use monte_core::Side;

fn levels(levels: &[(f64, f64)]) -> Vec<Level> {
    levels
        .iter()
        .map(|&(price, size)| Level { price, size })
        .collect()
}

fn snapshot(depth: u16, seq: i64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> DepthMessage {
    DepthMessage {
        depth,
        snapshot: true,
        seq: Some(seq),
        update_id: Some(1),
        bids: levels(bids),
        asks: levels(asks),
    }
}

fn delta(
    depth: u16,
    seq: i64,
    update_id: i64,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
) -> DepthMessage {
    DepthMessage {
        depth,
        snapshot: false,
        seq: Some(seq),
        update_id: Some(update_id),
        bids: levels(bids),
        asks: levels(asks),
    }
}

fn change(side: Side, price: f64, size: f64) -> LevelChange {
    LevelChange { side, price, size }
}

fn changes(applied: Applied) -> Vec<LevelChange> {
    assert!(!applied.lost_delta);
    match applied.update {
        MergedUpdate::Changes(changes) => changes,
        other => panic!("expected changes, got {other:?}"),
    }
}

fn image(book: &MergedBook) -> (Vec<Level>, Vec<Level>) {
    book.image().expect("the merged book has started")
}

/// Depths 1 and 3 over a book of five levels a side, 100/101 at the touch.
fn two_depths() -> MergedBook {
    let mut book = MergedBook::new(&[1, 3]);
    book.apply(snapshot(
        3,
        10,
        &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
        &[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)],
    ))
    .unwrap();
    book.apply(snapshot(1, 10, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    book
}

#[test]
fn the_first_book_is_written_whole_then_changes() {
    let mut book = MergedBook::new(&[1, 3]);
    let first = book
        .apply(snapshot(1, 10, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert_eq!(
        first.update,
        MergedUpdate::Snapshot {
            bids: levels(&[(100.0, 1.0)]),
            asks: levels(&[(101.0, 1.0)]),
        }
    );
    // A deeper depth starting is written whole too.
    let deeper = book
        .apply(snapshot(
            3,
            11,
            &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
            &[(101.0, 1.0)],
        ))
        .unwrap();
    assert!(matches!(deeper.update, MergedUpdate::Snapshot { .. }));
    // Depth 1 sends nothing but venue snapshots; those are changes.
    let touch = book
        .apply(snapshot(1, 12, &[(100.0, 4.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert_eq!(changes(touch), vec![change(Side::Buy, 100.0, 4.0)]);
}

#[test]
fn a_fresher_shallow_book_rules_the_prices_it_reaches() {
    let mut book = two_depths();
    // Depth 1 sees the best bid traded through and the best ask improve.
    let applied = book
        .apply(snapshot(1, 12, &[(99.0, 2.0)], &[(100.5, 0.5)]))
        .unwrap();
    assert_eq!(
        changes(applied),
        vec![
            change(Side::Buy, 100.0, 0.0),
            change(Side::Sell, 100.5, 0.5),
        ]
    );
    assert_eq!(
        image(&book),
        (
            levels(&[(99.0, 2.0), (98.0, 3.0)]),
            levels(&[(100.5, 0.5), (101.0, 1.0), (102.0, 2.0), (103.0, 3.0)]),
        )
    );
    // Depth 3 catching up says the same and changes nothing.
    let caught_up = book
        .apply(delta(
            3,
            13,
            2,
            &[(100.0, 0.0), (97.0, 4.0)],
            &[(100.5, 0.5), (103.0, 0.0)],
        ))
        .unwrap();
    assert_eq!(
        changes(caught_up),
        vec![change(Side::Buy, 97.0, 4.0), change(Side::Sell, 103.0, 0.0)]
    );
}

#[test]
fn an_older_message_arriving_late_changes_nothing_a_fresher_book_covers() {
    let mut book = two_depths();
    book.apply(snapshot(1, 20, &[(100.0, 5.0)], &[(101.0, 1.0)]))
        .unwrap();
    // Generated before the depth-1 message above, delivered after it.
    let late = book.apply(delta(3, 15, 2, &[(100.0, 2.0)], &[])).unwrap();
    assert_eq!(changes(late), vec![]);
    assert_eq!(
        image(&book).0[0],
        Level {
            price: 100.0,
            size: 5.0
        }
    );
}

#[test]
fn a_level_leaving_a_shallow_window_stays_while_a_deeper_book_holds_it() {
    let mut book = MergedBook::new(&[2, 3]);
    book.apply(snapshot(
        3,
        10,
        &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
        &[(101.0, 1.0)],
    ))
    .unwrap();
    book.apply(snapshot(
        2,
        10,
        &[(100.0, 1.0), (99.0, 2.0)],
        &[(101.0, 1.0)],
    ))
    .unwrap();
    // A new best bid pushes 99 out of depth 2's window, which Bybit sends as a
    // delete.
    let applied = book
        .apply(delta(2, 11, 2, &[(100.5, 1.0), (99.0, 0.0)], &[]))
        .unwrap();
    assert_eq!(changes(applied), vec![change(Side::Buy, 100.5, 1.0)]);
    assert_eq!(
        image(&book).0,
        levels(&[(100.5, 1.0), (100.0, 1.0), (99.0, 2.0), (98.0, 3.0)])
    );
}

#[test]
fn a_side_shorter_than_its_depth_is_the_whole_side() {
    let mut book = MergedBook::new(&[3, 1000]);
    book.apply(snapshot(
        1000,
        10,
        &[(100.0, 1.0), (90.0, 1.0)],
        &[(101.0, 1.0)],
    ))
    .unwrap();
    // Depth 3 holds two bids: there are no others, so 90 is gone.
    let applied = book
        .apply(snapshot(
            3,
            11,
            &[(100.0, 1.0), (95.0, 1.0)],
            &[(101.0, 1.0)],
        ))
        .unwrap();
    assert_eq!(
        applied.update,
        MergedUpdate::Snapshot {
            bids: levels(&[(100.0, 1.0), (95.0, 1.0)]),
            asks: levels(&[(101.0, 1.0)]),
        }
    );
}

#[test]
fn a_lost_delta_drops_that_depth_until_its_next_snapshot() {
    let mut book = two_depths();
    book.apply(delta(3, 11, 2, &[(97.0, 4.0)], &[])).unwrap();
    let lost = book.apply(delta(3, 12, 4, &[(96.0, 5.0)], &[])).unwrap();
    assert!(lost.lost_delta);
    // Depth 1 is all that is left.
    assert_eq!(
        lost.update,
        MergedUpdate::Changes(vec![
            change(Side::Buy, 97.0, 0.0),
            change(Side::Buy, 98.0, 0.0),
            change(Side::Buy, 99.0, 0.0),
            change(Side::Sell, 102.0, 0.0),
            change(Side::Sell, 103.0, 0.0),
        ])
    );
    // Its deltas are ignored until a venue snapshot restarts it.
    assert_eq!(
        changes(book.apply(delta(3, 13, 5, &[(95.0, 1.0)], &[])).unwrap()),
        vec![]
    );
    let restarted = book
        .apply(snapshot(
            3,
            14,
            &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
            &[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)],
        ))
        .unwrap();
    assert!(matches!(restarted.update, MergedUpdate::Snapshot { .. }));
}

#[test]
fn losing_every_depth_writes_an_empty_book() {
    let mut book = MergedBook::new(&[3]);
    book.apply(snapshot(3, 10, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    let lost = book.apply(delta(3, 11, 3, &[], &[])).unwrap();
    assert!(lost.lost_delta);
    assert_eq!(
        lost.update,
        MergedUpdate::Snapshot {
            bids: vec![],
            asks: vec![],
        }
    );
    assert_eq!(book.image(), None);
    // The next book is written whole again.
    let restarted = book
        .apply(snapshot(3, 12, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert!(matches!(restarted.update, MergedUpdate::Snapshot { .. }));
}

/// Dropping a lost connection's depths leaves the others' levels, whichever
/// supplied each price, until a snapshot brings the depth back.
#[test]
fn dropped_depths_leave_the_other_depths_book() {
    for lost in [1, 3] {
        let mut book = two_depths();
        book.apply(snapshot(1, 20, &[(100.0, 8.0)], &[(101.0, 9.0)]))
            .unwrap();
        let before = owned_levels(&book);
        let update = book.drop_depths(|depth| depth == lost);
        let after = rebuilt_reference(&book);
        assert_ne!(before, after, "depth {lost}");
        assert_eq!(owned_levels(&book), after);
        let expected = MergedUpdate::Changes(reference_changes(&before, &after));
        assert_eq!(update, expected, "depth {lost}");
        // Lost already: nothing to drop.
        let again = book.drop_depths(|depth| depth == lost);
        assert_eq!(again, MergedUpdate::Changes(vec![]));
    }
    let mut book = two_depths();
    let empty = MergedUpdate::Snapshot {
        bids: vec![],
        asks: vec![],
    };
    assert_eq!(book.drop_depths(|_| true), empty);
    assert_eq!(book.image(), None);
}

#[test]
fn seq_is_the_freshest_merged_book() {
    let mut book = two_depths();
    book.apply(snapshot(1, 20, &[(100.0, 1.0)], &[(101.0, 1.0)]))
        .unwrap();
    assert_eq!(book.seq(), Some(20));
}

#[test]
fn an_unsubscribed_depth_is_an_error() {
    let mut book = MergedBook::new(&[1, 50]);
    assert!(book.apply(snapshot(200, 1, &[], &[])).is_err());
}

fn owned_levels(book: &MergedBook) -> (Levels, Levels) {
    let (bids, asks) = book.inner.levels();
    (bids.clone(), asks.clone())
}

/// The merge as first written: the whole merged book rebuilt from every
/// synced book, freshest first, each supplying the prices beyond those a
/// fresher book's window reaches.
fn rebuilt_reference(book: &MergedBook) -> (Levels, Levels) {
    let bid_floor = |book: &DepthBook| match book.bids.first_key_value() {
        Some((price, _)) if book.bids.len() >= usize::from(book.depth) => f64::from_bits(*price),
        _ => f64::NEG_INFINITY,
    };
    let ask_ceiling = |book: &DepthBook| match book.asks.last_key_value() {
        Some((price, _)) if book.asks.len() >= usize::from(book.depth) => f64::from_bits(*price),
        _ => f64::INFINITY,
    };
    let mut synced = book
        .inner
        .books
        .iter()
        .filter(|book| book.synced)
        .collect::<Vec<_>>();
    synced.sort_by(|a, b| b.seq.cmp(&a.seq).then(b.depth.cmp(&a.depth)));
    let (mut bids, mut asks) = (Levels::new(), Levels::new());
    let (mut covered_bid, mut covered_ask) = (f64::INFINITY, f64::NEG_INFINITY);
    for depth_book in synced {
        if covered_bid == f64::NEG_INFINITY && covered_ask == f64::INFINITY {
            break;
        }
        bids.extend(
            depth_book
                .bids
                .iter()
                .filter(|(price, _)| f64::from_bits(**price) < covered_bid),
        );
        asks.extend(
            depth_book
                .asks
                .iter()
                .filter(|(price, _)| f64::from_bits(**price) > covered_ask),
        );
        covered_bid = covered_bid.min(bid_floor(depth_book));
        covered_ask = covered_ask.max(ask_ceiling(depth_book));
    }
    (bids, asks)
}

fn reference_changes(old: &(Levels, Levels), new: &(Levels, Levels)) -> Vec<LevelChange> {
    let mut changes = Vec::new();
    for (side, old, new) in [(Side::Buy, &old.0, &new.0), (Side::Sell, &old.1, &new.1)] {
        let mut diffs = Vec::new();
        diff_levels(old.iter(), new.iter(), &mut diffs);
        changes.extend(
            diffs
                .into_iter()
                .map(|(price, size)| change(side, f64::from_bits(price), size)),
        );
    }
    changes
}

/// Random messages on a narrow price grid, so windows overlap, cross and
/// shrink below their depth, with `seq` out of arrival order, lost deltas,
/// lost connections and restarts: every merged level and every change must match the merge
/// rebuilt whole.
#[test]
fn merging_only_what_moved_matches_rebuilding_the_whole_book() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    let depths = [1_u16, 3, 5, 10];
    for seed in 0..40 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut losses = StdRng::seed_from_u64(seed + 1_000);
        let mut book = MergedBook::new(&depths);
        let mut update_ids = [0_i64; 4];
        let mut seq = 0_i64;
        for _ in 0..200 {
            if losses.random_bool(0.03) {
                let split = losses.random_range(0..=10_u16);
                let before = owned_levels(&book);
                let update = book.drop_depths(|depth| depth <= split);
                let expected = rebuilt_reference(&book);
                assert_eq!(
                    owned_levels(&book),
                    expected,
                    "seed {seed}"
                );
                if let MergedUpdate::Changes(changes) = update {
                    assert_eq!(
                        changes,
                        reference_changes(&before, &expected),
                        "seed {seed}"
                    );
                }
            }
            let index = rng.random_range(0..depths.len());
            let depth = depths[index];
            seq += 1;
            let message_seq = seq - rng.random_range(0..4);
            let mid = rng.random_range(95..105);
            let synced = book.inner.books[index].synced;
            let whole = depth == 1 || !synced || rng.random_bool(0.03);
            let mut side = |below: bool| {
                let count = if whole {
                    rng.random_range(0..=usize::from(depth))
                } else {
                    rng.random_range(0..4)
                };
                (0..count)
                    .map(|i| {
                        let offset = if whole {
                            i as i64
                        } else {
                            rng.random_range(0..12)
                        };
                        let price = if below {
                            mid - 1 - offset
                        } else {
                            mid + offset
                        } as f64;
                        let size = if !whole && rng.random_bool(0.3) {
                            0.0
                        } else {
                            f64::from(rng.random_range(1..4_u8))
                        };
                        (price, size)
                    })
                    .collect::<Vec<_>>()
            };
            let (bids, asks) = (side(true), side(false));
            update_ids[index] += if rng.random_bool(0.02) { 2 } else { 1 };
            let message = if whole {
                update_ids[index] = 1;
                DepthMessage {
                    update_id: Some(1),
                    ..snapshot(depth, message_seq, &bids, &asks)
                }
            } else {
                delta(depth, message_seq, update_ids[index], &bids, &asks)
            };
            let (bids, asks) = book.inner.levels();
            let before = (bids.clone(), asks.clone());
            let was_started = book.is_started();
            let applied = book.apply(message).unwrap();
            let expected = rebuilt_reference(&book);
            assert_eq!(
                book.inner.levels(),
                (&expected.0, &expected.1),
                "seed {seed}"
            );
            if let MergedUpdate::Changes(changes) = applied.update
                && was_started
            {
                assert_eq!(
                    changes,
                    reference_changes(&before, &expected),
                    "seed {seed}"
                );
            }
        }
    }
}

#[test]
fn older_shallow_book_still_supplies_prices_beyond_the_deep_window() {
    let mut book = MergedBook::new(&[1, 2]);
    book.apply(snapshot(1, 100, &[(94.0, 5.0)], &[(94.1, 5.0)]))
        .unwrap();
    book.apply(snapshot(
        2,
        105,
        &[(100.0, 1.0), (99.0, 2.0)],
        &[(101.0, 1.0), (102.0, 2.0)],
    ))
    .unwrap();
    assert_eq!(
        image(&book),
        (
            levels(&[(100.0, 1.0), (99.0, 2.0), (94.0, 5.0)]),
            levels(&[(101.0, 1.0), (102.0, 2.0)]),
        )
    );
}
