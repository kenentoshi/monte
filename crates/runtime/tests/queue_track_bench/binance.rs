use super::{BASE_MS, ORDERS, Pass, allocations, parse, play, px, report, without_content};
use monte_core::Side;
use monte_core::book_content::NO_OWNER;
use monte_feed::{Feed, FeedBookLevel};
use monte_market_data::binance::testing::{TEST_INSTRUMENT, TestRecorder, TestTimes};
use std::path::Path;

/// Levels a side a diff changes.
const CHANGED: i64 = 10;

/// `count` milliseconds of the market, an envelope a frame: a fast diff and a
/// BBO in each, three trades in every fourth, and the diff of the slow stream
/// in every hundredth. In every tenth a second BBO is two ticks inside the
/// first, whose price no depth supplies until the next diff.
fn envelopes(count: i64) -> Vec<Vec<u8>> {
    let mut recorder = TestRecorder::new(Path::new("unused")).unwrap();
    let side = |side, levels: i64, salt: i64| -> Vec<(f64, f64)> {
        let size = |level| 1_000.0 + ((salt + level) % 97) as f64;
        (0..levels)
            .map(|level| (px(side, level), size(level)))
            .collect()
    };
    let mut published = Vec::new();
    let mut update_id = 1;
    let at = |ms: i64, frame: i64| TestTimes {
        venue_ms: BASE_MS + ms,
        received_ns: (BASE_MS + ms) * 1_000_000 + 300_000 + frame * 100_000,
    };
    let (bids, asks) = (side(Side::Buy, 1_000, 0), side(Side::Sell, 1_000, 0));
    recorder
        .rest_snapshot(update_id, at(1, 0), &bids, &asks)
        .unwrap();
    for ms in 2..count {
        let (mut bids, mut asks) = (side(Side::Buy, CHANGED, ms), side(Side::Sell, CHANGED, ms));
        if ms % 10 == 1 {
            bids.push((px(Side::Buy, -2), 0.0));
            asks.push((px(Side::Sell, -2), 0.0));
        }
        update_id += 1;
        recorder
            .fast_depth(update_id, at(ms, 0), &bids, &asks)
            .unwrap();
        if ms % 100 == 0 {
            recorder.depth(update_id, at(ms, 1), &bids, &asks).unwrap();
        }
        if ms % 4 == 0 {
            for (aggressor, side) in [
                (Side::Sell, Side::Buy),
                (Side::Buy, Side::Sell),
                (Side::Sell, Side::Buy),
            ] {
                let price = px(side, 0);
                recorder.trade(at(ms, 2), aggressor, price, 0.001).unwrap();
            }
        }
        let bests: &[i64] = if ms % 10 == 0 { &[0, -2] } else { &[0] };
        for (frame, &best) in (3..).zip(bests) {
            let quote = |side| (px(side, best), 1_500.0 + (ms % 89) as f64);
            let (bid, ask) = (quote(Side::Buy), quote(Side::Sell));
            update_id += 1;
            recorder.bbo(update_id, at(ms, frame), bid, ask).unwrap();
        }
        published.extend(recorder.take_envelopes());
    }
    published
}

/// The rows of `envelopes`, those with a price nothing owns, and the trades
/// with a match time.
fn covered(envelopes: &[Vec<u8>]) -> [usize; 3] {
    let mut seen = [0; 3];
    for packet in envelopes.iter().filter_map(|envelope| parse(envelope)) {
        for update in packet.updates() {
            if let Some(content) = &update.header.book_content {
                let mut bands = content.bid_bands.iter().chain(&content.ask_bands);
                seen[0] += 1;
                seen[1] += usize::from(bands.any(|band| band.depth == NO_OWNER));
            }
            let trade = update.as_trade_update();
            seen[2] += usize::from(trade.is_some_and(|trade| trade.venue_timestamp_ns.is_some()));
        }
    }
    seen
}

/// Every order is bounded to the end with content and none without, and
/// handing an Actor its book costs no allocation for the content.
#[test]
fn the_envelopes_bound_every_order_and_the_book_shares_their_content() {
    let envelopes = envelopes(3_000);
    let [rows, unowned, trades] = covered(&envelopes);
    assert!(
        rows > 5_000 && unowned > 250 && trades > 2_000,
        "{rows} {unowned} {trades}"
    );
    let old: Vec<_> = envelopes
        .iter()
        .map(|envelope| without_content(envelope))
        .collect();
    assert_eq!(covered(&old), [0, 0, trades]);
    play(TEST_INSTRUMENT, &envelopes, 2 * ORDERS);
    play(TEST_INSTRUMENT, &old, 0);

    let packet = parse(&envelopes[0]).unwrap();
    let content = packet.updates()[0].header.book_content.as_ref();
    let [without, with] = [None, content].map(|content| {
        let level = |side| vec![FeedBookLevel::aggregate(px(side, 0), 1.0)];
        let mut feed = Feed::from_levels(TEST_INSTRUMENT, level(Side::Buy), level(Side::Sell));
        feed.note_book_content(content);
        let (count, book) = allocations(|| feed.to_book_event());
        assert_eq!(book.content.is_some(), content.is_some());
        count
    });
    assert!(without > 0);
    assert_eq!(with, without);
}

/// Three passes a round, each input first in turn. The same input twice
/// shows what the machine alone changes.
#[test]
#[ignore = "a measurement, for a release build on a quiet machine"]
fn binance_queue_track_bench() {
    const ROUNDS: usize = 5;
    let envelopes = envelopes(45_000);
    println!(
        "rows, rows with an unowned price, trades: {:?}",
        covered(&envelopes)
    );
    let old: Vec<_> = envelopes
        .iter()
        .map(|envelope| without_content(envelope))
        .collect();
    let arms = [
        ("without content", &old, 0),
        ("without, again", &old, 0),
        ("with content", &envelopes, 2 * ORDERS),
    ];
    let mut passes: [Vec<Pass>; 3] = Default::default();
    for round in 0..ROUNDS {
        for turn in 0..arms.len() {
            let arm = (round + turn) % arms.len();
            let (_, envelopes, bounds) = arms[arm];
            passes[arm].push(play(TEST_INSTRUMENT, envelopes, bounds));
        }
    }
    println!("{} envelopes a pass", envelopes.len());
    for ((name, ..), passes) in arms.iter().zip(&passes) {
        report(name, passes);
    }
}
