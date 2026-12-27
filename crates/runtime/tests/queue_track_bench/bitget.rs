use super::{BASE_MS, ORDERS, play, px, report};
use monte_core::Side;
use monte_market_data::bitget::testing::{TEST_INSTRUMENT, TestRecorder, TestTrade};
use std::path::Path;

/// `count` milliseconds of the market, an envelope in each: `books1` in all,
/// trades in every fourth, and `books50` in every twentieth.
fn envelopes(count: i64) -> Vec<Vec<u8>> {
    let mut recorder = TestRecorder::new(Path::new("unused")).unwrap();
    let side = |side, levels: i64, salt: i64| -> Vec<(f64, f64)> {
        let size = |level| 1_000.0 + ((salt + level) % 97) as f64;
        (0..levels)
            .map(|level| (px(side, level), size(level)))
            .collect()
    };
    let (mut published, mut deep_seq) = (Vec::new(), 1);
    for seq in 1..=count {
        let (venue_ms, received_ns) = (BASE_MS + seq, (BASE_MS + seq) * 1_000_000 + 300_000);
        if seq == 1 {
            let (bids, asks) = (side(Side::Buy, 50, seq), side(Side::Sell, 50, seq));
            recorder
                .books50_snapshot(seq, venue_ms, received_ns, &bids, &asks)
                .unwrap();
        } else if seq % 20 == 0 {
            let (bids, asks) = (side(Side::Buy, 20, seq), side(Side::Sell, 20, seq));
            let span = (deep_seq, seq);
            recorder
                .books50_update(span, venue_ms, received_ns, &bids, &asks)
                .unwrap();
            deep_seq = seq;
        }
        let (bids, asks) = (side(Side::Buy, 1, seq), side(Side::Sell, 1, seq));
        recorder
            .books1(seq, venue_ms, received_ns, bids[0], asks[0])
            .unwrap();
        if seq % 4 == 0 {
            let trade = |n: u64, aggressor, side| TestTrade {
                id: seq as u64 * 4 + n,
                venue_ms,
                aggressor,
                price: px(side, 0),
                size: 0.001,
            };
            let trades = [
                trade(0, Side::Sell, Side::Buy),
                trade(1, Side::Buy, Side::Sell),
                trade(2, Side::Sell, Side::Buy),
            ];
            recorder.trades(&trades, received_ns).unwrap();
        }
        published.extend(recorder.take_envelopes());
    }
    published
}

/// One pass, to compare two builds by: run them in turn.
#[test]
#[ignore = "a measurement, for a release build on a quiet machine"]
fn bitget_queue_track_bench() {
    let envelopes = envelopes(100_000);
    let pass = play(TEST_INSTRUMENT, &envelopes, 2 * ORDERS);
    println!("{} envelopes", envelopes.len());
    report("with content", &[pass]);
}
