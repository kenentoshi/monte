//! Cost of encoding a live envelope, the recorder's work per message after
//! normalizing it and before writing it to the socket. Run with
//! `cargo test -p monte-market-data --release envelope_encode_cost -- --ignored --nocapture`.
use super::*;
use monte_feed::{BookUpdate, MultiLevelBookUpdate};
use std::{hint::black_box, time::Instant};

const ITERATIONS: u32 = 200_000;

type Input = (LiveEnvelopeMeta, Vec<LiveMarketDataUpdate>);

fn meta() -> LiveEnvelopeMeta {
    LiveEnvelopeMeta::new(
        "BYBIT",
        "BTCUSDT",
        123_456,
        "bybit-4242-1795000000000000000",
        1_795_000_000_000_000_000,
        1_795_000_000_000_123_456,
    )
    .with_market_type("perp")
    .with_source_sequence(Some(987_654_321))
}

fn book_deltas(count: usize) -> Input {
    let updates = (0..count)
        .map(|n| LiveMarketDataUpdate::BookDelta {
            side: if n % 2 == 0 {
                LiveSide::Buy
            } else {
                LiveSide::Sell
            },
            price: 97_123.4 + n as f64 * 0.1,
            qty_before: None,
            qty_after: 1.234 + n as f64,
            level: None,
        })
        .collect();
    (meta(), updates)
}

fn trade() -> Input {
    let update = LiveMarketDataUpdate::Trade {
        side: LiveSide::Sell,
        price: 97_123.4,
        quantity: 0.012,
        trade_id: Some("5b9f5f4c-6c1d-5f0a-8a8e-1d2b3c4d5e6f".to_string()),
        exch_ts_ms: None,
    };
    (meta(), vec![update])
}

fn snapshot(depth: usize) -> Input {
    let side = |sign: f64| {
        (0..depth)
            .map(|n| LiveBookLevel::new(97_123.4 + sign * n as f64 * 0.1, 0.5 + n as f64))
            .collect()
    };
    let update = LiveMarketDataUpdate::BookSnapshot {
        bids: side(-1.0),
        asks: side(1.0),
    };
    (meta(), vec![update])
}

fn market_data_update(levels: usize) -> Input {
    let updates = (0..levels)
        .map(|n| {
            let side = if n % 2 == 0 { Side::Buy } else { Side::Sell };
            BookUpdate::new(11, side, 100.0 + n as f64, 1.0, 2.0).with_level(n / 2)
        })
        .collect();
    let update = MarketDataUpdate::multi_level_book_update(
        "HYPERLIQUID.BTC",
        MultiLevelBookUpdate::new(11, updates),
    );
    (meta(), live_updates_from_market_data_updates(vec![update]))
}

fn nanos_per(mut run: impl FnMut()) -> f64 {
    for _ in 0..ITERATIONS / 100 {
        run();
    }
    let start = Instant::now();
    for _ in 0..ITERATIONS {
        run();
    }
    start.elapsed().as_nanos() as f64 / f64::from(ITERATIONS)
}

/// Reports a recorder's per-envelope work two ways: building the envelope's
/// meta and serializing its whole header, as `publish_envelope` does, and
/// with the market's header built once, as `publish` does.
#[test]
#[ignore = "benchmark"]
fn envelope_encode_cost() {
    for (name, (template, updates)) in [
        ("6 book deltas", book_deltas(6)),
        ("1 trade", trade()),
        ("50-level book snapshot", snapshot(50)),
        ("10-level MarketDataUpdate", market_data_update(10)),
    ] {
        let header = LiveEnvelopeHeader::new(&template);
        let fields = LiveEnvelopeFields::from(&template);
        let bytes = EnvelopeBody::encode(&header, &fields, &updates, &[])
            .unwrap()
            .0
            .len();
        let with_meta = nanos_per(|| {
            let meta = black_box(meta());
            let header = LiveEnvelopeHeader::new(&meta);
            let fields = LiveEnvelopeFields::from(&meta);
            black_box(EnvelopeBody::encode(&header, &fields, black_box(&updates), &[]).unwrap());
        });
        let with_header = nanos_per(|| {
            let fields = black_box(fields);
            black_box(
                EnvelopeBody::encode(black_box(&header), &fields, black_box(&updates), &[])
                    .unwrap(),
            );
        });
        eprintln!(
            "{name} ({bytes} bytes): meta and whole header {with_meta:.0} ns, \
             market header {with_header:.0} ns"
        );
    }
}
