//! `book_content` and `trade_ts_ms` reach the updates they describe, on
//! either parse, and never cost an envelope its updates.
use super::{canonical, parse_market_data_envelope, trade_ts_misaligned_total};
use crate::live_publish::{
    LiveBookLevel, LiveBookRow, LiveEnvelopeFields, LiveEnvelopeHeader, LiveEnvelopeMeta,
    LiveMarketDataUpdate, LiveSide, encode_rows,
};
use monte_engine::MarketDataUpdate;
use monte_feed::{BookContent, DepthStamp, OwnerBand};
use std::sync::{Mutex, PoisonError};

/// Held by a test that reads the misalignment count, or moves it.
static COUNTED: Mutex<()> = Mutex::new(());

fn content(ts_ms: i64) -> BookContent {
    let stamp = |depth_id, seq| DepthStamp {
        depth_id,
        seq,
        content_ts_ms: ts_ms,
    };
    let band = |px: f64, depth| OwnerBand {
        limit_px_bits: px.to_bits(),
        depth,
    };
    BookContent {
        depths: [stamp(1, 1 << 53), stamp(50, 7)].into_iter().collect(),
        bid_bands: [band(100.0, 0), band(0.0, 1)].into_iter().collect(),
        ask_bands: [
            band(100.1, 0),
            OwnerBand {
                limit_px_bits: u64::MAX,
                depth: 1,
            },
        ]
        .into_iter()
        .collect(),
        ..BookContent::default()
    }
}

fn delta(price: f64) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::BookDelta {
        side: LiveSide::Buy,
        price,
        qty_before: None,
        qty_after: 1.5,
        level: None,
    }
}

fn trade(id: Option<&str>, exch_ts_ms: Option<i64>) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::Trade {
        side: LiveSide::Sell,
        price: 100.0,
        quantity: 0.5,
        trade_id: id.map(str::to_owned),
        exch_ts_ms,
    }
}

fn encode(updates: &[LiveMarketDataUpdate], rows: &[LiveBookRow]) -> String {
    let meta = LiveEnvelopeMeta::new("bitget", "ETHUSDTP", 3, "session-1", 2_000_000_000, 3);
    let payload = encode_rows(
        &LiveEnvelopeHeader::new(&meta),
        &LiveEnvelopeFields::from(&meta),
        updates,
        rows,
    );
    String::from_utf8(payload).unwrap()
}

/// Two rows of deltas around two trades, then a snapshot row with none.
fn envelope() -> String {
    let updates = [
        delta(100.0),
        delta(99.5),
        LiveMarketDataUpdate::RowBoundary,
        delta(99.0),
        trade(Some("1234567890123456789"), Some(1_005)),
        trade(None, None),
        LiveMarketDataUpdate::BookSnapshot {
            bids: vec![LiveBookLevel::new(100.0, 1.0)],
            asks: vec![],
        },
        delta(98.0),
    ];
    let row = |from, to, content| LiveBookRow { from, to, content };
    encode(
        &updates,
        &[
            row(0, 2, content(1_000)),
            row(
                3,
                4,
                BookContent {
                    is_depth_invalidation: true,
                    ..content(1_003)
                },
            ),
            row(
                6,
                7,
                BookContent {
                    is_full_snapshot: true,
                    is_synthetic_image: true,
                    ..content(1_006)
                },
            ),
        ],
    )
}

fn updates(envelope: &str) -> Vec<MarketDataUpdate> {
    let parsed = parse_market_data_envelope(envelope.as_bytes());
    parsed.unwrap().unwrap().packet.unwrap().into_updates()
}

/// The same envelope for serde alone to read: the hand-read parse takes no
/// space between tokens.
fn spaced(envelope: &str) -> String {
    envelope.replacen("\"updates\":", "\"updates\": ", 1)
}

fn is_read_by_hand(envelope: &str) -> bool {
    canonical::parse_envelope(envelope.as_bytes()).is_some()
}

#[test]
fn each_row_and_trade_gets_its_own_time_on_either_parse() {
    let envelope = envelope();
    assert!(is_read_by_hand(&envelope), "{envelope}");
    assert!(!is_read_by_hand(&spaced(&envelope)));
    for envelope in [envelope.clone(), spaced(&envelope)] {
        let updates = updates(&envelope);
        let contents: Vec<_> = updates
            .iter()
            .map(|update| update.header.book_content.as_deref().cloned())
            .collect();
        let expected = [
            Some(content(1_000)),
            Some(BookContent {
                is_depth_invalidation: true,
                ..content(1_003)
            }),
            None,
            None,
            Some(BookContent {
                is_full_snapshot: true,
                is_synthetic_image: true,
                ..content(1_006)
            }),
            None,
        ];
        assert_eq!(contents, expected);
        let trades: Vec<_> = updates
            .iter()
            .filter_map(MarketDataUpdate::as_trade_update)
            .map(|trade| (trade.trade_id, trade.venue_timestamp_ns, trade.timestamp))
            .collect();
        assert_eq!(
            trades,
            [
                (Some(1_234_567_890_123_456_789), Some(1_005_000_000), 3),
                (None, None, 3),
            ]
        );
        // The header's venue time stays a venue's that gates trades by
        // sequence.
        assert!(
            updates
                .iter()
                .all(|u| u.header.venue_timestamp_ns.is_none())
        );
    }
}

/// An envelope whose times come after its updates is read the same.
#[test]
fn the_order_of_the_keys_does_not_matter() {
    let envelope = envelope();
    let from = envelope.find(",\"book_content\":").unwrap();
    let to = envelope.find(",\"updates\":").unwrap();
    let times = &envelope[from..to];
    let end = envelope.rfind(",\"published_ts_ns\":").unwrap();
    let moved = [
        &envelope[..from],
        &envelope[to..end],
        times,
        &envelope[end..],
    ]
    .concat();
    assert!(moved.find("\"updates\"") < moved.find("\"trade_ts_ms\""));
    assert!(is_read_by_hand(&moved));
    assert_eq!(updates(&moved), updates(&envelope));
    assert_eq!(updates(&spaced(&moved)), updates(&envelope));
}

/// A recorder with nothing to say writes what it always has.
#[test]
fn envelopes_without_times_have_neither_key() {
    let envelope = encode(&[delta(100.0), trade(Some("7"), None)], &[]);
    assert!(envelope.contains(r#""source":{},"updates":"#), "{envelope}");
    let updates = updates(&envelope);
    assert!(updates.iter().all(|u| u.header.book_content.is_none()));
    let trade = updates[1].as_trade_update().unwrap();
    assert_eq!((trade.trade_id, trade.venue_timestamp_ns), (Some(7), None));
}

/// A consumer that knows neither key is in the place of this one before keys
/// it does not know: same shapes, new names. It skips them, still by hand.
#[test]
fn unknown_keys_of_these_shapes_are_skipped_on_the_fast_path() {
    let known = envelope();
    let unknown = known
        .replace("\"book_content\":", "\"later_content\":")
        .replace("\"trade_ts_ms\":", "\"later_ts_ms\":");
    assert!(is_read_by_hand(&unknown));
    let mut bare = updates(&known);
    for update in &mut bare {
        update.header.book_content = None;
    }
    let skipped = updates(&unknown);
    assert_eq!(skipped.len(), bare.len());
    for (skipped, bare) in skipped.iter().zip(&bare) {
        match (skipped.as_trade_update(), bare.as_trade_update()) {
            (Some(skipped), Some(bare)) => {
                assert_eq!(skipped, &bare.with_venue_time(None));
            }
            _ => assert_eq!(skipped, bare),
        }
    }
}

/// Times that do not fit the trades give none of them a time, and are
/// counted; the updates still apply.
#[test]
fn times_that_do_not_fit_the_trades_are_counted_and_dropped() {
    let _counted = COUNTED.lock().unwrap_or_else(PoisonError::into_inner);
    let envelope = envelope();
    for times in [
        "[1005]",
        "[1005,null,1006]",
        "[]",
        "[1005,\"x\"]",
        "{\"a\":1}",
    ] {
        let misfit = envelope.replace("[1005,null]", times);
        assert_ne!(misfit, envelope);
        for misfit in [misfit.clone(), spaced(&misfit)] {
            let before = trade_ts_misaligned_total();
            let updates = updates(&misfit);
            assert_eq!(updates.len(), 6);
            let mut trades = updates.iter().filter_map(MarketDataUpdate::as_trade_update);
            assert!(trades.all(|trade| trade.venue_timestamp_ns.is_none()));
            assert_eq!(trade_ts_misaligned_total(), before + 1, "{times}");
        }
    }
}

/// Content that cannot be read, that has a flag not known here, or whose row
/// is not one of the envelope's, describes no row.
#[test]
fn content_that_fits_no_row_is_dropped() {
    let envelope = envelope();
    let first = "[[0,2,0,";
    assert!(envelope.contains(first));
    for (other, left) in [("[[0,1,0,", 2), ("[[0,2,8,", 0), ("[[0,2,\"x\",", 0)] {
        let misfit = envelope.replace(first, other);
        for misfit in [misfit.clone(), spaced(&misfit)] {
            let updates = updates(&misfit);
            assert_eq!(updates.len(), 6);
            let known = updates.iter().filter(|u| u.header.book_content.is_some());
            assert_eq!(known.count(), left, "{other}");
        }
    }
}
