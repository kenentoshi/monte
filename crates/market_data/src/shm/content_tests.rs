//! Book content and trade times from a Binance recorder to a consumer's queue
//! estimate, over both transports, and across versions: a recorder and its
//! consumers are not upgraded together.

use super::codec::{self, RingIdentity};
use super::parity::assert_same;
use super::{FrameFields, RingMeta};
use crate::live_consume::{ParsedEnvelope, parse_market_data_envelope};
use crate::live_publish::{
    LiveBookLevel, LiveBookRow, LiveEnvelopeFields, LiveEnvelopeHeader, LiveEnvelopeMeta,
    LiveMarketDataUpdate, LiveSide, encode_rows,
};
use monte_core::book_content::NO_OWNER;
use monte_core::queue_position::QueueTracker;
use monte_core::{InternalOrderId, Side};
use monte_engine::{
    BinanceTradeUpdate, GenericSourceEventType, MarketDataUpdate, MarketDataUpdatePayload,
    MarketUpdateHeader, PublicTradeUpdate, SourceEventType,
};
use monte_feed::{BookContent, DepthStamp, OwnerBand, TradeUpdate, track_queue};

const RECEIVED: i64 = 1_792_676_100_123_456_789;
const BOOK_MS: i64 = 1_792_676_100_100;
const MS: i64 = 1_000_000;

/// One envelope as both transports carry it. Kept because consumers of the
/// version before `NO_OWNER` was written must go on reading it.
const FRAME_HEX: &str =
    include_str!("../../../../tests/fixtures/live_envelopes/binance_usdm_content.hex");
const ENVELOPE_JSON: &str =
    include_str!("../../../../tests/fixtures/live_envelopes/binance_usdm_content.json");

fn meta() -> LiveEnvelopeMeta {
    let event = (BOOK_MS + 5) * MS;
    let mut meta = LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", 7, "frozen", event, RECEIVED);
    meta.source_sequence = Some(120);
    meta
}

fn frame_fields() -> FrameFields {
    LiveEnvelopeFields::from(&meta()).frame_fields()
}

fn identity() -> RingIdentity {
    RingIdentity::new(&RingMeta::new("md.test", &meta()))
}

fn stamp(depth_id: u16, seq: u64, content_ts_ms: i64) -> DepthStamp {
    DepthStamp {
        depth_id,
        seq,
        content_ts_ms,
    }
}

fn band(limit_px: f64, depth: u8) -> OwnerBand {
    OwnerBand {
        limit_px_bits: limit_px.to_bits(),
        depth,
    }
}

/// The best bid is newer than the diff stream, and it moved up to where it is
/// past bids nothing vouches for.
fn content_with_a_hole() -> BookContent {
    BookContent {
        depths: [stamp(1_000, 110, BOOK_MS), stamp(1, 120, BOOK_MS + 4)]
            .into_iter()
            .collect(),
        bid_bands: [band(100.5, 1), band(100.0, NO_OWNER), band(0.0, 0)]
            .into_iter()
            .collect(),
        ask_bands: [
            band(101.0, 1),
            OwnerBand {
                limit_px_bits: u64::MAX,
                depth: 0,
            },
        ]
        .into_iter()
        .collect(),
        ..BookContent::default()
    }
}

/// A seller hit the bid at `price`, as the recorder says it. The header's time
/// falls back to when the trade was sent; `matched_ms` never does.
fn trade(price: f64, quantity: f64, matched_ms: Option<i64>, sent_ms: i64) -> LiveMarketDataUpdate {
    let mut header = MarketUpdateHeader::new(
        RECEIVED as u64,
        "BINANCE.BTCUSDTP",
        SourceEventType::Generic(GenericSourceEventType::PublicTrade),
    );
    header.venue_timestamp_ns = Some((matched_ms.unwrap_or(sent_ms) * MS) as u64);
    let trade_update = TradeUpdate::new(RECEIVED as u64, Side::Sell, price, quantity)
        .with_venue_time(matched_ms.map(|ms| (ms * MS) as u64));
    LiveMarketDataUpdate::Update(Box::new(MarketDataUpdate::new(
        header,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Binance(BinanceTradeUpdate {
            trade_update,
            buyer_is_maker: Some(true),
        })),
    )))
}

fn bid(price: f64, qty_after: f64) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::BookDelta {
        side: LiveSide::Buy,
        price,
        qty_before: None,
        qty_after,
        level: None,
    }
}

fn frozen_envelope() -> (Vec<LiveMarketDataUpdate>, Vec<LiveBookRow>) {
    let updates = vec![
        bid(100.5, 1.5),
        bid(100.25, 0.0),
        trade(100.5, 0.25, Some(BOOK_MS + 5), BOOK_MS + 6),
    ];
    let rows = vec![LiveBookRow {
        from: 0,
        to: 2,
        content: content_with_a_hole(),
    }];
    (updates, rows)
}

fn frame(updates: &[LiveMarketDataUpdate], rows: &[LiveBookRow]) -> Vec<u8> {
    let mut frame = Vec::new();
    codec::encode(
        &mut frame,
        &identity().instrument,
        &frame_fields(),
        updates,
        rows,
    )
    .unwrap();
    codec::stamp_published(&mut frame, 99);
    frame
}

fn json(updates: &[LiveMarketDataUpdate], rows: &[LiveBookRow]) -> Vec<u8> {
    let header = LiveEnvelopeHeader::new(&meta());
    encode_rows(&header, &LiveEnvelopeFields::from(&meta()), updates, rows)
}

/// The envelope as a consumer gets it from the ring and from NATS.
fn over_both(updates: &[LiveMarketDataUpdate], rows: &[LiveBookRow]) -> [ParsedEnvelope; 2] {
    let ring = codec::decode(&frame(updates, rows), &identity()).unwrap();
    let nats = parse_market_data_envelope(&json(updates, rows))
        .unwrap()
        .unwrap();
    assert_same(&ring, &nats);
    [ring, nats]
}

fn frozen_frame() -> Vec<u8> {
    let digits: String = FRAME_HEX.split_whitespace().collect();
    (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
        .collect()
}

#[test]
fn a_kept_envelope_still_reads_as_what_was_sent() {
    let ring = codec::decode(&frozen_frame(), &identity()).unwrap();
    let nats = parse_market_data_envelope(ENVELOPE_JSON.trim_end().as_bytes());
    let nats = nats.unwrap().unwrap();
    assert_same(&ring, &nats);
    for envelope in [ring, nats] {
        let packet = envelope.packet.unwrap();
        let [book, trade] = packet.updates() else {
            panic!("{packet:?}");
        };
        let content = book.header.book_content.as_deref().unwrap();
        assert_eq!(content, &content_with_a_hole());
        let owner = |side, px| content.owner(side, px).map(|stamp| stamp.seq);
        assert_eq!(owner(Side::Buy, 100.5), Some(120));
        assert_eq!(owner(Side::Buy, 100.25), None);
        assert_eq!(owner(Side::Buy, 100.0), None);
        assert_eq!(owner(Side::Buy, 99.75), Some(110));
        assert_eq!(owner(Side::Sell, 101.0), Some(120));
        assert_eq!(owner(Side::Sell, 101.25), Some(110));
        assert!(matches!(
            &trade.payload,
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Binance(trade))
                if trade.buyer_is_maker == Some(true)
        ));
        let trade = trade.as_trade_update().unwrap();
        let matched_ns = ((BOOK_MS + 5) * MS) as u64;
        assert_eq!(trade.venue_timestamp_ns, Some(matched_ns));
        assert_eq!((trade.price, trade.size), (100.5, 0.25));
    }
}

/// Writes what the version that made the fixture wrote, so consumers that old
/// can read what is sent now.
#[test]
fn an_envelope_is_written_as_the_kept_one() {
    let (updates, rows) = frozen_envelope();
    assert_eq!(frame(&updates, &rows), frozen_frame());
    let written = String::from_utf8(json(&updates, &rows)).unwrap();
    let unstamped = |json: &str| {
        let end = json.find(",\"published_ts_ns\":").unwrap();
        json[..end].to_owned()
    };
    assert_eq!(unstamped(&written), unstamped(ENVELOPE_JSON));
}

fn whole_book(content: Option<BookContent>) -> (Vec<LiveMarketDataUpdate>, Vec<LiveBookRow>) {
    let level = |price| vec![LiveBookLevel::new(price, 10.0)];
    let updates = vec![LiveMarketDataUpdate::BookSnapshot {
        bids: level(100.0),
        asks: level(101.0),
    }];
    let rows = content.into_iter().map(|content| LiveBookRow {
        from: 0,
        to: 1,
        content,
    });
    (updates, rows.collect())
}

fn from_diff_depth() -> BookContent {
    BookContent {
        depths: [stamp(1_000, 110, BOOK_MS)].into_iter().collect(),
        bid_bands: [band(0.0, 0)].into_iter().collect(),
        ask_bands: [OwnerBand {
            limit_px_bits: u64::MAX,
            depth: 0,
        }]
        .into_iter()
        .collect(),
        is_full_snapshot: true,
        ..BookContent::default()
    }
}

/// How much is ahead of our bid, 1 of the 10 the book has at 100, for each
/// transport's consumer once it has read `envelopes`.
fn ahead(envelopes: &[(Vec<LiveMarketDataUpdate>, Vec<LiveBookRow>)]) -> [Option<f64>; 2] {
    let id = InternalOrderId::from("bid");
    let mut trackers = [(); 2].map(|()| {
        let mut tracker = QueueTracker::new(0.001);
        tracker.on_submit(id.clone(), Side::Buy, 100.0, 1.0, RECEIVED as u64);
        tracker.on_accepted(&id, BOOK_MS - 1);
        tracker
    });
    for (updates, rows) in envelopes {
        for (tracker, envelope) in trackers.iter_mut().zip(over_both(updates, rows)) {
            let packet = envelope.packet.unwrap();
            tracker.on_packet(packet.timestamp());
            for update in packet.updates() {
                track_queue(tracker, update);
            }
        }
    }
    trackers.map(|tracker| Some(tracker.get(&id)?.ahead_qty_upper))
}

#[test]
fn a_trade_comes_off_the_queue_only_if_it_matched_after_the_book() {
    let book = whole_book(Some(from_diff_depth()));
    let after = |matched_ms, sent_ms| {
        let trade = trade(100.0, 2.0, matched_ms, sent_ms);
        ahead(&[book.clone(), (vec![trade], Vec::new())])
    };
    assert_eq!(ahead(std::slice::from_ref(&book)), [Some(9.0); 2]);
    assert_eq!(after(Some(BOOK_MS + 1), BOOK_MS + 40), [Some(7.0); 2]);
    // The book already shows this one, however late it was sent.
    assert_eq!(after(Some(BOOK_MS), BOOK_MS + 40), [Some(9.0); 2]);
    // This one does not say, and when it was sent is no substitute.
    assert_eq!(after(None, BOOK_MS + 40), [Some(9.0); 2]);
}

/// A recorder from before Binance rows had content.
#[test]
fn rows_without_content_read_as_before_and_bound_no_order() {
    let (updates, rows) = whole_book(None);
    for envelope in over_both(&updates, &rows) {
        let packet = envelope.packet.unwrap();
        assert_eq!(packet.updates().len(), 1);
        assert_eq!(packet.updates()[0].header.book_content, None);
        assert!(packet.updates()[0].as_book_snapshot().is_some());
    }
    let trade = trade(100.0, 2.0, Some(BOOK_MS + 1), BOOK_MS + 2);
    let old = (updates, rows);
    assert_eq!(ahead(&[old.clone(), (vec![trade], Vec::new())]), [None; 2]);
    // Nor does it leave a bound from a newer recorder standing.
    let new = whole_book(Some(from_diff_depth()));
    assert_eq!(ahead(&[new, old]), [None; 2]);
}
