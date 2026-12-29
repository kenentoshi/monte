//! Checks that a ring frame decodes to what the same envelope gives over
//! NATS. Test builds check every envelope any recorder publishes, so each
//! recorder's own tests are part of the corpus.
use super::codec::{self, RingIdentity};
use super::{FrameFields, RingMeta};
use crate::live_consume::{ParsedEnvelope, parse_market_data_envelope};
use crate::live_publish::{LiveBookRow, LiveMarketDataUpdate};
use monte_engine::{
    LevelUpdate, MarketDataUpdate, MarketDataUpdatePayload, SnapshotUpdate, SourceExchange,
};
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

/// What this thread's checks have seen.
#[derive(Default)]
struct Tally {
    envelopes: u64,
    tags: BTreeMap<u8, u64>,
    /// Numbers that were one bit off over NATS, and exact in the ring.
    rounded: u64,
}

thread_local! {
    static TALLY: RefCell<Tally> = RefCell::default();
    /// Bytes of NATS payload this thread still checks as recorders publish.
    static UNCHECKED: Cell<usize> = const { Cell::new(100_000) };
}

/// Recorders whose every update must have a typed tag.
const TYPED_EXCHANGES: [&str; 3] = ["BINANCE", "BYBIT", "BITGET"];

/// [`check_envelope`], for each envelope a recorder publishes in a test until
/// the thread has checked its share: a check costs far more than publishing,
/// and some tests time how a recorder keeps up with whole books.
pub(crate) fn check_published(
    ring: &RingMeta,
    fields: &FrameFields,
    updates: &[LiveMarketDataUpdate],
    rows: &[LiveBookRow],
    json: impl FnOnce() -> Vec<u8>,
) {
    let left = UNCHECKED.get();
    if left > 0 {
        let json = json();
        UNCHECKED.set(left.saturating_sub(json.len()));
        check_envelope(ring, fields, updates, rows, &json);
    }
}

/// Encodes an envelope for its ring, and checks that it decodes as `json`,
/// the same envelope's NATS payload, parses. Returns the tags it took.
fn check_envelope(
    ring: &RingMeta,
    fields: &FrameFields,
    updates: &[LiveMarketDataUpdate],
    rows: &[LiveBookRow],
    json: &[u8],
) -> Vec<u8> {
    let identity = RingIdentity::new(ring);
    let mut frame = Vec::new();
    if let Err(error) = codec::encode(&mut frame, &identity.instrument, fields, updates, rows) {
        assert!(error.to_string().contains("must be finite"), "{error:#}");
        return Vec::new();
    }
    codec::stamp_published(&mut frame, 1);
    let ours = codec::decode(&frame, &identity);
    let theirs = parse_market_data_envelope(json).map(|envelope| envelope.expect("no heartbeat"));
    let (ours, theirs) = match (ours, theirs) {
        (Ok(ours), Ok(theirs)) => (ours, theirs),
        (Err(_), Err(_)) => return Vec::new(),
        (ours, theirs) => panic!(
            "ring: {:?}\nNATS: {:?}\n{}",
            ours.err(),
            theirs.err(),
            String::from_utf8_lossy(json)
        ),
    };
    let tags = codec::update_tags(&frame, &identity).unwrap();
    let rounded = assert_same(&ours, &theirs);
    if !tags.contains(&codec::TAG_UPDATE_JSON) {
        assert_exact(&identity, updates, &ours);
    }
    if TYPED_EXCHANGES.contains(&ring.exchange.as_str()) && !is_from_a_directed_test(ring) {
        assert!(
            !tags.contains(&codec::TAG_UPDATE_JSON),
            "sent as JSON: {}",
            String::from_utf8_lossy(json)
        );
    }
    TALLY.with_borrow_mut(|tally| {
        tally.envelopes += 1;
        tally.rounded += rounded;
        for tag in &tags {
            *tally.tags.entry(*tag).or_default() += 1;
        }
    });
    tags
}

const DIRECTED_SESSION: &str = "directed-test";

fn is_from_a_directed_test(ring: &RingMeta) -> bool {
    ring.publisher_session_id == DIRECTED_SESSION
}

/// Checks that two envelopes are the same but for when they were published
/// and the last bit of numbers that went through JSON. Returns how many of
/// those there were.
pub(super) fn assert_same(ours: &ParsedEnvelope, theirs: &ParsedEnvelope) -> u64 {
    let meta = |envelope: &ParsedEnvelope| {
        let mut meta = envelope.meta.clone();
        meta.published_ts_ns = None;
        format!("{meta:?}")
    };
    assert_eq!(meta(ours), meta(theirs));
    if ours.packet == theirs.packet {
        return 0;
    }
    let updates = |envelope: &ParsedEnvelope| {
        let packet = envelope.packet.as_ref().expect("one side has no packet");
        serde_json::to_value(packet.updates()).unwrap()
    };
    let mut rounded = 0;
    assert_same_value(&updates(ours), &updates(theirs), "", &mut rounded);
    assert!(
        rounded > 0,
        "the packets differ in something not serialized"
    );
    rounded
}

fn assert_same_value(ours: &Value, theirs: &Value, at: &str, rounded: &mut u64) {
    match (ours, theirs) {
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (index, (a, b)) in a.iter().zip(b).enumerate() {
                assert_same_value(a, b, &format!("{at}[{index}]"), rounded);
            }
        }
        (Value::Object(a), Value::Object(b)) if a.keys().eq(b.keys()) => {
            for (key, a) in a {
                assert_same_value(a, &b[key], &format!("{at}.{key}"), rounded);
            }
        }
        (Value::Number(a), Value::Number(b)) if a != b && a.is_f64() && b.is_f64() => {
            let (a, b) = (a.as_f64().unwrap(), b.as_f64().unwrap());
            // Parsing can be off by one, and scaling by a contract's size can
            // make that two.
            let apart = a.to_bits().abs_diff(b.to_bits());
            assert!(apart <= 2, "{at}: {a:?} in the ring, {b:?} over NATS");
            *rounded += 1;
        }
        _ => assert_eq!(ours, theirs, "{at}"),
    }
}

/// Checks that every price and quantity decoded is the very number the
/// recorder had, times the contract size.
fn assert_exact(identity: &RingIdentity, sent: &[LiveMarketDataUpdate], decoded: &ParsedEnvelope) {
    let catalog = crate::instrument_metadata::InstrumentMetadataCatalog::configured().unwrap();
    let multiplier = catalog
        .quantity_multiplier(identity.instrument.as_str())
        .unwrap_or(1.0);
    let (mut expected, mut trades) = (Vec::new(), Vec::new());
    for update in sent {
        match update {
            LiveMarketDataUpdate::Update(update) => {
                numbers(update, multiplier, &mut expected, &mut trades);
            }
            LiveMarketDataUpdate::BookSnapshot { bids, asks } => {
                for level in bids.iter().chain(asks) {
                    expected.extend([level.price, level.quantity * multiplier]);
                }
            }
            LiveMarketDataUpdate::BookDelta {
                price,
                qty_before,
                qty_after,
                ..
            } => expected.extend([
                *price,
                qty_before.unwrap_or(0.0) * multiplier,
                qty_after * multiplier,
            ]),
            LiveMarketDataUpdate::Trade {
                price, quantity, ..
            }
            | LiveMarketDataUpdate::TimedTrade {
                price, quantity, ..
            } => trades.push([*price, quantity * multiplier].map(f64::to_bits)),
            LiveMarketDataUpdate::Scalar { .. }
            | LiveMarketDataUpdate::Status { .. }
            | LiveMarketDataUpdate::RowBoundary => {}
        }
    }
    let (mut actual, mut decoded_trades) = (Vec::new(), Vec::new());
    for update in decoded.packet.iter().flat_map(|packet| packet.updates()) {
        numbers(update, 1.0, &mut actual, &mut decoded_trades);
    }
    // These venues' trades are put in order as they are read. That it is the
    // right order is for the comparison with NATS to say.
    if identity.source == SourceExchange::Lighter
        || crate::trade_order::uses_raw_batches(&identity.source)
    {
        trades.sort_unstable();
        decoded_trades.sort_unstable();
    }
    assert_eq!(decoded_trades, trades);
    let bits = |numbers: Vec<f64>| numbers.into_iter().map(f64::to_bits).collect::<Vec<_>>();
    assert_eq!(bits(actual), bits(expected));
}

fn numbers(
    update: &MarketDataUpdate,
    multiplier: f64,
    out: &mut Vec<f64>,
    trades: &mut Vec<[u64; 2]>,
) {
    match &update.payload {
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(book)) => {
            for level in book.bids.iter().chain(&book.asks) {
                out.extend([level.price, level.quantity() * multiplier]);
            }
        }
        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(batch)) => {
            for level in &batch.updates {
                out.extend([
                    level.price,
                    level.qty_before * multiplier,
                    level.qty_after * multiplier,
                ]);
            }
        }
        MarketDataUpdatePayload::PublicTrade(trade) => {
            let trade = trade.trade_update();
            trades.push([trade.price, trade.size * multiplier].map(f64::to_bits));
        }
        _ => {}
    }
}

mod tests {
    use super::*;
    use crate::live_publish::{
        BestEffortNatsPublisher, LiveBatcher, LiveBookLevel, LiveEnvelopeFields,
        LiveEnvelopeHeader, LiveEnvelopeMeta, LiveSide, encode_rows,
        flat_live_updates_from_market_data_updates,
    };
    use crate::replay::HistoricalMarketDataReader;
    use monte_core::{InstrumentId, Side};
    use monte_engine::{
        BinanceTradeUpdate, BybitTradeUpdate, GenericSourceEventType, MarketUpdateHeader,
        PublicTradeUpdate, SourceEventType,
    };
    use monte_feed::{
        BookContent, BookOrder, BookSnapshot, DepthStamp, FeedBookLevel, LighterTradeUpdate,
        OwnerBand, TradeUpdate,
    };
    use std::path::{Path, PathBuf};

    const RECEIVED: i64 = 1_792_676_100_123_456_789;
    const EVENT: i64 = 1_792_676_100_120_000_000;

    /// One market's envelopes, checked against NATS as they are made.
    struct Market {
        meta: LiveEnvelopeMeta,
    }

    impl Market {
        fn new(exchange: &str, instrument: &str) -> Self {
            Self {
                meta: LiveEnvelopeMeta::new(
                    exchange,
                    instrument,
                    7,
                    DIRECTED_SESSION,
                    EVENT,
                    RECEIVED,
                ),
            }
        }

        /// The tags `updates` take, and what they decode to.
        fn send(
            &self,
            updates: &[LiveMarketDataUpdate],
            rows: &[LiveBookRow],
        ) -> (Vec<u8>, ParsedEnvelope) {
            let header = LiveEnvelopeHeader::new(&self.meta);
            let fields = LiveEnvelopeFields::from(&self.meta);
            let ring = RingMeta::new("md.test", &self.meta);
            let json = encode_rows(&header, &fields, updates, rows);
            let tags = check_envelope(&ring, &fields.frame_fields(), updates, rows, &json);
            let identity = RingIdentity::new(&ring);
            let mut frame = Vec::new();
            codec::encode(
                &mut frame,
                &identity.instrument,
                &fields.frame_fields(),
                updates,
                rows,
            )
            .unwrap();
            codec::stamp_published(&mut frame, 99);
            let decoded = codec::decode(&frame, &identity).unwrap();
            assert_eq!(decoded.meta.published_ts_ns, Some(99));
            (tags, decoded)
        }

        /// Sends one whole update. Returns its tag and what it came back as.
        fn whole(&self, update: &MarketDataUpdate) -> (u8, MarketDataUpdate) {
            let sent = LiveMarketDataUpdate::Update(Box::new(update.clone()));
            let (tags, decoded) = self.send(&[sent], &[]);
            let mut updates = decoded.packet.expect("a packet").into_updates();
            assert_eq!((tags.len(), updates.len()), (1, 1));
            (tags[0], updates.pop().unwrap())
        }
    }

    fn trade_header(instrument: &str) -> MarketUpdateHeader {
        MarketUpdateHeader::new(
            RECEIVED as u64,
            instrument,
            SourceEventType::Generic(GenericSourceEventType::PublicTrade),
        )
    }

    fn binance_trade(buyer_is_maker: Option<bool>) -> MarketDataUpdate {
        let mut header = trade_header("BINANCE.BTCUSDTP");
        header.venue_timestamp_ns = Some(EVENT as u64);
        MarketDataUpdate::new(
            header,
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Binance(BinanceTradeUpdate {
                trade_update: TradeUpdate::new(RECEIVED as u64, Side::Sell, 0.1 + 0.2, 1.0 / 3.0)
                    .with_venue_time(Some(EVENT as u64 - 1)),
                buyer_is_maker,
            })),
        )
    }

    fn recorder_snapshot() -> MarketDataUpdate {
        let level = |price: f64, quantity: f64, orders: Option<u32>| {
            FeedBookLevel::aggregate(price, quantity).with_order_count(orders)
        };
        let mut update = MarketDataUpdate::recorder_book_snapshot(BookSnapshot::new(
            RECEIVED as u64,
            "BINANCE.BTCUSDTP",
            vec![level(100.1, 0.1 + 0.7, None), level(100.0, 2.0, Some(3))],
            vec![level(100.2, 1.0 / 7.0, None)],
        ));
        update.header.venue_timestamp_ns = Some(EVENT as u64);
        update
    }

    fn content() -> BookContent {
        BookContent {
            depths: [
                DepthStamp {
                    depth_id: 1,
                    seq: u64::MAX,
                    content_ts_ms: -5,
                },
                DepthStamp {
                    depth_id: u16::MAX,
                    seq: 9,
                    content_ts_ms: 1_792_676_100_120,
                },
                DepthStamp {
                    depth_id: 3,
                    seq: 0,
                    content_ts_ms: 0,
                },
            ]
            .into_iter()
            .collect(),
            bid_bands: [OwnerBand {
                limit_px_bits: 100.1_f64.to_bits(),
                depth: 1,
            }]
            .into_iter()
            .collect(),
            ask_bands: [
                OwnerBand {
                    limit_px_bits: u64::MAX,
                    depth: 0,
                },
                OwnerBand {
                    limit_px_bits: 0,
                    depth: 2,
                },
            ]
            .into_iter()
            .collect(),
            is_full_snapshot: true,
            is_synthetic_image: false,
            is_depth_invalidation: true,
        }
    }

    fn delta(price: f64, qty_after: f64) -> LiveMarketDataUpdate {
        LiveMarketDataUpdate::BookDelta {
            side: LiveSide::Buy,
            price,
            qty_before: None,
            qty_after,
            level: None,
        }
    }

    #[test]
    fn a_binance_trade_keeps_what_the_venue_said_and_when() {
        let market = Market::new("BINANCE", "BTCUSDTP");
        for buyer_is_maker in [None, Some(false), Some(true)] {
            let update = binance_trade(buyer_is_maker);
            assert_eq!(market.whole(&update), (7, update.clone()));
        }
        let mut untimed = binance_trade(None);
        untimed.header.venue_timestamp_ns = None;
        let (tag, decoded) = market.whole(&untimed);
        assert_eq!((tag, &decoded), (7, &untimed));
        assert_eq!(decoded.header.venue_timestamp_ns, None);
        assert_eq!(
            decoded.as_trade_update().unwrap().venue_timestamp_ns,
            Some(EVENT as u64 - 1)
        );
    }

    #[test]
    fn a_bybit_trade_keeps_what_the_venue_said_and_when() {
        let market = Market::new("BYBIT", "BTCUSDTP");
        let said = [None, Some(false), Some(true)];
        for (block_trade, rpi, venue) in said.iter().flat_map(|block| {
            said.iter()
                .flat_map(move |rpi| [None, Some(EVENT as u64)].map(|venue| (*block, *rpi, venue)))
        }) {
            let mut header = trade_header("BYBIT.BTCUSDTP");
            header.venue_timestamp_ns = venue;
            let trade_update = TradeUpdate::new(RECEIVED as u64, Side::Buy, 64_000.1, 0.003)
                .with_venue_time(venue);
            let update = MarketDataUpdate::new(
                header,
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Bybit(BybitTradeUpdate {
                    trade_update,
                    block_trade,
                    rpi,
                })),
            );
            assert_eq!(market.whole(&update), (9, update.clone()));
        }
    }

    #[test]
    fn a_trade_with_an_rpi_order_keeps_its_times() {
        for exchange in ["BINANCE", "BITGET"] {
            for venue in [None, Some(EVENT as u64)] {
                let mut header = trade_header(&format!("{exchange}.BTCUSDTP"));
                header.venue_timestamp_ns = venue;
                let trade = TradeUpdate::new(RECEIVED as u64, Side::Sell, 64_000.1, 1.0 / 3.0)
                    .with_venue_time(venue);
                let update = MarketDataUpdate::new(
                    header,
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Rpi(trade)),
                );
                let market = Market::new(exchange, "BTCUSDTP");
                assert_eq!(market.whole(&update), (11, update.clone()));
            }
        }
    }

    /// The prices of a decoded envelope's trades, in order.
    fn prices(decoded: ParsedEnvelope) -> Vec<f64> {
        let updates = decoded.packet.unwrap().into_updates();
        let trades = updates.iter().filter_map(|update| update.as_trade_update());
        trades.map(|trade| trade.price).collect()
    }

    /// A venue's own order of trades is set right in the ring as over NATS,
    /// one marked message at a time.
    #[test]
    fn raw_batches_are_put_in_order_one_message_at_a_time() {
        let trade = |id: &str, ms: i64, price: f64| LiveMarketDataUpdate::TimedTrade {
            side: LiveSide::Buy,
            price,
            quantity: 1.0 / 3.0,
            trade_id: id.to_owned(),
            trade_ts_ns: EVENT + ms * 1_000_000,
        };
        let boundary = LiveMarketDataUpdate::RowBoundary;
        let messages = [
            boundary.clone(),
            trade("12", 3, 3.0),
            trade("9", 2, 2.0),
            trade("7", 1, 1.0),
            boundary.clone(),
            trade("30", 5, 5.0),
            trade("4", 4, 4.0),
        ];
        for exchange in ["CDC", "EXTENDED"] {
            let market = Market::new(exchange, "BTC-PERP");
            let (tags, decoded) = market.send(&messages, &[]);
            assert_eq!(tags, [6, 10, 10, 10, 6, 10, 10], "{exchange}");
            let last = decoded.packet.as_ref().unwrap().updates().last().unwrap();
            let last_ts = Some((EVENT + 5_000_000) as u64);
            assert_eq!(last.header.venue_timestamp_ns, last_ts, "{exchange}");
            assert_eq!(prices(decoded), [1.0, 2.0, 3.0, 4.0, 5.0], "{exchange}");
            // An archive that is in order already has no mark, and stays.
            let (_, decoded) = market.send(&messages[1..4], &[]);
            assert_eq!(prices(decoded), [3.0, 2.0, 1.0], "{exchange}");
            // A book change ends the message's trades.
            let mixed = [
                boundary.clone(),
                trade("2", 2, 2.0),
                trade("1", 1, 1.0),
                delta(8.0, 1.0),
                trade("0", 0, 0.5),
            ];
            let (_, decoded) = market.send(&mixed, &[]);
            assert_eq!(prices(decoded), [1.0, 2.0, 0.5], "{exchange}");
        }

        let whole = |price: f64| {
            let mut header = trade_header("BITGET.BTCUSDTP");
            header.venue_timestamp_ns = Some(EVENT as u64);
            let trade = TradeUpdate::new(RECEIVED as u64, Side::Buy, price, 1.0);
            LiveMarketDataUpdate::Update(Box::new(MarketDataUpdate::new(
                header,
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Rpi(trade)),
            )))
        };
        let market = Market::new("BITGET", "BTCUSDTP");
        let batch = [boundary, whole(2.0), whole(1.0)];
        assert_eq!(prices(market.send(&batch, &[]).1), [1.0, 2.0]);
        assert_eq!(prices(market.send(&batch[1..], &[]).1), [2.0, 1.0]);
    }

    #[test]
    fn lighter_trades_are_put_in_order_one_message_at_a_time() {
        let trade = |id: Option<u64>, price: f64| {
            let trade_update = TradeUpdate::new(RECEIVED as u64, Side::Buy, price, 1.0);
            LiveMarketDataUpdate::Update(Box::new(MarketDataUpdate::new(
                trade_header("LIGHTER.BTCUSDCP"),
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Lighter(
                    LighterTradeUpdate {
                        trade_type: None,
                        trade_id: id,
                        trade_update,
                        tx_hash: None,
                        is_maker_ask: None,
                        ask_account_id: None,
                        bid_account_id: None,
                        ask_order_id: None,
                        bid_order_id: None,
                    },
                )),
            )))
        };
        let market = Market::new("LIGHTER", "BTCUSDCP");
        let updates = [
            trade(Some(9), 9.0),
            trade(Some(4), 4.0),
            LiveMarketDataUpdate::RowBoundary,
            trade(Some(8), 8.0),
            trade(Some(3), 3.0),
            trade(None, 1.0),
            trade(Some(2), 2.0),
        ];
        let (_, decoded) = market.send(&updates, &[]);
        assert_eq!(prices(decoded), [4.0, 9.0, 3.0, 8.0, 1.0, 2.0]);
    }

    #[test]
    fn a_whole_snapshot_keeps_its_order_counts_and_content() {
        let market = Market::new("BINANCE", "BTCUSDTP");
        let update = recorder_snapshot();
        assert_eq!(market.whole(&update), (8, update.clone()));
        let mut with_content = update.clone();
        with_content.header.book_content = Some(std::sync::Arc::new(content()));
        assert_eq!(market.whole(&with_content), (8, with_content.clone()));
        let mut venue = MarketDataUpdate::book_snapshot(update.as_book_snapshot().unwrap().clone());
        venue.header.venue_timestamp_ns = Some(5);
        let (tag, decoded) = market.whole(&venue);
        assert_eq!((tag, decoded.is_recorder_book_snapshot()), (8, false));
    }

    /// A typed tag must not lose a field quietly: a change of any it does not
    /// carry sends the update as JSON.
    #[test]
    fn a_field_no_typed_tag_carries_is_sent_as_json() {
        type Change = (&'static str, fn(&mut MarketDataUpdate));
        let in_header: [Change; 6] = [
            ("source_received_timestamp_ns", |update| {
                update.header.source_received_timestamp_ns = Some(1)
            }),
            ("writer_sequence", |update| {
                update.header.writer_sequence = Some(2)
            }),
            ("source_sequence", |update| {
                update.header.source_sequence = Some(3)
            }),
            ("source_message_id", |update| {
                update.header.source_message_id = Some("m".to_owned())
            }),
            ("source_exchange", |update| {
                update.header.source_exchange = SourceExchange::Bybit
            }),
            ("source_event_type", |update| {
                update.header.source_event_type =
                    SourceEventType::Generic(GenericSourceEventType::Scalar)
            }),
        ];
        fn trade_of(update: &mut MarketDataUpdate) -> &mut TradeUpdate {
            match &mut update.payload {
                MarketDataUpdatePayload::PublicTrade(trade) => trade.trade_update_mut(),
                _ => unreachable!(),
            }
        }
        let in_trade: [Change; 4] = [
            ("trade_id", |update| trade_of(update).trade_id = Some(4)),
            ("book_content", |update| {
                update.header.book_content = Some(std::sync::Arc::new(content()))
            }),
            ("another instrument", |update| {
                update.header.instrument = InstrumentId::from("BINANCE.ETHUSDTP")
            }),
            ("another kind of trade", |update| {
                let trade = *trade_of(update);
                update.payload =
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade));
            }),
        ];
        fn book_of(update: &mut MarketDataUpdate) -> &mut BookSnapshot {
            match &mut update.payload {
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(book)) => book,
                _ => unreachable!(),
            }
        }
        let in_snapshot: [Change; 5] = [
            ("curves", |update| {
                book_of(update).curves = Some(Box::default())
            }),
            ("orders", |update| {
                book_of(update).bids[0] = FeedBookLevel::new(100.1, vec![BookOrder::new("a", 1.0)])
            }),
            ("an empty list of orders", |update| {
                book_of(update).bids[0] = FeedBookLevel::new(100.1, vec![])
            }),
            ("the snapshot's own instrument", |update| {
                book_of(update).instrument = InstrumentId::from("BINANCE.ETHUSDTP")
            }),
            ("the snapshot's own time", |update| {
                book_of(update).timestamp += 1
            }),
        ];
        let market = Market::new("BINANCE", "BTCUSDTP");
        let changes = |update: MarketDataUpdate, changes: &[Change]| {
            for (field, change) in changes {
                let mut changed = update.clone();
                change(&mut changed);
                assert_ne!(changed, update, "{field}");
                let (tag, _) = market.whole(&changed);
                assert_eq!(tag, codec::TAG_UPDATE_JSON, "{field}");
            }
        };
        changes(binance_trade(Some(true)), &in_header);
        changes(binance_trade(Some(true)), &in_trade);
        changes(recorder_snapshot(), &in_header);
        changes(recorder_snapshot(), &in_snapshot);

        // A trade whose own time is not its header's.
        let mut late = binance_trade(None);
        trade_of(&mut late).timestamp += 1;
        assert_eq!(market.whole(&late).0, codec::TAG_UPDATE_JSON);
        // The ring of one market carrying another market's update.
        let other = Market::new("BYBIT", "BTCUSDTP");
        assert_eq!(other.whole(&binance_trade(None)).0, codec::TAG_UPDATE_JSON);
    }

    #[test]
    fn flat_updates_come_back_exactly() {
        let updates = [
            LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(0.1 + 0.2, 1e-300)],
                asks: vec![
                    LiveBookLevel::new(1.0 / 3.0, 123_456_789.123_456_78).with_order_count(Some(0)),
                    LiveBookLevel::new(f64::MAX, 5e-324),
                ],
            },
            delta(2.0 / 3.0, 0.0),
            LiveMarketDataUpdate::BookDelta {
                side: LiveSide::Sell,
                price: 64_000.123_456_789_01,
                qty_before: Some(-0.0),
                qty_after: 7.1,
                level: Some(12),
            },
            LiveMarketDataUpdate::RowBoundary,
            delta(1.1, 1.2),
            LiveMarketDataUpdate::Status {
                message: "a message no consumer reads".to_owned(),
            },
            delta(1.3, 1.4),
            LiveMarketDataUpdate::Trade {
                side: LiveSide::Sell,
                price: 1.234_567_890_123_456_7,
                quantity: 9.876_543_210_987_654,
                trade_id: Some("18446744073709551615".to_owned()),
                exch_ts_ms: Some(1_792_676_100_119),
            },
            LiveMarketDataUpdate::Trade {
                side: LiveSide::Buy,
                price: 3.0,
                quantity: 4.0,
                trade_id: Some("not-a-number".to_owned()),
                exch_ts_ms: None,
            },
            LiveMarketDataUpdate::Trade {
                side: LiveSide::Buy,
                price: 3.0,
                quantity: 4.0,
                trade_id: None,
                exch_ts_ms: Some(-1),
            },
            LiveMarketDataUpdate::Scalar {
                key: "funding_rate".to_owned(),
                value: Some(-0.000_123_456_789_012_345),
            },
            LiveMarketDataUpdate::Scalar {
                key: String::new(),
                value: None,
            },
        ];
        let row = LiveBookRow {
            from: 0,
            to: 1,
            content: content(),
        };
        // This one describes no run of deltas exactly, so nothing takes it.
        let misplaced = LiveBookRow {
            from: 1,
            to: 2,
            content: content(),
        };
        let exact = LiveBookRow {
            from: 4,
            to: 5,
            content: BookContent::default(),
        };
        for exchange in ["BINANCE", "BYBIT", "BITGET", "KURU2", "ATLAS"] {
            let mut market = Market::new(exchange, "BTCUSDTP");
            market.meta.market_type = Some("usdm".to_owned());
            // Over NATS a scalar of a sequence-gated venue has the venue's
            // time or not, by whether anything in its envelope took the
            // slower parser. None of their recorders sends one.
            let scalars = if exchange == "ATLAS" { 2 } else { 0 };
            let rows = [row.clone(), misplaced.clone(), exact.clone()];
            let (tags, decoded) = market.send(&updates[..updates.len() - scalars], &rows);
            let expected = [2, 1, 1, 6, 1, 5, 1, 3, 3, 3, 4, 4];
            assert_eq!(tags, expected[..expected.len() - scalars], "{exchange}");
            let updates = decoded.packet.unwrap().into_updates();
            assert_eq!(updates.len(), 9 - scalars);
            assert_eq!(updates[0].header.book_content.as_deref(), Some(&content()));
            assert_eq!(updates[1].header.book_content, None);
            assert_eq!(
                updates[2].header.book_content.as_deref(),
                Some(&BookContent::default())
            );
        }
        let rounded = TALLY.with_borrow(|tally| tally.rounded);
        println!("{rounded} numbers were one or two bits off over NATS and exact in the ring");
    }

    #[test]
    fn a_sequence_gated_venue_gets_the_envelopes_sequence_and_time() {
        let trade = |trade_id: Option<&str>| LiveMarketDataUpdate::Trade {
            side: LiveSide::Buy,
            price: 10.0,
            quantity: 1.0,
            trade_id: trade_id.map(str::to_owned),
            exch_ts_ms: Some(EVENT / 1_000_000),
        };
        let updates = [
            LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(9.0, 1.0)],
                asks: vec![],
            },
            delta(8.0, 1.0),
            trade(Some("core:41:0")),
            trade(Some("17")),
            trade(None),
        ];
        for (sequence, event_ts, expected) in [
            (Some(40), EVENT, Some(40)),
            (Some(-1), EVENT, None),
            (None, RECEIVED, None),
        ] {
            let mut market = Market::new("ATLAS", "BTC-PERP");
            market.meta.source_sequence = sequence;
            market.meta.event_ts_ns = event_ts as u64;
            let (_, decoded) = market.send(&updates, &[]);
            let sequences = decoded.packet.unwrap();
            let sequences = sequences.updates().iter().map(|update| {
                let venue = Some(event_ts as u64).filter(|_| event_ts != RECEIVED);
                assert_eq!(update.header.venue_timestamp_ns, venue);
                update.header.source_sequence
            });
            assert_eq!(
                sequences.collect::<Vec<_>>(),
                [expected, expected, Some(41), expected, expected]
            );
        }
    }

    #[test]
    fn an_envelope_can_be_empty_or_begin_a_session_again() {
        let mut market = Market::new("BINANCE", "BTCUSDTP");
        for sequence in [u64::MAX, 0, 1] {
            market.meta.publisher_sequence = sequence;
            let (tags, decoded) = market.send(&[], &[]);
            assert!(tags.is_empty() && decoded.packet.is_none());
            assert_eq!(decoded.meta.publisher_sequence, Some(sequence));
            let (_, decoded) = market.send(&[LiveMarketDataUpdate::RowBoundary], &[]);
            assert!(decoded.packet.is_none());
        }
    }

    #[test]
    fn contracts_are_scaled_to_base_units_as_over_nats() {
        let market = Market::new("OKX", "BTCUSDTP");
        let (_, decoded) = market.send(&[delta(64_000.1, 0.1 + 0.2)], &[]);
        let packet = decoded.packet.unwrap();
        let batch = packet.updates()[0].as_multi_level_book_update().unwrap();
        println!(
            "0.3 contracts are {} base units",
            batch.updates[0].qty_after
        );
    }

    #[test]
    fn a_number_that_is_not_finite_cannot_be_encoded() {
        let identity = RingIdentity::new(&RingMeta::new(
            "md.test",
            &Market::new("BINANCE", "BTCUSDTP").meta,
        ));
        let fields = LiveEnvelopeFields::new(0, EVENT, RECEIVED).frame_fields();
        let encode = |update: LiveMarketDataUpdate| {
            let mut frame = Vec::new();
            let no_rows: &[LiveBookRow] = &[];
            codec::encode(
                &mut frame,
                &identity.instrument,
                &fields,
                &[update],
                no_rows,
            )
        };
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(encode(delta(bad, 1.0)).is_err());
            assert!(encode(delta(1.0, bad)).is_err());
            assert!(
                encode(LiveMarketDataUpdate::BookSnapshot {
                    bids: vec![LiveBookLevel::new(1.0, bad)],
                    asks: vec![],
                })
                .is_err()
            );
            // A scalar may have no value.
            let scalar = LiveMarketDataUpdate::Scalar {
                key: "k".to_owned(),
                value: Some(bad),
            };
            assert!(encode(scalar).is_ok());
        }
    }

    #[test]
    fn a_frame_cut_short_or_with_unknown_bits_does_not_decode() {
        let market = Market::new("BINANCE", "BTCUSDTP");
        let identity = RingIdentity::new(&RingMeta::new("md.test", &market.meta));
        let updates = [
            LiveMarketDataUpdate::Update(Box::new(binance_trade(Some(true)))),
            LiveMarketDataUpdate::Update(Box::new(recorder_snapshot())),
            delta(1.0, 2.0),
        ];
        let rows = [LiveBookRow {
            from: 2,
            to: 3,
            content: content(),
        }];
        let fields = LiveEnvelopeFields::from(&market.meta).frame_fields();
        let mut frame = Vec::new();
        codec::encode(&mut frame, &identity.instrument, &fields, &updates, &rows).unwrap();
        codec::decode(&frame, &identity).unwrap();
        for len in 0..frame.len() {
            assert!(
                codec::decode(&frame[..len], &identity).is_err(),
                "{len} bytes"
            );
        }
        let mut longer = frame.clone();
        longer.push(0);
        assert!(codec::decode(&longer, &identity).is_err());
        let mut flagged = frame.clone();
        flagged[48] |= 2;
        assert!(codec::decode(&flagged, &identity).is_err());
        // No single wrong byte makes a decoder panic or allocate wildly.
        for at in 0..frame.len() {
            for bit in 0..8 {
                let mut wrong = frame.clone();
                wrong[at] ^= 1 << bit;
                let _ = codec::decode(&wrong, &identity);
            }
        }
    }

    fn fixtures() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data")
    }

    /// A replayed update as its recorder publishes it live: a typed trade or
    /// a recorder's own book image whole, everything else flat, and without
    /// what only the archive's rows say.
    fn as_recorded(mut update: MarketDataUpdate) -> Vec<LiveMarketDataUpdate> {
        update.header.source_received_timestamp_ns = None;
        update.header.writer_sequence = None;
        update.header.source_sequence = None;
        update.header.source_message_id = None;
        let whole = update.is_recorder_book_snapshot()
            || matches!(
                update.payload,
                MarketDataUpdatePayload::PublicTrade(
                    PublicTradeUpdate::Binance(_) | PublicTradeUpdate::Bybit(_)
                )
            );
        if whole {
            return vec![LiveMarketDataUpdate::Update(Box::new(update))];
        }
        update.header.venue_timestamp_ns = None;
        flat_live_updates_from_market_data_updates(vec![update])
    }

    /// Every archive segment kept as a fixture for the three venues, as
    /// `(exchange, instrument, start, end)`.
    fn segments() -> Vec<(&'static str, String, u64, u64)> {
        let mut segments = Vec::new();
        for (exchange, market) in [
            ("binance", "spot"),
            ("binance", "usdm"),
            ("bitget", "perp"),
            ("bitget", "spot"),
            ("bybit", "linear"),
            ("bybit", "spot"),
        ] {
            let mut dirs = vec![fixtures().join(exchange).join(market).join("events")];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(&dir).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        dirs.push(path);
                        continue;
                    }
                    let Some(stem) = path
                        .file_name()
                        .and_then(|name| name.to_str()?.strip_suffix(".avro"))
                    else {
                        continue;
                    };
                    let (start, end) = match stem.split_once('_') {
                        Some((start, end)) => (start.parse().unwrap(), end.parse().unwrap()),
                        None => {
                            let start: u64 = stem.parse().unwrap();
                            (start, start + 6 * 3_600_000_000_000)
                        }
                    };
                    let symbol = path.ancestors().nth(4).unwrap().file_name().unwrap();
                    let suffix = if market == "spot" { "" } else { "P" };
                    segments.push((
                        TYPED_EXCHANGES
                            .into_iter()
                            .find(|name| name.eq_ignore_ascii_case(exchange))
                            .unwrap(),
                        format!("{}{suffix}", symbol.to_str().unwrap()),
                        start,
                        end,
                    ));
                }
            }
        }
        segments.sort();
        segments
    }

    /// The envelopes of every kept Binance, Bybit, and Bitget segment, checked
    /// as the batcher publishes them against NATS, and for any that needs
    /// JSON. The first two venues' rows are as recorded but for their prices
    /// and sizes, which are made up (`tests/fixtures/synthetic_market_data`).
    #[test]
    fn recorded_segments_decode_as_over_nats_and_need_no_json() {
        let reader = HistoricalMarketDataReader::new(Some(fixtures())).unwrap();
        let segments = segments();
        assert_eq!(segments.len(), 34);
        UNCHECKED.set(usize::MAX);
        for (exchange, instrument, start, end) in segments {
            let id = InstrumentId::from(format!("{exchange}.{instrument}").as_str());
            let packets = reader
                .load_packets(&id, start, end)
                .unwrap_or_else(|error| panic!("{id} from {start}: {error:#}"));
            assert!(!packets.is_empty(), "{id} from {start}");
            TALLY.take();
            let mut batcher = LiveBatcher::new(
                BestEffortNatsPublisher::disabled(),
                LiveEnvelopeHeader::for_market(exchange, &instrument, None, "recorded"),
            );
            for packet in packets {
                let received = packet.timestamp() as i64;
                let updates = packet.into_updates().into_iter().flat_map(as_recorded);
                batcher.add(received - 1_000_000, received, None, updates.collect());
            }
            batcher.flush();
            let tally = TALLY.take();
            assert!(tally.envelopes > 0);
            assert!(!tally.tags.contains_key(&codec::TAG_UPDATE_JSON));
            println!(
                "{id} from {start}: {} envelopes, updates by tag {:?}, {} numbers off over NATS",
                tally.envelopes, tally.tags, tally.rounded
            );
        }
    }
}
