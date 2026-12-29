//! One USD-M market of the recorder driven by hand: book frames and trades
//! in, live envelopes out. The book state, the batches, and the bytes are the
//! recorder's own, so a test of a consumer sees what it gets in production.
//! Frames are applied as given: putting them in sequence is left out.

use super::config::{BinanceCategory, MarketConfig};
use super::diff_book::level_changes;
use super::*;
use std::path::Path;
use std::sync::OnceLock;

const SYMBOL: &str = "ETHUSDT";
/// The instrument a [`TestRecorder`]'s envelopes are for.
pub const TEST_INSTRUMENT: &str = "BINANCE.ETHUSDTP";
/// The most levels a side of a REST snapshot.
const SNAPSHOT_LIMIT: u16 = 1_000;

/// One side of a book frame, as `(price, size)`; a size of `0.0` in a diff
/// removes a level.
pub type TestLevels<'a> = &'a [(f64, f64)];

/// When a frame's content is from, by the venue, and when it was received.
#[derive(Clone, Copy, Debug)]
pub struct TestTimes {
    pub venue_ms: i64,
    pub received_ns: i64,
}

/// A recorder that publishes to the test and archives nothing. Frames given
/// one `received_ns` share an envelope, as those of one socket read do.
pub struct TestRecorder {
    market: MarketRuntime,
}

impl TestRecorder {
    /// `data_dir` is only named, not written to.
    pub fn new(data_dir: &Path) -> Result<Self> {
        static SCHEMA: OnceLock<Schema> = OnceLock::new();
        let schema = SCHEMA.get_or_init(|| {
            Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc"))
                .expect("the checked-in schema parses")
        });
        let config = MarketConfig {
            category: BinanceCategory::Usdm,
            symbol: SYMBOL.to_owned(),
            instrument_symbol: format!("{SYMBOL}P"),
            definition_json: "{}".to_owned(),
        };
        let header = LiveEnvelopeHeader::for_market(
            binance::VENUE,
            &config.instrument_symbol,
            Some(config.category.as_str()),
            "test",
        );
        let mut live = LiveBatcher::new(BestEffortNatsPublisher::disabled(), header);
        live.take_sent();
        let data_dir = data_dir.to_owned();
        let writer = new_background(schema, Codec::Null, data_dir, &config, 0, None)?;
        Ok(Self {
            market: MarketRuntime {
                live,
                book_state: BinanceBookState::default(),
                snapshot_limit: SNAPSHOT_LIMIT,
                writer,
            },
        })
    }

    /// The REST book that seeds the market.
    pub fn rest_snapshot(
        &mut self,
        update_id: i64,
        at: TestTimes,
        bids: TestLevels<'_>,
        asks: TestLevels<'_>,
    ) -> Result<()> {
        let payload = BinancePayload::Snapshot {
            bids: levels(bids),
            asks: levels(asks),
        };
        let event = event(Some(update_id), at, payload);
        self.market.append_rest_snapshot(event)
    }

    /// A diff of `@depth@100ms`.
    pub fn depth(
        &mut self,
        update_id: i64,
        at: TestTimes,
        bids: TestLevels<'_>,
        asks: TestLevels<'_>,
    ) -> Result<()> {
        self.market
            .append_event(event(Some(update_id), at, diff(bids, asks)))
    }

    /// A diff of `@depth@0ms`, which overlaps whatever depth the book holds.
    pub fn fast_depth(
        &mut self,
        update_id: i64,
        at: TestTimes,
        bids: TestLevels<'_>,
        asks: TestLevels<'_>,
    ) -> Result<()> {
        let mut event = event(Some(update_id), at, diff(bids, asks));
        event.previous_final_update_id = Some(0);
        self.market.append_fast_l2_event(update_id, event)
    }

    /// A `@bookTicker` frame.
    pub fn bbo(
        &mut self,
        update_id: i64,
        at: TestTimes,
        (bid_price, bid_size): (f64, f64),
        (ask_price, ask_size): (f64, f64),
    ) -> Result<()> {
        let payload = BinancePayload::Bbo {
            bid_price,
            bid_size,
            ask_price,
            ask_size,
        };
        self.market
            .append_event(event(Some(update_id), at, payload))
    }

    /// A trade on the book.
    pub fn trade(&mut self, at: TestTimes, aggressor: Side, price: f64, size: f64) -> Result<()> {
        let payload = BinancePayload::Trade {
            side: aggressor,
            price,
            size,
            trade_id: String::new(),
            extra: BinanceTradeExtra {
                buyer_is_maker: aggressor == Side::Sell,
                trade_type: Some("MARKET".to_owned()),
                ignore: None,
            },
        };
        self.market.append_event(event(None, at, payload))
    }

    /// End the socket read, and take the envelopes published since the last
    /// call.
    pub fn take_envelopes(&mut self) -> Vec<Vec<u8>> {
        self.market.live.flush();
        self.market.writer.discard_held();
        self.market.live.take_sent()
    }
}

fn levels(side: TestLevels<'_>) -> Vec<Level> {
    side.iter()
        .map(|&(price, size)| Level { price, size })
        .collect()
}

fn diff(bids: TestLevels<'_>, asks: TestLevels<'_>) -> BinancePayload {
    BinancePayload::L2Update {
        changes: level_changes(levels(bids), levels(asks)),
    }
}

fn event(update_id: Option<i64>, at: TestTimes, payload: BinancePayload) -> BinanceEvent {
    BinanceEvent {
        timestamp_ns: at.venue_ms * 1_000_000,
        event_timestamp_ns: None,
        received_timestamp_ns: at.received_ns,
        category: BinanceCategory::Usdm,
        symbol: SYMBOL.to_owned(),
        source_sequence: update_id,
        first_update_id: None,
        previous_final_update_id: None,
        st: None,
        fast_depth: false,
        match_ts_ms: Some(at.venue_ms),
        payload,
    }
}
