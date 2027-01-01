//! A Bitget recorder driven by hand: frames in, live envelopes out. Everything
//! between is what the recorder runs, so a test of a consumer sees the books,
//! batches, and bytes it gets in production.

use super::config::{BookChannel, Config, MarketConfig};
use super::parse::{BookUpdate, ParsedMessage, ParsedTrade};
use super::subscriptions::TradeConnection;
use super::{CategoryApp, bitget};
use crate::level_events::Level;
use crate::live_publish::BestEffortNatsPublisher;
use anyhow::Result;
use apache_avro::Schema;
use bitget::Category;
use monte_core::Side;
use std::path::Path;
use std::sync::OnceLock;
use tokio::time::Duration;

const SYMBOL: &str = "ETHUSDT";
/// The instrument a [`TestRecorder`]'s envelopes are for.
pub const TEST_INSTRUMENT: &str = "BITGET.ETHUSDTP";

/// One side of a book frame, as `(price, size)`.
pub type TestLevels<'a> = &'a [(f64, f64)];

/// A public trade as the venue sends it.
#[derive(Clone, Copy, Debug)]
pub struct TestTrade {
    pub id: u64,
    pub venue_ms: i64,
    pub aggressor: Side,
    pub price: f64,
    pub size: f64,
}

/// A perp recorder of `books1`, `books50`, and trades that publishes to the
/// test and archives nothing. Frames given one `received_ns` share an
/// envelope, as those of one socket read do.
pub struct TestRecorder {
    app: CategoryApp,
}

impl TestRecorder {
    /// `data_dir` is only named, not written to.
    pub fn new(data_dir: &Path) -> Result<Self> {
        static SCHEMA: OnceLock<Schema> = OnceLock::new();
        let schema = SCHEMA.get_or_init(|| {
            Schema::parse_str(include_str!("../../schemas/bitget_market_event.avsc"))
                .expect("the checked-in schema parses")
        });
        let config = Config {
            data_dir: data_dir.to_owned(),
            spot_ws_url: "ws://127.0.0.1:1".to_owned(),
            perp_ws_url: "ws://127.0.0.1:1".to_owned(),
            rest_url: "http://127.0.0.1:1".to_owned(),
            book_channels: vec![BookChannel::Books1, BookChannel::Books50],
            trade_connection: TradeConnection::Shared,
            trade_backfill: false,
            run_seconds: None,
            segment_duration: None,
            initial_lookback: Duration::ZERO,
            avro_codec: crate::recorder_common::AvroCodecChoice::Null,
            category: Some(Category::Perp),
            markets: vec![MarketConfig {
                category: Category::Perp,
                venue_symbol: SYMBOL.to_owned(),
                instrument_symbol: format!("{SYMBOL}P"),
                instrument: TEST_INSTRUMENT.to_owned(),
                definition_json: "{}".to_owned(),
            }],
        };
        let mut app =
            CategoryApp::with_publisher(config, schema, BestEffortNatsPublisher::disabled())?
                .remove(0);
        app.min_event_timestamp_ns = i64::MIN;
        for market in app.markets.values_mut() {
            market.live.take_sent();
        }
        Ok(Self { app })
    }

    /// A `books1` frame: the best level of each side.
    pub fn books1(
        &mut self,
        seq: i64,
        venue_ms: i64,
        received_ns: i64,
        bid: (f64, f64),
        ask: (f64, f64),
    ) -> Result<()> {
        let frame = (BookChannel::Books1, true, seq, None, venue_ms);
        self.book(frame, received_ns, &[bid], &[ask])
    }

    /// A `books50` snapshot, sent when the channel is subscribed.
    pub fn books50_snapshot(
        &mut self,
        seq: i64,
        venue_ms: i64,
        received_ns: i64,
        bids: TestLevels<'_>,
        asks: TestLevels<'_>,
    ) -> Result<()> {
        let frame = (BookChannel::Books50, true, seq, None, venue_ms);
        self.book(frame, received_ns, bids, asks)
    }

    /// A `books50` update of the state at `previous_seq`; a size of `0.0`
    /// removes a level.
    pub fn books50_update(
        &mut self,
        (previous_seq, seq): (i64, i64),
        venue_ms: i64,
        received_ns: i64,
        bids: TestLevels<'_>,
        asks: TestLevels<'_>,
    ) -> Result<()> {
        let frame = (
            BookChannel::Books50,
            false,
            seq,
            Some(previous_seq),
            venue_ms,
        );
        self.book(frame, received_ns, bids, asks)
    }

    fn book(
        &mut self,
        (channel, snapshot, seq, pseq, venue_ms): (BookChannel, bool, i64, Option<i64>, i64),
        received_ns: i64,
        bids: TestLevels<'_>,
        asks: TestLevels<'_>,
    ) -> Result<()> {
        let levels = |side: TestLevels<'_>| {
            side.iter()
                .map(|&(price, size)| Level { price, size })
                .collect()
        };
        let update = BookUpdate {
            venue_symbol: SYMBOL.to_owned(),
            channel,
            snapshot,
            seq,
            pseq,
            timestamp_ns: venue_ms * 1_000_000,
            event_timestamp_ns: None,
            bids: levels(bids),
            asks: levels(asks),
        };
        self.app
            .handle_parsed(ParsedMessage::Books(vec![update]), received_ns)?;
        Ok(())
    }

    /// One trade frame.
    pub fn trades(&mut self, trades: &[TestTrade], received_ns: i64) -> Result<()> {
        // The parser hands trades on as Bitget sends them, newest first.
        let trades = trades
            .iter()
            .rev()
            .map(|trade| ParsedTrade {
                venue_symbol: SYMBOL.to_owned(),
                timestamp_ns: trade.venue_ms * 1_000_000,
                event_timestamp_ns: None,
                side: trade.aggressor,
                price: trade.price,
                size: trade.size,
                trade_id: trade.id.to_string(),
                rpi: None,
            })
            .collect();
        self.app
            .handle_parsed(ParsedMessage::Trades(trades), received_ns)?;
        Ok(())
    }

    /// Write the periodic minute image now, if there is a book.
    pub fn minute_image(&mut self, now_ns: i64) -> Result<()> {
        for market in self.app.markets.values_mut() {
            if market.next_image_ns.is_some() {
                market.next_image_ns = Some(now_ns);
            }
        }
        self.app.write_due_images(now_ns)
    }

    /// Lose the book connection: every depth is emptied until it is
    /// subscribed again.
    pub fn disconnect(&mut self, now_ns: i64) -> Result<()> {
        self.app.empty_books(now_ns)
    }

    /// Whether `books50` has its place. After a gap it waits for a snapshot.
    pub fn books50_is_synced(&self) -> bool {
        self.app.markets[SYMBOL].book.is_depth_synced(50)
    }

    /// End the socket read, and take the envelopes published since the last
    /// call.
    pub fn take_envelopes(&mut self) -> Vec<Vec<u8>> {
        self.app.resubscribe.clear();
        #[cfg(test)]
        self.app.reports.clear();
        let mut envelopes = Vec::new();
        for market in self.app.markets.values_mut() {
            market.live.flush();
            market.writer.discard_held();
            envelopes.extend(market.live.take_sent());
        }
        envelopes
    }
}
