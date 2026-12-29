//! Ondo Perps public WebSocket market data recorder.
//!
//! Connects to `wss://api.ondoperps.xyz/ws` (no key) and subscribes to:
//! - `depthBooksPerps` with `limit` levels (20 by default) and no
//!   `depthLevels`, so prices keep the venue's own `quoteIncrement`: a whole
//!   image of each side about every 250 ms;
//! - `tradesPerps`: every public trade with its aggressor side and `id`.
//!
//! Each market is archived under `ondo/events/<SYMBOL>/` in 15-minute UTC
//! segments. A depth image is archived as a whole `Snapshot` the first time
//! a market's book arrives, as the first book of every segment, and at least
//! every minute ([`IMAGE_INTERVAL_NS`]), so replay seeds from a snapshot at
//! any minute (`seeds_from_snapshot`). Every other image is archived as an
//! `L2Update` holding only the levels it changed against the book archived
//! before it, a level it no longer lists at size zero; an image that changes
//! nothing writes no row. Replaying the snapshot and the updates rebuilds
//! every image level for level. Trades are archived once per `id`.
//!
//! Which markets: every recordable perpetual `GET /v1/markets` lists when
//! `MARKET_DATA_RECORDED_INSTRUMENTS` is unset (or `ONDO_RECORD_ALL=1`),
//! rediscovered every `ONDO_REDISCOVER_SECONDS` (600) so new listings are
//! hot-added; else exactly the file's `{"market": "AAPL-USD.P"}` entries.

use crate::avro_files::live_segment_start_for;
use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, LevelPayload, is_print};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, IMAGE_INTERVAL_NS, ShutdownSignal, env_var_any, initial_lookback_env,
    market_data_root_env, now_timestamp_ns, optional_long_value, parse_buy_sell_side,
    parse_segment_duration_env, rest_client, run_seconds_env,
};
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::Side;
use monte_venues::ondo::public::{
    self as ondo, MarketDefinition, MarketSelection,
    wire::{self, Channel, FrameKind},
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

const VENUE: &str = ondo::VENUE;
const DATA_DIR_NAME: &str = "ondo";
/// `1`/`true` records every recordable market; `0`/`false` needs the file.
pub const RECORD_ALL_ENV: &str = "ONDO_RECORD_ALL";
/// How often record-all mode looks for new listings; `0` never does.
pub const REDISCOVER_ENV: &str = "ONDO_REDISCOVER_SECONDS";
const DEFAULT_REDISCOVER_SECONDS: u64 = 600;
/// The book depth asked of `depthBooksPerps`.
pub const DEPTH_LIMIT_ENV: &str = "ONDO_DEPTH_LIMIT";
const MAX_DEPTH_LIMIT: u32 = 100;
/// Trade ids remembered per market to drop a trade sent twice.
const RECENT_TRADE_IDS: usize = 8192;
const STATS_INTERVAL: Duration = Duration::from_secs(300);

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    eprintln!(
        "Ondo recorder: {} markets ({}), depth limit {}",
        config.markets.len(),
        match config.selection {
            MarketSelection::All => "all recordable",
            MarketSelection::Listed(_) => "listed",
        },
        config.depth_limit
    );
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../schemas/ondo_events_market_event.avsc"))
            .context("failed to parse Ondo Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

#[derive(Clone, Debug)]
struct Config {
    data_dir: PathBuf,
    ws_url: String,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    depth_limit: u32,
    selection: MarketSelection,
    markets: Vec<MarketConfig>,
}

#[derive(Clone, Debug)]
struct MarketConfig {
    market: String,
    instrument_symbol: String,
    market_dir: String,
    definition_json: String,
}

impl MarketConfig {
    fn new(definition: &MarketDefinition) -> Result<Self> {
        Ok(Self {
            market: definition.market.clone(),
            instrument_symbol: definition.symbol().to_owned(),
            market_dir: definition.market_dir(),
            definition_json: serde_json::to_string(definition)
                .context("failed to serialize Ondo MarketDefinition")?,
        })
    }
}

/// An entry of the recorded instruments file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market: String,
}

impl Config {
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let selection = selection_from_env()?;
        let rest_url =
            env_var_any(&["ONDO_REST_URL"]).unwrap_or_else(|| ondo::DEFAULT_REST_URL.to_owned());
        let http = rest_client(VENUE)?;
        let definitions = ondo::resolve_markets(&http, &rest_url, &selection)
            .await
            .map_err(|error| anyhow!(error))?;
        Ok(Self {
            data_dir: market_data_root_env().join(DATA_DIR_NAME),
            ws_url: env_var_any(&["ONDO_WS_URL"])
                .unwrap_or_else(|| ondo::DEFAULT_WS_URL.to_owned()),
            run_seconds: run_seconds_env()?,
            segment_duration: parse_segment_duration_env()?,
            initial_lookback: initial_lookback_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            depth_limit: depth_limit_env()?,
            selection,
            markets: definitions
                .iter()
                .map(MarketConfig::new)
                .collect::<Result<_>>()?,
        })
    }
}

/// `1`/`true`/`yes`, `0`/`false`/`no`, or unset (also blank).
fn bool_env(name: &str) -> Result<Option<bool>> {
    let Some(raw) = env_var_any(&[name]) else {
        return Ok(None);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "" => Ok(None),
        "1" | "true" | "yes" => Ok(Some(true)),
        "0" | "false" | "no" => Ok(Some(false)),
        other => bail!("{name} must be 1 or 0, got {other:?}"),
    }
}

fn selection_from_env() -> Result<MarketSelection> {
    let record_all = bool_env(RECORD_ALL_ENV)?;
    let listed =
        env_var_any(&[RECORDED_INSTRUMENTS_ENV]).is_some_and(|path| !path.trim().is_empty());
    match (record_all, listed) {
        (Some(true), true) => bail!(
            "{RECORD_ALL_ENV}=1 records every market and {RECORDED_INSTRUMENTS_ENV} lists some: \
             unset one of them"
        ),
        (Some(false), false) => bail!("{RECORD_ALL_ENV}=0 needs {RECORDED_INSTRUMENTS_ENV}"),
        (_, true) => Ok(MarketSelection::Listed(
            load_recorded::<RecordedMarket>()?
                .into_iter()
                .map(|entry| entry.market)
                .collect(),
        )),
        (Some(true) | None, false) => Ok(MarketSelection::All),
    }
}

fn depth_limit_env() -> Result<u32> {
    let Some(raw) = env_var_any(&[DEPTH_LIMIT_ENV]) else {
        return Ok(ondo::DEFAULT_DEPTH_LIMIT);
    };
    let limit: u32 = raw
        .trim()
        .parse()
        .with_context(|| format!("invalid {DEPTH_LIMIT_ENV} {raw:?}"))?;
    if !(1..=MAX_DEPTH_LIMIT).contains(&limit) {
        bail!("{DEPTH_LIMIT_ENV} must be in 1..={MAX_DEPTH_LIMIT}, got {limit}");
    }
    Ok(limit)
}

fn rediscover_interval_env() -> Result<Option<Duration>> {
    let seconds = match env_var_any(&[REDISCOVER_ENV]) {
        Some(raw) => raw
            .trim()
            .parse::<u64>()
            .with_context(|| format!("invalid {REDISCOVER_ENV} {raw:?}"))?,
        None => DEFAULT_REDISCOVER_SECONDS,
    };
    Ok((seconds != 0).then(|| Duration::from_secs(seconds)))
}

/// Watch for markets to add: the recorded instruments file when it lists
/// them, else `/v1/markets` itself.
fn spawn_refresh(selection: &MarketSelection) -> Result<Option<UnboundedReceiver<Config>>> {
    match selection {
        MarketSelection::Listed(_) => {
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)
        }
        MarketSelection::All => {
            let Some(period) = rediscover_interval_env()? else {
                return Ok(None);
            };
            let (sender, receiver) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                let mut tick = skip_interval(period);
                loop {
                    tick.tick().await;
                    match Config::from_env().await {
                        Ok(config) => {
                            if sender.send(config).is_err() {
                                break;
                            }
                        }
                        Err(error) => eprintln!("Ondo market rediscovery failed: {error:#}"),
                    }
                }
            });
            Ok(Some(receiver))
        }
    }
}

type OndoPayload = LevelPayload<()>;

/// A positive, finite price as an ordered map key: the bits of a positive
/// double order as the double does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PriceKey(u64);

impl PriceKey {
    fn new(price: f64) -> Self {
        debug_assert!(price.is_finite() && price > 0.0, "{price}");
        Self(price.to_bits())
    }

    fn price(self) -> f64 {
        f64::from_bits(self.0)
    }
}

/// One side of a book image: price to size, every size positive.
type SideLevels = BTreeMap<PriceKey, f64>;

/// A whole image of the top of a market's book.
#[derive(Clone, Debug, Default, PartialEq)]
struct BookImage {
    bids: SideLevels,
    asks: SideLevels,
}

impl BookImage {
    fn new(bids: &[Level], asks: &[Level]) -> Self {
        let side = |levels: &[Level]| -> SideLevels {
            levels
                .iter()
                .filter(|level| level.size > 0.0)
                .map(|level| (PriceKey::new(level.price), level.size))
                .collect()
        };
        Self {
            bids: side(bids),
            asks: side(asks),
        }
    }

    /// Bids best (highest) first.
    fn bid_levels(&self) -> Vec<Level> {
        self.bids
            .iter()
            .rev()
            .map(|(price, size)| Level {
                price: price.price(),
                size: *size,
            })
            .collect()
    }

    /// Asks best (lowest) first.
    fn ask_levels(&self) -> Vec<Level> {
        self.asks
            .iter()
            .map(|(price, size)| Level {
                price: price.price(),
                size: *size,
            })
            .collect()
    }

    fn is_crossed(&self) -> bool {
        match (self.bids.last_key_value(), self.asks.first_key_value()) {
            (Some((bid, _)), Some((ask, _))) => bid >= ask,
            _ => false,
        }
    }

    /// The level changes that turn `self` into `next`: every level whose
    /// size differs, and every level `next` no longer holds at size zero.
    /// Bids are listed best first, then asks best first, so each side is in
    /// book order (`Feed`'s level batch applies it with one cursor).
    fn changes_to(&self, next: &Self) -> Vec<LevelChange> {
        let mut changes = side_changes(Side::Buy, &self.bids, &next.bids);
        changes.reverse();
        changes.extend(side_changes(Side::Sell, &self.asks, &next.asks));
        changes
    }
}

/// `side`'s changes from `old` to `new`, in ascending price.
fn side_changes(side: Side, old: &SideLevels, new: &SideLevels) -> Vec<LevelChange> {
    let prices: BTreeSet<PriceKey> = old.keys().chain(new.keys()).copied().collect();
    prices
        .into_iter()
        .filter_map(|price| match (old.get(&price), new.get(&price)) {
            (Some(before), Some(after)) if before == after => None,
            (_, Some(after)) => Some(LevelChange {
                side,
                price: price.price(),
                size: *after,
            }),
            (Some(_), None) => Some(LevelChange {
                side,
                price: price.price(),
                size: 0.0,
            }),
            (None, None) => None,
        })
        .collect()
}

/// What one depth image becomes in the archive.
#[derive(Clone, Debug, PartialEq)]
enum BookRecord {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    Changes(Vec<LevelChange>),
    /// Nothing changed: no row.
    Unchanged,
}

/// The book a market's archive holds so far, and when it last held a whole
/// image.
#[derive(Debug, Default)]
struct BookState {
    recorded: Option<BookImage>,
    last_snapshot_ns: i64,
    last_snapshot_segment_ns: i64,
}

impl BookState {
    /// Archive `image`, received at `received_ns` into the segment starting
    /// at `segment_start_ns`.
    fn record(&mut self, image: BookImage, received_ns: i64, segment_start_ns: i64) -> BookRecord {
        let snapshot_due = self.recorded.is_none()
            || segment_start_ns != self.last_snapshot_segment_ns
            || received_ns.saturating_sub(self.last_snapshot_ns) >= IMAGE_INTERVAL_NS;
        if snapshot_due {
            let record = BookRecord::Snapshot {
                bids: image.bid_levels(),
                asks: image.ask_levels(),
            };
            self.recorded = Some(image);
            self.last_snapshot_ns = received_ns;
            self.last_snapshot_segment_ns = segment_start_ns;
            return record;
        }
        let changes = self
            .recorded
            .as_ref()
            .map(|recorded| recorded.changes_to(&image))
            .unwrap_or_default();
        self.recorded = Some(image);
        if changes.is_empty() {
            BookRecord::Unchanged
        } else {
            BookRecord::Changes(changes)
        }
    }
}

/// The most recent trade ids of a market, to drop a trade sent twice.
#[derive(Debug, Default)]
struct RecentIds {
    seen: HashSet<String>,
    order: VecDeque<String>,
}

impl RecentIds {
    /// Whether `id` is new; remembers it.
    fn insert(&mut self, id: &str) -> bool {
        if self.seen.contains(id) {
            return false;
        }
        self.seen.insert(id.to_owned());
        self.order.push_back(id.to_owned());
        if self.order.len() > RECENT_TRADE_IDS
            && let Some(oldest) = self.order.pop_front()
        {
            self.seen.remove(&oldest);
        }
        true
    }
}

#[derive(Debug, Default)]
struct Stats {
    depth_frames: u64,
    snapshots: u64,
    updates: u64,
    unchanged: u64,
    trades: u64,
    duplicate_trades: u64,
    stale_books: u64,
    crossed_books: u64,
    sequence_gaps: u64,
}

fn parse_levels(raw: &[wire::RawLevel<'_>], field: &str) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for (price, size) in raw {
        let price = ondo::parse_decimal(price, field).map_err(|error| anyhow!(error))?;
        let size = ondo::parse_decimal(size, field).map_err(|error| anyhow!(error))?;
        if price <= 0.0 || size < 0.0 {
            bail!("{VENUE} {field} level with price {price} and size {size}");
        }
        if size > 0.0 {
            levels.push(Level { price, size });
        }
    }
    Ok(levels)
}

fn venue_time_ns(raw: Option<&str>, received_ns: i64, what: &str) -> Result<i64> {
    match raw {
        Some(raw) => ondo::parse_time_ns(raw, what).map_err(|error| anyhow!(error)),
        None => Ok(received_ns),
    }
}

fn encode_avro_event(
    sequence_number: i64,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    market: &str,
    payload: OndoPayload,
) -> Value {
    let event_type = payload.event_type();
    Value::Record(vec![
        ("eventType".to_owned(), event_type),
        ("sequenceNumber".to_owned(), Value::Long(sequence_number)),
        (
            "sourceSequence".to_owned(),
            optional_long_value(source_sequence),
        ),
        ("timestampNs".to_owned(), Value::Long(timestamp_ns)),
        (
            "receivedTimestampNs".to_owned(),
            Value::Long(received_timestamp_ns),
        ),
        ("symbol".to_owned(), Value::String(market.to_owned())),
        ("payload".to_owned(), payload.to_avro()),
    ])
}

struct MarketRuntime {
    config: MarketConfig,
    recording_start_ns: i64,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    book: BookState,
    trade_ids: RecentIds,
    depth_sequence: Option<u64>,
    trade_sequence: Option<u64>,
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    segment_duration_ns: Option<i64>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    stats: Stats,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        Self::new(config, schema, now_timestamp_ns()?)
    }

    fn new(config: Config, schema: &'static Schema, recording_start_ns: i64) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let segment_duration_ns = config
            .segment_duration
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64);
        let publisher = BestEffortNatsPublisher::from_env("ondo-market-data-writer");
        let publisher_session_id = new_publisher_session_id("ondo");
        let mut app = Self {
            config,
            schema,
            markets: HashMap::new(),
            segment_duration_ns,
            min_event_timestamp_ns: recording_start_ns.saturating_sub(lookback_ns),
            publisher,
            publisher_session_id,
            stats: Stats::default(),
        };
        for market in app.config.markets.clone() {
            let runtime = app.build_market(&market, recording_start_ns)?;
            app.markets.insert(market.market.clone(), runtime);
        }
        Ok(app)
    }

    fn build_market(
        &self,
        market: &MarketConfig,
        recording_start_ns: i64,
    ) -> Result<MarketRuntime> {
        let writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema: self.schema,
            codec: self.config.avro_codec.codec(),
            dataset_dir: self.config.data_dir.join("events"),
            market_dir: market.market_dir.clone(),
            metadata: vec![
                ("exchange".to_owned(), VENUE.to_owned()),
                ("stream".to_owned(), "events".to_owned()),
                ("symbol".to_owned(), market.instrument_symbol.clone()),
                ("venue_symbol".to_owned(), market.market.clone()),
                (
                    "market_definition".to_owned(),
                    market.definition_json.clone(),
                ),
            ],
            recording_start_ns,
            segment_duration: self.config.segment_duration,
            label: "Ondo",
        });
        Ok(MarketRuntime {
            config: market.clone(),
            recording_start_ns,
            live: LiveBatcher::new(
                self.publisher.clone(),
                LiveEnvelopeHeader::for_market(
                    VENUE,
                    &market.instrument_symbol,
                    Some("perp"),
                    &self.publisher_session_id,
                ),
            ),
            writer: BackgroundAvroWriter::spawn(
                "Ondo",
                format!("ondo-avro-{}", market.instrument_symbol),
                writer,
            )?,
            book: BookState::default(),
            trade_ids: RecentIds::default(),
            depth_sequence: None,
            trade_sequence: None,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        self.log_stats();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(self.config.ws_url.as_str())
            .await
            .with_context(|| format!("failed to connect {}", self.config.ws_url))?;
        let markets: Vec<String> = self
            .config
            .markets
            .iter()
            .map(|m| m.market.clone())
            .collect();
        Self::subscribe(&mut ws, &markets, self.config.depth_limit).await?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(Duration::from_secs(ondo::PING_INTERVAL_SECS));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stats_tick = skip_interval(STATS_INTERVAL);
        let mut last_message = Instant::now();
        let mut refresh = spawn_refresh(&self.config.selection)?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!("Ondo websocket silent for {}s", DEFAULT_SILENCE_LIMIT.as_secs());
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = stats_tick.tick() => self.log_stats(),
                next_config = recv_refresh(&mut refresh) => {
                    match next_config {
                        Some(next_config) => self.refresh_config(&mut ws, next_config).await?,
                        None => refresh = None,
                    }
                }
                _ = shutdown.recv() => break,
                _ = async {
                    match stop_at {
                        Some(stop_at) => sleep_until(stop_at).await,
                        None => std::future::pending::<()>().await,
                    }
                } => break,
                _ = heartbeat.tick() => {
                    ws.send(Message::Text(wire::PING.into()))
                        .await
                        .context("failed to send Ondo ping")?;
                }
                next = ws.next() => {
                    last_message = Instant::now();
                    drain_ready_frames(&mut ws, &receive_clock, next, "Ondo", |text, received_ns| {
                        self.handle_text(text, received_ns)
                    })
                    .await?;
                    self.flush_live()?;
                }
            }
        }
        Ok(())
    }

    async fn subscribe<S>(ws: &mut S, markets: &[String], depth_limit: u32) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        for channel in [Channel::DepthBooks, Channel::Trades] {
            for message in wire::subscribe_messages(channel, markets, depth_limit) {
                ws.send(Message::Text(message.into()))
                    .await
                    .with_context(|| format!("failed to subscribe to Ondo {}", channel.name()))?;
            }
        }
        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, next: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if next.ws_url != self.config.ws_url || next.depth_limit != self.config.depth_limit {
            eprintln!("Ondo ws_url or depth limit changed; restart the recorder to apply it");
        }
        let now_ns = now_timestamp_ns()?;
        let mut added = Vec::new();
        for market in &next.markets {
            if self.markets.contains_key(&market.market) {
                continue;
            }
            let runtime = self.build_market(market, now_ns)?;
            eprintln!(
                "hot-added Ondo market {} ({})",
                market.instrument_symbol, market.market
            );
            added.push(market.market.clone());
            self.markets.insert(market.market.clone(), runtime);
        }
        let depth_limit = self.config.depth_limit;
        let ws_url = self.config.ws_url.clone();
        self.config = Config {
            ws_url,
            depth_limit,
            ..next
        };
        if !added.is_empty() {
            Self::subscribe(ws, &added, depth_limit).await?;
        }
        Ok(())
    }

    fn handle_text(&mut self, text: &str, received_ns: i64) -> Result<()> {
        let header: wire::Header<'_> =
            serde_json::from_str(text).with_context(|| format!("bad Ondo frame: {text}"))?;
        match header.frame_kind() {
            FrameKind::Update(Channel::DepthBooks) => {
                self.handle_depth(text, header.sequence, received_ns)
            }
            FrameKind::Update(Channel::Trades) => {
                self.handle_trades(text, header.sequence, received_ns)
            }
            FrameKind::Update(_)
            | FrameKind::UnknownUpdate(_)
            | FrameKind::Subscribed
            | FrameKind::Unsubscribed
            | FrameKind::Pong => Ok(()),
            FrameKind::Error => bail!("Ondo error frame: {text}"),
            FrameKind::Other(kind) => {
                eprintln!("Ondo ignoring frame type {kind:?}");
                Ok(())
            }
        }
    }

    fn handle_depth(&mut self, text: &str, sequence: Option<u64>, received_ns: i64) -> Result<()> {
        let frame: wire::BookFrame<'_> =
            serde_json::from_str(text).with_context(|| format!("bad Ondo depth frame: {text}"))?;
        for entry in frame.data {
            let Some(market) = self.markets.get_mut(entry.market.as_ref()) else {
                continue;
            };
            self.stats.depth_frames += 1;
            if let Some(sequence) = sequence {
                if let Some(previous) = market.depth_sequence {
                    if sequence <= previous {
                        // An image older than one archived already.
                        self.stats.stale_books += 1;
                        continue;
                    }
                    if sequence > previous + 1 {
                        self.stats.sequence_gaps += 1;
                    }
                }
                market.depth_sequence = Some(sequence);
            }
            let timestamp_ns = venue_time_ns(entry.time.as_deref(), received_ns, "depth time")?;
            let image = BookImage::new(
                &parse_levels(&entry.bids, "depth bid")?,
                &parse_levels(&entry.asks, "depth ask")?,
            );
            if image.is_crossed() {
                // The venue's own book never crosses; skip an image that does
                // and let the next one (~250 ms later) restate the book.
                self.stats.crossed_books += 1;
                eprintln!("Ondo {} sent a crossed depth image; skipped", entry.market);
                continue;
            }
            let segment_start_ns = live_segment_start_for(
                received_ns,
                market.recording_start_ns,
                self.segment_duration_ns,
            );
            let source_sequence = sequence.and_then(|s| i64::try_from(s).ok());
            let payload = match market.book.record(image, received_ns, segment_start_ns) {
                BookRecord::Snapshot { bids, asks } => {
                    self.stats.snapshots += 1;
                    OndoPayload::Snapshot { bids, asks }
                }
                BookRecord::Changes(changes) => {
                    self.stats.updates += 1;
                    OndoPayload::L2Update { changes }
                }
                BookRecord::Unchanged => {
                    self.stats.unchanged += 1;
                    continue;
                }
            };
            record_event(market, source_sequence, timestamp_ns, received_ns, payload);
        }
        Ok(())
    }

    fn handle_trades(&mut self, text: &str, sequence: Option<u64>, received_ns: i64) -> Result<()> {
        let frame: wire::TradeFrame<'_> =
            serde_json::from_str(text).with_context(|| format!("bad Ondo trade frame: {text}"))?;
        for entry in frame.data {
            let Some(market) = self.markets.get_mut(entry.market.as_ref()) else {
                continue;
            };
            if let Some(sequence) = sequence {
                if market
                    .trade_sequence
                    .is_some_and(|previous| sequence > previous + 1)
                {
                    self.stats.sequence_gaps += 1;
                }
                market.trade_sequence =
                    Some(market.trade_sequence.map_or(sequence, |p| p.max(sequence)));
            }
            let timestamp_ns = venue_time_ns(entry.time.as_deref(), received_ns, "trade time")?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let price = ondo::parse_decimal(&entry.price, "trade price").map_err(|e| anyhow!(e))?;
            let size = ondo::parse_decimal(&entry.size, "trade size").map_err(|e| anyhow!(e))?;
            if !is_print(price, size) {
                continue;
            }
            let side = parse_buy_sell_side(VENUE, &entry.aggressor_side)?;
            if !market.trade_ids.insert(&entry.id) {
                self.stats.duplicate_trades += 1;
                continue;
            }
            self.stats.trades += 1;
            let payload = OndoPayload::Trade {
                side,
                price,
                size,
                trade_id: entry.id.into_owned(),
                extra: (),
            };
            let source_sequence = sequence.and_then(|s| i64::try_from(s).ok());
            record_event(market, source_sequence, timestamp_ns, received_ns, payload);
        }
        Ok(())
    }

    fn log_stats(&self) {
        let s = &self.stats;
        eprintln!(
            "Ondo recorder stats: markets={} depth_frames={} snapshots={} updates={} \
             unchanged={} trades={} duplicate_trades={} stale_books={} crossed_books={} \
             sequence_gaps={}",
            self.markets.len(),
            s.depth_frames,
            s.snapshots,
            s.updates,
            s.unchanged,
            s.trades,
            s.duplicate_trades,
            s.stale_books,
            s.crossed_books,
            s.sequence_gaps
        );
    }

    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
            market.writer.release()?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        let mut first_error = None;
        for market in self.markets.values_mut() {
            if let Err(error) = market.writer.close()
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn record_event(
    market: &mut MarketRuntime,
    source_sequence: Option<i64>,
    timestamp_ns: i64,
    received_ns: i64,
    payload: OndoPayload,
) {
    let updates = payload.live_updates(ArchivedTradeSide::Aggressor);
    let venue_market = market.config.market.clone();
    let sequence_number = market
        .live
        .add(timestamp_ns, received_ns, source_sequence, updates);
    market.writer.hold_with(received_ns, move || {
        encode_avro_event(
            sequence_number,
            source_sequence,
            timestamp_ns,
            received_ns,
            &venue_market,
            payload,
        )
    });
}

#[cfg(test)]
#[path = "ondo_tests.rs"]
mod tests;
