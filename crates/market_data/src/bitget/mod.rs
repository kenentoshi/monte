//! Bitget v3 public market-data recorder for Spot and USDT-settled perpetual
//! futures.
//!
//! Each category (`spot` or `perp`) has one WebSocket connection for books and
//! one for trades (or one for both, see [`TradeConnection`]) to Bitget's public
//! SBE endpoint (`wss://ws.bitget.com/v3/ws/public/sbe`), each reconnected on
//! its own, subscribing by default to `books1` (real-time BBO snapshot, SBE template
//! `1002`), `books50` (20 ms 50-level-per-side snapshot + `seq`/`pseq`
//! incremental diffs, SBE template `1001`), and `publicTrade` (SBE template
//! `1003`). Text JSON frames (`wss://ws.bitget.com/v3/ws/public`) remain
//! supported when `BITGET_WS_URL` is overridden.
//!
//! A multi-depth [`MergedBook`] per market arbitrates the fast `books1` (and
//! optional JSON `books5`) snapshots over `books50` using Bitget's shared `seq`
//! sequence space, verifies `seq`/`pseq` continuity on incremental channels,
//! resubscribes a gapped channel for a fresh snapshot, and writes a periodic
//! minute book image so replay can seed close to any start time.
//!
//! Trades missed while disconnected or stopped are fetched later over REST,
//! into a dataset of their own (see [`trade_backfill`]).

pub(crate) mod book;
mod config;
#[cfg(test)]
mod lane_tests;
mod parse;
mod sbe;
mod subscriptions;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
#[cfg(test)]
mod tests;
mod trade_backfill;
mod trade_backfill_files;
#[cfg(test)]
mod trade_backfill_tests;
mod trade_gap;
mod trade_history;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::ArchivedTradeSide;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader, new_publisher_session_id,
};
use crate::local_book::PrevSequenceCheck;
use crate::merged_book::{DepthSpec, MergedBook, MergedUpdate};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns, optional_long_value,
    optional_string_value, periodic_images_enabled,
};
use crate::recorder_lanes::{Lane, LaneEvent, limit_write, next_event, stopped, unless_stopped};
use crate::recorder_websocket::{Handled, skip_interval};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{BookChannel, Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, future::try_join_all};
use monte_feed::BookContent;
use monte_venues::bitget::{self, Category};
use parse::{
    BitgetPayload, BitgetTradeExtra, BookUpdate, ParsedMessage, ParsedTrade, parse_message,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use subscriptions::{Carries, Subscriptions, Topic, TradeConnection};
use tokio::time::{Duration, Instant, interval};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use trade_backfill::{BackfillSettings, TradeBackfill};
use trade_gap::{TradeTail, Watermark};

/// Consecutive sequence gaps on one market's channel from which resubscribing
/// that channel has not helped: the whole market is emptied and resubscribed.
const GAPS_BEFORE_REBUILD: u32 = 3;
/// The wait before the second rebuild in a row, doubling up to a minute, so a
/// market that never recovers does not use up the venue's request limit.
const REBUILD_DELAY: Duration = Duration::from_millis(if cfg!(test) { 40 } else { 1_000 });
const MAX_REBUILD_DELAY: Duration = Duration::from_secs(60);
/// How long after losing the book connection trades on their own connection
/// still go out live. Any envelope keeps a feed from going silent, so without
/// this a consumer would hold its resting orders, with no book, for as long as
/// the outage lasts. Must stay under the 30 s of silence it cancels them after.
const LIVE_TRADE_GATE_AFTER_BOOK_DOWN: Duration =
    Duration::from_secs(if cfg!(test) { 2 } else { 15 });
/// How often the last trade recorded in each market is kept for the next run.
/// Kept late it only costs time: that run looks for later trades on disk.
const WATERMARK_INTERVAL: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 5_000 });
/// Most turns of the run loop the venue's frames take while a minute image is
/// due, so a socket that never runs dry delays an image but cannot stop it.
const MAX_FRAME_TURNS_BEFORE_IMAGE: u32 = 32;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    match config.category {
        Some(category) => crate::archive_lock::claim_category(&config.data_dir, category.as_str())?,
        None => crate::archive_lock::claim(&config.data_dir)?,
    }
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/bitget_market_event.avsc"))
            .context("failed to parse Bitget Avro schema")?,
    ));
    let apps = CategoryApp::from_config(config, schema)?;
    try_join_all(apps.into_iter().map(CategoryApp::run)).await?;
    Ok(())
}

struct CategoryApp {
    category: Category,
    ws_url: String,
    book_channels: Vec<BookChannel>,
    trade_connection: TradeConnection,
    data_dir: PathBuf,
    avro_codec: Codec,
    segment_duration: Option<Duration>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    resubscribe: Vec<Resubscribe>,
    subscriptions: Subscriptions,
    backfill: TradeBackfill,
    /// When the last frame handled was received, on any connection.
    last_received_ns: i64,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
    /// What [`Self::report`] printed.
    #[cfg(test)]
    reports: Vec<serde_json::Value>,
}

/// A topic to subscribe afresh at `due`.
struct Resubscribe {
    symbol: String,
    topic: Topic,
    due: Instant,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let publisher = BestEffortNatsPublisher::from_env("bitget-market-data-writer");
        Self::with_publisher(config, schema, publisher)
    }

    fn with_publisher(
        config: Config,
        schema: &'static Schema,
        publisher: BestEffortNatsPublisher,
    ) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher_session_id = new_publisher_session_id("bitget");
        let depth_specs: Vec<DepthSpec> = config
            .book_channels
            .iter()
            .map(|ch| ch.depth_spec())
            .collect();
        let categories: Vec<_> = [Category::Spot, Category::Perp]
            .into_iter()
            .filter(|&category| config.markets.iter().any(|m| m.category == category))
            .collect();
        if categories.is_empty() {
            bail!("the recorded instruments list no Bitget market");
        }
        let backfill = BackfillSettings {
            data_dir: config.data_dir.clone(),
            rest_url: config.rest_url.clone(),
            codec: config.avro_codec.codec(),
            enabled: config.trade_backfill,
        };
        let mut apps = Vec::new();
        for (category, mut backfill) in TradeBackfill::start(backfill, &categories)? {
            let markets = config
                .markets
                .iter()
                .filter(|market| market.category == category)
                .map(|market| {
                    Ok((
                        market.venue_symbol.clone(),
                        MarketRuntime::new(
                            market.clone(),
                            &depth_specs,
                            schema,
                            config.avro_codec.codec(),
                            config.data_dir.clone(),
                            recording_start_ns,
                            config.segment_duration,
                            publisher.clone(),
                            &publisher_session_id,
                            backfill.take_watermark(&market.venue_symbol),
                        )?,
                    ))
                })
                .collect::<Result<HashMap<_, _>>>()?;
            apps.push(Self {
                category,
                ws_url: config.ws_url_for(category).to_string(),
                book_channels: config.book_channels.clone(),
                trade_connection: config.trade_connection,
                data_dir: config.data_dir.clone(),
                avro_codec: config.avro_codec.codec(),
                segment_duration: config.segment_duration,
                run_seconds: config.run_seconds,
                schema,
                markets,
                resubscribe: Vec::new(),
                subscriptions: Subscriptions::default(),
                backfill,
                last_received_ns: 0,
                min_event_timestamp_ns,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
                #[cfg(test)]
                reports: Vec::new(),
            });
        }
        Ok(apps)
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop(false).await;
        result.and(self.stop())
    }

    /// Write out all there is, and where each market's trades end.
    fn stop(&mut self) -> Result<()> {
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        let result = flush_result.and(close_result);
        let now_ns = now_timestamp_ns()?;
        let watermark = |(symbol, market): (&String, &MarketRuntime)| {
            let watermark = market.trades.watermark(now_ns, result.is_ok());
            (symbol.clone(), watermark)
        };
        self.backfill
            .save(self.markets.iter().map(watermark).collect());
        result
    }

    /// Read the venue and publish until shutdown or an error. `images_due`
    /// looks for due minute images from the first turn rather than the first
    /// image tick. One market's image is written a turn, after the frames that
    /// are ready, so an image holds up live updates only as long as it takes
    /// itself, not as long as every market's.
    async fn run_loop(&mut self, mut images_due: bool) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        let connected = unless_stopped(&mut shutdown, stop_at, self.connect()).await;
        let Some(mut lanes) = connected.transpose()? else {
            return Ok(());
        };
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut watermark_tick = skip_interval(WATERMARK_INTERVAL);
        // Turns the venue's frames took since the last image, while one is due.
        let mut frame_turns = 0;
        // The lane read first when several have a frame ready: each in turn.
        let mut first_lane = 0;

        loop {
            tokio::select! {
                biased;
                () = stopped(&mut shutdown, stop_at) => break,
                _ = rotate_tick.tick() => {
                    for lane in &mut lanes {
                        if let Err(error) = lane.check_silence() {
                            self.lose(lane, error)?;
                        }
                    }
                    self.check_acknowledgements();
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = watermark_tick.tick() => self.save_moved_watermarks()?,
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    images_due = true;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut lanes, new_config).await?;
                    } else {
                        config_refresh = None;
                    }
                }
                _ = heartbeat.tick() => {
                    for lane in &mut lanes {
                        let Some(link) = lane.link() else { continue };
                        let ping = Message::Text("ping".into());
                        if let Err(error) = limit_write(self.send(&mut link.ws, ping, "ping")).await {
                            self.lose(lane, error)?;
                        }
                    }
                }
                (index, event) = next_event(&mut lanes, first_lane),
                    if !images_due || frame_turns < MAX_FRAME_TURNS_BEFORE_IMAGE =>
                {
                    if images_due {
                        frame_turns += 1;
                    }
                    first_lane = (index + 1) % lanes.len();
                    self.handle_event(&mut lanes[index], event).await?;
                }
                // Last, so an image waits for every frame that is ready.
                // Yielding first lets the runtime poll the sockets, without
                // which frames that arrived during the last image go unseen.
                _ = tokio::task::yield_now(), if images_due => {
                    frame_turns = 0;
                    images_due = self.write_next_due_image(now_timestamp_ns()?)?;
                }
            }
            self.finish_turns(&mut lanes).await?;
        }
        if images_due {
            self.write_due_images(now_timestamp_ns()?)?;
        }

        Ok(())
    }

    /// Open every lane and subscribe what it carries.
    async fn connect(&mut self) -> Result<Vec<Lane<Carries>>> {
        let venue = format!("Bitget {}", self.category.as_str());
        let opening = self.trade_connection.lanes().iter().map(|&carries| {
            Lane::open(carries, venue.clone(), carries.name(), self.ws_url.clone())
        });
        let mut lanes = try_join_all(opening).await?;
        for lane in &mut lanes {
            self.subscribe_all(lane).await?;
            if lane.kind.has_trades() {
                self.note_restored_trades(now_timestamp_ns()?);
            }
        }
        Ok(lanes)
    }

    fn note_restored_trades(&mut self, restored_at_ns: i64) {
        for market in self.markets.values_mut() {
            market.trades.restored(restored_at_ns);
        }
    }

    /// Keep where the trades of each market end, if there were any since.
    fn save_moved_watermarks(&mut self) -> Result<()> {
        let now_ns = now_timestamp_ns()?;
        let moved = |(symbol, market): (&String, &mut MarketRuntime)| {
            let watermark = market.trades.moved_watermark(now_ns)?;
            Some((symbol.clone(), watermark))
        };
        self.backfill
            .save(self.markets.iter_mut().filter_map(moved).collect());
        Ok(())
    }

    /// Subscribe every market recorded, hot-added ones included.
    async fn subscribe_all(&mut self, lane: &mut Lane<Carries>) -> Result<()> {
        let symbols: Vec<String> = self.markets.keys().cloned().collect();
        let carries = lane.kind;
        match lane.link() {
            Some(link) => limit_write(self.subscribe(&mut link.ws, carries, &symbols)).await,
            None => Ok(()),
        }
    }

    async fn handle_event(&mut self, lane: &mut Lane<Carries>, event: LaneEvent) -> Result<()> {
        let handled = match event {
            LaneEvent::Frame(first) => lane.drain(first, |message, read_ns| {
                self.handle_message(message, read_ns)
            }),
            LaneEvent::Reconnected => self.resume(lane).await,
            LaneEvent::GaveUp(error) => return Err(error),
        };
        match handled {
            Ok(()) => Ok(()),
            Err(error) => self.lose(lane, error),
        }
    }

    /// Subscribe a lane that is connected again.
    async fn resume(&mut self, lane: &mut Lane<Carries>) -> Result<()> {
        self.subscribe_all(lane).await?;
        let restored_at_ns = now_timestamp_ns()?;
        if lane.kind.has_trades() {
            self.note_restored_trades(restored_at_ns);
        }
        self.report(json!({
            "event": "bitget_connection_restored",
            "category": self.category.as_str(),
            "connection": lane.name(),
            "restored_at_ns": restored_at_ns,
        }));
        Ok(())
    }

    /// Reconnect a lane `error` ended, emptying only what it fed, or return
    /// the error to stop with.
    fn lose(&mut self, lane: &mut Lane<Carries>, error: anyhow::Error) -> Result<()> {
        let carries = lane.kind;
        let reason = format!("{error:#}");
        let lost_at_ns = now_timestamp_ns()?.max(self.last_received_ns);
        let reconnecting = lane.lose(error);
        self.report(json!({
            "event": "bitget_connection_lost",
            "category": self.category.as_str(),
            "connection": lane.name(),
            "lost_at_ns": lost_at_ns,
            "reason": reason,
        }));
        if carries.has_trades() {
            self.note_lost_trades(lost_at_ns, &reason);
            self.save_moved_watermarks()?;
        }
        reconnecting?;
        self.subscriptions.forget(carries);
        self.resubscribe.retain(|due| !carries.has(due.topic));
        if carries.has_books() {
            self.last_received_ns = lost_at_ns;
            if !carries.has_trades() {
                let now = Instant::now();
                for market in self.markets.values_mut() {
                    // Lost again before its book was back, the outage goes on.
                    market.book_lost_at.get_or_insert(now);
                }
            }
            self.forget_books(lost_at_ns)?;
        }
        Ok(())
    }

    /// Report the last trade recorded in every market.
    fn note_lost_trades(&mut self, lost_at_ns: i64, reason: &str) {
        let mut lines = Vec::with_capacity(self.markets.len());
        for (symbol, market) in &mut self.markets {
            market.trades.lost(lost_at_ns, reason);
            lines.push(json!({
                "event": "bitget_trades_lost",
                "category": self.category.as_str(),
                "symbol": symbol,
                "lost_at_ns": lost_at_ns,
                "reason": reason,
                "last_trade_id": market.trades.last_trade_id(),
            }));
        }
        for line in lines {
            self.report(line);
        }
    }

    /// Forget the lost connection's books: an empty `Snapshot`, published at
    /// once, for each market that had one, until the new connection seeds it.
    fn forget_books(&mut self, now_ns: i64) -> Result<()> {
        self.empty_books(now_ns)?;
        self.flush_live()
    }

    fn empty_books(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.consecutive_gaps.clear();
            let cleared = market.book.invalidate_all();
            market.emit_merged_update(cleared, false, now_ns, None, now_ns, None)?;
        }
        Ok(())
    }

    /// Print one line for whoever reads the log, or a program that does.
    fn report(&mut self, line: serde_json::Value) {
        eprintln!("{line}");
        #[cfg(test)]
        self.reports.push(line);
    }

    /// Report every subscription the venue has left unacknowledged too long,
    /// and ask again for those that send nothing either.
    fn check_acknowledgements(&mut self) {
        for overdue in self.subscriptions.overdue(Instant::now()) {
            self.report(json!({
                "event": "bitget_unacked_topic",
                "category": self.category.as_str(),
                "symbol": overdue.symbol,
                "topic": overdue.topic.as_str(),
                "requests": overdue.requests,
                "has_data": overdue.has_data,
                "action": if overdue.has_data { "none" } else { "resubscribe" },
            }));
            if !overdue.has_data {
                self.resubscribe_after(&overdue.symbol, overdue.topic, Duration::ZERO);
            }
        }
    }

    /// Publish what the turn gathered, then write what each lane is owed.
    async fn finish_turns(&mut self, lanes: &mut [Lane<Carries>]) -> Result<()> {
        self.flush_live()?;
        for lane in lanes {
            let carries = lane.kind;
            let Some(link) = lane.link() else { continue };
            let pong = link.pong.take();
            if pong.is_none() && !self.has_resubscribe_due(carries) {
                continue;
            }
            let written = limit_write(self.finish_turn(&mut link.ws, carries, pong)).await;
            if let Err(error) = written {
                self.lose(lane, error)?;
            }
        }
        Ok(())
    }

    /// Publish what the turn gathered, then write to the venue: sending waits
    /// on the socket, which no decoded update may wait on.
    async fn finish_turn<S>(
        &mut self,
        ws: &mut S,
        carries: Carries,
        pong: Option<Message>,
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.flush_live()?;
        if let Some(pong) = pong {
            self.send(ws, pong, "pong").await?;
        }
        self.resubscribe_due(ws, carries).await
    }

    async fn subscribe<S>(&mut self, ws: &mut S, carries: Carries, symbols: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let topics: Vec<(String, Topic)> = symbols
            .iter()
            .flat_map(|symbol| {
                carries
                    .topics(&self.book_channels)
                    .map(|topic| (symbol.clone(), topic))
            })
            .collect();
        // Keep each subscribe frame well below Bitget's 4096-byte frame limit.
        for chunk in topics.chunks(20) {
            self.request(ws, "subscribe", chunk).await?;
        }
        Ok(())
    }

    /// Queue `topic` to be subscribed afresh once `delay` has passed, unless
    /// it is queued already.
    fn resubscribe_after(&mut self, symbol: &str, topic: Topic, delay: Duration) {
        let queued = |due: &Resubscribe| due.topic == topic && due.symbol == symbol;
        if !self.resubscribe.iter().any(queued) {
            self.resubscribe.push(Resubscribe {
                symbol: symbol.to_owned(),
                topic,
                due: Instant::now() + delay,
            });
        }
    }

    fn has_resubscribe_due(&self, carries: Carries) -> bool {
        !self.resubscribe.is_empty() && {
            let now = Instant::now();
            let mut queue = self.resubscribe.iter();
            queue.any(|entry| entry.due <= now && carries.has(entry.topic))
        }
    }

    /// Subscribe afresh what is due on this connection. A book is unsubscribed
    /// first, so the venue sends a new snapshot; trades have none, and
    /// unsubscribing could only lose some.
    async fn resubscribe_due<S>(&mut self, ws: &mut S, carries: Carries) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let now = Instant::now();
        let topics: Vec<(String, Topic)> = self
            .resubscribe
            .extract_if(.., |entry| entry.due <= now && carries.has(entry.topic))
            .map(|entry| (entry.symbol, entry.topic))
            .collect();
        for chunk in topics.chunks(20) {
            let books: Vec<_> = chunk
                .iter()
                .filter(|(_, topic)| *topic != Topic::Trades)
                .cloned()
                .collect();
            if !books.is_empty() {
                self.request(ws, "unsubscribe", &books).await?;
            }
            self.request(ws, "subscribe", chunk).await?;
        }
        Ok(())
    }

    /// Send one request about `topics`, and expect an acknowledgement of each
    /// it subscribes.
    async fn request<S>(
        &mut self,
        ws: &mut S,
        op: &'static str,
        topics: &[(String, Topic)],
    ) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let inst_type = self.category.ws_inst_type();
        let args: Vec<_> = topics
            .iter()
            .map(|(symbol, topic)| {
                json!({"instType": inst_type, "topic": topic.as_str(), "symbol": symbol})
            })
            .collect();
        let body = json!({ "op": op, "args": args }).to_string();
        self.send(ws, Message::Text(body.into()), "request").await?;
        if op == "subscribe" {
            let now = Instant::now();
            for (symbol, topic) in topics {
                self.subscriptions.asked(symbol, *topic, now);
            }
        }
        Ok(())
    }

    async fn send<S>(&self, ws: &mut S, message: Message, what: &str) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        ws.send(message)
            .await
            .with_context(|| format!("failed to send Bitget {} {what}", self.category.as_str()))
    }

    /// Record the markets `new_config` adds. A lane that is down subscribes
    /// them with the rest once it is connected again.
    async fn refresh_config(
        &mut self,
        lanes: &mut [Lane<Carries>],
        new_config: Config,
    ) -> Result<()> {
        if new_config.ws_url_for(self.category) != self.ws_url
            || new_config.book_channels != self.book_channels
            || new_config.trade_connection != self.trade_connection
        {
            eprintln!(
                "Bitget websocket, book channels or trade connection changed; restart required to apply settings"
            );
            return Ok(());
        }
        let new_markets: Vec<MarketConfig> = new_config
            .markets
            .into_iter()
            .filter(|m| m.category == self.category && !self.markets.contains_key(&m.venue_symbol))
            .collect();
        if new_markets.is_empty() {
            return Ok(());
        }
        let depth_specs: Vec<DepthSpec> = self
            .book_channels
            .iter()
            .map(|ch| ch.depth_spec())
            .collect();
        let recording_start_ns = now_timestamp_ns()?;
        let mut added_symbols = Vec::with_capacity(new_markets.len());
        for market in new_markets {
            let symbol = market.venue_symbol.clone();
            let watermark = self.backfill.take_watermark(&symbol);
            let runtime = MarketRuntime::new(
                market,
                &depth_specs,
                self.schema,
                self.avro_codec,
                self.data_dir.clone(),
                recording_start_ns,
                self.segment_duration,
                self.publisher.clone(),
                &self.publisher_session_id,
                watermark,
            )?;
            self.markets.insert(symbol.clone(), runtime);
            added_symbols.push(symbol);
        }
        for lane in lanes {
            let carries = lane.kind;
            let Some(link) = lane.link() else { continue };
            let subscribed = self.subscribe(&mut link.ws, carries, &added_symbols);
            if let Err(error) = limit_write(subscribed).await {
                self.lose(lane, error)?;
            } else if carries.has_trades() {
                let restored_at_ns = now_timestamp_ns()?;
                for symbol in &added_symbols {
                    if let Some(market) = self.markets.get_mut(symbol) {
                        market.trades.restored(restored_at_ns);
                    }
                }
            }
        }
        eprintln!(
            "hot-added Bitget {} markets: {}",
            self.category.as_str(),
            added_symbols.join(", ")
        );
        Ok(())
    }

    /// Handle a text or binary frame. Rows are archived in the order they were
    /// received, so a frame one lane read before what another just recorded
    /// takes the later time.
    fn handle_message(&mut self, message: Message, read_ns: i64) -> Result<Handled> {
        self.last_received_ns = self.last_received_ns.max(read_ns);
        let received_ns = self.last_received_ns;
        match message {
            Message::Text(text) => self.handle_text(&text, received_ns),
            Message::Binary(bytes) => self.handle_binary(&bytes, received_ns),
            _ => Ok(Handled::Control),
        }
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<Handled> {
        let parsed = parse_message(text)?;
        self.handle_parsed(parsed, received_timestamp_ns)
    }

    fn handle_binary(&mut self, bytes: &[u8], received_timestamp_ns: i64) -> Result<Handled> {
        if self.ws_url.contains("/sbe") {
            let parsed = sbe::parse_sbe_message(bytes)?;
            self.handle_parsed(parsed, received_timestamp_ns)
        } else {
            let text = std::str::from_utf8(bytes)
                .context("Bitget websocket binary message is not UTF-8")?;
            self.handle_text(text, received_timestamp_ns)
        }
    }

    fn handle_parsed(&mut self, parsed: ParsedMessage, received_ns: i64) -> Result<Handled> {
        match parsed {
            ParsedMessage::Control => Ok(Handled::Control),
            ParsedMessage::Subscribed {
                venue_symbol,
                topic,
            } => {
                self.subscriptions.acked(&venue_symbol, topic);
                Ok(Handled::Control)
            }
            ParsedMessage::Error(err) => {
                bail!("Bitget {} websocket error: {err}", self.category.as_str())
            }
            ParsedMessage::Books(books) => {
                let handled = Handled::batch_of(&books);
                for book in books {
                    // An update of an incremental channel may be the end of
                    // the subscription before this one.
                    if book.snapshot {
                        let topic = Topic::Book(book.channel);
                        self.subscriptions.has_data(&book.venue_symbol, topic);
                    }
                    self.handle_book(book, received_ns)?;
                }
                Ok(handled)
            }
            ParsedMessage::Trades(trades) => {
                let handled = Handled::batch_of(&trades);
                if let Some(trade) = trades.first() {
                    self.subscriptions
                        .has_data(&trade.venue_symbol, Topic::Trades);
                }
                self.handle_trades(trades, received_ns).map(|()| handled)
            }
        }
    }

    fn handle_book(&mut self, update: BookUpdate, received_timestamp_ns: i64) -> Result<()> {
        if !self.book_channels.contains(&update.channel) {
            return Ok(());
        }
        let Some(market) = self.markets.get_mut(&update.venue_symbol) else {
            return Ok(());
        };
        let depth = update.channel.depth();
        if !update.channel.is_incremental() {
            let applied =
                market
                    .book
                    .apply_fast_snapshot(depth, update.seq, &update.bids, &update.asks)?;
            if applied.accepted {
                market
                    .book
                    .set_depth_ts(depth, venue_ms(update.timestamp_ns));
            }
            return market.emit_merged_update(
                applied.update,
                applied.accepted,
                update.timestamp_ns,
                update.event_timestamp_ns,
                received_timestamp_ns,
                Some(update.seq),
            );
        }
        if update.snapshot {
            let merged = market.book.apply_incremental_snapshot(
                depth,
                update.seq,
                &update.bids,
                &update.asks,
            )?;
            market
                .book
                .set_depth_ts(depth, venue_ms(update.timestamp_ns));
            market.last_book_received_ns = Some(received_timestamp_ns);
            market.next_image_ns = Some(next_image_ns(received_timestamp_ns));
            return market.emit_merged_update(
                merged,
                true,
                update.timestamp_ns,
                update.event_timestamp_ns,
                received_timestamp_ns,
                Some(update.seq),
            );
        }
        if !market.book.is_depth_synced(depth) {
            return Ok(());
        }
        match market
            .book
            .check_prev_sequence(depth, update.pseq, update.seq)
        {
            None | Some(PrevSequenceCheck::Stale) => return Ok(()),
            Some(PrevSequenceCheck::Gap {
                expected_prev,
                got_prev,
            }) => {
                let got_pseq = got_prev.unwrap_or(-1);
                let gaps = market.consecutive_gaps.entry(update.channel).or_insert(0);
                *gaps += 1;
                let gaps = *gaps;
                let rebuild = gaps >= GAPS_BEFORE_REBUILD;
                eprintln!(
                    "Bitget {} {} {} sequence gap ({gaps} in a row): expected pseq={expected_prev}, got pseq={got_pseq} (seq={}); {}",
                    self.category.as_str(),
                    update.venue_symbol,
                    update.channel.as_str(),
                    update.seq,
                    if rebuild {
                        "rebuilding the market"
                    } else {
                        "resubscribing"
                    },
                );
                let merged = if rebuild {
                    market.book.invalidate_all()
                } else {
                    market.book.invalidate_depth(depth)?
                };
                if !market.book.is_started() {
                    market.next_image_ns = None;
                    market.last_book_received_ns = None;
                    // Trades go on being published without a book here too.
                    market.book_lost_at.get_or_insert_with(Instant::now);
                }
                market.emit_merged_update(
                    merged,
                    false,
                    update.timestamp_ns,
                    update.event_timestamp_ns,
                    received_timestamp_ns,
                    None,
                )?;
                if rebuild {
                    let delay = rebuild_delay(gaps - GAPS_BEFORE_REBUILD);
                    for channel in self.book_channels.clone() {
                        let topic = Topic::Book(channel);
                        self.resubscribe_after(&update.venue_symbol, topic, delay);
                    }
                } else {
                    let topic = Topic::Book(update.channel);
                    self.resubscribe_after(&update.venue_symbol, topic, Duration::ZERO);
                }
                return Ok(());
            }
            Some(PrevSequenceCheck::Apply) => {
                market.consecutive_gaps.insert(update.channel, 0);
            }
        }
        let timestamp_ns = update.timestamp_ns;
        let event_timestamp_ns = update.event_timestamp_ns;
        let seq = update.seq;
        let changes = update.into_changes();
        let merged = market.book.apply_incremental_delta(depth, seq, &changes)?;
        market.book.set_depth_ts(depth, venue_ms(timestamp_ns));
        market.emit_merged_update(
            merged,
            true,
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            Some(seq),
        )
    }

    fn handle_trades(
        &mut self,
        trades: Vec<ParsedTrade>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let mut gaps = Vec::new();
        let mut paused = Vec::new();
        // Bitget sends the newest trade first.
        for trade in trades.into_iter().rev() {
            if trade.timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let Some(market) = self.markets.get_mut(&trade.venue_symbol) else {
                continue;
            };
            let gap =
                market
                    .trades
                    .recorded(&trade.trade_id, trade.timestamp_ns, received_timestamp_ns);
            if let Some(gap) = gap {
                gaps.push((trade.venue_symbol.clone(), gap));
            }
            let payload = BitgetPayload::Trade {
                side: trade.side,
                price: trade.price,
                size: trade.size,
                trade_id: trade.trade_id,
                extra: BitgetTradeExtra {
                    // Archived oldest first, as these rows always were, so
                    // replay has no batch to turn round.
                    batch_start: false,
                    rpi: trade.rpi,
                },
            };
            if market.withholds_live_trades() {
                if !std::mem::replace(&mut market.live_trades_paused, true) {
                    paused.push(trade.venue_symbol);
                }
                market.archive(
                    trade.timestamp_ns,
                    trade.event_timestamp_ns,
                    received_timestamp_ns,
                    None,
                    market.live.last_sequence(),
                    payload,
                );
                continue;
            }
            market.append_event(
                trade.timestamp_ns,
                trade.event_timestamp_ns,
                received_timestamp_ns,
                None,
                payload,
            )?;
        }
        for (symbol, gap) in gaps {
            self.report(json!({
                "event": "bitget_trades_resumed",
                "category": self.category.as_str(),
                "symbol": symbol,
                "gap": gap,
            }));
            if let Some(market) = self.markets.get(&symbol) {
                self.backfill.fill(&symbol, &market.config.instrument, gap);
            }
        }
        for symbol in paused {
            self.report(json!({
                "event": "bitget_live_trades_paused",
                "category": self.category.as_str(),
                "symbol": symbol,
                "paused_at_ns": received_timestamp_ns,
            }));
        }
        Ok(())
    }

    /// Write the image of every market whose minute image is due.
    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        while self.write_next_due_image(now_ns)? {}
        Ok(())
    }

    /// Write one market's image, if any is due. False once none is.
    fn write_next_due_image(&mut self, now_ns: i64) -> Result<bool> {
        for market in self.markets.values_mut() {
            if market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns) {
                continue;
            }
            let Some(last_received_ns) = market.last_book_received_ns else {
                continue;
            };
            let Some((bids, asks)) = market.book.image() else {
                continue;
            };
            market.next_image_ns = Some(next_image_ns(now_ns));
            let content = market.book.content().map(|content| BookContent {
                is_synthetic_image: true,
                ..content
            });
            // Synthetic minute image: timestamp_ns == received_timestamp_ns so
            // replay::venue_time returns None, and event_timestamp_ns is None.
            market.append_minute_image(
                now_ns,
                last_received_ns,
                market.book.seq(),
                BitgetPayload::Snapshot { bids, asks },
                content,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    /// Publishes every market's gathered live envelope, then queues the
    /// archive rows held for it.
    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
        }
        let mut resumed = Vec::new();
        for (symbol, market) in &mut self.markets {
            market.writer.release()?;
            if let Some(resumed_at_ns) = market.live_trades_resumed_ns.take() {
                resumed.push((symbol.clone(), resumed_at_ns));
            }
        }
        for (symbol, resumed_at_ns) in resumed {
            self.report(json!({
                "event": "bitget_live_trades_resumed",
                "category": self.category.as_str(),
                "symbol": symbol,
                "resumed_at_ns": resumed_at_ns,
            }));
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close()?;
        }
        Ok(())
    }
}

/// A venue time in milliseconds, rounded down: books and trades are compared
/// at the millisecond Bitget stamps both with.
fn venue_ms(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(1_000_000)
}

/// The wait before a market's rebuild, given how many it had just before.
fn rebuild_delay(rebuilds: u32) -> Duration {
    match rebuilds.checked_sub(1) {
        Some(doublings) => (REBUILD_DELAY * (1 << doublings.min(6))).min(MAX_REBUILD_DELAY),
        None => Duration::ZERO,
    }
}

struct MarketRuntime {
    config: MarketConfig,
    book: MergedBook,
    /// When the market was left without a book while its trades went on, until
    /// the book is seeded again: by the book connection being lost, if trades
    /// have their own, or by sequence gaps.
    book_lost_at: Option<Instant>,
    /// Whether a live trade has been withheld since the book was lost.
    live_trades_paused: bool,
    /// When live trades resumed, until it is reported.
    live_trades_resumed_ns: Option<i64>,
    consecutive_gaps: HashMap<BookChannel, u32>,
    trades: TradeTail,
    next_image_ns: Option<i64>,
    last_book_received_ns: Option<i64>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl MarketRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new(
        config: MarketConfig,
        depth_specs: &[DepthSpec],
        schema: &'static Schema,
        codec: Codec,
        data_dir: PathBuf,
        recording_start_ns: i64,
        segment_duration: Option<Duration>,
        publisher: BestEffortNatsPublisher,
        publisher_session_id: &str,
        watermark: Option<Watermark>,
    ) -> Result<Self> {
        let segment_duration_ns =
            segment_duration.map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64);
        let live = LiveBatcher::new(
            publisher,
            LiveEnvelopeHeader::for_market(
                bitget::VENUE,
                &config.instrument_symbol,
                Some(config.category.as_str()),
                publisher_session_id,
            ),
        );
        let writer = RotatingAvroWriter::spawn(
            "bitget-avro-writer",
            RotatingWriterSpec {
                schema,
                codec,
                dataset_dir: data_dir.join(config.category.as_str()).join("events"),
                market_dir: config.venue_symbol.clone(),
                metadata: vec![
                    ("dataset_kind".to_string(), "events".to_string()),
                    ("exchange".to_string(), "bitget".to_string()),
                    ("category".to_string(), config.category.as_str().to_string()),
                    ("venue_symbol".to_string(), config.venue_symbol.clone()),
                    ("symbol".to_string(), config.instrument_symbol.clone()),
                    ("instrument".to_string(), config.instrument.clone()),
                    (
                        "market_definition".to_string(),
                        config.definition_json.clone(),
                    ),
                    ("schema_version".to_string(), "v1".to_string()),
                ],
                recording_start_ns,
                segment_duration,
                label: "Bitget",
            },
        )?;
        Ok(Self {
            config,
            book: MergedBook::new(depth_specs),
            book_lost_at: None,
            live_trades_paused: false,
            live_trades_resumed_ns: None,
            consecutive_gaps: HashMap::new(),
            trades: TradeTail::new(recording_start_ns, segment_duration_ns, watermark),
            next_image_ns: None,
            last_book_received_ns: None,
            live,
            writer,
        })
    }

    /// Whether trades are archived only: see [`LIVE_TRADE_GATE_AFTER_BOOK_DOWN`].
    fn withholds_live_trades(&self) -> bool {
        self.book_lost_at
            .is_some_and(|lost_at| lost_at.elapsed() >= LIVE_TRADE_GATE_AFTER_BOOK_DOWN)
    }

    fn emit_merged_update(
        &mut self,
        update: MergedUpdate,
        accepted: bool,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
    ) -> Result<()> {
        let started = self.book.is_started();
        if started {
            self.book_lost_at = None;
            if std::mem::take(&mut self.live_trades_paused) {
                self.live_trades_resumed_ns = Some(received_timestamp_ns);
            }
        }
        let whole = matches!(update, MergedUpdate::Snapshot { .. });
        let payload = match update {
            MergedUpdate::Snapshot { bids, asks } => {
                if started {
                    self.last_book_received_ns = Some(received_timestamp_ns);
                    if self.next_image_ns.is_none() {
                        self.next_image_ns = Some(next_image_ns(received_timestamp_ns));
                    }
                } else {
                    self.last_book_received_ns = None;
                    self.next_image_ns = None;
                }
                BitgetPayload::Snapshot { bids, asks }
            }
            MergedUpdate::Changes(changes) if changes.is_empty() => {
                if !started {
                    self.last_book_received_ns = None;
                } else if accepted {
                    self.last_book_received_ns = Some(received_timestamp_ns);
                }
                return Ok(());
            }
            MergedUpdate::Changes(changes) => {
                if accepted {
                    self.last_book_received_ns = Some(received_timestamp_ns);
                }
                BitgetPayload::L2Update { changes }
            }
        };
        let content = self.book.content().map(|content| BookContent {
            is_full_snapshot: whole && started,
            // A frame the book did not take gets this far only for the levels
            // it cost: those of a depth that lost its place, or all of them.
            is_depth_invalidation: !accepted,
            ..content
        });
        self.append_event_with_live_time(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            payload,
            content,
        )
    }

    fn append_event(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: BitgetPayload,
    ) -> Result<()> {
        self.append_event_with_live_time(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            payload,
            None,
        )
    }

    fn append_minute_image(
        &mut self,
        now_ns: i64,
        live_received_ns: i64,
        source_sequence: Option<i64>,
        payload: BitgetPayload,
        content: Option<BookContent>,
    ) -> Result<()> {
        self.append_event_with_live_time(
            now_ns,
            None,
            now_ns,
            live_received_ns,
            live_received_ns,
            source_sequence,
            payload,
            content,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn append_event_with_live_time(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        live_timestamp_ns: i64,
        live_received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        payload: BitgetPayload,
        content: Option<BookContent>,
    ) -> Result<()> {
        // A trade's `timestamp_ns` is the time Bitget matched it.
        // A Retail Price Improvement trade names its kind, as replay does.
        let updates = if payload.is_rpi_trade() {
            payload.live_updates_for(
                ArchivedTradeSide::Aggressor,
                self.live.instrument_id(),
                live_received_timestamp_ns,
                crate::replay::venue_time(timestamp_ns, live_received_timestamp_ns),
            )
        } else {
            payload.live_updates_at(ArchivedTradeSide::Aggressor, Some(venue_ms(timestamp_ns)))
        };
        let sequence_number = self.live.add_row(
            live_timestamp_ns,
            live_received_timestamp_ns,
            source_sequence,
            updates,
            content,
        );
        self.archive(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            sequence_number,
            payload,
        );
        Ok(())
    }

    /// Archive an event, numbered as the live envelope that carries it. One no
    /// envelope carries takes the last number used: a number of its own would
    /// read as a lost message.
    fn archive(
        &mut self,
        timestamp_ns: i64,
        event_timestamp_ns: Option<i64>,
        received_timestamp_ns: i64,
        source_sequence: Option<i64>,
        sequence_number: i64,
        payload: BitgetPayload,
    ) {
        let category = self.config.category.as_str().to_string();
        let venue_symbol = self.config.venue_symbol.clone();
        let symbol = self.config.instrument_symbol.clone();
        self.writer.hold_with(received_timestamp_ns, move || {
            let event_type = payload.event_type();
            let payload_value = payload.to_avro();
            Value::Record(vec![
                ("eventType".to_string(), event_type),
                ("sequenceNumber".to_string(), Value::Long(sequence_number)),
                (
                    "sourceSequence".to_string(),
                    optional_long_value(source_sequence),
                ),
                // Of raw depth rows only: these depths are merged already.
                (
                    "previousFinalUpdateId".to_string(),
                    optional_long_value(None),
                ),
                ("bookMode".to_string(), optional_string_value(None)),
                ("sourceChannel".to_string(), optional_string_value(None)),
                (
                    "eventTimestampNs".to_string(),
                    optional_long_value(event_timestamp_ns),
                ),
                ("timestampNs".to_string(), Value::Long(timestamp_ns)),
                (
                    "receivedTimestampNs".to_string(),
                    Value::Long(received_timestamp_ns),
                ),
                ("category".to_string(), Value::String(category)),
                ("venueSymbol".to_string(), Value::String(venue_symbol)),
                ("symbol".to_string(), Value::String(symbol)),
                ("payload".to_string(), payload_value),
            ])
        });
    }
}
