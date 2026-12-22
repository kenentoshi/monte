//! Bitget v3 public market-data recorder for Spot and USDT-settled perpetual
//! futures.
//!
//! Each category (`spot` or `perp`) runs on its own WebSocket connection to
//! Bitget's public SBE endpoint (`wss://ws.bitget.com/v3/ws/public/sbe`),
//! subscribing by default to `books1` (real-time BBO snapshot, SBE template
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

mod config;
mod parse;
mod sbe;
#[cfg(test)]
mod tests;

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
    periodic_images_enabled,
};
use crate::recorder_websocket::{ReadyFrames, connect_websocket};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail};
use apache_avro::{Codec, Schema, types::Value};
use config::{BookChannel, Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt, future::try_join_all};
use monte_venues::bitget::{self, Category};
use parse::{BitgetPayload, BookUpdate, ParsedMessage, ParsedTrade, parse_message};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Exit if no WebSocket frame arrives within 3x the 20 s ping cadence so the
/// service manager restarts a silently half-open connection.
const SILENCE_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 60 });
/// Consecutive book sequence gaps on one market before exiting with an error
/// rather than resubscribing forever.
const MAX_CONSECUTIVE_GAPS: u32 = 3;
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
    data_dir: PathBuf,
    avro_codec: Codec,
    segment_duration: Option<Duration>,
    run_seconds: Option<Duration>,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    resubscribe: Vec<(String, BookChannel)>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl CategoryApp {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Vec<Self>> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("bitget-market-data-writer");
        let publisher_session_id = new_publisher_session_id("bitget");
        let depth_specs: Vec<DepthSpec> = config
            .book_channels
            .iter()
            .map(|ch| ch.depth_spec())
            .collect();
        let mut apps = Vec::new();
        for category in [Category::Spot, Category::Perp] {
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
                        )?,
                    ))
                })
                .collect::<Result<HashMap<_, _>>>()?;
            if markets.is_empty() {
                continue;
            }
            apps.push(Self {
                category,
                ws_url: config.ws_url_for(category).to_string(),
                book_channels: config.book_channels.clone(),
                data_dir: config.data_dir.clone(),
                avro_codec: config.avro_codec.codec(),
                segment_duration: config.segment_duration,
                run_seconds: config.run_seconds,
                schema,
                markets,
                resubscribe: Vec::new(),
                min_event_timestamp_ns,
                publisher: publisher.clone(),
                publisher_session_id: publisher_session_id.clone(),
            });
        }
        if apps.is_empty() {
            bail!("the recorded instruments list no Bitget market");
        }
        Ok(apps)
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop(false).await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    /// Read the venue and publish until shutdown or an error. `images_due`
    /// looks for due minute images from the first turn rather than the first
    /// image tick. One market's image is written a turn, after the frames that
    /// are ready, so an image holds up live updates only as long as it takes
    /// itself, not as long as every market's.
    async fn run_loop(&mut self, mut images_due: bool) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(&self.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.ws_url))?;

        let symbols: Vec<String> = self.markets.keys().cloned().collect();
        self.subscribe(&mut ws, &symbols).await?;

        let stop_at = self.run_seconds.map(|duration| Instant::now() + duration);
        let mut last_message = Instant::now();
        let heartbeat_period = Duration::from_secs(20);
        let mut heartbeat =
            tokio::time::interval_at(Instant::now() + heartbeat_period, heartbeat_period);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        // Turns the venue's frames took since the last image, while one is due.
        let mut frame_turns = 0;

        loop {
            let mut pong = None;
            tokio::select! {
                biased;
                _ = shutdown.recv() => break,
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > SILENCE_LIMIT {
                        bail!(
                            "Bitget {} websocket silent for {:?}",
                            self.category.as_str(),
                            last_message.elapsed()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    images_due = true;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        config_refresh = None;
                    }
                }
                _ = heartbeat.tick() => {
                    ws.send(Message::Text("ping".into()))
                        .await
                        .with_context(|| format!("failed to send Bitget {} ping", self.category.as_str()))?;
                }
                message = ws.next(),
                    if !images_due || frame_turns < MAX_FRAME_TURNS_BEFORE_IMAGE =>
                {
                    if images_due {
                        frame_turns += 1;
                    }
                    let mut ready = ReadyFrames::new();
                    let mut frame = (message, receive_clock.last_read_ns());
                    loop {
                        let (message, received_timestamp_ns) = frame;
                        let Some(message) = message else {
                            bail!("Bitget websocket closed for {}", self.category.as_str());
                        };
                        last_message = Instant::now();
                        match message.context("Bitget websocket error")? {
                            Message::Text(text) => self.handle_text(&text, received_timestamp_ns)?,
                            Message::Binary(bytes) => {
                                self.handle_binary(&bytes, received_timestamp_ns)?
                            }
                            // Answered below, once the frames read with it
                            // are published.
                            Message::Ping(payload) => pong = Some(Message::Pong(payload)),
                            Message::Close(frame) => bail!(
                                "Bitget {} websocket closed by the venue: {frame:?}",
                                self.category.as_str()
                            ),
                            Message::Pong(_) | Message::Frame(_) => {}
                        }
                        let Some(next) = ready.next(&mut ws, &receive_clock) else {
                            break;
                        };
                        frame = (next.message, next.received_ns);
                    }
                }
                // Last, so an image waits for every frame that is ready.
                // Yielding first lets the runtime poll the sockets, without
                // which frames that arrived during the last image go unseen.
                _ = tokio::task::yield_now(), if images_due => {
                    frame_turns = 0;
                    images_due = self.write_next_due_image(now_timestamp_ns()?)?;
                }
            }
            self.finish_turn(&mut ws, pong).await?;
        }
        if images_due {
            self.write_due_images(now_timestamp_ns()?)?;
        }

        Ok(())
    }

    /// Publish what the turn gathered, then write to the venue: sending waits
    /// on the socket, which no decoded update may wait on.
    async fn finish_turn<S>(&mut self, ws: &mut S, pong: Option<Message>) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.flush_live()?;
        if let Some(pong) = pong {
            ws.send(pong).await.context("failed to send Bitget pong")?;
        }
        self.resubscribe_lost_books(ws).await
    }

    async fn subscribe<S>(&self, ws: &mut S, symbols: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let inst_type = self.category.ws_inst_type();
        let mut args = Vec::with_capacity(symbols.len() * (self.book_channels.len() + 1));
        for symbol in symbols {
            for &channel in &self.book_channels {
                args.push(json!({
                    "instType": inst_type,
                    "topic": channel.as_str(),
                    "symbol": symbol,
                }));
            }
            args.push(json!({
                "instType": inst_type,
                "topic": "publicTrade",
                "symbol": symbol,
            }));
        }
        // Keep each subscribe frame well below Bitget's 4096-byte frame limit.
        for chunk in args.chunks(20) {
            self.send_ws(ws, json!({ "op": "subscribe", "args": chunk }))
                .await?;
        }
        Ok(())
    }

    async fn resubscribe_lost_books<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if self.resubscribe.is_empty() {
            return Ok(());
        }
        let entries = std::mem::take(&mut self.resubscribe);
        let inst_type = self.category.ws_inst_type();
        let args: Vec<serde_json::Value> = entries
            .iter()
            .map(|(symbol, channel)| {
                json!({
                    "instType": inst_type,
                    "topic": channel.as_str(),
                    "symbol": symbol,
                })
            })
            .collect();
        for chunk in args.chunks(20) {
            self.send_ws(ws, json!({ "op": "unsubscribe", "args": chunk }))
                .await?;
            self.send_ws(ws, json!({ "op": "subscribe", "args": chunk }))
                .await?;
        }
        Ok(())
    }

    async fn send_ws<S>(&self, ws: &mut S, body: serde_json::Value) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        ws.send(Message::Text(body.to_string().into()))
            .await
            .with_context(|| format!("failed to send Bitget {} request", self.category.as_str()))
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url_for(self.category) != self.ws_url
            || new_config.book_channels != self.book_channels
        {
            eprintln!(
                "Bitget websocket or book channels changed; restart required to apply settings"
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
            )?;
            self.markets.insert(symbol.clone(), runtime);
            added_symbols.push(symbol);
        }
        self.subscribe(ws, &added_symbols).await?;
        eprintln!(
            "hot-added Bitget {} markets: {}",
            self.category.as_str(),
            added_symbols.join(", ")
        );
        Ok(())
    }

    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<()> {
        let parsed = parse_message(text)?;
        self.handle_parsed(parsed, received_timestamp_ns)
    }

    fn handle_binary(&mut self, bytes: &[u8], received_timestamp_ns: i64) -> Result<()> {
        if self.ws_url.contains("/sbe") {
            let parsed = sbe::parse_sbe_message(bytes)?;
            self.handle_parsed(parsed, received_timestamp_ns)
        } else {
            let text = std::str::from_utf8(bytes)
                .context("Bitget websocket binary message is not UTF-8")?;
            self.handle_text(text, received_timestamp_ns)
        }
    }

    fn handle_parsed(&mut self, parsed: ParsedMessage, received_timestamp_ns: i64) -> Result<()> {
        match parsed {
            ParsedMessage::Control => Ok(()),
            ParsedMessage::Error(err) => {
                bail!("Bitget {} websocket error: {err}", self.category.as_str())
            }
            ParsedMessage::Books(books) => {
                for book in books {
                    self.handle_book(book, received_timestamp_ns)?;
                }
                Ok(())
            }
            ParsedMessage::Trades(trades) => self.handle_trades(trades, received_timestamp_ns),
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
                if *gaps >= MAX_CONSECUTIVE_GAPS {
                    bail!(
                        "Bitget {} {} {} hit {} consecutive sequence gaps (expected pseq={expected_prev}, got pseq={got_pseq}, seq={})",
                        self.category.as_str(),
                        update.venue_symbol,
                        update.channel.as_str(),
                        *gaps,
                        update.seq
                    );
                }
                eprintln!(
                    "Bitget {} {} {} sequence gap ({}/{}): expected pseq={expected_prev}, got pseq={got_pseq} (seq={}); resubscribing",
                    self.category.as_str(),
                    update.venue_symbol,
                    update.channel.as_str(),
                    *gaps,
                    MAX_CONSECUTIVE_GAPS,
                    update.seq
                );
                let merged = market.book.invalidate_depth(depth)?;
                if !market.book.is_started() {
                    market.next_image_ns = None;
                    market.last_book_received_ns = None;
                }
                let entry = (update.venue_symbol, update.channel);
                if !self.resubscribe.contains(&entry) {
                    self.resubscribe.push(entry);
                }
                return market.emit_merged_update(
                    merged,
                    false,
                    update.timestamp_ns,
                    update.event_timestamp_ns,
                    received_timestamp_ns,
                    None,
                );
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
        for trade in trades {
            if trade.timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let Some(market) = self.markets.get_mut(&trade.venue_symbol) else {
                continue;
            };
            market.append_event(
                trade.timestamp_ns,
                trade.event_timestamp_ns,
                received_timestamp_ns,
                None,
                BitgetPayload::Trade {
                    side: trade.side,
                    price: trade.price,
                    size: trade.size,
                    trade_id: trade.trade_id,
                    extra: (),
                },
            )?;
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
            // Synthetic minute image: timestamp_ns == received_timestamp_ns so
            // replay::venue_time returns None, and event_timestamp_ns is None.
            market.append_minute_image(
                now_ns,
                last_received_ns,
                market.book.seq(),
                BitgetPayload::Snapshot { bids, asks },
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
        for market in self.markets.values_mut() {
            market.writer.release()?;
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

struct MarketRuntime {
    config: MarketConfig,
    book: MergedBook,
    consecutive_gaps: HashMap<BookChannel, u32>,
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
    ) -> Result<Self> {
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
            consecutive_gaps: HashMap::new(),
            next_image_ns: None,
            last_book_received_ns: None,
            live,
            writer,
        })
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
        self.append_event(
            timestamp_ns,
            event_timestamp_ns,
            received_timestamp_ns,
            source_sequence,
            payload,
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
        )
    }

    fn append_minute_image(
        &mut self,
        now_ns: i64,
        live_received_ns: i64,
        source_sequence: Option<i64>,
        payload: BitgetPayload,
    ) -> Result<()> {
        self.append_event_with_live_time(
            now_ns,
            None,
            now_ns,
            live_received_ns,
            live_received_ns,
            source_sequence,
            payload,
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
    ) -> Result<()> {
        let updates = payload.live_updates(ArchivedTradeSide::Aggressor);
        let sequence_number = self.live.add(
            live_timestamp_ns,
            live_received_timestamp_ns,
            source_sequence,
            updates,
        );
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
        Ok(())
    }
}
