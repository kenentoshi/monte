//! The Binance equity recorder (`binance_equity_recorder`): the best bid and
//! ask, reference prices, and trading status of the recorded US equities, from
//! Binance's equity websocket, into one Avro segment per equity per window and
//! onto the live stream. See `monte_venues::binance_equity`.
//!
//! Unlike most recorders, this one does not exit when it cannot keep a
//! connection. US equities are closed for days at a time, and a restart costs
//! a REST request from a budget other recorders share, so it retries for as
//! long as it takes. It stops only when asked to, when it cannot write its
//! archive, or when it starts with neither `exchangeInfo` nor a recent copy.
//! Its health file tells a supervisor what its being up no longer does.

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorder_common::{
    IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns, periodic_images_enabled,
};
use crate::recorder_output;
use crate::recorder_websocket::{ReadyFrames, skip_interval};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result};
use apache_avro::Schema as AvroSchema;
use config::Config;
use dotenvy::dotenv;
pub(crate) use events::{ArchivedEvent, BinanceEquityNormalizer, EventKind, decimal};
use events::{EventRow, Frame};
use futures_util::future::BoxFuture;
use health::{Health, HealthFile};
use monte_core::InstrumentId;
use monte_venues::binance_equity::{self as definitions, MarketDefinition};
use std::{collections::HashMap, sync::Arc};
use stream::{Link, Lost, Read, Timing, log_ws};
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::tungstenite::Message;

mod config;
mod events;
mod health;
mod stream;

fn parse_event_schema() -> Result<&'static AvroSchema> {
    Ok(Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/binance_equity_market_event.avsc"))
            .context("failed to parse Binance equity Avro schema")?,
    )))
}

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();
    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = parse_event_schema()?;
    App::new(config, schema, Timing::PRODUCTION)?.run().await
}

/// Which of the two connections a frame came from. There is a next one only
/// while it takes over from the current one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slot {
    Current,
    Next,
}

type Opening = BoxFuture<'static, Result<Link, Lost>>;

enum Wake {
    Stop,
    Tick,
    Opened(Result<Link, Lost>),
    Read(Slot, Read),
}

struct App {
    config: Config,
    timing: Timing,
    markets: Vec<MarketRuntime>,
    by_symbol: HashMap<Arc<str>, usize>,
    health: Health,
    health_file: HealthFile,
    health_at: Instant,
    /// No row may be stamped before this: the time of the last row, or a
    /// nanosecond more once its envelope is out, and never inside a window
    /// whose segments are closed.
    floor_ns: i64,
    /// Whether a row was added since the last flush.
    pending: bool,
    next_image_ns: i64,

    current: Option<Link>,
    next: Option<Link>,
    opening: Option<Opening>,
    links_opened: u64,
    /// When to open a connection while there is none.
    retry_at: Instant,
    /// Retries in a row, as an index into `Timing::backoff`.
    retries: usize,
    /// When to open the connection that takes over from the current one.
    rotate_at: Instant,
    /// When the next connection takes over, once it is confirmed.
    swap_at: Option<Instant>,

    /// Quotes the other connection delivered first during a change.
    duplicates: u64,
    /// Frames, or parts of one, that are nothing the recorder knows.
    unknown: u64,
}

impl App {
    /// Opens every market's writer and stream, and archives that whatever book
    /// an earlier run left behind is no longer current. That comes before any
    /// connection, so it holds however long Binance refuses one.
    fn new(config: Config, schema: &'static AvroSchema, timing: Timing) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("binance-equity-market-data-writer");
        let session_id = new_publisher_session_id("binance_equity");
        let markets = config
            .markets
            .iter()
            .map(|definition| {
                let live = LiveBatcher::new(
                    publisher.clone(),
                    LiveEnvelopeHeader::for_market(
                        definitions::VENUE,
                        &definition.symbol,
                        Some("equity"),
                        &session_id,
                    ),
                );
                MarketRuntime::new(definition, &config, schema, recording_start_ns, live)
            })
            .collect::<Result<Vec<_>>>()?;
        let by_symbol = markets
            .iter()
            .enumerate()
            .map(|(index, market)| (market.symbol.clone(), index))
            .collect();
        let now = Instant::now();
        let mut app = Self {
            health: Health::new(epoch(recording_start_ns)),
            health_file: HealthFile::new(config.health_file.clone()),
            health_at: now,
            floor_ns: recording_start_ns,
            pending: false,
            next_image_ns: next_image_ns(recording_start_ns),
            current: None,
            next: None,
            opening: None,
            links_opened: 0,
            retry_at: now,
            retries: 0,
            rotate_at: now + config.rotate_after,
            swap_at: None,
            duplicates: 0,
            unknown: 0,
            config,
            timing,
            markets,
            by_symbol,
        };
        app.write_health()?;
        app.mark_connection_lost(recording_start_ns, |_| true)?;
        Ok(app)
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let finished = self.finish();
        result.and(finished)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let stop_at = self.config.run_seconds.map(|run| Instant::now() + run);
        let mut tick = skip_interval(IMAGE_TICK);
        eprintln!(
            "Binance equity: recording {} equities; connection changes every {:?}",
            self.markets.len(),
            self.config.rotate_after
        );
        loop {
            self.open_if_due();
            let wake = tokio::select! {
                _ = shutdown.recv() => Wake::Stop,
                () = async {
                    match stop_at {
                        Some(at) => sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => Wake::Stop,
                _ = tick.tick() => Wake::Tick,
                opened = async {
                    match &mut self.opening {
                        Some(opening) => opening.await,
                        None => std::future::pending().await,
                    }
                } => Wake::Opened(opened),
                read = stream::read(&mut self.current) => Wake::Read(Slot::Current, read),
                read = stream::read(&mut self.next) => Wake::Read(Slot::Next, read),
            };
            match wake {
                Wake::Stop => return Ok(()),
                Wake::Tick => self.tick().await?,
                Wake::Opened(opened) => self.opened(opened)?,
                Wake::Read(slot, read) => self.read(slot, read)?,
            }
        }
    }

    /// Every seeded book ends with the run: nothing will say when its last
    /// quote stops being current.
    fn finish(&mut self) -> Result<()> {
        let marked = now_timestamp_ns()
            .and_then(|now_ns| self.mark_connection_lost(now_ns, |market| market.book.seeded));
        let closed = recorder_output::close(self.markets.iter_mut().map(|m| &mut m.writer));
        if let Ok(now_ns) = now_timestamp_ns() {
            self.health.disconnected(epoch(now_ns));
        }
        let reported = self.write_health();
        eprintln!(
            "Binance equity: stopped; {} quotes another connection delivered first, {} unknown \
             frames",
            self.duplicates, self.unknown
        );
        marked.and(closed).and(reported)
    }

    // ---- Connections -----------------------------------------------------

    fn open_if_due(&mut self) {
        if self.opening.is_some() || self.next.is_some() {
            return;
        }
        let due = match &self.current {
            None => self.retry_at,
            Some(_) => self.rotate_at,
        };
        if Instant::now() < due {
            return;
        }
        self.links_opened += 1;
        let symbols: Vec<&str> = self.markets.iter().map(|m| &*m.symbol).collect();
        self.opening = Some(Box::pin(Link::open(
            self.links_opened,
            self.config.ws_url.clone(),
            stream::subscribe_requests(&symbols),
            self.timing,
        )));
    }

    fn opened(&mut self, opened: Result<Link, Lost>) -> Result<()> {
        self.opening = None;
        match opened {
            Ok(link) if self.current.is_none() => {
                log_ws(&format!("connection {} opened", link.id));
                self.rotate_at = Instant::now() + self.config.rotate_after;
                self.current = Some(link);
            }
            Ok(link) => {
                log_ws(&format!("connection {} opened to take over", link.id));
                self.next = Some(link);
            }
            Err(why) if self.current.is_none() => {
                let wait = self.back_off();
                log_ws(&format!("connection {why}; trying again in {wait:?}"));
            }
            Err(why) => self.next_failed(&why),
        }
        Ok(())
    }

    /// Schedule the next attempt, and say how long until it.
    fn back_off(&mut self) -> std::time::Duration {
        let steps = &self.timing.backoff;
        let wait = steps[self.retries.min(steps.len() - 1)];
        self.retries += 1;
        self.retry_at = Instant::now() + wait;
        wait
    }

    fn next_failed(&mut self, why: &str) {
        self.rotate_at = Instant::now() + self.timing.rotate_retry;
        self.swap_at = None;
        log_ws(&format!(
            "the connection meant to take over {why}; keeping the current one and trying again \
             in {:?}",
            self.timing.rotate_retry
        ));
    }

    fn lost(&mut self, slot: Slot, link: Link, why: &str) -> Result<()> {
        if slot == Slot::Next {
            self.next_failed(why);
            return Ok(());
        }
        if link.healthy(&self.timing) {
            self.retries = 0;
        }
        self.swap_at = None;
        self.current = self.next.take();
        if let Some(taken_over) = &self.current {
            self.rotate_at = Instant::now() + self.config.rotate_after;
            if taken_over.confirmed() {
                // It was reading every stream already, so nothing was missed.
                log_ws(&format!(
                    "connection {} {why}; connection {} took over without a gap",
                    link.id, taken_over.id
                ));
                return Ok(());
            }
        }
        let now_ns = now_timestamp_ns()?;
        self.health.ws_reconnects_total += 1;
        self.health.disconnected(epoch(now_ns));
        let retry = match &self.current {
            Some(taken_over) => format!("connection {} is subscribing", taken_over.id),
            None => format!("trying again in {:?}", self.back_off()),
        };
        log_ws(&format!(
            "connection {} {why}; quotes may be missing from {now_ns} until each equity's next \
             one; {retry}",
            link.id
        ));
        self.mark_connection_lost(now_ns, |market| market.book.seeded)?;
        for market in &mut self.markets {
            market.quoted_by = None;
        }
        self.write_health()
    }

    /// Hand over to the next connection once both have been read for long
    /// enough that no quote falls between them.
    fn swap_if_due(&mut self) {
        let Some(next) = &self.next else {
            return;
        };
        if !next.confirmed() {
            return;
        }
        let now = Instant::now();
        let swap_at = *self.swap_at.get_or_insert(now + self.timing.overlap);
        if now < swap_at {
            return;
        }
        self.swap_at = None;
        self.rotate_at = now + self.config.rotate_after;
        let old = std::mem::replace(&mut self.current, self.next.take());
        if let (Some(old), Some(new)) = (old, &self.current) {
            log_ws(&format!(
                "connection {} took over from {} as planned",
                new.id, old.id
            ));
            old.close();
        }
    }

    // ---- Time ------------------------------------------------------------

    async fn tick(&mut self) -> Result<()> {
        for slot in [Slot::Current, Slot::Next] {
            let Some(mut link) = self.slot(slot).take() else {
                continue;
            };
            match link.tick(&self.timing).await {
                Ok(()) => *self.slot(slot) = Some(link),
                Err(why) => self.lost(slot, link, &why)?,
            }
        }
        self.swap_if_due();
        self.note_connected()?;
        let now_ns = now_timestamp_ns()?;
        if periodic_images_enabled() && now_ns >= self.next_image_ns {
            self.next_image_ns = next_image_ns(now_ns);
            self.write_images(now_ns)?;
        }
        self.close_expired(now_ns)?;
        if Instant::now() >= self.health_at {
            self.write_health()?;
        }
        Ok(())
    }

    fn slot(&mut self, slot: Slot) -> &mut Option<Link> {
        match slot {
            Slot::Current => &mut self.current,
            Slot::Next => &mut self.next,
        }
    }

    fn note_connected(&mut self) -> Result<()> {
        let Some(current) = &self.current else {
            return Ok(());
        };
        if current.healthy(&self.timing) {
            self.retries = 0;
        }
        if current.confirmed() && self.health.connected() {
            log_ws(&format!("connection {} is subscribed", current.id));
            self.write_health()?;
        }
        Ok(())
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        // A frame read before now can still be waiting in a buffer. Its
        // window is closed, so it belongs to the one now open.
        self.floor_ns = self.floor_ns.max(now_ns);
        recorder_output::close_expired(self.markets.iter_mut().map(|m| &mut m.writer), now_ns)
    }

    fn write_health(&mut self) -> Result<()> {
        self.health_at = Instant::now() + self.timing.health_every;
        self.health_file
            .write(&mut self.health, epoch(now_timestamp_ns()?));
        Ok(())
    }

    // ---- Rows ------------------------------------------------------------

    fn stamp(&mut self, at_ns: i64) -> i64 {
        self.floor_ns = self.floor_ns.max(at_ns);
        self.floor_ns
    }

    fn append(&mut self, market: usize, row: EventRow) {
        self.pending = true;
        self.markets[market].append(row);
    }

    /// Publish and archive the rows gathered since the last flush. Later rows
    /// get a later time, so replay never merges two envelopes into one packet.
    fn flush(&mut self) -> Result<()> {
        if !std::mem::take(&mut self.pending) {
            return Ok(());
        }
        self.floor_ns += 1;
        recorder_output::flush_each(
            self.markets
                .iter_mut()
                .map(|m| (&mut m.live, &mut m.writer)),
        )
    }

    /// Clear the books of the markets `of` picks, in an envelope of its own,
    /// and make sure the rows outlive this process.
    fn mark_connection_lost(
        &mut self,
        now_ns: i64,
        of: impl Fn(&MarketRuntime) -> bool,
    ) -> Result<()> {
        self.flush()?;
        let at_ns = self.stamp(now_ns);
        let picked: Vec<usize> = (0..self.markets.len())
            .filter(|&index| of(&self.markets[index]))
            .collect();
        for &index in &picked {
            self.append(index, EventRow::marker(EventKind::ConnectionLost, at_ns));
        }
        self.flush()?;
        for index in picked {
            self.markets[index].writer.flush()?;
        }
        Ok(())
    }

    /// The minute's copy of each book, or the end of one whose quote is too
    /// old to repeat.
    fn write_images(&mut self, now_ns: i64) -> Result<()> {
        self.flush()?;
        let at_ns = self.stamp(now_ns);
        for index in 0..self.markets.len() {
            let market = &self.markets[index];
            let Some(quote) = market.last_quote.as_ref().filter(|_| market.book.seeded) else {
                continue;
            };
            let expired = at_ns.saturating_sub(quote.received_ns) > self.config.max_carry_ns;
            let row = if expired {
                EventRow::marker(EventKind::CarryExpired, at_ns)
            } else {
                quote.image(at_ns)
            };
            self.append(index, row);
        }
        self.flush()
    }

    // ---- Frames ----------------------------------------------------------

    /// Take a frame, and the rest of the socket read that completed it, so its
    /// events go out as one envelope per market.
    fn read(&mut self, slot: Slot, (message, received_ns): Read) -> Result<()> {
        let Some(mut link) = self.slot(slot).take() else {
            return Ok(());
        };
        let mut ready = ReadyFrames::new();
        let mut frame = (message, received_ns);
        let handled = loop {
            let (message, received_ns) = frame;
            let handled = match message {
                Some(Ok(message)) => self.message(slot, &mut link, message, received_ns),
                Some(Err(error)) => Err(format!("failed: {}", stream::describe(&error))),
                None => Err("ended".to_owned()),
            };
            if handled.is_err() {
                break handled;
            }
            match ready.next(&mut link.ws, &link.clock) {
                Some(next) => frame = (next.message, next.received_ns),
                None => break Ok(()),
            }
        };
        self.flush()?;
        match handled {
            Ok(()) => {
                *self.slot(slot) = Some(link);
                self.note_connected()
            }
            Err(why) => self.lost(slot, link, &why),
        }
    }

    fn message(
        &mut self,
        slot: Slot,
        link: &mut Link,
        message: Message,
        received_ns: i64,
    ) -> Result<(), Lost> {
        let text = match &message {
            Message::Text(text) => text.as_str(),
            Message::Binary(bytes) => std::str::from_utf8(bytes).unwrap_or_default(),
            Message::Pong(_) => {
                link.heard();
                self.health.pong(epoch(received_ns));
                return Ok(());
            }
            Message::Close(frame) => {
                return Err(match frame {
                    Some(frame) => format!("was closed: {} {}", frame.code, frame.reason),
                    None => "was closed".to_owned(),
                });
            }
            // The next read answers a Ping.
            Message::Ping(_) | Message::Frame(_) => return Ok(()),
        };
        let frame = Frame::parse(text);
        match &frame {
            Frame::Unknown => {
                self.note_unknown(text);
                return Ok(());
            }
            Frame::Reply { id, refused } => {
                if *refused {
                    log_ws(&format!(
                        "connection {} was refused a subscription: {}",
                        link.id,
                        excerpt(text)
                    ));
                }
                link.answered(*id, *refused);
                return Ok(());
            }
            Frame::Quote { .. } | Frame::Status { .. } | Frame::Price(_) => {}
        }
        link.heard();
        self.health.frame(epoch(received_ns));
        let at_ns = self.stamp(received_ns);
        match frame {
            Frame::Quote { symbol, data } => match self.by_symbol.get(symbol.as_str()) {
                Some(&index) => self.quote(slot, link.id, index, EventRow::quote(data, at_ns)),
                None => self.note_unknown(text),
            },
            // Both connections carry the rest while one takes over from the
            // other; the current one's are the ones kept.
            Frame::Status { kind, symbol, data } if slot == Slot::Current => {
                match self.by_symbol.get(symbol.as_str()) {
                    Some(&index) => self.append(index, EventRow::status(kind, data, at_ns)),
                    None => self.note_unknown(text),
                }
            }
            Frame::Price(rates) if slot == Slot::Current => {
                for rate in rates {
                    // The stream carries every equity Binance lists.
                    match EventRow::price(rate, at_ns) {
                        Some((symbol, row)) => {
                            if let Some(&index) = self.by_symbol.get(&*symbol) {
                                self.append(index, row);
                            }
                        }
                        None => self.note_unknown(rate.get()),
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Archive a quote, unless the other connection already delivered it.
    fn quote(&mut self, slot: Slot, link: u64, index: usize, row: EventRow) {
        let market = &mut self.markets[index];
        match (row.event_timestamp_ns, market.quoted_by) {
            // One connection's quotes are kept whatever they say; only another
            // connection's can be a repeat, and those are ordered by the event
            // time, which Binance raises with every quote of an equity.
            (Some(event_ns), Some((last_ns, by))) if by != link && event_ns <= last_ns => {
                self.duplicates += 1;
                return;
            }
            (Some(event_ns), _) => market.quoted_by = Some((event_ns, link)),
            (None, _) if slot == Slot::Next => return,
            (None, _) => {}
        }
        if row.archived(0).quote().is_some() {
            self.health.quote(epoch(row.received_ns));
        }
        self.append(index, row);
    }

    fn note_unknown(&mut self, text: &str) {
        self.unknown += 1;
        if self.unknown == 1 {
            log_ws(&format!(
                "ignoring a frame the recorder does not know, and counting any others: {}",
                excerpt(text)
            ));
        }
    }
}

struct MarketRuntime {
    symbol: Arc<str>,
    instrument: InstrumentId,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
    book: BinanceEquityNormalizer,
    /// The last usable quote, which minute images repeat while `book` is
    /// seeded.
    last_quote: Option<EventRow>,
    /// The last quote's event time, and the connection it came on.
    quoted_by: Option<(i64, u64)>,
}

impl MarketRuntime {
    fn new(
        definition: &MarketDefinition,
        config: &Config,
        schema: &'static AvroSchema,
        recording_start_ns: i64,
        live: LiveBatcher,
    ) -> Result<Self> {
        let definition_json = serde_json::to_string(definition)
            .context("failed to encode a Binance equity market definition")?;
        let writer = RotatingAvroWriter::spawn(
            "binance-equity-avro-writer",
            RotatingWriterSpec {
                schema,
                codec: config.avro_codec.codec(),
                dataset_dir: config.data_dir.join(definitions::EVENTS_STREAM),
                market_dir: definition.symbol.clone(),
                metadata: [
                    ("dataset_kind", definitions::EVENTS_STREAM),
                    ("exchange", definitions::ARCHIVE_DIR),
                    ("market_symbol", &definition.symbol),
                    ("market_definition", &definition_json),
                    ("schema_version", "v1"),
                ]
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .into(),
                recording_start_ns,
                segment_duration: config.segment_duration,
                label: "Binance equity",
            },
        )?;
        Ok(Self {
            symbol: definition.symbol.as_str().into(),
            instrument: InstrumentId::from(definition.instrument.as_str()),
            live,
            writer,
            book: BinanceEquityNormalizer::default(),
            last_quote: None,
            quoted_by: None,
        })
    }

    /// Normalize, publish, and archive one row. A row that changes no book
    /// still joins an envelope, so every sequence number is published.
    fn append(&mut self, row: EventRow) {
        let event = row.archived(0);
        let updates = self.book.apply(&event, &self.instrument);
        // An image is published as the quote it repeats, so that it does not
        // look like news of the book.
        let received_ns = row.image_of_ns.unwrap_or(row.received_ns);
        let event_ns = match row.image_of_ns {
            Some(quoted_ns) => quoted_ns,
            None => row
                .event_timestamp_ns
                .or(row.timestamp_ns)
                .unwrap_or(row.received_ns),
        };
        let sequence = self.live.add(
            event_ns,
            received_ns,
            None,
            live_updates_from_market_data_updates(updates),
        );
        if !event.is_minute_image && event.quote().is_some() {
            self.last_quote = Some(row.clone());
        }
        let symbol = self.symbol.clone();
        self.writer
            .hold_with(row.received_ns, move || row.into_avro(sequence, &symbol));
    }
}

fn epoch(ns: i64) -> f64 {
    ns as f64 / 1e9
}

/// The start of a frame, for a log line.
fn excerpt(text: &str) -> String {
    text.chars().take(300).collect()
}

#[cfg(test)]
#[path = "binance_equity_tests.rs"]
mod tests;
