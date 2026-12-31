use super::config::{ApiKey, check_key_may_go_to, check_symbols, read_kept};
use super::stream::{STREAMS_PER_REQUEST, sanitize_ws_log, subscribe_requests};
use super::*;
use crate::avro_files::{next_utc_day_start, parse_avro_file_name};
use crate::background_avro_writer::BackgroundAvroWriterBackend;
use crate::replay::HistoricalReplayRun;
use crate::test_env::{
    ONE_SEGMENT, PlayedVenue, capturing_nats, decoded_envelopes, frames, segment_definition,
    segment_files, serve_json, until, with_recorder_env,
};
use chrono::Utc;
use monte_engine::{MarketDataPacket, MarketDataUpdate, SourceExchange};
use monte_venues::binance_equity::ExchangeInfo;
use serde_json::value::RawValue;
use serde_json::{Value as JsonValue, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, mpsc};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECOND: i64 = 1_000_000_000;
const T0: i64 = 1_798_721_536_000_000_000;
const MINUTE: i64 = 60 * SECOND;

/// Production's waits, shortened.
const FAST: Timing = Timing {
    open_within: Duration::from_millis(500),
    request_gap: Duration::from_millis(1),
    ping_every: Duration::from_millis(150),
    silence: Duration::from_secs(2),
    healthy_after: Duration::from_millis(300),
    backoff: [
        Duration::from_millis(5),
        Duration::from_millis(20),
        Duration::from_millis(100),
        Duration::from_millis(200),
        Duration::from_millis(400),
    ],
    overlap: Duration::from_millis(400),
    rotate_retry: Duration::from_millis(300),
    health_every: Duration::from_millis(100),
};

fn raw(json: &str) -> Box<RawValue> {
    RawValue::from_string(json.to_owned()).unwrap()
}

fn quote_data(symbol: &str, event_ms: i64, bid: &str, ask: &str) -> JsonValue {
    json!({
        "bs": 40, "as": 280, "s": symbol, "T": event_ms / 1000 * 1000, "e": "quote",
        "E": event_ms, "src": "BBO", "bp": bid, "ap": ask
    })
}

fn quote_frame(symbol: &str, event_ms: i64, bid: &str, ask: &str) -> JsonValue {
    json!({"stream": format!("{symbol}@quote"), "data": quote_data(symbol, event_ms, bid, ask)})
}

fn price_frame(symbols: &[&str]) -> JsonValue {
    let rates: Vec<_> = symbols
        .iter()
        .map(|symbol| {
            json!({"s": symbol, "ac": format!("EQ_{symbol}"), "p": "7.842",
                "t": 1_798_721_533_712_i64, "pc": "8.1300", "lrc": "8.1300", "prc": "8.4900",
                "mp": "PRE"})
        })
        .collect();
    json!({"stream": "price", "data": {"rates": rates}})
}

fn listed(symbols: &[String]) -> JsonValue {
    let symbols: Vec<_> = symbols
        .iter()
        .map(|symbol| {
            json!({"symbol": symbol, "tradability": "BUY_SELL", "overnightSupported": true,
                "extendedSession": true, "stepSize": "0.000000001",
                "maxNotional": "1000000.00000000", "listingTime": 1_778_233_200_000_i64})
        })
        .collect();
    json!({"timezone": "UTC", "symbols": symbols})
}

fn config(root: &Path, symbols: &[&str], ws_url: &str) -> Config {
    let symbols: Vec<String> = symbols.iter().map(|&symbol| symbol.to_owned()).collect();
    let listed: ExchangeInfo = serde_json::from_value(listed(&symbols)).unwrap();
    Config {
        data_dir: root.join("market_data/binance_equity"),
        ws_url: ws_url.to_owned(),
        max_carry_ns: 900 * SECOND,
        rotate_after: Duration::from_secs(3_600),
        health_file: Some(root.join("health.json")),
        run_seconds: None,
        segment_duration: ONE_SEGMENT,
        avro_codec: crate::recorder_common::AvroCodecChoice::from_env().unwrap(),
        markets: definitions::resolve(&symbols, &listed, "2026-12-31T00:00:00.000Z").unwrap(),
    }
}

fn app(config: Config, timing: Timing) -> App {
    App::new(config, parse_event_schema().unwrap(), timing).unwrap()
}

/// An app whose run starts at `start_ns`, for an archive of a time the test
/// chooses.
fn app_from(config: Config, start_ns: i64) -> App {
    let schema = parse_event_schema().unwrap();
    let mut app = App::build(config, schema, FAST, start_ns).unwrap();
    app.announce(start_ns).unwrap();
    app
}

/// Take a quote of `symbol` as if it was received at `at_ns`.
fn quote_at(app: &mut App, symbol: &str, at_ns: i64, bid: &str, ask: &str) {
    let data = quote_data(symbol, at_ns / 1_000_000, bid, ask).to_string();
    let at_ns = app.stamp(at_ns);
    let index = app.by_symbol[symbol];
    app.quote(index, EventRow::quote(&raw(&data), at_ns));
    app.flush().unwrap();
}

fn lose_connection_at(app: &mut App, at_ns: i64) {
    wait_for(app.mark_connection_lost(at_ns, |_| true).unwrap()).unwrap();
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// A scratch root with the recorder's variables reset.
fn with_root(name: &str, nats: Option<&str>, body: impl FnOnce(&Path)) {
    with_recorder_env(
        name,
        &[json!({"symbol": "SPY"})],
        &[
            ("MARKET_DATA_NATS_URL", nats),
            ("BINANCE_EQUITY_API_KEY", None),
            ("BINANCE_SBE_API_KEY", None),
            ("BINANCE_API_KEY", None),
            ("BINANCE_EQUITY_REST_URL", None),
            ("BINANCE_EQUITY_WS_URL", None),
            ("BINANCE_EQUITY_DEF_CACHE", None),
            ("BINANCE_EQUITY_MAX_CARRY_SECS", None),
            ("BINANCE_EQUITY_ROTATE_HOURS", None),
            ("BINANCE_EQUITY_ROTATE_SECS", None),
            ("RECORDER_HEALTH_FILE", None),
        ],
        body,
    );
}

/// Answers every subscription; the socket library answers every ping.
async fn accepting() -> PlayedVenue {
    PlayedVenue::open(|request| vec![json!({"result": null, "id": request["id"]})]).await
}

/// Run `app` until `script` is through. Dropping the run loop leaves the app
/// as it was, so a test can go on to look at it, kill it, or finish it.
async fn while_running<T>(app: &mut App, script: impl Future<Output = T>) -> T {
    tokio::select! {
        ended = app.run_loop() => panic!("the recorder ended: {ended:?}"),
        done = script => done,
    }
}

/// Every row on disk for `symbol`, open segments included.
fn on_disk(root: &Path, symbol: &str) -> Vec<JsonValue> {
    let mut rows = Vec::new();
    for file in segment_files(&market_dir(root, symbol)) {
        let bytes = std::fs::read(&file).unwrap();
        let Ok(reader) = apache_avro::Reader::new(&bytes[..]) else {
            continue;
        };
        rows.extend(
            reader
                .map_while(Result::ok)
                .map(|row| apache_avro::from_value::<JsonValue>(&row).unwrap()),
        );
    }
    rows
}

fn market_dir(root: &Path, symbol: &str) -> PathBuf {
    root.join("market_data/binance_equity/events").join(symbol)
}

fn kinds(rows: &[JsonValue]) -> Vec<&str> {
    rows.iter()
        .map(|row| row["eventType"].as_str().unwrap())
        .collect()
}

fn event_ms(rows: &[JsonValue]) -> Vec<i64> {
    rows.iter()
        .filter(|row| row["eventType"] == "Quote")
        .map(|row| row["eventTimestampNs"].as_i64().unwrap() / 1_000_000)
        .collect()
}

fn health(root: &Path) -> JsonValue {
    serde_json::from_slice(&std::fs::read(root.join("health.json")).unwrap()).unwrap()
}

fn instrument(symbol: &str) -> InstrumentId {
    InstrumentId::from(format!("BINANCE_EQUITY.{symbol}"))
}

fn replay(root: &Path, symbol: &str, start_ns: i64) -> Vec<MarketDataPacket> {
    replay_until(
        root,
        symbol,
        start_ns,
        now_timestamp_ns().unwrap() + 60 * SECOND,
    )
}

fn replay_until(root: &Path, symbol: &str, start_ns: i64, end_ns: i64) -> Vec<MarketDataPacket> {
    replay_run(root, &[symbol], start_ns, end_ns)
        .load_packets()
        .unwrap()
}

fn replay_run(root: &Path, symbols: &[&str], start_ns: i64, end_ns: i64) -> HistoricalReplayRun {
    HistoricalReplayRun::from_paths(
        Some(root.join("market_data")),
        symbols.iter().map(|symbol| instrument(symbol)),
        start_ns as u64,
        end_ns as u64,
    )
    .unwrap()
}

/// `replayed` as a consumer reads it live: a minute image has the time its
/// quote was received, not the time it was written.
fn as_live(replayed: Vec<MarketDataPacket>) -> Vec<MarketDataPacket> {
    let mut quoted_ns = 0;
    replayed
        .into_iter()
        .map(|packet| {
            let [update] = packet.updates() else {
                quoted_ns = packet.timestamp();
                return packet;
            };
            if !update.is_recorder_book_snapshot() {
                quoted_ns = packet.timestamp();
                return packet;
            }
            assert!(packet.timestamp() > quoted_ns, "written after its quote");
            let mut book = update.as_book_snapshot().unwrap().clone();
            book.timestamp = quoted_ns;
            MarketDataPacket::single(MarketDataUpdate::recorder_book_snapshot(book))
        })
        .collect()
}

/// What a consumer read live: the packets of the envelopes that hold any
/// update, after checking that no sequence number is missing.
fn live(payloads: &Mutex<Vec<Vec<u8>>>, symbol: &str) -> Vec<MarketDataPacket> {
    let mut next = 0;
    decoded_envelopes(payloads)
        .into_iter()
        .filter(|envelope| envelope.meta.instrument == instrument(symbol))
        .filter_map(|envelope| {
            let sequence = envelope.meta.publisher_sequence.unwrap();
            assert_eq!(sequence, next, "{symbol}: a sequence number was not sent");
            next += 1;
            envelope
                .packet
                .filter(|packet| !packet.updates().is_empty())
        })
        .collect()
}

/// How many updates `packets` hold. Quotes that arrive in one socket read
/// share a packet, so the number of packets is up to the network.
fn updates_in(packets: &[MarketDataPacket]) -> usize {
    packets.iter().map(|packet| packet.updates().len()).sum()
}

/// The bid and ask of the one book in `updates`.
fn top(updates: &[MarketDataUpdate]) -> (Option<f64>, Option<f64>) {
    assert_eq!(updates.len(), 1, "{updates:?}");
    let book = updates[0].as_book_snapshot().expect("a whole book");
    let price = |levels: &[monte_feed::FeedBookLevel]| levels.first().map(|level| level.price);
    (price(&book.bids), price(&book.asks))
}

fn is_empty_book(packet: &MarketDataPacket) -> bool {
    top(packet.updates()) == (None, None)
}

// ---- Normalizer ----------------------------------------------------------

fn quote_row(received_ns: i64, bid: &str, ask: &str) -> EventRow {
    let data = quote_data("SPY", received_ns / 1_000_000, bid, ask).to_string();
    EventRow::quote(&raw(&data), received_ns)
}

fn apply(book: &mut BinanceEquityNormalizer, row: &EventRow) -> Vec<MarketDataUpdate> {
    book.apply(&row.archived(0), &instrument("SPY"))
}

#[test]
fn a_quote_replaces_the_book() {
    let mut book = BinanceEquityNormalizer::default();
    let updates = apply(&mut book, &quote_row(T0, "726.46", "726.52"));
    assert_eq!(top(&updates), (Some(726.46), Some(726.52)));
    let snapshot = updates[0].as_book_snapshot().unwrap();
    assert_eq!(snapshot.bids[0].quantity(), 40.0);
    assert_eq!(snapshot.asks[0].quantity(), 280.0);
    assert_eq!(updates[0].header.timestamp_ns, T0 as u64);
    assert!(!updates[0].is_recorder_book_snapshot());
    assert!(book.seeded);
}

#[test]
fn an_unusable_quote_clears_the_book_once() {
    for (bid, ask, why) in [
        ("0", "726.52", "no bid"),
        ("726.46", "0", "no ask"),
        ("726.52", "726.52", "locked"),
        ("726.53", "726.52", "crossed"),
        ("-1", "726.52", "negative"),
        ("NaN", "726.52", "not a number"),
        ("726.46", "inf", "not finite"),
        ("", "726.52", "empty"),
        ("abc", "726.52", "not numeric"),
    ] {
        let mut book = BinanceEquityNormalizer::default();
        let bad = quote_row(T0 + 1, bid, ask);
        assert!(apply(&mut book, &bad).is_empty(), "{why}: nothing to clear");
        apply(&mut book, &quote_row(T0, "726.46", "726.52"));
        assert_eq!(top(&apply(&mut book, &bad)), (None, None), "{why}");
        assert!(apply(&mut book, &bad).is_empty(), "{why}: cleared once");
        assert!(bad.raw_payload.is_some(), "{why}: the original is archived");
        let next = apply(&mut book, &quote_row(T0 + 2, "726.46", "726.52"));
        assert_eq!(
            top(&next),
            (Some(726.46), Some(726.52)),
            "{why}: seeds again"
        );
    }
}

#[test]
fn a_size_of_zero_or_a_payload_of_nonsense_is_no_quote_and_no_panic() {
    for data in [
        r#"{"bp":"1","ap":"2","bs":0,"as":5}"#,
        r#"{"bp":"1","ap":"2","bs":5}"#,
        r#"{"bp":{"a":1},"ap":[2],"bs":true,"as":null}"#,
        r#"{"T":"x","E":99999999999999999999,"bp":"1","ap":"2","bs":1,"as":0}"#,
        "[]",
        "null",
        "17",
        r#""text""#,
    ] {
        let mut book = BinanceEquityNormalizer::default();
        apply(&mut book, &quote_row(T0, "1", "2"));
        let row = EventRow::quote(&raw(data), T0 + 1);
        assert_eq!(top(&apply(&mut book, &row)), (None, None), "{data}");
        assert_eq!(row.raw_payload.as_deref(), Some(data));
    }
}

/// An image has two times: live it goes out under its quote's, so an old quote
/// does not look fresh, and replay reads it at the time it was written, which
/// is the time replay is cut into windows by. Neither has a venue time.
#[test]
fn an_image_is_its_quotes_age_live_and_its_own_in_replay() {
    let quote = quote_row(T0, "726.46", "726.52");
    let written_ns = T0 + 60 * SECOND;
    let image = quote.image(written_ns);
    assert_eq!(image.received_ns, written_ns);
    assert_eq!(image.event_timestamp_ns, quote.event_timestamp_ns);
    assert_eq!(image.archived(0).received_timestamp_ns, written_ns);
    assert_eq!(image.archived(0).quote_received_timestamp_ns, Some(T0));
    for (event, expected_ns) in [(image.published(), T0), (image.archived(0), written_ns)] {
        let mut book = BinanceEquityNormalizer::default();
        let updates = book.apply(&event, &instrument("SPY"));
        assert_eq!(top(&updates), (Some(726.46), Some(726.52)));
        assert!(updates[0].is_recorder_book_snapshot());
        assert_eq!(updates[0].header.timestamp_ns, expected_ns as u64);
        assert_eq!(
            updates[0].as_book_snapshot().unwrap().timestamp,
            expected_ns as u64
        );
        assert_eq!(updates[0].header.venue_timestamp_ns, None);
        // Replay still says how old the quote is. Live, that is the time itself.
        assert_eq!(
            updates[0].header.source_received_timestamp_ns,
            (expected_ns != T0).then_some(T0 as u64)
        );
        assert!(book.seeded, "a consumer can start from an image");
    }
    assert_eq!(quote.published(), quote.archived(0));
}

#[test]
fn an_expired_quote_clears_once_and_a_lost_connection_always_does() {
    let mut book = BinanceEquityNormalizer::default();
    let expired = EventRow::marker(EventKind::CarryExpired, T0 + 1);
    let lost = EventRow::marker(EventKind::ConnectionLost, T0 + 2);
    assert!(apply(&mut book, &expired).is_empty());
    assert_eq!(top(&apply(&mut book, &lost)), (None, None));
    assert_eq!(top(&apply(&mut book, &lost)), (None, None));
    apply(&mut book, &quote_row(T0, "1", "2"));
    assert_eq!(top(&apply(&mut book, &expired)), (None, None));
    assert!(!book.seeded);
    assert!(apply(&mut book, &expired).is_empty());
}

#[test]
fn prices_and_statuses_change_no_book() {
    let mut book = BinanceEquityNormalizer::default();
    apply(&mut book, &quote_row(T0, "1", "2"));
    for kind in [
        EventKind::Price,
        EventKind::TradingStatus,
        EventKind::Tradability,
    ] {
        assert!(apply(&mut book, &EventRow::marker(kind, T0 + 1)).is_empty());
        assert!(book.seeded, "{kind:?}");
    }
}

// ---- Archive format ------------------------------------------------------

/// Whatever Binance sends as a price or size is archived character for
/// character, whether it is a JSON number or a string.
#[test]
fn values_are_archived_as_the_characters_binance_sent() {
    let long = "123456789012345678901234567890.123456789012345678901234567890";
    let numeric_long = "0.1000000000000000055511151231257827";
    let data = format!(
        r#"{{"T":1798721536000,"E":"1798721536486","bp":0.5,"ap":1e3,"bs":"0","as":{long},"src":""}}"#
    );
    let row = EventRow::quote(&raw(&data), T0);
    assert_eq!(row.bid_price.as_deref(), Some("0.5"));
    assert_eq!(row.ask_price.as_deref(), Some("1e3"));
    assert_eq!(row.bid_size.as_deref(), Some("0"));
    assert_eq!(row.ask_size.as_deref(), Some(long));
    assert_eq!(row.source.as_deref(), Some(""));
    assert_eq!(row.event_timestamp_ns, Some(1_798_721_536_486_000_000));

    let rate = format!(
        r#"{{"s":"SPY","p":{numeric_long},"t":1798721533712,"pc":null,"lrc":"","prc":"1E-7"}}"#
    );
    let rate = raw(&rate);
    assert_eq!(events::rate_symbol(&rate).as_deref(), Some("SPY"));
    let row = EventRow::price(&rate, T0).unwrap();
    assert_eq!(row.last_price.as_deref(), Some(numeric_long));
    assert_eq!(row.prev_close, None, "null");
    assert_eq!(row.last_regular_close.as_deref(), Some(""));
    assert_eq!(row.pre_close.as_deref(), Some("1E-7"));
    assert_eq!(row.market_phase, None, "absent");
}

/// The archive of every kind of row reads back the same through replay's
/// direct decoder and by field name, and its enum codes are the recorder's.
#[test]
fn rows_round_trip_through_the_archive() {
    let schema = parse_event_schema().unwrap();
    let quote = quote_row(T0, "726.46", "1e3");
    let price = raw(r#"{"s":"SPY","ac":"EQ_SPY","p":"7.842","t":1798721533712,"mp":"PRE"}"#);
    let status = raw(r#"{"s":"SPY","E":1798721536486,"tradingStatus":"HALTED","x":[1]}"#);
    let rows = [
        EventRow::marker(EventKind::ConnectionLost, T0),
        quote.clone(),
        EventRow::price(&price, T0 + 1).unwrap(),
        EventRow::status(EventKind::TradingStatus, &status, T0 + 2),
        EventRow::status(EventKind::Tradability, &status, T0 + 3),
        quote.image(T0 + 4),
        quote_row(T0 + 5, "", "1"),
        EventRow::marker(EventKind::CarryExpired, T0 + 6),
    ];
    let dir = std::env::temp_dir().join(format!("binance_equity_rows_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rows.avro");
    let mut writer = apache_avro::Writer::new(schema, std::fs::File::create(&path).unwrap());
    for (row, sequence) in rows.iter().zip(0..) {
        let value = row.clone().into_avro(sequence, "BRK.B");
        assert!(value.validate(schema), "{value:?}");
        writer.append(value).unwrap();
    }
    writer.flush().unwrap();
    crate::replay::check_binance_equity_rows(&path);
    let read: Vec<ArchivedEvent> = crate::avro_decode::read_all(&path).unwrap();
    let expected: Vec<_> = rows
        .iter()
        .zip(0..)
        .map(|(row, sequence)| row.archived(sequence))
        .collect();
    assert_eq!(read, expected);
    let named = crate::test_env::archived_rows(&path);
    assert_eq!(named[3]["tradingStatus"], "HALTED");
    assert_eq!(named[3]["rawPayload"], status.get());
    assert_eq!(named[5]["isMinuteImage"], true);
    assert_eq!(named[5]["quoteReceivedTimestampNs"], T0);
    assert_eq!(named[2]["symbol"], "BRK.B");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_schema_holds_no_field_or_row_another_reader_would_misread() {
    let text = include_str!("../schemas/binance_equity_market_event.avsc");
    let schema: JsonValue = serde_json::from_str(text).unwrap();
    let fields = schema["fields"].as_array().unwrap();
    let names: Vec<_> = fields.iter().map(|f| f["name"].as_str().unwrap()).collect();
    assert!(!names.contains(&"payload"));
    let page = include_str!("../../../docs/venues/market-data/binance-equity.md");
    for (field, name) in fields.iter().zip(&names) {
        assert!(!field["doc"].as_str().unwrap_or("").is_empty(), "{name}");
        assert!(
            page.contains(&format!("`{name}`")),
            "{name} is not on the page"
        );
    }
    let symbols = fields[0]["type"]["symbols"].as_array().unwrap();
    for (code, symbol) in symbols.iter().enumerate() {
        let symbol = symbol.as_str().unwrap();
        assert!(!["Snapshot", "L2Update", "Trade"].contains(&symbol));
        let kind = EventKind::from_code(code as i64);
        assert_eq!(
            kind.map(|kind| format!("{kind:?}")),
            (code > 0).then(|| symbol.to_owned())
        );
    }
}

// ---- Engine and simulator ------------------------------------------------

/// `APP`, `MP`, and `SHOP` end in the `P` that marks a perpetual elsewhere.
#[test]
fn no_equity_reads_as_a_perpetual_or_as_a_venue_that_can_be_simulated() {
    for symbol in ["SPY", "BRK.B", "APP", "MP", "SHOP"] {
        let instrument = instrument(symbol);
        let exchange = SourceExchange::from_instrument(&instrument);
        assert_eq!(exchange, SourceExchange::BinanceEquity, "{symbol}");
        assert!(
            !monte_core::is_perp_instrument(instrument.as_str()),
            "{symbol}"
        );
        assert!(!exchange.is_onchain());
        assert!(!exchange.is_order_by_order());
        assert!(!exchange.caps_book_depth());
        assert!(!exchange.trades_lead_the_book());
        assert!(!monte_simulator::supports_venue_time(&instrument));
        assert!(!monte_simulator::OrderBookExchangeSimulator::simulates(
            &instrument
        ));
        assert_eq!(
            crate::instrument_metadata::quantity_units(instrument.as_str()).unwrap(),
            crate::instrument_metadata::QuantityUnits::Base
        );
        assert!(monte_venues::fees::default_fee_bps(instrument.as_str()).is_none());
    }
}

/// One quote is the whole book, so a feed waits for nothing more.
#[test]
fn the_first_quote_makes_the_feed_valid_and_a_lost_connection_empties_it() {
    let id = instrument("SPY");
    let mut engine = monte_engine::MarketDataEngine::from_signal_configs(
        &[],
        vec![id.clone()],
        &monte_signals::SignalRegistry::new(),
    )
    .unwrap();
    let mut book = BinanceEquityNormalizer::default();
    for update in apply(&mut book, &quote_row(T0, "726.46", "726.52")) {
        engine.on_update(update);
    }
    assert!(engine.feeds[&id].is_valid());
    assert_eq!(engine.feeds[&id].best_bid().unwrap().price, 726.46);
    for update in apply(
        &mut book,
        &EventRow::marker(EventKind::ConnectionLost, T0 + 1),
    ) {
        engine.on_update(update);
    }
    assert!(engine.feeds[&id].best_bid().is_none());
    assert!(engine.feeds[&id].best_ask().is_none());
    assert!(!engine.feeds[&id].is_valid());
}

// ---- Configuration -------------------------------------------------------

#[test]
fn symbols_that_share_a_live_subject_are_refused() {
    let check = |symbols: &[&str]| {
        check_symbols(&symbols.iter().map(|&s| s.to_owned()).collect::<Vec<_>>())
            .map_err(|error| format!("{error:#}"))
    };
    check(&["SPY", "BRK.B", "BRK.A"]).unwrap();
    assert!(check(&["SPY", "SPY"]).unwrap_err().contains("twice"));
    // Both are symbols Binance could list.
    for symbol in ["BRK.B", "BRK-B"] {
        check(&[symbol]).unwrap();
    }
    let error = check(&["BRK.B", "BRK-B"]).unwrap_err();
    assert_eq!(
        error,
        "Binance equities BRK.B and BRK-B would share one live subject"
    );
    assert!(check(&[]).is_err());
    assert!(check(&["../SPY"]).is_err());
}

#[test]
fn subscriptions_are_split_into_requests_binance_takes() {
    let symbols: Vec<String> = (0..160).map(|n| format!("S{n}")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let requests = subscribe_requests(&symbols);
    assert_eq!(requests.len(), 10);
    let mut streams = std::collections::HashSet::new();
    for (id, request) in requests {
        let request: JsonValue = serde_json::from_str(&request).unwrap();
        assert_eq!(request["method"], "SUBSCRIBE");
        assert_eq!(request["id"], id);
        let params = request["params"].as_array().unwrap();
        assert!(params.len() <= STREAMS_PER_REQUEST);
        streams.extend(params.iter().map(|p| p.as_str().unwrap().to_owned()));
    }
    assert_eq!(streams.len(), 481);
    assert!(streams.contains("price") && streams.contains("S159@tradability"));
    assert!(Timing::PRODUCTION.request_gap >= Duration::from_millis(250));
}

/// Serve `body` for every request, and keep each request's head.
async fn heads_of(status: &'static str, body: String) -> (String, Arc<Mutex<Vec<String>>>) {
    answering(http(status, body.len(), &body)).await
}

/// A response that says its body has `length` bytes, whatever it has.
fn http(status: &str, length: usize, body: &str) -> String {
    format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}")
}

/// Send `response` to every request, and keep each request's head.
async fn answering(response: String) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let heads = Arc::new(Mutex::new(Vec::new()));
    let kept = heads.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = vec![0; 8192];
            let read = stream.read(&mut head).await.unwrap_or(0);
            kept.lock()
                .unwrap()
                .push(String::from_utf8_lossy(&head[..read]).into_owned());
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    (url, heads)
}

#[test]
fn the_config_asks_binance_with_the_first_key_set_and_keeps_the_answer() {
    let runtime = runtime();
    let names = ["SPY".to_owned()];
    let (url, heads) = runtime.block_on(heads_of("200 OK", listed(&names).to_string()));
    with_root("binance_equity_config", None, |root| {
        let cache = root.join("state/exchange-info.json");
        // SAFETY: `with_root` holds the environment lock and restores these.
        let set = |name: &str, value: &str| unsafe { std::env::set_var(name, value) };
        set("BINANCE_EQUITY_REST_URL", &url);
        set("BINANCE_EQUITY_DEF_CACHE", cache.to_str().unwrap());
        set("BINANCE_API_KEY", "third");
        set("BINANCE_SBE_API_KEY", "second");
        let config = runtime.block_on(Config::from_env()).unwrap();
        assert_eq!(config.markets.len(), 1);
        assert_eq!(config.markets[0].instrument, "BINANCE_EQUITY.SPY");
        assert_eq!(config.markets[0].quote_currency, "USD");
        assert_eq!(config.max_carry_ns, 900 * SECOND);
        assert_eq!(config.rotate_after, Duration::from_secs(23 * 3_600));
        assert_eq!(config.ws_url, "wss://nbstream.binance.com/equity/stream");
        set("BINANCE_EQUITY_API_KEY", "first");
        runtime.block_on(Config::from_env()).unwrap();
        let heads = heads.lock().unwrap().clone();
        assert_eq!(heads.len(), 2, "one request per start");
        assert!(heads[0].starts_with("GET /sapi/v1/equity/market/exchangeInfo "));
        let key = |head: &str| {
            head.lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.to_ascii_lowercase().ends_with("-apikey"))
                .map(|(_, value)| value.trim().to_owned())
        };
        assert_eq!(key(&heads[0]).as_deref(), Some("second"));
        assert_eq!(key(&heads[1]).as_deref(), Some("first"));
        let shown = format!("{:?}", ApiKey::from_env().unwrap());
        assert!(!shown.contains("first"), "{shown}");

        // Binance refuses, or no key is set: the kept answer starts it.
        let (refusing, _) = runtime.block_on(heads_of("418 I'm a teapot", "{}".to_owned()));
        set("BINANCE_EQUITY_REST_URL", &refusing);
        let kept = runtime.block_on(Config::from_env()).unwrap();
        assert_eq!(kept.markets[0].symbol, "SPY");
        let hours = |hours| Utc::now() + chrono::Duration::hours(hours);
        read_kept(&cache, hours(23)).unwrap();
        read_kept(&cache, hours(25)).map(drop).unwrap_err();
        read_kept(&cache, hours(-1)).map(drop).unwrap_err();
        std::fs::write(&cache, "{").unwrap();
        let error = runtime.block_on(Config::from_env()).unwrap_err();
        let error = format!("{error:#}");
        assert!(
            error.contains("418") && error.contains("unusable"),
            "{error}"
        );
        assert!(!error.contains("first"), "{error}");
    });
}

/// Whatever becomes of the request, the error a supervisor reads has the HTTP
/// status and what the answer says of a rate limit, and neither the key nor
/// anything else the answer holds. A kept `exchangeInfo` starts the recorder
/// all the same.
#[test]
fn a_refused_request_logs_its_status_and_never_the_key() {
    const KEY: &str = "made-up-key-for-this-test";
    let runtime = runtime();
    let (elsewhere, stolen) = runtime.block_on(heads_of("200 OK", "{}".to_owned()));
    let names = ["SPY".to_owned()];
    let (good, _) = runtime.block_on(heads_of("200 OK", listed(&names).to_string()));
    let banned = format!(
        r#"{{"code":-1003,"msg":"Way too much weight used by {KEY}; IP banned until 1798720000000. "}}"#
    );
    let echoed = format!(r#"{{"code":-2015,"msg":"Invalid API-key {KEY}"}}"#);
    let unlisted = format!(r#"{{"timezone":"UTC","symbols":"{KEY}"}}"#);
    let whole = |status: &str, body: &str| http(status, body.len(), body);
    let cut = |status: &str, body: &str| http(status, body.len() + 5_000, body);
    let answers: [(&str, String, &[&str]); 9] = [
        (
            "a redirect",
            format!(
                "HTTP/1.1 302 Found\r\nlocation: {elsewhere}/{KEY}\r\ncontent-length: 0\r\n\
                 connection: close\r\n\r\n"
            ),
            &["HTTP status 302"],
        ),
        (
            "a refused key",
            whole("401 Unauthorized", &echoed),
            &["HTTP status 401", "code -2015"],
        ),
        (
            "a ban",
            whole("418 I'm a teapot", &banned),
            &[
                "HTTP status 418",
                "code -1003",
                "banned until 1798720000000",
            ],
        ),
        (
            "a ban cut short",
            cut("418 I'm a teapot", &banned),
            &["HTTP status 418"],
        ),
        (
            "a limit cut short",
            cut("429 Too Many Requests", &banned),
            &["HTTP status 429"],
        ),
        (
            "a limit without a body",
            cut("429 Too Many Requests", ""),
            &["HTTP status 429"],
        ),
        (
            "an error page",
            whole("503 Service Unavailable", &format!("<p>{KEY}</p>")),
            &["HTTP status 503"],
        ),
        (
            "an answer of another shape",
            whole("200 OK", &unlisted),
            &["bad Binance equity exchangeInfo", "Data error"],
        ),
        (
            "an answer cut short",
            cut("200 OK", &unlisted),
            &["HTTP status 200"],
        ),
    ];
    with_root("binance_equity_refused_key", None, |root| {
        let cache = root.join("state/exchange-info.json");
        // SAFETY: `with_root` holds the environment lock and restores these.
        let set = |name: &str, value: &str| unsafe { std::env::set_var(name, value) };
        let unset = |name: &str| unsafe { std::env::remove_var(name) };
        set("BINANCE_EQUITY_API_KEY", KEY);
        set("BINANCE_EQUITY_REST_URL", &good);
        set("BINANCE_EQUITY_DEF_CACHE", cache.to_str().unwrap());
        runtime.block_on(Config::from_env()).unwrap();
        for (why, answer, expected) in answers {
            let (url, heads) = runtime.block_on(answering(answer));
            set("BINANCE_EQUITY_REST_URL", &url);
            unset("BINANCE_EQUITY_DEF_CACHE");
            let error = runtime.block_on(Config::from_env()).unwrap_err();
            for error in [format!("{error:#}"), format!("{error:?}")] {
                for text in expected {
                    assert!(error.contains(text), "{why}: {error}");
                }
                assert!(!error.contains(KEY), "{why}: {error}");
            }
            assert_eq!(heads.lock().unwrap().len(), 1, "{why}: asked once");
            assert!(heads.lock().unwrap()[0].contains(KEY), "{why}");

            set("BINANCE_EQUITY_DEF_CACHE", cache.to_str().unwrap());
            let kept = runtime.block_on(Config::from_env()).unwrap();
            assert_eq!(kept.markets[0].symbol, "SPY", "{why}");
        }
        assert_eq!(stolen.lock().unwrap().len(), 0, "the key went elsewhere");
    });
}

#[test]
fn the_key_goes_out_encrypted_or_not_at_all() {
    for url in [
        "https://api.binance.com/x",
        "http://localhost:8080/x",
        "http://127.0.0.1:8080/x",
        "http://[::1]:8080/x",
    ] {
        check_key_may_go_to(url).unwrap();
    }
    for url in [
        "http://api.binance.com/x",
        "http://localhost.example.com/x",
        "http://127.0.0.1.example.com/x",
        "http://127.0.0.1@example.com/x",
        "http://10.0.0.1/x",
        "ftp://localhost/x",
        "ws://localhost/x",
        "api.binance.com/x",
    ] {
        assert!(check_key_may_go_to(url).is_err(), "{url}");
    }
}

// ---- Log -----------------------------------------------------------------

/// What `ban.py` in the supervisor's repository looks for in this log. That
/// repository tests its own patterns; this checks the strings they need.
fn reads_as_a_rest_ban(log: &str) -> bool {
    let log = log.to_ascii_lowercase();
    log.contains("429")
        || log.contains("418")
        || log.contains("-1003")
        || log.contains("banned until")
}

#[test]
fn a_websocket_failure_does_not_read_as_a_rest_ban() {
    for original in [
        "HTTP error: 429 Too Many Requests",
        "HTTP error: 418 I'm a teapot",
        "status: 429",
        "code=418",
        "response 429",
        "{\"code\":-1003,\"msg\":\"Way too many requests; IP banned until 1798720000000\"}",
        "banned until 1798720000000",
        "Banned\nUntil 1798720000000",
        "banned\r\n\tuntil 1798720000000",
        "banned  until 1798720000000",
        "status:\n429",
        "error\n  at connect (429)\n  at retry: status 418\n  caused by: -1003",
        "-\n1003 429418 1003",
        "BANNED UNTIL 1798720000000 ERROR -1003",
        "ıbanned until 1798720000000",
    ] {
        let logged = sanitize_ws_log(original);
        assert!(logged.starts_with("[ws_nbstream] "), "{logged}");
        assert_eq!(logged.lines().count(), 1, "{logged}");
        let bare = logged.strip_prefix("[ws_nbstream] ").unwrap();
        for text in [&logged, bare] {
            assert!(!reads_as_a_rest_ban(text), "{original:?} -> {text:?}");
        }
    }
    assert_eq!(
        sanitize_ws_log("banned\nuntil 1798720000000"),
        "[ws_nbstream] ws_throttle_until 1798720000000"
    );
}

/// The log line that says when quotes may be missing keeps its time to the
/// nanosecond, whatever its digits are, and still does not read as a limit.
#[test]
fn the_time_of_a_lost_connection_is_logged_whole() {
    assert_eq!(
        log_time(1_798_732_800_123_456_789),
        "2026-12-31T16:00:00.12_34_56_78_9Z"
    );
    // 418 and 429 at each place of the fraction, and a spread of others.
    let limits = [418, 429, 1_003]
        .into_iter()
        .flat_map(|digits| (0..7).map(move |place| digits * 10_i64.pow(place)))
        .filter(|fraction| *fraction < SECOND);
    let spread = (0..50_000).map(|n| n * 7_919_004_181 % (86_400 * SECOND));
    for offset in limits.chain(spread) {
        let at_ns = T0 + offset;
        let logged = log_time(at_ns);
        let line = format!(
            "connection 7 was closed: 1001 ; quotes may be missing from {logged} until each \
             equity's next one; trying again in 250ms"
        );
        let sanitized = sanitize_ws_log(&line);
        assert_eq!(sanitized, format!("[ws_nbstream] {line}"), "left as it was");
        assert!(!reads_as_a_rest_ban(&sanitized), "{sanitized}");
        let read = chrono::DateTime::parse_from_rfc3339(&logged.replace('_', "")).unwrap();
        assert_eq!(read.timestamp_nanos_opt(), Some(at_ns), "{logged}");
    }
}

// ---- Which quotes and frames count ---------------------------------------

/// Only a quote newer than the last changes the book, whichever connection it
/// is from. One without an event time is taken from the current connection,
/// which is the only source it can be newest of, and moves nothing.
#[test]
fn a_quote_no_newer_than_the_last_is_dropped() {
    with_root("binance_equity_order", None, |root| {
        let mut app = app_from(config(root, &["SPY"], "ws://unused"), T0);
        let base = T0 / 1_000_000;
        let mut at_ns = T0 + SECOND;
        let mut take = |app: &mut App,
                        slot: Slot,
                        early: Option<&mut EarlyQuotes>,
                        event_ms: Option<i64>,
                        bid: &str| {
            let mut frame = quote_frame("SPY", base + event_ms.unwrap_or(0), bid, "99");
            if event_ms.is_none() {
                frame["data"].as_object_mut().unwrap().remove("E");
            }
            at_ns += SECOND;
            assert!(app.event(slot, early, Frame::parse(&frame.to_string()), at_ns));
            app.flush().unwrap();
        };
        take(&mut app, Slot::Current, None, Some(5), "1");
        take(&mut app, Slot::Current, None, Some(5), "2");
        take(&mut app, Slot::Current, None, Some(4), "3");
        take(&mut app, Slot::Current, None, None, "4");
        take(&mut app, Slot::Current, None, Some(5), "5");
        assert_eq!(app.repeats, 3);
        // A connection that has been confirmed.
        take(&mut app, Slot::Next, None, None, "6");
        take(&mut app, Slot::Next, None, Some(7), "7");
        take(&mut app, Slot::Current, None, Some(6), "8");
        take(&mut app, Slot::Current, None, Some(7), "9");
        assert_eq!(app.repeats, 5);
        // One that has not: its newest quote waits, and changes nothing.
        let mut early = EarlyQuotes::new();
        for (event_ms, bid) in [
            (Some(20), "10"),
            (Some(30), "11"),
            (Some(25), "12"),
            (None, "13"),
        ] {
            take(&mut app, Slot::Next, Some(&mut early), event_ms, bid);
        }
        assert_eq!(early.len(), 1);
        assert_eq!(early[&0].bid_price.as_deref(), Some("11"));
        assert_eq!(app.markets[0].quoted_to_ns, Some((base + 7) * 1_000_000));
        take(&mut app, Slot::Current, None, Some(8), "14");
        assert_eq!(app.repeats, 5);
        app.finish().unwrap();
        let rows = on_disk(root, "SPY");
        let bids: Vec<_> = rows
            .iter()
            .filter_map(|row| row["bidPrice"].as_str())
            .collect();
        assert_eq!(bids, ["1", "4", "7", "14"]);
    });
}

/// A quote can arrive ahead of the answer to the subscription it is from. It
/// counts once Binance has accepted them all, so a quote only the new
/// connection had is not lost.
#[test]
fn a_quote_ahead_of_the_subscriptions_answer_counts_once_that_comes() {
    let runtime = runtime();
    let (nats, payloads) = capturing_nats();
    with_root("binance_equity_early", Some(&nats), |root| {
        runtime.block_on(async {
            let base = Utc::now().timestamp_millis();
            // One equity needs one request, so this counts connections.
            let subscribed = AtomicUsize::new(0);
            let mut venue = PlayedVenue::open(move |request| {
                let accepted = json!({"result": null, "id": request["id"]});
                match subscribed.fetch_add(1, Ordering::SeqCst) {
                    1 => vec![quote_frame("SPY", base + 1, "2", "9"), accepted],
                    _ => vec![accepted],
                }
            })
            .await;
            let mut config = config(root, &["SPY"], &venue.url);
            config.rotate_after = Duration::from_millis(500);
            let mut app = app(config, FAST);
            while_running(&mut app, async {
                let old = venue.connection(|_| true).await;
                old.send(frames([quote_frame("SPY", base, "1", "9")]));
                until("both quotes", || updates_in(&live(&payloads, "SPY")) == 3).await;
            })
            .await;
            assert_eq!(app.repeats, 0);
            app.finish().unwrap();
        });
        let rows = on_disk(root, "SPY");
        assert_eq!(
            kinds(&rows),
            ["ConnectionLost", "Quote", "Quote", "ConnectionLost"]
        );
        let first = event_base(&rows);
        assert_eq!(event_ms(&rows), [first, first + 1]);
    });
}

#[test]
fn a_frame_without_the_data_of_its_stream_is_unknown() {
    for text in [
        r#"{"stream":"price","data":{}}"#,
        r#"{"stream":"price","data":{"rates":null}}"#,
        r#"{"stream":"price","data":{"rates":{}}}"#,
        r#"{"stream":"price","data":null}"#,
        r#"{"stream":"SPY@quote","data":null}"#,
        r#"{"stream":"SPY@quote","data":[]}"#,
        r#"{"stream":"SPY@quote"}"#,
        r#"{"stream":"SPY@quote","data":{}}"#,
        r#"{"stream":"SPY@quote","data":{"x":1,"BP":"1"}}"#,
        r#"{"stream":"SPY@tradingStatus","data":{}}"#,
        r#"{"stream":"SPY@tradingStatus","data":{"x":1}}"#,
        r#"{"stream":"SPY@tradability","data":{}}"#,
        r#"{"stream":"SPY@tradability","data":{"bp":"1"}}"#,
        r#"{"stream":"SPY@trade","data":{"s":"SPY"}}"#,
        r#"{"stream":"SPY","data":{"s":"SPY"}}"#,
        "{}",
        "not JSON",
        "",
    ] {
        assert!(matches!(Frame::parse(text), Frame::Unknown), "{text}");
    }
    with_root("binance_equity_frames", None, |root| {
        let mut app = app_from(config(root, &["SPY"], "ws://unused"), T0);
        for (text, counts) in [
            (r#"{"stream":"NVDA@quote","data":{"s":"NVDA"}}"#, false),
            (
                r#"{"stream":"NVDA@tradability","data":{"s":"NVDA"}}"#,
                false,
            ),
            (r#"{"stream":"SPY@quote","data":{}}"#, false),
            (r#"{"stream":"SPY@tradingStatus","data":{}}"#, false),
            (r#"{"stream":"SPY@tradability","data":{}}"#, false),
            (
                r#"{"stream":"SPY@tradingStatus","data":{"status":null}}"#,
                true,
            ),
            (r#"{"stream":"SPY@tradability","data":{"E":1}}"#, true),
            // The stream carries every equity, recorded or not.
            (
                r#"{"stream":"price","data":{"rates":[{"s":"NVDA"}]}}"#,
                true,
            ),
            (r#"{"stream":"price","data":{"rates":[]}}"#, true),
        ] {
            let took = app.event(Slot::Current, None, Frame::parse(text), T0 + SECOND);
            assert_eq!(took, counts, "{text}");
        }
        app.finish().unwrap();
    });
}

/// One known field is enough for a quote, even one that says a side is gone.
/// Such a quote clears the book and is archived whole, while an object that says
/// nothing changes nothing.
#[test]
fn a_quote_that_lacks_a_side_clears_the_book_and_an_empty_one_does_not() {
    for (data, clears) in [
        (r#"{}"#, false),
        (r#"{"x":1}"#, false),
        (r#"{"bp":"1"}"#, true),
        (r#"{"ap":null}"#, true),
        (r#"{"bs":0}"#, true),
        (r#"{"as":0}"#, true),
        (r#"{"T":1}"#, true),
        (r#"{"E":9999999999999}"#, true),
        (r#"{"src":"BBO"}"#, true),
        (r#"{"s":"SPY"}"#, true),
        (r#"{"e":"quote"}"#, true),
        (r#"{"bp":"0","ap":"2","bs":1,"as":1}"#, true),
        (r#"{"bp":"2","ap":"2","bs":1,"as":1}"#, true),
        (r#"{"bp":"3","ap":"2","bs":1,"as":1}"#, true),
    ] {
        with_root("binance_equity_one_field", None, |root| {
            let mut app = app_from(config(root, &["SPY"], "ws://unused"), T0);
            quote_at(&mut app, "SPY", T0 + SECOND, "1", "2");
            let text = format!(r#"{{"stream":"SPY@quote","data":{data}}}"#);
            let took = app.event(Slot::Current, None, Frame::parse(&text), T0 + 2 * SECOND);
            assert_eq!(took, clears, "{data}");
            assert_eq!(app.markets[0].book.seeded, !clears, "{data}");
            app.finish().unwrap();
            let archived = on_disk(root, "SPY")
                .iter()
                .any(|row| row["rawPayload"] == data);
            assert_eq!(archived, clears, "{data}");
        });
    }
}

/// How each connection of [`mute_venue`] behaves, after it has accepted its one
/// request.
#[derive(Clone, Copy, PartialEq)]
enum Mute {
    /// Sends a `price` event regularly.
    Working,
    /// Sends only events that hold nothing.
    Empty,
}

/// A venue that never answers a ping, because it reads nothing after the first
/// request. Its connections, counted by the second value, behave as `plays`
/// says, and as the last of `plays` from then on.
async fn mute_venue(plays: &'static [Mute]) -> (String, Arc<AtomicUsize>) {
    use futures_util::{SinkExt, StreamExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let accepted = Arc::new(AtomicUsize::new(0));
    let connections = accepted.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let nth = accepted.fetch_add(1, Ordering::SeqCst);
            let play = plays[nth.min(plays.len() - 1)];
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let request = socket.next().await.unwrap().unwrap();
                let request: JsonValue = serde_json::from_str(request.to_text().unwrap()).unwrap();
                let mut messages = vec![json!({"result": null, "id": request["id"]})];
                loop {
                    for message in frames(messages) {
                        if socket.send(message).await.is_err() {
                            return;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    messages = match play {
                        Mute::Working => vec![json!({"stream": "price", "data": {"rates": []}})],
                        Mute::Empty => ["quote", "tradingStatus", "tradability"]
                            .map(|channel| json!({"stream": format!("SPY@{channel}"), "data": {}}))
                            .into(),
                    };
                }
            });
        }
    });
    (url, connections)
}

/// An empty object is no more a sign of life than `null`. A connection that
/// sends only those, and answers no ping, is never reported as working and is
/// replaced once its time is up.
#[test]
fn a_connection_that_sends_only_empty_objects_is_given_up() {
    let runtime = runtime();
    with_root("binance_equity_empty_objects", None, |root| {
        runtime.block_on(async {
            let (url, connections) = mute_venue(&[Mute::Empty]).await;
            let timing = Timing {
                silence: Duration::from_millis(500),
                ..FAST
            };
            let mut app = app(config(root, &["SPY"], &url), timing);
            while_running(&mut app, async {
                until("another connection", || {
                    if let Ok(health) = std::fs::read(root.join("health.json")) {
                        let health: JsonValue = serde_json::from_slice(&health).unwrap();
                        assert_eq!(health["ws_connected"], false);
                        assert_eq!(health["last_frame_epoch"], JsonValue::Null);
                    }
                    connections.load(Ordering::SeqCst) >= 3
                })
                .await;
            })
            .await;
            assert_eq!(app.health.last_frame_epoch, None);
            assert!(app.health.ws_reconnects_total >= 2);
            assert!(app.unknown >= 10, "{}", app.unknown);
            app.finish().unwrap();
        });
        assert!(
            kinds(&on_disk(root, "SPY"))
                .iter()
                .all(|&kind| kind == "ConnectionLost"),
            "nothing it sent is archived"
        );
    });
}

/// Nor does a connection that sends only empty objects take over from one that
/// works.
#[test]
fn a_connection_that_sends_only_empty_objects_does_not_take_over() {
    let runtime = runtime();
    with_root("binance_equity_empty_candidate", None, |root| {
        runtime.block_on(async {
            let (url, _) = mute_venue(&[Mute::Working, Mute::Empty, Mute::Working]).await;
            let mut config = config(root, &["SPY"], &url);
            config.rotate_after = Duration::from_millis(500);
            let timing = Timing {
                silence: Duration::from_millis(800),
                overlap: Duration::from_millis(100),
                ..FAST
            };
            let mut app = app(config, timing);
            while_running(&mut app, async {
                until("a connection", || {
                    root.join("health.json").exists() && health(root)["ws_connected"] == true
                })
                .await;
                // 0.5 s to the change, 0.8 s for it to fail, 0.3 s to the next.
                for _ in 0..200 {
                    assert_eq!(health(root)["ws_connected"], true);
                    assert_eq!(health(root)["ws_reconnects_total"], 0);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(app.unknown >= 10, "{}", app.unknown);
            assert!(
                app.current.as_ref().unwrap().id >= 3,
                "the empty one never took over, and the one after it did"
            );
            app.finish().unwrap();
        });
    });
}

/// Frames of nothing the recorder subscribed are no sign that a connection
/// still does its work: one that sends only those is given up. `price`, which
/// always carries other equities too, is one.
#[test]
fn a_connection_that_sends_nothing_subscribed_is_given_up() {
    let runtime = runtime();
    with_root("binance_equity_unrelated", None, |root| {
        runtime.block_on(async {
            let mut venue = accepting().await;
            // One ping, when the subscriptions are accepted.
            let timing = Timing {
                ping_every: Duration::from_secs(3_600),
                silence: Duration::from_secs(1),
                ..FAST
            };
            let mut app = app(config(root, &["SPY"], &venue.url), timing);
            while_running(&mut app, async {
                let useless = venue.connection(|_| true).await;
                until("a connection", || health(root)["ws_connected"] == true).await;
                let heard = health(root)["last_frame_epoch"].clone();
                assert!(heard.is_number());
                venue.unreachable.store(true, Ordering::SeqCst);
                let mut sent = 0;
                while health(root)["ws_connected"] == true {
                    useless.send(frames([
                        quote_frame("NVDA", Utc::now().timestamp_millis(), "1", "2"),
                        json!({"stream": "SPY@quote", "data": null}),
                        json!({"stream": "price", "data": {"rates": null}}),
                    ]));
                    sent += 1;
                    assert!(sent < 100, "the connection is still in use");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                assert!(sent > 5, "{sent}");
                assert_eq!(health(root)["ws_reconnects_total"], 1);
                assert_eq!(health(root)["last_frame_epoch"], heard);

                venue.unreachable.store(false, Ordering::SeqCst);
                let useful = venue.connection(|_| true).await;
                until("a connection", || health(root)["ws_connected"] == true).await;
                let before = health(root)["last_frame_epoch"].as_f64();
                for _ in 0..40 {
                    useful.send(frames([price_frame(&["NVDA"])]));
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                until("a fresh health file", || {
                    health(root)["last_frame_epoch"].as_f64() > before
                })
                .await;
                assert_eq!(health(root)["ws_connected"], true);
                assert_eq!(health(root)["ws_reconnects_total"], 1);
            })
            .await;
            assert!(app.unknown >= 15, "{}", app.unknown);
            app.finish().unwrap();
        });
    });
}

// ---- Health --------------------------------------------------------------

#[test]
fn an_outage_is_timed_from_its_start_and_counted_once() {
    let mut health = Health::new(100.0);
    assert!(!health.ws_connected);
    assert_eq!(health.ws_disconnected_since_epoch, Some(100.0));
    health.disconnected(150.0);
    assert_eq!(health.ws_disconnected_since_epoch, Some(100.0));
    assert!(health.connected());
    assert!(!health.connected());
    assert_eq!(health.ws_disconnected_since_epoch, None);
    health.disconnected(200.0);
    health.disconnected(300.0);
    assert_eq!(health.ws_disconnected_since_epoch, Some(200.0));

    health.quote(1_000.0);
    health.quote(2_500.0);
    assert_eq!(health.quote_active_since_epoch, Some(1_000.0));
    health.quote(4_000.1);
    assert_eq!(health.quote_active_since_epoch, Some(4_000.1));
    health.frame(5_000.0);
    health.pong(6_000.0);
    assert_eq!(health.last_frame_epoch, Some(6_000.0));
    let fields = serde_json::to_value(&health).unwrap();
    assert_eq!(fields.as_object().unwrap().len(), 9);
}

// ---- Archive and live stream ----------------------------------------------

/// A consumer that outlives a killed recorder clears its books on the next
/// recorder's first envelope, and what it read is what replay reads across
/// both segments.
#[test]
fn a_consumer_across_a_killed_recorder_sees_what_replay_sees() {
    let runtime = runtime();
    let (first_nats, first_payloads) = capturing_nats();
    let (second_nats, second_payloads) = capturing_nats();
    with_root("binance_equity_killed", Some(&first_nats), |root| {
        runtime.block_on(async {
            let mut venue = accepting().await;
            let base = Utc::now().timestamp_millis();
            let mut first = app(config(root, &["SPY", "BRK.B"], &venue.url), FAST);
            while_running(&mut first, async {
                let connection = venue.connection(|_| true).await;
                // `NVDA` is not recorded, though the price stream carries it.
                connection.send(frames([
                    quote_frame("SPY", base, "726.46", "726.52"),
                    quote_frame("SPY", base + 1, "726.47", "726.52"),
                    price_frame(&["SPY", "NVDA", "BRK.B"]),
                    quote_frame("BRK.B", base + 2, "480.1", "480.3"),
                ]));
                until("the quotes to arrive", || {
                    updates_in(&live(&first_payloads, "BRK.B")) >= 2
                })
                .await;
                // A minute image, and an unusable quote.
                connection.send(frames([quote_frame("SPY", base + 3, "726.60", "726.52")]));
                until("the bad quote to arrive", || {
                    updates_in(&live(&first_payloads, "SPY")) >= 4
                })
                .await;
                connection.send(frames([quote_frame("SPY", base + 4, "726.48", "726.52")]));
                until("the last quote to arrive", || {
                    updates_in(&live(&first_payloads, "SPY")) >= 5
                })
                .await;
            })
            .await;
            let now = now_timestamp_ns().unwrap();
            first.write_images(now).unwrap();
            // What was flushed survives `kill -9`; rows since do not.
            for market in &mut first.markets {
                market.writer.flush().unwrap().wait().unwrap();
            }
            assert_eq!(on_disk(root, "SPY").len(), 7);
            assert_eq!(on_disk(root, "BRK.B").len(), 4);
            std::mem::forget(first);

            // SAFETY: `with_root` holds the environment lock.
            unsafe { std::env::set_var("MARKET_DATA_NATS_URL", &second_nats) };
            let mut second = app(config(root, &["SPY", "BRK.B"], &venue.url), FAST);
            while_running(&mut second, async {
                let connection = venue.connection(|_| true).await;
                connection.send(frames([quote_frame("SPY", base + 9, "727.1", "727.2")]));
                until("the restarted recorder's quote", || {
                    updates_in(&live(&second_payloads, "SPY")) >= 2
                })
                .await;
            })
            .await;
            second.finish().unwrap();
            for (symbol, updates) in [("SPY", 3), ("BRK.B", 1)] {
                until("the last envelopes", || {
                    updates_in(&live(&second_payloads, symbol)) >= updates
                })
                .await;
            }
        });
        for (symbol, before) in [("SPY", 6), ("BRK.B", 3)] {
            let mut read = live(&first_payloads, symbol);
            assert_eq!(updates_in(&read), before, "{symbol}");
            assert!(is_empty_book(&read[0]), "{symbol}: starts cleared");
            let after = live(&second_payloads, symbol);
            assert!(is_empty_book(&after[0]), "{symbol}: the restart clears it");
            read.extend(after);
            let replayed = replay(root, symbol, now_timestamp_ns().unwrap() - 600 * SECOND);
            assert_eq!(read, as_live(replayed), "{symbol}: live equals replay");
        }
        let spy = on_disk(root, "SPY");
        assert_eq!(
            kinds(&spy),
            [
                "ConnectionLost",
                "Quote",
                "Quote",
                "Price",
                "Quote",
                "Quote",
                "Quote",
                // The second run.
                "ConnectionLost",
                "Quote",
                "ConnectionLost",
            ]
            .into_iter()
            .collect::<Vec<_>>()
        );
        let files = segment_files(&market_dir(root, "BRK.B"));
        assert_eq!(files.len(), 2, "one segment per run: {files:?}");
        let definition: JsonValue = segment_definition(&files[1]);
        assert_eq!(definition["symbol"], "BRK.B");
        assert_eq!(definition["schema_version"], 1);
    });
}

/// How many of `symbols` have on disk that the last run's book is over, and
/// nothing else.
fn cleared_on_disk<S: AsRef<str>>(root: &Path, symbols: &[S]) -> usize {
    symbols
        .iter()
        .filter(|symbol| {
            let rows = on_disk(root, symbol.as_ref());
            kinds(&rows) == ["ConnectionLost"] && rows[0]["sequenceNumber"] == 0
        })
        .count()
}

/// A disk that takes each flush only when the test lets it.
struct Gated {
    inner: RotatingAvroWriter,
    gate: mpsc::Receiver<()>,
}

impl BackgroundAvroWriterBackend for Gated {
    fn append(&mut self, timestamp_ns: i64, value: apache_avro::types::Value) -> Result<()> {
        self.inner.append(timestamp_ns, value)
    }

    fn close(&mut self) -> Result<()> {
        self.inner.close()
    }

    fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        self.inner.close_expired(now_ns)
    }

    fn flush(&mut self) -> Result<()> {
        // Every flush goes through once the test drops its end.
        let _ = self.gate.recv();
        self.inner.flush()
    }
}

/// Gate the writer of one market of an app that has written nothing yet.
fn gate(app: &mut App, market: usize) -> mpsc::Sender<()> {
    let schema = parse_event_schema().unwrap();
    let definition = &app.config.markets[market];
    let spec = writer_spec(definition, &app.config, schema, app.floor_ns).unwrap();
    let (open, gate) = mpsc::channel();
    let inner = RotatingAvroWriter::new(spec);
    app.markets[market].writer =
        BackgroundAvroWriter::spawn("Binance equity", "gated", Gated { inner, gate }).unwrap();
    open
}

fn built(config: Config) -> App {
    let schema = parse_event_schema().unwrap();
    App::build(config, schema, FAST, now_timestamp_ns().unwrap()).unwrap()
}

/// Run an app on a thread and runtime of its own, as the recorder does: it
/// blocks its thread while it waits for a disk. Dropping the sender stops it.
fn run_apart(
    mut app: App,
    announce: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    std::thread::JoinHandle<Result<()>>,
) {
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let running = std::thread::spawn(move || {
        runtime().block_on(async {
            if announce {
                app.announce(now_timestamp_ns()?)?;
            }
            tokio::select! {
                ended = app.run_loop() => ended,
                _ = stopped => Ok(()),
            }
        })
    });
    (stop, running)
}

/// One slow disk among 160 holds the first connection up, and once it is
/// through, every market's row is on disk before Binance sees anything.
#[test]
fn no_connection_is_opened_before_every_first_row_is_on_disk() {
    const SLOW: usize = 80;
    let symbols: Vec<String> = (0..160).map(|n| format!("S{n}")).collect();
    let names: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let runtime = runtime();
    with_root("binance_equity_slow_disk", None, |root| {
        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let mut app = built(config(root, &names, &url));
            let open = gate(&mut app, SLOW);
            let (connected, mut connections) = tokio::sync::mpsc::unbounded_channel();
            let (seen_root, seen_symbols) = (root.to_owned(), symbols.clone());
            let venue = tokio::spawn(async move {
                while let Ok((_, _)) = listener.accept().await {
                    let _ = connected.send(cleared_on_disk(&seen_root, &seen_symbols));
                }
            });
            let (stop, running) = run_apart(app, true);
            until("the other markets' rows", || {
                cleared_on_disk(root, &symbols) == 159
            })
            .await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(on_disk(root, names[SLOW]).is_empty());
            assert!(connections.try_recv().is_err(), "it did not wait");
            assert!(!running.is_finished());

            drop(open);
            let on_disk = tokio::time::timeout(Duration::from_secs(10), connections.recv());
            assert_eq!(on_disk.await.expect("a connection"), Some(160));
            drop(stop);
            running.join().unwrap().unwrap();
            venue.abort();
        });
    });
}

/// A recorder that cannot write one market's first row stops, and never asks
/// Binance for anything but `exchangeInfo`.
#[test]
fn a_recorder_that_cannot_write_its_first_rows_never_connects() {
    let runtime = runtime();
    let names = ["SPY".to_owned()];
    let (rest, _) = runtime.block_on(heads_of("200 OK", listed(&names).to_string()));
    with_root("binance_equity_no_disk", None, |root| {
        runtime.block_on(async {
            let venue = Refusing::open(Refusal::Status("503 Service Unavailable")).await;
            // A file where the market's directory belongs.
            let blocked = market_dir(root, "SPY");
            std::fs::create_dir_all(blocked.parent().unwrap()).unwrap();
            std::fs::write(&blocked, "").unwrap();

            let config = config(root, &["QQQ", "SPY", "NVDA"], &venue.url);
            let started = App::new(config, parse_event_schema().unwrap(), FAST);
            let error = format!("{:#}", started.map(drop).unwrap_err());
            assert!(error.contains("Binance equity"), "{error}");

            // SAFETY: `with_root` holds the environment lock and restores these.
            let set = |name: &str, value: &str| unsafe { std::env::set_var(name, value) };
            set("BINANCE_EQUITY_REST_URL", &rest);
            set("BINANCE_EQUITY_API_KEY", "made-up");
            set("BINANCE_EQUITY_WS_URL", &venue.url);
            tokio::time::timeout(Duration::from_secs(10), run_from_env())
                .await
                .expect("it stops")
                .unwrap_err();
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(venue.connections.load(Ordering::SeqCst), 0);
        });
    });
}

/// A disk that takes rows and then fails to keep them.
struct Failing;

impl BackgroundAvroWriterBackend for Failing {
    fn append(&mut self, _: i64, _: apache_avro::types::Value) -> Result<()> {
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn close_expired(&mut self, _: i64) -> Result<()> {
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        // Long enough that only a caller that waits hears of it.
        std::thread::sleep(Duration::from_millis(200));
        Err(anyhow::anyhow!("disk full"))
    }
}

/// `App::new` returns what `announce` does, so one failed flush among the
/// markets is an error before there is an app to connect.
#[test]
fn a_first_row_that_is_not_flushed_is_an_error() {
    with_root("binance_equity_failed_flush", None, |root| {
        let mut app = built(config(root, &["QQQ", "SPY", "NVDA"], "ws://unused"));
        app.markets[1].writer =
            BackgroundAvroWriter::spawn("Binance equity", "failing", Failing).unwrap();
        let error = app.announce(now_timestamp_ns().unwrap()).unwrap_err();
        assert!(format!("{error:#}").contains("disk full"), "{error:#}");
    });
}

/// The health file says at once that the connection is gone, however long the
/// disk takes to hold the rows that say so in the archive.
#[test]
fn a_lost_connection_is_reported_before_a_slow_disk_has_its_rows() {
    let runtime = runtime();
    with_root("binance_equity_slow_loss", None, |root| {
        runtime.block_on(async {
            let mut venue = accepting().await;
            let mut app = built(config(root, &["SPY"], &venue.url));
            let open = gate(&mut app, 0);
            open.send(()).unwrap();
            app.announce(now_timestamp_ns().unwrap()).unwrap();
            let (stop, running) = run_apart(app, false);
            let connection = venue.connection(|_| true).await;
            until("a connection", || health(root)["ws_connected"] == true).await;
            let now_ms = Utc::now().timestamp_millis();
            connection.send(frames([quote_frame("SPY", now_ms, "1", "2")]));
            until("a quote", || health(root)["last_quote_epoch"].is_number()).await;
            connection.reset();
            until("the loss", || health(root)["ws_connected"] == false).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(cleared_on_disk(root, &["SPY"]), 1, "no row since the first");
            assert_eq!(health(root)["ws_reconnects_total"], 1);

            drop(open);
            until("the rows", || {
                kinds(&on_disk(root, "SPY")) == ["ConnectionLost", "Quote", "ConnectionLost"]
            })
            .await;
            drop(stop);
            running.join().unwrap().unwrap();
        });
    });
}

/// The rows that clear every book are on disk before the first connection, so
/// a restart into a refusal still ends the books of the run before it.
#[test]
fn every_market_is_cleared_on_disk_while_binance_refuses_the_restart() {
    let symbols: Vec<String> = (0..160).map(|n| format!("S{n}")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let runtime = runtime();
    with_root("binance_equity_refused", None, |root| {
        runtime.block_on(async {
            let refusing = Refusing::open(Refusal::Status("429 Too Many Requests")).await;
            let mut app = app(config(root, &symbols, &refusing.url), FAST);
            assert_eq!(cleared_on_disk(root, &symbols), 160);
            assert_eq!(refusing.connections.load(Ordering::SeqCst), 0);
            while_running(&mut app, async {
                until("a refused connection", || {
                    refusing.connections.load(Ordering::SeqCst) > 1
                })
                .await;
            })
            .await;
            app.finish().unwrap();
        });
        let packets = replay(root, "S7", 0);
        assert_eq!(packets.len(), 1);
        assert!(is_empty_book(&packets[0]));
    });
}

/// Replay that starts among the minute images reads, from there on, what replay
/// from the beginning reads, through the end of the quote's life, and a live
/// consumer read the same but for the images' time. A minute is a millisecond
/// here.
#[test]
fn replay_from_an_image_matches_replay_from_the_beginning() {
    const MINUTE: i64 = 1_000_000;
    let (nats, payloads) = capturing_nats();
    with_root("binance_equity_images", Some(&nats), |root| {
        let mut config = config(root, &["SPY", "QQQ"], "ws://unused");
        config.max_carry_ns = 15 * MINUTE;
        let mut app = app(config, FAST);
        let t0 = app.floor_ns;
        let quote = |app: &mut App, at_ns: i64, event_ms: i64| {
            let data = quote_data("SPY", event_ms, "726.46", "726.52").to_string();
            let at_ns = app.stamp(at_ns);
            app.quote(0, EventRow::quote(&raw(&data), at_ns));
            app.flush().unwrap();
        };
        quote(&mut app, t0 + 1, 1_798_721_536_486);
        for minute in 1..=20 {
            app.write_images(t0 + minute * MINUTE).unwrap();
        }
        quote(&mut app, t0 + 21 * MINUTE, 1_798_721_536_999);
        app.write_images(t0 + 22 * MINUTE).unwrap();
        // Every row above must be in the past before the segment closes.
        std::thread::sleep(Duration::from_millis(60));
        app.finish().unwrap();

        let rows = on_disk(root, "SPY");
        let mut expected = vec!["ConnectionLost"];
        expected.extend(["Quote"; 16]); // The quote and 15 images.
        expected.extend(["CarryExpired", "Quote", "Quote", "ConnectionLost"]);
        assert_eq!(kinds(&rows), expected);
        assert_eq!(rows[2]["isMinuteImage"], true);
        assert_eq!(
            rows[2]["quoteReceivedTimestampNs"],
            rows[1]["receivedTimestampNs"]
        );
        assert_eq!(rows[2]["receivedTimestampNs"], t0 + MINUTE);
        assert_eq!(rows[2]["bidPrice"], "726.46");
        let sequences: Vec<_> = rows
            .iter()
            .map(|row| row["sequenceNumber"].as_i64().unwrap())
            .collect();
        assert_eq!(sequences, (0..rows.len() as i64).collect::<Vec<_>>());
        assert_eq!(
            kinds(&on_disk(root, "QQQ")),
            ["ConnectionLost"],
            "a market that never quoted has no images, and nothing to clear"
        );

        let whole = replay(root, "SPY", t0 - 1);
        let cold = replay(root, "SPY", t0 + 5 * MINUTE);
        // The image before the start, and the 11 from it on.
        assert_eq!(cold.len(), 12 + 1 + 2 + 1);
        assert!(cold[0].updates()[0].is_recorder_book_snapshot());
        assert_eq!(cold[..], whole[whole.len() - cold.len()..]);
        assert!(is_empty_book(&cold[12]), "the quote expired");

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while live(&payloads, "SPY").len() < whole.len() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(live(&payloads, "SPY"), as_live(whole), "live equals replay");
    });
}

// ---- Segment times -------------------------------------------------------

/// The start of a 15-minute window.
const GRID: i64 = 1_798_721_100_000_000_000;
const QUARTER_HOUR: Option<Duration> = Some(Duration::from_secs(900));

/// The first row of a run comes after the start of its segment, wherever in a
/// window the run starts, so that a segment with no other row covers some time.
#[test]
fn the_first_row_is_after_the_start_of_its_segment() {
    let midnight = next_utc_day_start(T0);
    for (why, now_ns, start_ns, segment, expected_ns) in [
        ("the same instant", T0, T0, QUARTER_HOUR, T0 + 1),
        ("a clock set back", T0 - 5, T0, QUARTER_HOUR, T0 + 1),
        ("later", T0 + 7, T0, QUARTER_HOUR, T0 + 7),
        ("a window's start", GRID, GRID, QUARTER_HOUR, GRID + 1),
        ("its last ns", GRID - 1, GRID - 1, QUARTER_HOUR, GRID + 1),
        (
            "its last but one",
            GRID - 2,
            GRID - 2,
            QUARTER_HOUR,
            GRID - 1,
        ),
        (
            "the next window",
            GRID,
            GRID - 1_000,
            QUARTER_HOUR,
            GRID + 1,
        ),
        (
            "a day's last ns",
            midnight - 1,
            midnight - 1,
            None,
            midnight + 1,
        ),
        ("no window ends", GRID - 1, GRID - 1, None, GRID),
    ] {
        let at_ns = first_row_ns(now_ns, start_ns, segment);
        assert_eq!(at_ns, expected_ns, "{why}");
        let segment_ns = segment.map(|segment| segment.as_nanos() as i64);
        assert!(at_ns > start_ns, "{why}");
        assert!(
            at_ns > live_segment_start_for(at_ns, start_ns, segment_ns),
            "{why}"
        );
    }
}

/// A recorder killed before its first quote leaves a segment with one row. The
/// next run names it, and announces it for upload, as covering some time.
#[test]
fn a_run_killed_after_its_first_row_leaves_a_segment_that_covers_time() {
    let symbols = ["SPY", "BRK.B"];
    with_root("binance_equity_first_row", None, |root| {
        let spool = root.join("spool");
        // SAFETY: `with_root` holds the environment lock and restores this.
        unsafe { std::env::set_var("MARKET_DATA_SEGMENT_SPOOL", &spool) };
        let mut segments = 0;
        for (case, start_ns) in [
            ("a window's last nanosecond", Some(GRID - 1)),
            ("a window's start", Some(GRID)),
            ("inside a window", Some(T0)),
            ("now", None),
        ] {
            let root = root.join(case.replace([' ', '\''], "_"));
            let start = |later_ns: i64| {
                let mut config = config(&root, &symbols, "ws://unused");
                config.segment_duration = QUARTER_HOUR;
                match start_ns {
                    Some(start_ns) => app_from(config, start_ns + later_ns),
                    None => app(config, FAST),
                }
            };
            std::mem::forget(start(0));
            let mut second = start(MINUTE);
            let quoted_ns = second.floor_ns + 1;
            for symbol in symbols {
                quote_at(&mut second, symbol, quoted_ns, "1", "2");
            }
            second.finish().unwrap();

            for symbol in symbols {
                let files = segment_files(&market_dir(&root, symbol));
                assert!(files.len() >= 2, "{case}: {files:?}");
                segments += files.len();
                for file in &files {
                    let window = parse_avro_file_name(file).unwrap();
                    let stop_ns = window.stop_ns.expect("a finished segment");
                    assert!(stop_ns > window.start_ns, "{case}: {}", file.display());
                }
                let first_ns = on_disk(&root, symbol)[0]["receivedTimestampNs"]
                    .as_i64()
                    .unwrap();
                let packets = replay_until(&root, symbol, first_ns, quoted_ns + SECOND);
                assert!(packets.len() >= 3, "{case}: {packets:?}");
                assert_eq!(packets[0].timestamp(), first_ns as u64);
                assert!(is_empty_book(&packets[0]), "{case}: the killed run");
                assert!(is_empty_book(&packets[1]), "{case}: the restart");
                assert_eq!(top(packets[2].updates()), (Some(1.0), Some(2.0)), "{case}");
            }
        }
        let mut announced = 0;
        for event in std::fs::read_dir(&spool).unwrap() {
            let event: JsonValue =
                serde_json::from_slice(&std::fs::read(event.unwrap().path()).unwrap()).unwrap();
            let ns = |field: &str| event[field].as_i64().unwrap();
            assert!(ns("segment_end_ns") > ns("segment_start_ns"), "{event}");
            assert!(Path::new(event["local_path"].as_str().unwrap()).exists());
            announced += 1;
        }
        assert_eq!(announced, segments, "every segment is announced");
    });
}

// ---- Replay from any time -------------------------------------------------

/// Wherever a replay starts, its first packet is the book of that time, as
/// replay from the beginning has it, and the rest is the same.
#[test]
fn replay_from_any_time_starts_with_the_book_of_that_time() {
    with_root("binance_equity_any_start", None, |root| {
        let mut app = app_from(config(root, &["SPY"], "ws://unused"), T0);
        let quoted_ns = T0 + 10 * SECOND;
        let image_ns = |minute: i64| quoted_ns + minute * MINUTE;
        quote_at(&mut app, "SPY", quoted_ns, "726.46", "726.52");
        for minute in 1..=16 {
            app.write_images(image_ns(minute)).unwrap();
        }
        app.finish().unwrap();

        let end_ns = T0 + 30 * MINUTE;
        let whole = replay_until(root, "SPY", T0, end_ns);
        // The start, the quote, 15 images, and the end of the quote.
        assert_eq!(whole.len(), 1 + 1 + 15 + 1);
        for (why, start_ns, first) in [
            ("before the quote", T0 + 5 * SECOND, 1),
            ("at the quote", quoted_ns, 1),
            ("just after the quote", quoted_ns + 1, 1),
            ("just before an image", image_ns(5) - 1, 5),
            ("at an image", image_ns(5), 5),
            ("just after an image", image_ns(5) + 1, 6),
            ("after the last image", image_ns(15) + 30 * SECOND, 16),
            ("as the quote expires", image_ns(16), 16),
            ("after it expired", image_ns(16) + 1, 18),
        ] {
            let read = replay_until(root, "SPY", start_ns, end_ns);
            assert_eq!(read, whole[first..], "{why}");
        }
        // Then the window has nothing but the book it starts with.
        let short = replay_until(root, "SPY", image_ns(5) + 1, image_ns(5) + 2 * SECOND);
        assert_eq!(short, whole[6..7]);
        assert_eq!(top(short[0].updates()), (Some(726.46), Some(726.52)));
    });
}

/// A replay that starts after a book was cleared starts without one, whatever
/// was quoted before, and one that starts after a `price` still finds the
/// quote before it.
#[test]
fn replay_never_starts_with_a_book_that_was_cleared() {
    with_root("binance_equity_cleared_start", None, |root| {
        let at = |seconds: i64| T0 + seconds * SECOND;
        let bids = |seconds: i64| -> Vec<Option<f64>> {
            replay_until(root, "SPY", at(seconds), at(seconds + 1))
                .iter()
                .map(|packet| top(packet.updates()).0)
                .collect()
        };
        let config = || config(root, &["SPY"], "ws://unused");
        let mut killed = app_from(config(), T0);
        quote_at(&mut killed, "SPY", at(10), "1", "9");
        killed.append(0, EventRow::marker(EventKind::Price, at(20)));
        killed.flush().unwrap();
        lose_connection_at(&mut killed, at(30));
        quote_at(&mut killed, "SPY", at(40), "2", "9");
        quote_at(&mut killed, "SPY", at(50), "9", "2");
        quote_at(&mut killed, "SPY", at(60), "3", "9");
        wait_for(vec![killed.markets[0].writer.flush().unwrap()]).unwrap();
        std::mem::forget(killed);
        app_from(config(), at(70)).finish().unwrap();
        assert_eq!(segment_files(&market_dir(root, "SPY")).len(), 2);

        assert_eq!(bids(15), [Some(1.0)]);
        assert_eq!(bids(25), [Some(1.0)], "a price says nothing of the book");
        assert_eq!(bids(35), [], "the connection was lost");
        assert_eq!(bids(45), [Some(2.0)]);
        assert_eq!(bids(55), [], "the last quote is unusable");
        assert_eq!(bids(65), [Some(3.0)]);
        assert_eq!(bids(70), [Some(3.0), None], "the restart clears it");
        assert_eq!(bids(75), [], "the recorder was restarted");
    });
}

/// The book a replay starts with can be in the file of the day before.
#[test]
fn replay_finds_its_first_book_across_midnight() {
    with_root("binance_equity_midnight", None, |root| {
        let midnight = next_utc_day_start(T0) - 86_400 * SECOND;
        let start_ns = midnight - 5 * MINUTE;
        let mut app = app_from(config(root, &["SPY"], "ws://unused"), start_ns);
        quote_at(&mut app, "SPY", start_ns + SECOND, "1", "2");
        let images = [midnight - 30 * SECOND, midnight + 30 * SECOND];
        for image_ns in images {
            app.write_images(image_ns).unwrap();
        }
        app.finish().unwrap();
        let days: std::collections::BTreeSet<_> = segment_files(&market_dir(root, "SPY"))
            .iter()
            .map(|file| file.parent().unwrap().to_owned())
            .collect();
        assert!(days.len() >= 2, "{days:?}");

        let read = replay_until(root, "SPY", midnight + 10 * SECOND, midnight + MINUTE);
        let times: Vec<_> = read.iter().map(|p| p.timestamp() as i64).collect();
        assert_eq!(times, images);
        assert!(!is_empty_book(&read[0]));
    });
}

/// Replay reads the same packets in the same order in one piece, in windows,
/// and one feed at a time, whatever the start and the windows. Images of two
/// equities share a time, and one equity's quote expires while the other's
/// does not.
#[test]
fn replay_in_windows_reads_what_replay_in_one_piece_does() {
    let symbols = ["SPY", "QQQ"];
    with_root("binance_equity_windows", None, |root| {
        let at = |minutes: i64, seconds: i64| T0 + minutes * MINUTE + seconds * SECOND;
        let mut app = app_from(config(root, &symbols, "ws://unused"), T0);
        quote_at(&mut app, "SPY", at(0, 10), "1", "2");
        quote_at(&mut app, "QQQ", at(0, 20), "3", "4");
        for minute in 1..=40 {
            app.write_images(at(minute, 0)).unwrap();
            match minute {
                10 => quote_at(&mut app, "QQQ", at(10, 1), "3.1", "4"),
                25 => lose_connection_at(&mut app, at(25, 3)),
                26 => quote_at(&mut app, "QQQ", at(26, 7), "3.2", "4"),
                30 => quote_at(&mut app, "SPY", at(30, 5), "1.1", "2"),
                _ => {}
            }
        }
        app.finish().unwrap();
        let expired = |symbol| {
            let rows = on_disk(root, symbol);
            let is = |kind: &&str| *kind == "CarryExpired";
            kinds(&rows).into_iter().filter(is).count()
        };
        assert_eq!((expired("SPY"), expired("QQQ")), (1, 0));

        let end_ns = at(41, 0);
        for init_ns in [
            T0,
            at(5, 0),
            at(5, 0) + 1,
            at(15, 30),
            at(16, 0) + 1,
            at(20, 0) - 1,
            at(25, 4),
        ] {
            let run = replay_run(root, &symbols, init_ns, end_ns);
            let whole = run.load_packets().unwrap();
            assert!(whole.len() > 20, "{}", whole.len());
            assert!(whole.is_sorted_by_key(|packet| packet.timestamp()));
            for chunk_ns in [7 * SECOND, MINUTE, 61 * SECOND, 15 * MINUTE, 41 * MINUTE] {
                let why = format!("from {init_ns} by {chunk_ns}");
                let chunk_ns = chunk_ns as u64;
                let mut stream = run.load_continuous_packet_stream(chunk_ns).unwrap();
                let windowed: Vec<_> = stream.by_ref().collect();
                stream.take_error().unwrap();
                assert_eq!(windowed, whole, "{why}");

                let mut keyed = Vec::new();
                for (feed, symbol) in symbols.iter().enumerate() {
                    let windows = replay_run(root, &[symbol], init_ns, end_ns)
                        .load_continuous_feed_windows(chunk_ns)
                        .unwrap();
                    for (window, packets) in windows.enumerate() {
                        for (key, packet) in packets.unwrap() {
                            keyed.push(((window, key, feed), packet));
                        }
                    }
                }
                keyed.sort_by_key(|(order, _)| *order);
                let merged: Vec<_> = keyed.into_iter().map(|(_, packet)| packet).collect();
                assert_eq!(merged, whole, "{why}: one feed at a time");
            }
        }
    });
}

// ---- Connections ---------------------------------------------------------

#[derive(Clone, Copy)]
enum Refusal {
    /// Accepts, then neither sends nor answers.
    Deaf,
    CloseAtOnce,
    Status(&'static str),
}

struct Refusing {
    url: String,
    connections: Arc<AtomicUsize>,
}

impl Refusing {
    async fn open(refusal: Refusal) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                accepted.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    match refusal {
                        Refusal::Deaf => {
                            let _open = tokio_tungstenite::accept_async(stream).await;
                            std::future::pending::<()>().await;
                        }
                        Refusal::CloseAtOnce => {
                            let mut open = tokio_tungstenite::accept_async(stream).await.unwrap();
                            let _ = open.close(None).await;
                        }
                        Refusal::Status(status) => {
                            let _ = stream.read(&mut [0; 4096]).await;
                            let response =
                                format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
                            let _ = stream.write_all(response.as_bytes()).await;
                        }
                    }
                });
            }
        });
        Self { url, connections }
    }
}

/// Production's waits at one fiftieth: five minutes in six seconds.
fn scaled_production() -> Timing {
    let scale = |wait: Duration| wait / 50;
    let real = Timing::PRODUCTION;
    Timing {
        open_within: scale(real.open_within),
        request_gap: scale(real.request_gap),
        ping_every: scale(real.ping_every),
        silence: scale(real.silence),
        healthy_after: scale(real.healthy_after),
        backoff: real.backoff.map(scale),
        overlap: scale(real.overlap),
        rotate_retry: scale(real.rotate_retry),
        health_every: scale(real.health_every),
    }
}

/// Whatever a refusing server does, the recorder stays up, leaves the REST
/// API alone, and tries at most ten times in five minutes.
#[test]
fn a_refusing_server_is_retried_slowly_and_without_the_rest_api() {
    let runtime = runtime();
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = requests.clone();
    let rest = runtime.block_on(serve_json(move |_, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        (200, listed(&["SPY".to_owned()]))
    }));
    with_root("binance_equity_refusals", None, |root| {
        // SAFETY: `with_root` holds the environment lock and restores these.
        unsafe {
            std::env::set_var("BINANCE_EQUITY_REST_URL", &rest);
            std::env::set_var("BINANCE_EQUITY_API_KEY", "key");
        }
        let started = runtime.block_on(Config::from_env()).unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        runtime.block_on(async {
            let mut runs = Vec::new();
            for (name, refusal) in [
                ("deaf", Refusal::Deaf),
                ("closing", Refusal::CloseAtOnce),
                ("429", Refusal::Status("429 Too Many Requests")),
                ("503", Refusal::Status("503 Service Unavailable")),
            ] {
                let server = Refusing::open(refusal).await;
                let root = root.join(name);
                let mut app = app(
                    Config {
                        ws_url: server.url.clone(),
                        ..config(&root, &["SPY"], "")
                    },
                    scaled_production(),
                );
                runs.push(tokio::spawn(async move {
                    let mut seen = Vec::new();
                    while_running(&mut app, async {
                        for _ in 0..60 {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            seen.push(health(&root));
                        }
                    })
                    .await;
                    app.finish().unwrap();
                    let connections = server.connections.load(Ordering::SeqCst);
                    (name, connections, seen, on_disk(&root, "SPY"))
                }));
            }
            for run in runs {
                let (name, connections, seen, rows) = run.await.unwrap();
                eprintln!("{name}: {connections} connections in five scaled minutes");
                assert!((2..=10).contains(&connections), "{name}: {connections}");
                for health in &seen {
                    assert_eq!(health["ws_connected"], false, "{name}");
                    assert_eq!(
                        health["ws_disconnected_since_epoch"], health["started_epoch"],
                        "{name}: the outage is one"
                    );
                    assert_eq!(health["last_frame_epoch"], JsonValue::Null, "{name}");
                }
                let first = &seen[0]["updated_epoch"];
                let last = &seen[seen.len() - 1]["updated_epoch"];
                assert!(
                    last.as_f64() > first.as_f64(),
                    "{name}: the file stays fresh"
                );
                assert_eq!(kinds(&rows), ["ConnectionLost"], "{name}: nothing to clear");
            }
        });
        drop(started);
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "no REST while reconnecting"
        );
    });
}

/// A lost connection clears the seeded books, counts once however many
/// attempts it takes to come back, and the segment goes on.
#[test]
fn a_lost_connection_clears_the_books_and_counts_once() {
    let runtime = runtime();
    with_root("binance_equity_lost", None, |root| {
        runtime.block_on(async {
            let mut venue = accepting().await;
            let base = Utc::now().timestamp_millis();
            let mut app = app(config(root, &["SPY", "QQQ"], &venue.url), FAST);
            assert_eq!(health(root)["ws_connected"], false);
            while_running(&mut app, async {
                let connection = venue.connection(|_| true).await;
                until("a connection", || health(root)["ws_connected"] == true).await;
                assert_eq!(health(root)["ws_disconnected_since_epoch"], JsonValue::Null);
                connection.send(frames([quote_frame("SPY", base, "1", "2")]));
                until("a quote", || health(root)["last_quote_epoch"].is_number()).await;
                venue.unreachable.store(true, Ordering::SeqCst);
                connection.reset();
                until("the loss", || health(root)["ws_connected"] == false).await;
                let since = health(root)["ws_disconnected_since_epoch"].clone();
                assert!(since.as_f64() > health(root)["started_epoch"].as_f64());
                // Long enough for several refused attempts.
                tokio::time::sleep(Duration::from_millis(1_800)).await;
                assert_eq!(health(root)["ws_disconnected_since_epoch"], since);
                assert_eq!(health(root)["ws_reconnects_total"], 1);
                venue.unreachable.store(false, Ordering::SeqCst);
                let connection = venue.connection(|_| true).await;
                until("a new connection", || health(root)["ws_connected"] == true).await;
                assert_eq!(health(root)["ws_reconnects_total"], 1);
                // The new connection repeats the current quote.
                connection.send(frames([quote_frame("SPY", base, "1", "2")]));
                let before = health(root)["last_quote_epoch"].clone();
                until("a quote", || health(root)["last_quote_epoch"] != before).await;
            })
            .await;
            app.finish().unwrap();
        });
        assert_eq!(
            kinds(&on_disk(root, "SPY")),
            [
                "ConnectionLost",
                "Quote",
                "ConnectionLost",
                "Quote",
                "ConnectionLost"
            ]
        );
        assert_eq!(kinds(&on_disk(root, "QQQ")), ["ConnectionLost"]);
        assert_eq!(segment_files(&market_dir(root, "SPY")).len(), 1);
        assert_eq!(health(root)["ws_connected"], false, "a stopped recorder");
    });
}

/// The daily change of connection loses nothing, repeats nothing, and clears
/// nothing.
#[test]
fn a_planned_change_of_connection_is_seamless() {
    let runtime = runtime();
    let (nats, payloads) = capturing_nats();
    with_root("binance_equity_rotation", Some(&nats), |root| {
        runtime.block_on(async {
            let mut venue = accepting().await;
            let base = Utc::now().timestamp_millis();
            let mut config = config(root, &["SPY"], &venue.url);
            config.rotate_after = Duration::from_millis(800);
            let quote = |offset: i64, bid: &str| quote_frame("SPY", base + offset, bid, "9");
            let updates = || updates_in(&live(&payloads, "SPY"));
            let mut app = app(config, FAST);
            while_running(&mut app, async {
                let old = venue.connection(|_| true).await;
                old.send(frames([quote(0, "1"), quote(1, "2")]));
                until("the first quotes", || updates() == 3).await;
                let new = venue.connection(|_| true).await;
                // The new connection first repeats the current quote.
                new.send(frames([quote(1, "2")]));
                old.send(frames([quote(2, "3"), price_frame(&["SPY"])]));
                until("a quote from the old connection", || updates() == 4).await;
                new.send(frames([
                    quote(2, "3"),
                    price_frame(&["SPY"]),
                    quote(3, "4"),
                ]));
                until("a quote from the new connection", || updates() == 5).await;
                old.send(frames([quote(3, "4")]));
                // The same quote stamped a millisecond later costs one row.
                new.send(frames([quote(4, "4")]));
                until("the repeated quote", || updates() == 6).await;
                tokio::time::sleep(Duration::from_millis(700)).await;
                new.send(frames([quote(5, "5")]));
                until("a quote after the change", || updates() == 7).await;
            })
            .await;
            assert!(app.repeats >= 1);
            assert_eq!(app.health.ws_reconnects_total, 0);
            assert!(app.health.ws_connected);
            app.finish().unwrap();
        });
        let rows = on_disk(root, "SPY");
        assert_eq!(
            event_ms(&rows),
            (0..=5).map(|n| event_base(&rows) + n).collect::<Vec<_>>()
        );
        let lost: Vec<_> = kinds(&rows)
            .iter()
            .enumerate()
            .filter(|(_, kind)| **kind == "ConnectionLost")
            .map(|(index, _)| index)
            .collect();
        assert_eq!(lost, [0, rows.len() - 1], "only the start and the end");
        assert_eq!(
            kinds(&rows).iter().filter(|kind| **kind == "Price").count(),
            1,
            "prices come from one connection at a time"
        );
        let sequences: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row["sequenceNumber"].as_i64().unwrap(),
                    row["receivedTimestampNs"].as_i64().unwrap(),
                )
            })
            .collect();
        // Rows of one socket read share an envelope, so they share its number.
        assert!(
            sequences.is_sorted_by(|a, b| a == b || (a.0 < b.0 && a.1 < b.1)),
            "{sequences:?}"
        );
    });
}

fn event_base(rows: &[JsonValue]) -> i64 {
    event_ms(rows)[0]
}

/// If the old connection breaks while a confirmed new one stands by, nothing
/// was missed, so nothing is cleared.
#[test]
fn a_connection_lost_during_the_overlap_leaves_no_gap() {
    let runtime = runtime();
    with_root("binance_equity_overlap", None, |root| {
        runtime.block_on(async {
            let mut venue = accepting().await;
            let base = Utc::now().timestamp_millis();
            let mut config = config(root, &["SPY"], &venue.url);
            config.rotate_after = Duration::from_millis(500);
            let timing = Timing {
                overlap: Duration::from_secs(30),
                ..FAST
            };
            let mut app = app(config, timing);
            while_running(&mut app, async {
                let old = venue.connection(|_| true).await;
                old.send(frames([quote_frame("SPY", base, "1", "2")]));
                let new = venue.connection(|_| true).await;
                tokio::time::sleep(Duration::from_millis(600)).await;
                old.reset();
                tokio::time::sleep(Duration::from_millis(200)).await;
                let before = health(root)["last_quote_epoch"].clone();
                new.send(frames([quote_frame("SPY", base + 1, "1.5", "2")]));
                until("a quote", || health(root)["last_quote_epoch"] != before).await;
                assert_eq!(health(root)["ws_connected"], true);
                assert_eq!(health(root)["ws_reconnects_total"], 0);
            })
            .await;
            app.finish().unwrap();
        });
        assert_eq!(
            kinds(&on_disk(root, "SPY")),
            ["ConnectionLost", "Quote", "Quote", "ConnectionLost"]
        );
    });
}

/// If the old connection breaks while the new one is still subscribing, quotes
/// may have been missed, so the books are cleared, and what the new one had sent
/// by then must not bring them back once its subscriptions are accepted. The
/// next quote does, even one that had been sent before.
#[test]
fn a_connection_lost_before_the_next_is_accepted_forgets_what_that_had_sent() {
    // Four streams more than one request holds.
    let symbols: Vec<String> = (0..18).map(|index| format!("S{index}")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    // Of the new connection's first quote to the old one's: older, the same,
    // newer; and an equity that only the new connection quoted.
    let early = [("S0", -1), ("S1", 0), ("S2", 1), ("S3", 1)];
    let runtime = runtime();
    let (nats, payloads) = capturing_nats();
    with_root("binance_equity_lost_early", Some(&nats), |root| {
        let base = Utc::now().timestamp_millis();
        let lost_ns = runtime.block_on(async {
            let requests = AtomicUsize::new(0);
            let mut venue = PlayedVenue::open(move |request| {
                match requests.fetch_add(1, Ordering::SeqCst) {
                    // The new connection's second and last.
                    3 => Vec::new(),
                    _ => vec![json!({"result": null, "id": request["id"]})],
                }
            })
            .await;
            let mut config = config(root, &symbols, &venue.url);
            config.rotate_after = Duration::from_millis(500);
            let timing = Timing {
                silence: Duration::from_secs(10),
                // No Pong but the one each connection is asked for.
                ping_every: Duration::from_secs(3_600),
                ..FAST
            };
            let mut app = app(config, timing);
            let early_quotes = || {
                frames(early.map(|(symbol, offset)| quote_frame(symbol, base + offset, "3", "9")))
            };
            let books = |symbol: &str| {
                let packets = live(&payloads, symbol);
                let last = packets.last().is_some_and(|packet| !is_empty_book(packet));
                (packets.len(), last)
            };
            let new = while_running(&mut app, async {
                let old = venue.connection(|_| true).await;
                until("a connection", || {
                    root.join("health.json").exists() && health(root)["ws_connected"] == true
                })
                .await;
                old.send(frames(
                    ["S0", "S1", "S2"].map(|symbol| quote_frame(symbol, base, "1", "9")),
                ));
                until("the old one's quotes", || books("S2") == (2, true)).await;
                let mut new = venue.connection(|_| true).await;
                let last = new.request().await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                let before = health(root)["last_frame_epoch"].clone();
                new.send(early_quotes());
                until("the new one's quotes", || {
                    health(root)["last_frame_epoch"] != before
                })
                .await;
                assert_eq!(books("S2"), (2, true), "it is not accepted yet");
                old.reset();
                until("the loss", || books("S2") == (3, false)).await;
                until("the loss", || health(root)["ws_connected"] == false).await;
                let quoted = health(root)["last_quote_epoch"].clone();
                new.send(frames([
                    json!({"result": null, "id": last["id"]}),
                    json!({"op": "pong"}),
                ]));
                until("a connection", || health(root)["ws_connected"] == true).await;
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert_eq!(health(root)["last_quote_epoch"], quoted);
                for symbol in ["S0", "S1", "S2"] {
                    assert_eq!(books(symbol), (3, false), "{symbol}");
                }
                assert_eq!(books("S3"), (1, false));
                new
            })
            .await;
            assert_eq!(app.health.ws_reconnects_total, 1);
            app.write_images(now_timestamp_ns().unwrap()).unwrap();
            assert_eq!(books("S2"), (3, false), "no book to repeat");
            let lost_ns = app.stamp(now_timestamp_ns().unwrap());
            while_running(&mut app, async {
                // The same quotes, sent after the gap, twice over.
                new.send(early_quotes());
                until("the quotes", || books("S2") == (4, true)).await;
                new.send(early_quotes());
                new.send(frames([quote_frame("S17", base, "1", "9")]));
                until("the last quote", || books("S17") == (2, true)).await;
            })
            .await;
            assert_eq!(app.repeats, 4);
            app.finish().unwrap();
            lost_ns
        });
        for (symbol, offset) in early {
            let rows = on_disk(root, symbol);
            assert_eq!(event_ms(&rows).last(), Some(&(base + offset)));
            let kinds = kinds(&rows);
            match symbol {
                "S3" => assert_eq!(kinds, ["ConnectionLost", "Quote", "ConnectionLost"]),
                _ => assert_eq!(
                    kinds,
                    [
                        "ConnectionLost",
                        "Quote",
                        "ConnectionLost",
                        "Quote",
                        "ConnectionLost"
                    ]
                ),
            }
            let start_ns = rows[0]["receivedTimestampNs"].as_i64().unwrap();
            let replayed = replay(root, symbol, start_ns);
            assert_eq!(replayed, live(&payloads, symbol), "{symbol}");
            // Empty from the loss until the quote after it.
            let until_then = replay_until(root, symbol, start_ns, lost_ns);
            assert!(is_empty_book(until_then.last().unwrap()), "{symbol}");
        }
    });
}

/// What is wrong with a connection that opens, sends data, and answers pings.
#[derive(Clone, Copy, Debug)]
enum Unsubscribed {
    Refused,
    Unanswered,
}

impl Unsubscribed {
    fn answer(self, request: &JsonValue) -> Option<JsonValue> {
        match self {
            Self::Refused => {
                Some(json!({"code": 2, "msg": "Invalid request", "id": request["id"]}))
            }
            Self::Unanswered => None,
        }
    }
}

/// A connection whose subscriptions Binance refuses, or never answers, may
/// miss any stream, however much it does send. It is recorded, but never
/// reported as working, and it is given up and retried ever more slowly.
#[test]
fn a_refused_subscription_is_not_a_working_connection() {
    let runtime = runtime();
    with_root("binance_equity_unsubscribed", None, |root| {
        runtime.block_on(async {
            let mut runs = Vec::new();
            for wrong in [Unsubscribed::Refused, Unsubscribed::Unanswered] {
                let base = Utc::now().timestamp_millis();
                let venue = PlayedVenue::open(move |request| {
                    let quote = quote_frame("SPY", base, "1", "2");
                    std::iter::once(quote)
                        .chain(wrong.answer(request))
                        .collect()
                })
                .await;
                let root = root.join(format!("{wrong:?}"));
                let mut app = app(config(&root, &["SPY"], &venue.url), scaled_production());
                runs.push(tokio::spawn(async move {
                    let mut seen = Vec::new();
                    while_running(&mut app, async {
                        for _ in 0..60 {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            seen.push(health(&root));
                        }
                    })
                    .await;
                    let (lost, retries) = (app.health.ws_reconnects_total, app.retries);
                    app.finish().unwrap();
                    let connections = venue.connections.load(Ordering::SeqCst);
                    (
                        wrong,
                        connections,
                        lost,
                        retries,
                        seen,
                        on_disk(&root, "SPY"),
                    )
                }));
            }
            for run in runs {
                let (wrong, connections, lost, retries, seen, mut rows) = run.await.unwrap();
                eprintln!("{wrong:?}: {connections} connections in five scaled minutes");
                assert!((3..=10).contains(&connections), "{wrong:?}: {connections}");
                for health in &seen {
                    assert_eq!(health["ws_connected"], false, "{wrong:?}");
                    assert_eq!(
                        health["ws_disconnected_since_epoch"], health["started_epoch"],
                        "{wrong:?}: the outage is one"
                    );
                }
                assert!(lost >= 2, "{wrong:?}: {lost} connections given up");
                assert_eq!(
                    retries as u64, lost,
                    "{wrong:?}: none worked, so the waits never start over"
                );
                assert!(seen[seen.len() - 1]["last_quote_epoch"].is_number());
                rows.retain(|row| row["isMinuteImage"] != true);
                let (first, rest) = rows.split_first().unwrap();
                assert_eq!(first["eventType"], "ConnectionLost");
                assert!(rest.len() >= 2 * lost as usize, "{wrong:?}: {rest:?}");
                for pair in rest.chunks(2) {
                    assert_eq!(
                        kinds(pair),
                        ["Quote", "ConnectionLost"],
                        "{wrong:?}: what does arrive is recorded, and cleared once lost"
                    );
                }
            }
        });
    });
}

/// If Binance refuses the subscriptions of the connection meant to take over,
/// or never answers them, the working one stays, and the change is tried
/// again until it succeeds. A quote the failed one did send, however new, is
/// neither archived nor held against the working one's.
#[test]
fn a_failed_change_of_connection_keeps_the_old_one_and_is_tried_again() {
    let runtime = runtime();
    with_root("binance_equity_failed_rotation", None, |root| {
        for wrong in [Unsubscribed::Refused, Unsubscribed::Unanswered] {
            let root = root.join(format!("{wrong:?}"));
            runtime.block_on(async {
                // One equity needs one request, so this counts connections.
                let subscribed = AtomicUsize::new(0);
                let base = Utc::now().timestamp_millis();
                let mut venue = PlayedVenue::open(move |request| {
                    match subscribed.fetch_add(1, Ordering::SeqCst) {
                        1 => std::iter::once(quote_frame("SPY", base + 50, "7", "9"))
                            .chain(wrong.answer(request))
                            .collect(),
                        _ => vec![json!({"result": null, "id": request["id"]})],
                    }
                })
                .await;
                let quote =
                    |offset: i64, bid: &str| frames([quote_frame("SPY", base + offset, bid, "9")]);
                let mut config = config(&root, &["SPY"], &venue.url);
                config.rotate_after = Duration::from_secs(2);
                let timing = Timing {
                    silence: Duration::from_secs(1),
                    overlap: Duration::from_millis(100),
                    ..FAST
                };
                let mut app = app(config, timing);
                while_running(&mut app, async {
                    let old = venue.connection(|_| true).await;
                    until("a connection", || health(&root)["ws_connected"] == true).await;
                    old.send(quote(0, "1"));
                    until("a quote", || health(&root)["last_quote_epoch"].is_number()).await;
                    let undisturbed = async {
                        loop {
                            let health = health(&root);
                            assert_eq!(health["ws_connected"], true, "{wrong:?}");
                            assert_eq!(health["ws_reconnects_total"], 0, "{wrong:?}");
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    };
                    let change = async {
                        let failed = venue.connection(|_| true).await;
                        failed.send(frames([price_frame(&["SPY"])]));
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        old.send(quote(1, "2"));
                        let new = venue.connection(|_| true).await;
                        tokio::time::sleep(Duration::from_millis(700)).await;
                        let before = health(&root)["last_quote_epoch"].clone();
                        new.send(quote(2, "3"));
                        until("a quote", || health(&root)["last_quote_epoch"] != before).await;
                    };
                    tokio::select! {
                        () = undisturbed => {}
                        () = change => {}
                    }
                })
                .await;
                assert_eq!(
                    app.current.as_ref().unwrap().id,
                    3,
                    "{wrong:?}: it took over"
                );
                assert!(app.next.is_none(), "{wrong:?}");
                assert_eq!(app.health.ws_reconnects_total, 0, "{wrong:?}");
                app.finish().unwrap();
            });
            let mut rows = on_disk(&root, "SPY");
            rows.retain(|row| row["isMinuteImage"] != true);
            assert_eq!(
                kinds(&rows),
                [
                    "ConnectionLost",
                    "Quote",
                    "Quote",
                    "Quote",
                    "ConnectionLost"
                ],
                "{wrong:?}: no book is cleared"
            );
            let first = event_base(&rows);
            assert_eq!(event_ms(&rows), [first, first + 1, first + 2], "{wrong:?}");
        }
    });
}
