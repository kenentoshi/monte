use super::config::{ApiKey, check_symbols, read_kept};
use super::stream::{STREAMS_PER_REQUEST, sanitize_ws_log, subscribe_requests};
use super::*;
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
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECOND: i64 = 1_000_000_000;
const T0: i64 = 1_798_721_536_000_000_000;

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
    let reader =
        crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
    let end = now_timestamp_ns().unwrap() + 60 * SECOND;
    reader
        .load_packets(&instrument(symbol), start_ns as u64, end as u64)
        .unwrap()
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

#[test]
fn an_image_seeds_with_the_time_of_the_quote_it_repeats() {
    let quote = quote_row(T0, "726.46", "726.52");
    let image = quote.image(T0 + 60 * SECOND);
    assert_eq!(image.received_ns, T0 + 60 * SECOND);
    assert_eq!(image.event_timestamp_ns, quote.event_timestamp_ns);
    let mut book = BinanceEquityNormalizer::default();
    let updates = apply(&mut book, &image);
    assert_eq!(top(&updates), (Some(726.46), Some(726.52)));
    assert!(updates[0].is_recorder_book_snapshot());
    assert_eq!(
        updates[0].header.timestamp_ns, T0 as u64,
        "an image does not make an old quote look fresh"
    );
    assert!(book.seeded, "replay can start from an image");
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
    let (symbol, row) = EventRow::price(&rate, T0).unwrap();
    assert_eq!(symbol, "SPY");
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
        EventRow::price(&price, T0 + 1).unwrap().1,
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
    assert!(check(&["BRK.B", "BRK_B"]).is_err());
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
    assert!(Timing::PRODUCTION.request_gap >= Duration::from_millis(200));
}

/// Serve `body` for every request, and keep each request's head.
async fn heads_of(status: &'static str, body: String) -> (String, Arc<Mutex<Vec<String>>>) {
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
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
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

/// Wait until `symbol` has `rows` rows on disk.
async fn written(root: &Path, symbol: &str, rows: usize) {
    until("rows on disk", || on_disk(root, symbol).len() >= rows).await;
}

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
                market.writer.flush().unwrap();
            }
            written(root, "SPY", 7).await;
            written(root, "BRK.B", 4).await;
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
            assert_eq!(read, replayed, "{symbol}: live equals replay");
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
            let started = Instant::now();
            let mut app = app(config(root, &symbols, &refusing.url), FAST);
            while_running(&mut app, async {
                until("every market's row", || {
                    symbols
                        .iter()
                        .all(|symbol| !on_disk(root, symbol).is_empty())
                })
                .await;
            })
            .await;
            assert!(started.elapsed() < Duration::from_secs(10));
            for symbol in &symbols {
                let rows = on_disk(root, symbol);
                assert_eq!(kinds(&rows), ["ConnectionLost"], "{symbol}");
                assert_eq!(rows[0]["sequenceNumber"], 0);
            }
            app.finish().unwrap();
        });
        let packets = replay(root, "S7", 0);
        assert_eq!(packets.len(), 1);
        assert!(is_empty_book(&packets[0]));
    });
}

/// Replay that starts from a minute image reads, from there on, what replay
/// from the beginning reads, through the end of the quote's life. A minute is
/// a millisecond here.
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
            app.quote(Slot::Current, 1, 0, EventRow::quote(&raw(&data), at_ns));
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
        assert_eq!(cold.len(), 11 + 1 + 2 + 1);
        assert!(cold[0].updates()[0].is_recorder_book_snapshot());
        assert_eq!(cold[..], whole[whole.len() - cold.len()..]);
        assert!(is_empty_book(&cold[11]), "the quote expired");

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while live(&payloads, "SPY").len() < whole.len() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(live(&payloads, "SPY"), whole, "live equals replay");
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
            assert_eq!(app.duplicates, 3);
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
/// again until it succeeds.
#[test]
fn a_failed_change_of_connection_keeps_the_old_one_and_is_tried_again() {
    let runtime = runtime();
    with_root("binance_equity_failed_rotation", None, |root| {
        for wrong in [Unsubscribed::Refused, Unsubscribed::Unanswered] {
            let root = root.join(format!("{wrong:?}"));
            runtime.block_on(async {
                // One equity needs one request, so this counts connections.
                let subscribed = AtomicUsize::new(0);
                let mut venue = PlayedVenue::open(move |request| {
                    match subscribed.fetch_add(1, Ordering::SeqCst) {
                        1 => wrong.answer(request).into_iter().collect(),
                        _ => vec![json!({"result": null, "id": request["id"]})],
                    }
                })
                .await;
                let base = Utc::now().timestamp_millis();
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
        }
    });
}
