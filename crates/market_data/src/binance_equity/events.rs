//! One Binance equity event: how it reads from the live stream, how it is
//! archived, and the normalizer that turns it into market data updates for
//! replay and the live stream alike.
//!
//! Binance quotes the best bid and ask only when they change, and says nothing
//! when it stops quoting, so the archive itself has to say when a book is no
//! longer one to act on. The recorder writes a `ConnectionLost` row when it may
//! have missed a quote and a `CarryExpired` row when the last quote is too old
//! to repeat. Both are ordinary numbered rows, so replay clears the book
//! exactly where the live stream did.

use crate::recorder_common::{optional_long_value, optional_string_value, raw_field, raw_str};
use apache_avro::types::Value;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::FeedBookLevel;
use serde::de::IgnoredAny;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::BTreeMap;

/// What an archived row is. The numbers are the schema's enum codes.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
pub(crate) enum EventKind {
    #[default]
    Quote = 1,
    Price = 2,
    TradingStatus = 3,
    Tradability = 4,
    CarryExpired = 5,
    ConnectionLost = 6,
}

impl EventKind {
    pub(crate) fn from_code(code: i64) -> Option<Self> {
        Some(match code {
            1 => Self::Quote,
            2 => Self::Price,
            3 => Self::TradingStatus,
            4 => Self::Tradability,
            5 => Self::CarryExpired,
            6 => Self::ConnectionLost,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Quote => "Quote",
            Self::Price => "Price",
            Self::TradingStatus => "TradingStatus",
            Self::Tradability => "Tradability",
            Self::CarryExpired => "CarryExpired",
            Self::ConnectionLost => "ConnectionLost",
        }
    }
}

/// One archive row, except for its symbol and sequence number. Every value
/// Binance sent is kept as the characters it sent.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct EventRow {
    pub(super) kind: EventKind,
    pub(super) received_ns: i64,
    pub(super) timestamp_ns: Option<i64>,
    pub(super) event_timestamp_ns: Option<i64>,
    /// On a minute image, when the quote it repeats was received.
    pub(super) image_of_ns: Option<i64>,
    pub(super) bid_price: Option<String>,
    pub(super) ask_price: Option<String>,
    pub(super) bid_size: Option<String>,
    pub(super) ask_size: Option<String>,
    pub(super) source: Option<String>,
    pub(super) last_price: Option<String>,
    pub(super) prev_close: Option<String>,
    pub(super) last_regular_close: Option<String>,
    pub(super) pre_close: Option<String>,
    pub(super) market_phase: Option<String>,
    pub(super) asset_code: Option<String>,
    pub(super) trading_status: Option<String>,
    pub(super) tradability: Option<String>,
    pub(super) raw_payload: Option<String>,
}

impl EventRow {
    /// A row the recorder writes on its own account.
    pub(super) fn marker(kind: EventKind, received_ns: i64) -> Self {
        Self {
            kind,
            received_ns,
            ..Self::default()
        }
    }

    /// The copy of this quote written at `written_ns` for a replay that
    /// starts after it.
    pub(super) fn image(&self, written_ns: i64) -> Self {
        Self {
            received_ns: written_ns,
            image_of_ns: Some(self.received_ns),
            ..self.clone()
        }
    }

    /// One `@quote` event's `data`, whatever is in it.
    pub(super) fn quote(data: &RawValue, received_ns: i64) -> Self {
        let fields: QuoteData = serde_json::from_str(data.get()).unwrap_or_default();
        let mut row = Self {
            kind: EventKind::Quote,
            received_ns,
            timestamp_ns: millis(fields.time),
            event_timestamp_ns: millis(fields.event_time),
            bid_price: token(fields.bid_price),
            ask_price: token(fields.ask_price),
            bid_size: token(fields.bid_size),
            ask_size: token(fields.ask_size),
            source: token(fields.source),
            ..Self::default()
        };
        let whole = row.timestamp_ns.is_some() && row.event_timestamp_ns.is_some();
        if !whole || row.archived(0).quote().is_none() {
            row.raw_payload = Some(data.get().to_owned());
        }
        row
    }

    /// One entry of a `price` event's `rates`.
    pub(super) fn price(rate: &RawValue, received_ns: i64) -> Option<Self> {
        let fields: RateData = serde_json::from_str(rate.get()).ok()?;
        Some(Self {
            kind: EventKind::Price,
            received_ns,
            timestamp_ns: millis(fields.time),
            last_price: token(fields.price),
            prev_close: token(fields.prev_close),
            last_regular_close: token(fields.last_regular_close),
            pre_close: token(fields.pre_close),
            market_phase: token(fields.market_phase),
            asset_code: token(fields.asset_code),
            ..Self::default()
        })
    }

    /// One `@tradingStatus` or `@tradability` event's `data`. Binance does not
    /// document these well, so the object is always kept whole.
    pub(super) fn status(kind: EventKind, data: &RawValue, received_ns: i64) -> Self {
        let fields: StatusData = serde_json::from_str(data.get()).unwrap_or_default();
        let mut row = Self {
            kind,
            received_ns,
            timestamp_ns: millis(fields.time),
            event_timestamp_ns: millis(fields.event_time),
            raw_payload: Some(data.get().to_owned()),
            ..Self::default()
        };
        if kind == EventKind::TradingStatus {
            row.trading_status = token(fields.trading_status.or(fields.status));
        } else {
            row.tradability = token(fields.tradability.or(fields.status));
        }
        row
    }

    /// This row as the live stream carries it. A minute image goes out under
    /// the time its quote was received, so that an old quote does not look
    /// fresh to a consumer that has just joined; the archive has the time it was
    /// written.
    pub(super) fn published(&self) -> ArchivedEvent {
        let event = self.archived(0);
        ArchivedEvent {
            received_timestamp_ns: event
                .quote_received_timestamp_ns
                .unwrap_or(event.received_timestamp_ns),
            ..event
        }
    }

    /// What replay reads of this row once it is archived under
    /// `sequence_number`.
    pub(super) fn archived(&self, sequence_number: i64) -> ArchivedEvent {
        let read = |text: &Option<String>| text.as_deref().and_then(decimal);
        ArchivedEvent {
            event_type: self.kind,
            sequence_number,
            received_timestamp_ns: self.received_ns,
            timestamp_ns: self.timestamp_ns,
            event_timestamp_ns: self.event_timestamp_ns,
            is_minute_image: self.image_of_ns.is_some(),
            quote_received_timestamp_ns: self.image_of_ns,
            bid_price: read(&self.bid_price),
            ask_price: read(&self.ask_price),
            bid_size: read(&self.bid_size),
            ask_size: read(&self.ask_size),
        }
    }

    pub(super) fn into_avro(self, sequence_number: i64, symbol: &str) -> Value {
        let text = optional_string_value;
        Value::Record(vec![
            (
                "eventType".into(),
                Value::Enum(self.kind as u32, self.kind.name().into()),
            ),
            ("sequenceNumber".into(), Value::Long(sequence_number)),
            ("receivedTimestampNs".into(), Value::Long(self.received_ns)),
            ("timestampNs".into(), optional_long_value(self.timestamp_ns)),
            (
                "eventTimestampNs".into(),
                optional_long_value(self.event_timestamp_ns),
            ),
            ("symbol".into(), Value::String(symbol.to_owned())),
            (
                "isMinuteImage".into(),
                Value::Boolean(self.image_of_ns.is_some()),
            ),
            (
                "quoteReceivedTimestampNs".into(),
                optional_long_value(self.image_of_ns),
            ),
            ("bidPrice".into(), text(self.bid_price)),
            ("askPrice".into(), text(self.ask_price)),
            ("bidSize".into(), text(self.bid_size)),
            ("askSize".into(), text(self.ask_size)),
            ("source".into(), text(self.source)),
            ("lastPrice".into(), text(self.last_price)),
            ("prevClose".into(), text(self.prev_close)),
            ("lastRegularClose".into(), text(self.last_regular_close)),
            ("preClose".into(), text(self.pre_close)),
            ("marketPhase".into(), text(self.market_phase)),
            ("assetCode".into(), text(self.asset_code)),
            ("tradingStatus".into(), text(self.trading_status)),
            ("tradability".into(), text(self.tradability)),
            ("rawPayload".into(), text(self.raw_payload)),
        ])
    }
}

/// A JSON scalar as the archive keeps it: a string's text, a number's own
/// characters, and `None` for `null` or an absent field.
fn token(value: Option<&RawValue>) -> Option<String> {
    let value = value?;
    match raw_str(value) {
        Some(text) => Some(text.into_owned()),
        None => (value.get() != "null").then(|| value.get().to_owned()),
    }
}

/// Unix milliseconds, sent as a number or a string, in nanoseconds.
fn millis(value: Option<&RawValue>) -> Option<i64> {
    token(value)?.parse::<i64>().ok()?.checked_mul(1_000_000)
}

/// A price or size as the book reads it; `None` for text that is not a finite
/// number.
pub(crate) fn decimal(text: &str) -> Option<f64> {
    text.parse::<f64>().ok().filter(|value| value.is_finite())
}

macro_rules! raw_fields {
    ($(#[$meta:meta])* $name:ident { $($field:ident = $key:literal),* $(,)? }) => {
        $(#[$meta])*
        #[derive(Default, Deserialize)]
        struct $name<'a> {
            $(#[serde(rename = $key, default, borrow, deserialize_with = "raw_field")]
            $field: Option<&'a RawValue>,)*
        }
    };
}

raw_fields!(QuoteData {
    time = "T",
    event_time = "E",
    bid_price = "bp",
    ask_price = "ap",
    bid_size = "bs",
    ask_size = "as",
    source = "src",
});
raw_fields!(RateSymbol { symbol = "s" });
raw_fields!(RateData {
    time = "t",
    price = "p",
    prev_close = "pc",
    last_regular_close = "lrc",
    pre_close = "prc",
    market_phase = "mp",
    asset_code = "ac",
});
raw_fields!(StatusData {
    time = "T",
    event_time = "E",
    trading_status = "tradingStatus",
    tradability = "tradability",
    status = "status",
});
raw_fields!(FrameData {
    stream = "stream",
    data = "data",
    id = "id",
    result = "result",
    code = "code",
    error = "error",
});
raw_fields!(PriceData { rates = "rates" });

/// The fields known of a `@quote` event. One without any of them says nothing
/// of the quote, while one that only lacks a side says that side is gone.
const QUOTE_FIELDS: &[&str] = &["bp", "ap", "bs", "as", "T", "E", "src", "s", "e"];
/// The same for `@tradingStatus` and `@tradability`.
const STATUS_FIELDS: &[&str] = &["tradingStatus", "tradability", "status", "T", "E", "s", "e"];

/// Whether `data` is an object with any of the `known` fields, `null` or not.
fn has_any(data: &RawValue, known: &[&str]) -> bool {
    serde_json::from_str::<BTreeMap<Cow<str>, IgnoredAny>>(data.get())
        .is_ok_and(|fields| known.iter().any(|&name| fields.contains_key(name)))
}

/// Which equity an entry of a `price` event's `rates` is for. It is read on
/// its own, and borrowed: the stream carries every equity Binance lists, over
/// 1,000 a frame, and most are not recorded.
pub(super) fn rate_symbol(rate: &RawValue) -> Option<Cow<'_, str>> {
    let fields: RateSymbol = serde_json::from_str(rate.get()).ok()?;
    raw_str(fields.symbol?)
}

/// One text frame of the combined stream.
#[derive(Debug)]
pub(super) enum Frame<'a> {
    /// The answer to a request, and whether Binance refused it. An error can
    /// come without the ID of the request it is for.
    Reply {
        id: Option<u64>,
        refused: bool,
    },
    Quote {
        symbol: String,
        data: &'a RawValue,
    },
    Status {
        kind: EventKind,
        symbol: String,
        data: &'a RawValue,
    },
    Price(Vec<&'a RawValue>),
    /// Not JSON, not a stream the recorder subscribes, or without the data that
    /// stream carries.
    Unknown,
}

impl<'a> Frame<'a> {
    pub(super) fn parse(text: &'a str) -> Self {
        let Ok(frame) = serde_json::from_str::<FrameData>(text) else {
            return Self::Unknown;
        };
        let stream = frame.stream.and_then(raw_str);
        let (Some(stream), Some(data)) = (stream, frame.data) else {
            let failed = frame.code.is_some() || frame.error.is_some();
            if frame.id.is_none() && !failed {
                return Self::Unknown;
            }
            return Self::Reply {
                id: frame.id.and_then(|id| id.get().parse().ok()),
                refused: failed || frame.result.is_none_or(|result| result.get() != "null"),
            };
        };
        if stream == "price" {
            return match serde_json::from_str::<PriceData>(data.get())
                .ok()
                .and_then(|price| price.rates)
                .and_then(|rates| serde_json::from_str(rates.get()).ok())
            {
                Some(rates) => Self::Price(rates),
                None => Self::Unknown,
            };
        }
        let Some((symbol, channel)) = stream.split_once('@') else {
            return Self::Unknown;
        };
        let (kind, known) = match channel {
            "quote" => (EventKind::Quote, QUOTE_FIELDS),
            "tradingStatus" => (EventKind::TradingStatus, STATUS_FIELDS),
            "tradability" => (EventKind::Tradability, STATUS_FIELDS),
            _ => return Self::Unknown,
        };
        // `null` or `{}`, for one, says nothing of the equity, not even that
        // its quote is gone.
        if !has_any(data, known) {
            return Self::Unknown;
        }
        let symbol = symbol.to_owned();
        match kind {
            EventKind::Quote => Self::Quote { symbol, data },
            _ => Self::Status { kind, symbol, data },
        }
    }
}

/// An archived row, as far as replay reads it.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchivedEvent {
    pub(crate) event_type: EventKind,
    pub(crate) sequence_number: i64,
    pub(crate) received_timestamp_ns: i64,
    pub(crate) timestamp_ns: Option<i64>,
    pub(crate) event_timestamp_ns: Option<i64>,
    pub(crate) is_minute_image: bool,
    pub(crate) quote_received_timestamp_ns: Option<i64>,
    #[serde(deserialize_with = "optional_decimal")]
    pub(crate) bid_price: Option<f64>,
    #[serde(deserialize_with = "optional_decimal")]
    pub(crate) ask_price: Option<f64>,
    #[serde(deserialize_with = "optional_decimal")]
    pub(crate) bid_size: Option<f64>,
    #[serde(deserialize_with = "optional_decimal")]
    pub(crate) ask_size: Option<f64>,
}

fn optional_decimal<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.and_then(|text| decimal(&text)))
}

impl ArchivedEvent {
    /// The bid and ask, each a price and size, when this is a quote to act
    /// on: all four positive and the bid below the ask. A locked quote (bid
    /// equal to ask) is not: none was seen in 705 recorded quotes, and a
    /// strategy reads a zero spread as one it can cross for free.
    pub(crate) fn quote(&self) -> Option<(FeedBookLevel, FeedBookLevel)> {
        if self.event_type != EventKind::Quote {
            return None;
        }
        let (bid, ask) = (self.bid_price?, self.ask_price?);
        let (bid_size, ask_size) = (self.bid_size?, self.ask_size?);
        (bid > 0.0 && bid < ask && bid_size > 0.0 && ask_size > 0.0).then(|| {
            (
                FeedBookLevel::aggregate(bid, bid_size),
                FeedBookLevel::aggregate(ask, ask_size),
            )
        })
    }
}

/// The book an equity's rows build: each quote replaces it whole. Replay
/// carries one per equity across windows (`ReplayContinuation`) and the
/// recorder one per market. It reads no clock, so both turn the same rows into
/// the same updates, but for the time of a minute image
/// (`EventRow::published`).
#[derive(Debug, Default)]
pub(crate) struct BinanceEquityNormalizer {
    /// Whether the last book published has a bid and an ask.
    pub(crate) seeded: bool,
}

impl BinanceEquityNormalizer {
    /// The updates `event` makes on `instrument`. It never fails: a row that
    /// is not a usable quote clears the book rather than stop the recorder.
    pub(crate) fn apply(
        &mut self,
        event: &ArchivedEvent,
        instrument: &InstrumentId,
    ) -> Vec<MarketDataUpdate> {
        let was_seeded = self.seeded;
        match event.event_type {
            EventKind::Quote => {}
            // Always published, so a consumer that outlived the last recorder
            // process clears a book this one never knew of.
            EventKind::ConnectionLost => {
                self.seeded = false;
                return vec![snapshot(event.received_timestamp_ns, instrument, None)];
            }
            EventKind::CarryExpired => {
                self.seeded = false;
                return cleared(was_seeded, event, instrument);
            }
            // None of these says what the book is. A `price` is not a trade
            // either: it repeats, and carries no size.
            EventKind::Price | EventKind::TradingStatus | EventKind::Tradability => {
                return Vec::new();
            }
        }
        let quote = event.quote();
        if event.is_minute_image {
            if quote.is_none() {
                return Vec::new();
            }
            self.seeded = true;
            // Without a venue time, which is how a simulation tells an image
            // from a quote (see `feed_silence`). Replay keeps the time it was
            // written, because that is the time replay windows are cut by, and
            // passes the quote's along for the silence timer.
            let mut image = MarketDataUpdate::recorder_book_snapshot(book(
                event.received_timestamp_ns,
                instrument,
                quote,
            ));
            image.header.source_received_timestamp_ns = event
                .quote_received_timestamp_ns
                .filter(|&quoted_ns| quoted_ns != event.received_timestamp_ns)
                .and_then(|quoted_ns| Timestamp::try_from(quoted_ns).ok());
            return vec![image];
        }
        self.seeded = quote.is_some();
        if quote.is_none() {
            return cleared(was_seeded, event, instrument);
        }
        let mut updates = vec![snapshot(event.received_timestamp_ns, instrument, quote)];
        crate::replay::mark_venue_time(
            &mut updates,
            event
                .event_timestamp_ns
                .or(event.timestamp_ns)
                .and_then(|venue_ns| {
                    crate::replay::venue_time(venue_ns, event.received_timestamp_ns)
                }),
        );
        updates
    }
}

fn cleared(
    was_seeded: bool,
    event: &ArchivedEvent,
    instrument: &InstrumentId,
) -> Vec<MarketDataUpdate> {
    if !was_seeded {
        return Vec::new();
    }
    vec![snapshot(event.received_timestamp_ns, instrument, None)]
}

fn snapshot(
    timestamp_ns: i64,
    instrument: &InstrumentId,
    quote: Option<(FeedBookLevel, FeedBookLevel)>,
) -> MarketDataUpdate {
    MarketDataUpdate::book_snapshot(book(timestamp_ns, instrument, quote))
}

/// The whole book: `quote`, or no levels at all.
fn book(
    timestamp_ns: i64,
    instrument: &InstrumentId,
    quote: Option<(FeedBookLevel, FeedBookLevel)>,
) -> BookSnapshot {
    let (bids, asks) = quote.map_or_else(Default::default, |(bid, ask)| (vec![bid], vec![ask]));
    BookSnapshot::new(
        Timestamp::try_from(timestamp_ns).unwrap_or(0),
        instrument.clone(),
        bids,
        asks,
    )
}
