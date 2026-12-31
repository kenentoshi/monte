use crate::avro_decode::{
    CompiledSchema, DecodeResult, enum_index_out_of_range, read_bool, read_bytes, read_long,
    read_str,
};
use crate::binance_equity::{ArchivedEvent, EventKind, decimal};
use crate::replay::avro_layout::{
    Layout::{self, *},
    optional,
};

const OPTIONAL_LONG: Layout = Union(&[Null, Long]);
const TEXT: Layout = Union(&[Null, String]);
const EVENT: Layout = Record(&[
    (
        "eventType",
        Enum(&[
            "Reserved0",
            "Quote",
            "Price",
            "TradingStatus",
            "Tradability",
            "CarryExpired",
            "ConnectionLost",
        ]),
    ),
    ("sequenceNumber", Long),
    ("receivedTimestampNs", Long),
    ("timestampNs", OPTIONAL_LONG),
    ("eventTimestampNs", OPTIONAL_LONG),
    ("symbol", String),
    ("isMinuteImage", Boolean),
    ("quoteReceivedTimestampNs", OPTIONAL_LONG),
    ("bidPrice", TEXT),
    ("askPrice", TEXT),
    ("bidSize", TEXT),
    ("askSize", TEXT),
    ("source", TEXT),
    ("lastPrice", TEXT),
    ("prevClose", TEXT),
    ("lastRegularClose", TEXT),
    ("preClose", TEXT),
    ("marketPhase", TEXT),
    ("assetCode", TEXT),
    ("tradingStatus", TEXT),
    ("tradability", TEXT),
    ("rawPayload", TEXT),
]);
/// The fields after `askSize`, which replay does not read.
const UNREAD: usize = 10;

pub(super) fn compile(schema: &CompiledSchema) -> Option<()> {
    EVENT.matches(schema).then_some(())
}

pub(super) fn decode(_: &(), _: &CompiledSchema, input: &mut &[u8]) -> DecodeResult<ArchivedEvent> {
    let code = read_long(input)?;
    let event_type = EventKind::from_code(code).ok_or_else(|| enum_index_out_of_range(code))?;
    let sequence_number = read_long(input)?;
    let received_timestamp_ns = read_long(input)?;
    let timestamp_ns = optional(input, read_long)?;
    let event_timestamp_ns = optional(input, read_long)?;
    read_bytes(input)?; // symbol
    let event = ArchivedEvent {
        event_type,
        sequence_number,
        received_timestamp_ns,
        timestamp_ns,
        event_timestamp_ns,
        is_minute_image: read_bool(input)?,
        quote_received_timestamp_ns: optional(input, read_long)?,
        bid_price: number(input)?,
        ask_price: number(input)?,
        bid_size: number(input)?,
        ask_size: number(input)?,
    };
    for _ in 0..UNREAD {
        optional(input, |input| read_bytes(input).map(drop))?;
    }
    Ok(event)
}

fn number(input: &mut &[u8]) -> DecodeResult<Option<f64>> {
    Ok(optional(input, |input| read_str(input).map(decimal))?.flatten())
}

/// Check that replay reads the segment at `path` as its field names say.
#[cfg(test)]
pub(crate) fn check_rows(path: &std::path::Path) {
    crate::replay::avro_layout::check_rows(path, compile, decode);
}

#[test]
fn rows_match_named_fields_across_a_segment_boundary() {
    for file in [
        "BRK.B/2026/12/31/1798729165727551122_1798729200000000000.avro",
        "BRK.B/2026/12/31/1798729200000000000_1798729241188876528.avro",
        "SPY/2026/12/31/1798729165727551122_1798729200000000000.avro",
        "SPY/2026/12/31/1798729200000000000_1798729241171984688.avro",
    ] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/market_data/binance_equity/events")
            .join(file);
        check_rows(&path);
    }
}
