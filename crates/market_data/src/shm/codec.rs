//! `MNS1`, the encoding of one live envelope in a ring frame.
//!
//! A frame holds what changes from one of a market's envelopes to the next;
//! the rest is the ring's own [`RingMeta`]. Decoding gives the
//! [`ParsedEnvelope`] that `live_consume` gives for the same envelope sent as
//! JSON, except that a price or quantity is always the exact number the
//! recorder had, where a JSON one can be off in its last bit.
//!
//! Every number is little-endian and an `f64` is its bits. A payload is a
//! 56-byte header, then `row_count` book content rows, then `update_count`
//! updates, each a tag, a byte of flags, and the fields its flags allow.
//! Nothing is ever cut to fit: a count or length too large for its field is an
//! error, and the writer then sends a frame that says an envelope is missing.
use super::layout::{RingMeta, put_text};
use crate::instrument_metadata::InstrumentMetadataCatalog;
use crate::live_consume::{EnvelopeMeta, ParsedEnvelope};
use crate::live_publish::{LiveBookRow, LiveMarketDataUpdate, LiveSide};
use crate::trade_order::TradeText;
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{
    BinanceTradeUpdate, BybitTradeUpdate, GenericSourceEventType, MarketDataPacket,
    MarketDataUpdate, MarketDataUpdatePayload, MarketUpdateHeader, PublicTradeUpdate,
    SnapshotUpdate, SourceEventType, SourceExchange,
};
use monte_feed::{
    BookContent, BookSnapshot, BookUpdate, DepthStamp, FeedBookLevel, MultiLevelBookUpdate,
    OwnerBand, ScalarUpdate, TradeUpdate,
};
use smallvec::SmallVec;
use std::sync::Arc;

/// The bytes before the content rows.
pub(super) const ENVELOPE_HEADER_BYTES: usize = 56;
const PUBLISHED_TS_AT: usize = 32;
const ROW_COUNT_AT: usize = 50;
const UPDATE_COUNT_AT: usize = 52;
/// A level without an order count: its price, then its quantity.
const LEVEL_BYTES: usize = 16;

const HAS_SOURCE_SEQ: u16 = 1;

const TAG_BOOK_DELTA: u8 = 1;
const TAG_BOOK_SNAPSHOT: u8 = 2;
const TAG_TRADE: u8 = 3;
const TAG_SCALAR: u8 = 4;
const TAG_STATUS: u8 = 5;
const TAG_ROW_BOUNDARY: u8 = 6;
const TAG_BINANCE_TRADE: u8 = 7;
const TAG_RECORDER_SNAPSHOT: u8 = 8;
const TAG_BYBIT_TRADE: u8 = 9;
const TAG_TIMED_TRADE: u8 = 10;
const TAG_RPI_TRADE: u8 = 11;
/// Any whole update the typed tags cannot give back exactly, as the JSON it
/// would have over NATS.
pub(super) const TAG_UPDATE_JSON: u8 = 255;

/// Set on every update with a side.
const SELL: u8 = 1;
const DELTA_HAS_QTY_BEFORE: u8 = 1 << 1;
const DELTA_HAS_LEVEL: u8 = 1 << 2;
const TRADE_HAS_ID: u8 = 1 << 1;
const TRADE_HAS_VENUE_MS: u8 = 1 << 2;
const SCALAR_HAS_VALUE: u8 = 1;
/// Each level of the snapshot says whether it has an order count.
const SNAPSHOT_HAS_ORDER_COUNTS: u8 = 1;
const SNAPSHOT_IS_RECORDER_EVENT: u8 = 1 << 1;
const HAS_HEADER_VENUE_TS: u8 = 1 << 2;
const SNAPSHOT_HAS_CONTENT: u8 = 1 << 3;
const TYPED_TRADE_HAS_VENUE_TS: u8 = 1 << 1;
/// Two bits each: whether the venue said, then what it said.
const FIRST_TRISTATE_SHIFT: u8 = 3;
const SECOND_TRISTATE_SHIFT: u8 = 5;

const CONTENT_FULL_SNAPSHOT: u8 = 1;
const CONTENT_SYNTHETIC_IMAGE: u8 = 1 << 1;
const CONTENT_DEPTH_INVALIDATION: u8 = 1 << 2;

/// What changes from one of a market's envelopes to the next, less its
/// updates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FrameFields {
    pub publisher_sequence: u64,
    pub event_ts_ns: u64,
    pub received_ts_ns: u64,
    pub normalized_ts_ns: u64,
    pub source_sequence: Option<i64>,
}

/// A [`LiveBookRow`] whose content is somebody else's.
pub(crate) struct ContentRow<'a> {
    pub from: usize,
    pub to: usize,
    pub content: &'a BookContent,
}

impl<'a> From<&'a LiveBookRow> for ContentRow<'a> {
    fn from(row: &'a LiveBookRow) -> Self {
        Self {
            from: row.from,
            to: row.to,
            content: &row.content,
        }
    }
}

/// Makes `out` an envelope, for [`stamp_published`] to put a time on. On an
/// error, what it holds is not one.
pub(super) fn encode<'a>(
    out: &mut Vec<u8>,
    ring_instrument: &InstrumentId,
    fields: &FrameFields,
    updates: impl IntoIterator<Item = &'a LiveMarketDataUpdate>,
    rows: impl IntoIterator<Item: Into<ContentRow<'a>>>,
) -> Result<()> {
    out.clear();
    for value in [
        fields.publisher_sequence,
        fields.event_ts_ns,
        fields.received_ts_ns,
        fields.normalized_ts_ns,
        0,
    ] {
        put_u64(out, value);
    }
    let env_flags = u16::from(fields.source_sequence.is_some()) * HAS_SOURCE_SEQ;
    out.extend_from_slice(&fields.source_sequence.unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&env_flags.to_le_bytes());
    // The two counts, once known.
    out.extend_from_slice(&[0; 6]);
    let mut row_count = 0_u16;
    for row in rows {
        let row: ContentRow<'_> = row.into();
        row_count = row_count
            .checked_add(1)
            .context("too many book content rows")?;
        put_len(out, row.from, "a book row starts too late")?;
        put_len(out, row.to, "a book row ends too late")?;
        put_content(out, row.content)?;
    }
    let mut update_count = 0_u32;
    for update in updates {
        update_count = update_count.checked_add(1).context("too many updates")?;
        put_update(out, ring_instrument, update)?;
    }
    out[ROW_COUNT_AT..UPDATE_COUNT_AT].copy_from_slice(&row_count.to_le_bytes());
    out[UPDATE_COUNT_AT..ENVELOPE_HEADER_BYTES].copy_from_slice(&update_count.to_le_bytes());
    Ok(())
}

/// Says when an encoded envelope is published: last, so the time a reader
/// sees since receipt covers encoding too.
pub(super) fn stamp_published(payload: &mut [u8], published_ts_ns: u64) {
    payload[PUBLISHED_TS_AT..PUBLISHED_TS_AT + 8].copy_from_slice(&published_ts_ns.to_le_bytes());
}

/// When a payload was published, if it is long enough to say.
pub(super) fn published_ts_ns(payload: &[u8]) -> Option<u64> {
    header_u64(payload, PUBLISHED_TS_AT)
}

/// The envelope sequence a payload holds, if it is long enough to say.
pub(super) fn publisher_sequence(payload: &[u8]) -> Option<u64> {
    header_u64(payload, 0)
}

fn header_u64(payload: &[u8], at: usize) -> Option<u64> {
    let (header, _) = payload.split_first_chunk::<ENVELOPE_HEADER_BYTES>()?;
    header[at..].first_chunk().copied().map(u64::from_le_bytes)
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64_if(out: &mut Vec<u8>, value: Option<u64>) {
    if let Some(value) = value {
        put_u64(out, value);
    }
}

fn put_len(out: &mut Vec<u8>, len: usize, too_long: &'static str) -> Result<()> {
    put_u32(out, u32::try_from(len).context(too_long)?);
    Ok(())
}

fn put_finite(out: &mut Vec<u8>, name: &str, value: f64) -> Result<()> {
    ensure!(value.is_finite(), "{name} must be finite, not {value}");
    put_u64(out, value.to_bits());
    Ok(())
}

fn flag(set: bool, bit: u8) -> u8 {
    if set { bit } else { 0 }
}

fn tristate(value: Option<bool>) -> u8 {
    match value {
        None => 0b00,
        Some(false) => 0b10,
        Some(true) => 0b11,
    }
}

fn put_content(out: &mut Vec<u8>, content: &BookContent) -> Result<()> {
    fn count(len: usize) -> Result<u8> {
        u8::try_from(len).context("a book row has too many depths or bands")
    }
    out.push(
        flag(content.is_full_snapshot, CONTENT_FULL_SNAPSHOT)
            | flag(content.is_synthetic_image, CONTENT_SYNTHETIC_IMAGE)
            | flag(content.is_depth_invalidation, CONTENT_DEPTH_INVALIDATION),
    );
    out.push(count(content.depths.len())?);
    for depth in &content.depths {
        out.extend_from_slice(&depth.depth_id.to_le_bytes());
        put_u64(out, depth.seq);
        out.extend_from_slice(&depth.content_ts_ms.to_le_bytes());
    }
    for bands in [&content.bid_bands, &content.ask_bands] {
        out.push(count(bands.len())?);
        for band in bands {
            put_u64(out, band.limit_px_bits);
            out.push(band.depth);
        }
    }
    Ok(())
}

/// Puts both sides' levels, each of which `parts` gives as its price,
/// quantity, and order count.
fn put_levels<L>(
    out: &mut Vec<u8>,
    bids: &[L],
    asks: &[L],
    has_counts: bool,
    parts: impl Fn(&L) -> (f64, f64, Option<u32>),
) -> Result<()> {
    put_len(out, bids.len(), "too many bids")?;
    put_len(out, asks.len(), "too many asks")?;
    out.reserve((bids.len() + asks.len()) * LEVEL_BYTES);
    for (price, quantity, order_count) in bids.iter().chain(asks).map(parts) {
        if !(price.is_finite() && quantity.is_finite()) {
            put_finite(out, "a level's price", price)?;
            put_finite(out, "a level's quantity", quantity)?;
        }
        // Both at once: a whole book has thousands of levels.
        let level = u128::from(quantity.to_bits()) << 64 | u128::from(price.to_bits());
        out.extend_from_slice(&level.to_le_bytes());
        if has_counts {
            out.push(u8::from(order_count.is_some()));
            if let Some(order_count) = order_count {
                put_u32(out, order_count);
            }
        }
    }
    Ok(())
}

fn put_update(
    out: &mut Vec<u8>,
    ring_instrument: &InstrumentId,
    update: &LiveMarketDataUpdate,
) -> Result<()> {
    let sell = |side: &LiveSide| flag(*side == LiveSide::Sell, SELL);
    match update {
        LiveMarketDataUpdate::Update(update) => return put_whole(out, ring_instrument, update),
        LiveMarketDataUpdate::BookDelta {
            side,
            price,
            qty_before,
            qty_after,
            level,
        } => {
            out.push(TAG_BOOK_DELTA);
            out.push(
                sell(side)
                    | flag(qty_before.is_some(), DELTA_HAS_QTY_BEFORE)
                    | flag(level.is_some(), DELTA_HAS_LEVEL),
            );
            put_finite(out, "a delta's price", *price)?;
            put_finite(out, "a delta's quantity", *qty_after)?;
            if let Some(qty_before) = qty_before {
                put_finite(out, "a delta's earlier quantity", *qty_before)?;
            }
            put_u64_if(out, *level);
        }
        LiveMarketDataUpdate::BookSnapshot { bids, asks } => {
            let has_counts = bids
                .iter()
                .chain(asks)
                .any(|level| level.order_count.is_some());
            out.push(TAG_BOOK_SNAPSHOT);
            out.push(flag(has_counts, SNAPSHOT_HAS_ORDER_COUNTS));
            put_levels(out, bids, asks, has_counts, |level| {
                (level.price, level.quantity, level.order_count)
            })?;
        }
        LiveMarketDataUpdate::Trade {
            side,
            price,
            quantity,
            trade_id,
            exch_ts_ms,
        } => {
            out.push(TAG_TRADE);
            out.push(
                sell(side)
                    | flag(trade_id.is_some(), TRADE_HAS_ID)
                    | flag(exch_ts_ms.is_some(), TRADE_HAS_VENUE_MS),
            );
            put_finite(out, "a trade's price", *price)?;
            put_finite(out, "a trade's quantity", *quantity)?;
            if let Some(trade_id) = trade_id {
                put_text(out, "a trade ID", trade_id)?;
            }
            if let Some(exch_ts_ms) = exch_ts_ms {
                out.extend_from_slice(&exch_ts_ms.to_le_bytes());
            }
        }
        LiveMarketDataUpdate::TimedTrade {
            side,
            price,
            quantity,
            trade_id,
            trade_ts_ns,
        } => {
            out.push(TAG_TIMED_TRADE);
            out.push(sell(side));
            put_finite(out, "a trade's price", *price)?;
            put_finite(out, "a trade's quantity", *quantity)?;
            put_text(out, "a trade ID", trade_id)?;
            out.extend_from_slice(&trade_ts_ns.to_le_bytes());
        }
        LiveMarketDataUpdate::Scalar { key, value } => {
            let value = value.filter(|value| value.is_finite());
            out.push(TAG_SCALAR);
            out.push(flag(value.is_some(), SCALAR_HAS_VALUE));
            put_text(out, "a scalar's key", key)?;
            put_u64_if(out, value.map(f64::to_bits));
        }
        // A consumer drops the message and keeps only that it ends a run of
        // deltas.
        LiveMarketDataUpdate::Status { message: _ } => out.extend_from_slice(&[TAG_STATUS, 0]),
        LiveMarketDataUpdate::RowBoundary => out.extend_from_slice(&[TAG_ROW_BOUNDARY, 0]),
    }
    Ok(())
}

/// Encodes a whole update under a typed tag if that tag gives back every one
/// of its fields, else as JSON.
fn put_whole(
    out: &mut Vec<u8>,
    ring_instrument: &InstrumentId,
    update: &MarketDataUpdate,
) -> Result<()> {
    let header = &update.header;
    if plain_header(header, ring_instrument) {
        let trade = match &update.payload {
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Binance(trade)) => {
                let said = tristate(trade.buyer_is_maker) << FIRST_TRISTATE_SHIFT;
                Some((TAG_BINANCE_TRADE, said, &trade.trade_update))
            }
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Bybit(trade)) => {
                let said = tristate(trade.block_trade) << FIRST_TRISTATE_SHIFT
                    | tristate(trade.rpi) << SECOND_TRISTATE_SHIFT;
                Some((TAG_BYBIT_TRADE, said, &trade.trade_update))
            }
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Rpi(trade)) => {
                Some((TAG_RPI_TRADE, 0, trade))
            }
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
                if let Some(has_counts) = plain_snapshot(header, snapshot) {
                    return put_recorder_snapshot(out, header, snapshot, has_counts);
                }
                None
            }
            _ => None,
        };
        if let Some((tag, said, trade)) = trade
            && plain_trade(header, trade)
        {
            put_typed_trade(out, tag, said, header, trade);
            return Ok(());
        }
    }
    let json = serde_json::to_vec(update).context("cannot serialize a whole update")?;
    out.extend_from_slice(&[TAG_UPDATE_JSON, 0]);
    put_len(out, json.len(), "a whole update is too long")?;
    out.extend_from_slice(&json);
    Ok(())
}

/// Whether the header fields that no typed tag encodes are those a decoder
/// fills in. Event type, venue time, and book content depend on the tag.
fn plain_header(header: &MarketUpdateHeader, ring_instrument: &InstrumentId) -> bool {
    header.instrument == *ring_instrument
        && header.source_exchange == SourceExchange::from_instrument(&header.instrument)
        && header.source_received_timestamp_ns.is_none()
        && header.writer_sequence.is_none()
        && header.source_sequence.is_none()
        && header.source_message_id.is_none()
}

fn plain_trade(header: &MarketUpdateHeader, trade: &TradeUpdate) -> bool {
    header.source_event_type == SourceEventType::Generic(GenericSourceEventType::PublicTrade)
        && header.book_content.is_none()
        && trade.timestamp == header.timestamp_ns
        && trade.trade_id.is_none()
        && trade.price.is_finite()
        && trade.size.is_finite()
}

/// Whether any level of the snapshot has an order count, or `None` if the
/// typed tag cannot give the snapshot back.
fn plain_snapshot(header: &MarketUpdateHeader, snapshot: &BookSnapshot) -> Option<bool> {
    recorder_event(&header.source_event_type)?;
    if snapshot.timestamp != header.timestamp_ns
        || snapshot.instrument != header.instrument
        || snapshot.curves.is_some()
    {
        return None;
    }
    let mut levels = snapshot.bids.iter().chain(&snapshot.asks);
    levels.try_fold(false, |has_counts, level| {
        let quantity = level.quantity();
        let plain = level.price.is_finite()
            && quantity.is_finite()
            && *level
                == FeedBookLevel::aggregate(level.price, quantity)
                    .with_order_count(level.order_count);
        plain.then_some(has_counts | level.order_count.is_some())
    })
}

/// Which of the two snapshot events this is: `false` for the venue's, `true`
/// for the recorder's own.
fn recorder_event(event_type: &SourceEventType) -> Option<bool> {
    match event_type {
        SourceEventType::Generic(GenericSourceEventType::BookSnapshot) => Some(false),
        SourceEventType::Generic(GenericSourceEventType::RecorderBookSnapshot) => Some(true),
        _ => None,
    }
}

fn put_typed_trade(
    out: &mut Vec<u8>,
    tag: u8,
    said: u8,
    header: &MarketUpdateHeader,
    trade: &TradeUpdate,
) {
    out.push(tag);
    out.push(
        flag(trade.side == Side::Sell, SELL)
            | flag(trade.venue_timestamp_ns.is_some(), TYPED_TRADE_HAS_VENUE_TS)
            | flag(header.venue_timestamp_ns.is_some(), HAS_HEADER_VENUE_TS)
            | said,
    );
    put_u64(out, header.timestamp_ns);
    put_u64(out, trade.price.to_bits());
    put_u64(out, trade.size.to_bits());
    put_u64_if(out, header.venue_timestamp_ns);
    put_u64_if(out, trade.venue_timestamp_ns);
}

fn put_recorder_snapshot(
    out: &mut Vec<u8>,
    header: &MarketUpdateHeader,
    snapshot: &BookSnapshot,
    has_counts: bool,
) -> Result<()> {
    out.push(TAG_RECORDER_SNAPSHOT);
    out.push(
        flag(has_counts, SNAPSHOT_HAS_ORDER_COUNTS)
            | flag(
                recorder_event(&header.source_event_type) == Some(true),
                SNAPSHOT_IS_RECORDER_EVENT,
            )
            | flag(header.venue_timestamp_ns.is_some(), HAS_HEADER_VENUE_TS)
            | flag(header.book_content.is_some(), SNAPSHOT_HAS_CONTENT),
    );
    put_u64(out, header.timestamp_ns);
    put_u64_if(out, header.venue_timestamp_ns);
    if let Some(content) = &header.book_content {
        put_content(out, content)?;
    }
    put_levels(out, &snapshot.bids, &snapshot.asks, has_counts, |level| {
        (level.price, level.quantity(), level.order_count)
    })
}

/// What every envelope of a ring shares, worked out once when a reader opens
/// the ring.
pub(super) struct RingIdentity {
    pub source: SourceExchange,
    pub instrument: InstrumentId,
    /// Every envelope's, less its sequence and times.
    meta: EnvelopeMeta,
    /// Or why it is not known, which fails every envelope with an update, as
    /// it does over NATS.
    quantity_multiplier: std::result::Result<f64, String>,
    seq_gated: bool,
    is_onchain: bool,
}

impl RingIdentity {
    pub fn new(meta: &RingMeta) -> Self {
        let instrument = ring_instrument(meta);
        let source = SourceExchange::from_instrument(&instrument);
        let quantity_multiplier = InstrumentMetadataCatalog::configured()
            .and_then(|catalog| catalog.quantity_multiplier(instrument.as_str()))
            .map_err(|error| format!("{error:#}"));
        Self {
            meta: EnvelopeMeta {
                feed_id: format!(
                    "{}.{}",
                    crate::live_publish::envelope_instrument_id(&meta.exchange, &meta.instrument),
                    meta.channel
                ),
                exchange: meta.exchange.to_ascii_uppercase(),
                instrument: instrument.clone(),
                channel: meta.channel.clone(),
                market_type: meta.market_type.clone(),
                source_sequence: None,
                publisher_sequence: None,
                publisher_session_id: Some(meta.publisher_session_id.clone()),
                event_ts_ns: None,
                received_ts_ns: None,
                normalized_ts_ns: None,
                published_ts_ns: None,
            },
            quantity_multiplier,
            seq_gated: source.trades_lead_the_book_by_sequence(),
            is_onchain: source.is_onchain(),
            source,
            instrument,
        }
    }
}

/// The instrument the envelopes of a ring are for.
pub(super) fn ring_instrument(meta: &RingMeta) -> InstrumentId {
    InstrumentId::from(
        crate::live_consume::canonical_instrument(&meta.exchange, &meta.instrument).as_str(),
    )
}

/// Reads the envelope in a frame of the ring `identity` describes.
pub(super) fn decode(payload: &[u8], identity: &RingIdentity) -> Result<ParsedEnvelope> {
    decode_with(payload, identity, |_| {})
}

/// [`decode`], calling `each_tag` with the tag of every update.
fn decode_with(
    payload: &[u8],
    identity: &RingIdentity,
    mut each_tag: impl FnMut(u8),
) -> Result<ParsedEnvelope> {
    let mut input = Input(payload);
    let publisher_sequence = input.u64()?;
    let event_ts_ns = input.u64()?;
    let received_ts_ns = input.u64()?;
    let normalized_ts_ns = input.u64()?;
    let published_ts_ns = input.u64()?;
    let source_sequence = input.i64()?;
    let env_flags = input.u16()?;
    ensure!(
        env_flags & !HAS_SOURCE_SEQ == 0,
        "unknown envelope flags {env_flags:#x}"
    );
    let row_count = input.u16()?;
    let update_count = input.u32()?;

    let mut rows = ContentRows::with_capacity(usize::from(row_count));
    for _ in 0..row_count {
        let (from, to) = (input.u32()?, input.u32()?);
        rows.push((from, to, Some(Arc::new(input.content()?))));
    }
    let mut builder = Builder {
        identity,
        timestamp_ns: received_ts_ns,
        source_sequence: (env_flags & HAS_SOURCE_SEQ != 0)
            .then_some(source_sequence)
            .and_then(|sequence| u64::try_from(sequence).ok()),
        // A recorder sends its receive time as the event time of an event the
        // venue did not time.
        venue_ts_ns: Some(event_ts_ns).filter(|ts| *ts != received_ts_ns),
        rows,
        run: Vec::new(),
        updates: Vec::new(),
        lighter_start: 0,
        raw_batch: None,
        last_raw_ts_ns: None,
    };
    for index in 0..update_count as usize {
        let [tag, flags] = input.array()?;
        each_tag(tag);
        builder.take(index, tag, flags, &mut input)?;
    }
    builder.flush_run(update_count as usize);
    builder.end_message();
    ensure!(input.0.is_empty(), "a market data frame has trailing bytes");

    let ordered_ts_ns = builder.last_raw_ts_ns;
    let meta = EnvelopeMeta {
        source_sequence: builder.source_sequence,
        publisher_sequence: Some(publisher_sequence),
        event_ts_ns: ordered_ts_ns.or(Some(event_ts_ns)),
        received_ts_ns: Some(received_ts_ns),
        normalized_ts_ns: ordered_ts_ns.or(Some(normalized_ts_ns)),
        published_ts_ns: Some(published_ts_ns),
        ..identity.meta.clone()
    };
    let updates = builder.updates;
    let Some(first) = updates.first() else {
        return Ok(ParsedEnvelope { meta, packet: None });
    };
    let first_ts = first.timestamp();
    ensure!(
        updates.iter().all(|update| update.timestamp() == first_ts),
        "market data envelope for {} mixes update timestamps",
        meta.instrument
    );
    let multiplier = identity
        .quantity_multiplier
        .as_ref()
        .map_err(|error| anyhow!("{error}"))?;
    let packet = crate::quantity_scaling::scale_packet(MarketDataPacket::new(updates), *multiplier);
    Ok(ParsedEnvelope {
        meta,
        packet: Some(packet),
    })
}

/// `(from, to, content)`, whose content the update it describes takes.
type ContentRows = SmallVec<[(u32, u32, Option<Arc<BookContent>>); 4]>;

/// Builds the updates of one envelope the way `live_consume` does: a run of
/// deltas is one level batch, and anything else ends the run.
struct Builder<'a> {
    identity: &'a RingIdentity,
    timestamp_ns: Timestamp,
    source_sequence: Option<u64>,
    venue_ts_ns: Option<Timestamp>,
    rows: ContentRows,
    run: Vec<BookUpdate>,
    updates: Vec<MarketDataUpdate>,
    /// Where the updates of the Lighter message being read start.
    lighter_start: usize,
    raw_batch: Option<RawBatch>,
    /// The time of the last trade of the last raw batch, if the envelope's
    /// time is to be read from it.
    last_raw_ts_ns: Option<u64>,
}

/// A marked message whose trades are still in the venue's own order.
struct RawBatch {
    /// Where the updates of its trades start.
    start: usize,
    /// What each trade is ordered by.
    keys: Vec<(i64, Option<TradeText>)>,
    /// Something other than a trade came after them.
    ended: bool,
}

impl Builder<'_> {
    /// Reads the update at `index`, past its tag and flags, from `input`.
    fn take(&mut self, index: usize, tag: u8, flags: u8, input: &mut Input<'_>) -> Result<()> {
        let identity = self.identity;
        let (timestamp_ns, instrument) = (self.timestamp_ns, &identity.instrument);
        let has = |flag: u8| flags & flag != 0;
        let side = if has(SELL) { Side::Sell } else { Side::Buy };
        let mut raw_key = None;
        let mut update = match tag {
            TAG_BOOK_DELTA => {
                if let Some(batch) = &mut self.raw_batch {
                    batch.ended = true;
                }
                let (price, qty_after) = (input.f64()?, input.f64()?);
                let qty_before = input.f64_if(has(DELTA_HAS_QTY_BEFORE))?.unwrap_or(0.0);
                let mut update = BookUpdate::new(timestamp_ns, side, price, qty_before, qty_after);
                if let Some(level) = input.u64_if(has(DELTA_HAS_LEVEL))? {
                    update = update.with_level(level as usize);
                }
                if self.run.is_empty() {
                    // The shortest delta takes 18 bytes.
                    self.run.reserve(1 + (input.0.len() / 18).min(256));
                }
                self.run.push(update);
                return Ok(());
            }
            // Ends a run of deltas and is nothing itself.
            TAG_STATUS | TAG_ROW_BOUNDARY => {
                self.flush_run(index);
                if identity.source == SourceExchange::Lighter {
                    self.end_message();
                } else if tag == TAG_ROW_BOUNDARY
                    && crate::trade_order::uses_raw_batches(&identity.source)
                {
                    self.end_message();
                    self.raw_batch = Some(RawBatch {
                        start: self.updates.len(),
                        keys: Vec::new(),
                        ended: false,
                    });
                } else if let Some(batch) = &mut self.raw_batch {
                    batch.ended = true;
                }
                return Ok(());
            }
            TAG_BOOK_SNAPSHOT => {
                let (bids, asks) = input.sides(has(SNAPSHOT_HAS_ORDER_COUNTS))?;
                let snapshot = BookSnapshot::new(timestamp_ns, instrument.clone(), bids, asks);
                let mut update = MarketDataUpdate::book_snapshot(snapshot);
                update.header.book_content = self.content(index, index + 1);
                self.stamp(&mut update.header, None);
                update
            }
            TAG_TRADE => {
                let (price, quantity) = (input.f64()?, input.f64()?);
                let (mut trade_id, mut core_sequence) = (None, None);
                if has(TRADE_HAS_ID) {
                    let id = input.text()?;
                    trade_id = id.parse().ok();
                    if identity.seq_gated {
                        core_sequence = crate::atlas::parse_trade_core_seq(id);
                    }
                }
                // A time before 1970 reads as one far too late, and is none.
                let venue_ts_ms = input.u64_if(has(TRADE_HAS_VENUE_MS))?;
                let trade = TradeUpdate::new(timestamp_ns, side, price, quantity)
                    .with_venue_time(venue_ts_ms.and_then(|ms| ms.checked_mul(1_000_000)))
                    .with_trade_id(trade_id);
                let mut update = MarketDataUpdate::trade_update(instrument.clone(), trade);
                self.stamp(&mut update.header, core_sequence);
                update
            }
            TAG_TIMED_TRADE => {
                let (price, quantity) = (input.f64()?, input.f64()?);
                let id = input.text()?;
                let trade_id = id.parse().ok();
                let core_sequence = if identity.seq_gated {
                    crate::atlas::parse_trade_core_seq(id)
                } else {
                    None
                };
                let id = TradeText::from_str_inline(id);
                let trade_ts_ns = input.i64()?;
                raw_key = Some((trade_ts_ns, Some(id)));
                // A time equal to the receive time stands in for one the venue
                // did not send.
                let venue_ts_ns = u64::try_from(trade_ts_ns)
                    .ok()
                    .filter(|ts| *ts != timestamp_ns);
                let trade = TradeUpdate::new(timestamp_ns, side, price, quantity)
                    .with_venue_time(venue_ts_ns)
                    .with_trade_id(trade_id);
                let mut update = MarketDataUpdate::trade_update(instrument.clone(), trade);
                update.header.venue_timestamp_ns = venue_ts_ns;
                self.stamp(&mut update.header, core_sequence);
                update
            }
            TAG_SCALAR => {
                let key = input.text()?.to_owned();
                let value = input.f64_if(has(SCALAR_HAS_VALUE))?;
                let scalar = ScalarUpdate::new(timestamp_ns, instrument.clone(), key, value);
                MarketDataUpdate::scalar_update(scalar)
            }
            TAG_BINANCE_TRADE | TAG_BYBIT_TRADE | TAG_RPI_TRADE => {
                input.typed_trade(tag, flags, side, identity)?
            }
            TAG_RECORDER_SNAPSHOT => input.recorder_snapshot(flags, identity)?,
            TAG_UPDATE_JSON => {
                let len = input.u32()? as usize;
                serde_json::from_slice(input.bytes(len)?).context("invalid MarketDataUpdate")?
            }
            other => bail!("unknown update tag {other}"),
        };
        self.flush_run(index);
        if let Some(batch) = &mut self.raw_batch {
            let is_whole = matches!(
                tag,
                TAG_UPDATE_JSON | TAG_BINANCE_TRADE | TAG_BYBIT_TRADE | TAG_RPI_TRADE
            );
            if is_whole && update.as_trade_update().is_some() {
                let header = &update.header;
                let ts = header.venue_timestamp_ns.unwrap_or(header.timestamp_ns);
                raw_key = Some((ts as i64, None));
            }
            match raw_key {
                Some(key) if !batch.ended => batch.keys.push(key),
                _ => batch.ended = true,
            }
        }
        if identity.is_onchain {
            // An on-chain recorder stamps whole updates with block time.
            update.set_timestamp(timestamp_ns);
        }
        self.updates.push(update);
        Ok(())
    }

    /// Puts the envelope's sequence, unless the update has its own, and venue
    /// time on an update of a venue that needs them.
    fn stamp(&self, header: &mut MarketUpdateHeader, sequence: Option<u64>) {
        if self.identity.seq_gated {
            header.source_sequence = sequence.or(self.source_sequence);
            header.venue_timestamp_ns = self.venue_ts_ns;
        }
    }

    /// Puts the trades of the message that ends here in the order they
    /// happened, as `live_consume` does.
    fn end_message(&mut self) {
        let source = &self.identity.source;
        if *source == SourceExchange::Lighter {
            crate::live_consume::order_lighter_trades(&mut self.updates[self.lighter_start..]);
            self.lighter_start = self.updates.len();
        }
        let Some(RawBatch { start, keys, ended }) = self.raw_batch.take() else {
            return;
        };
        let end = start + keys.len();
        let mut trades: Vec<_> = keys
            .into_iter()
            .zip(self.updates.drain(start..end))
            .collect();
        crate::trade_order::order_batch(source, &mut trades, |((ts, id), _)| (*ts, id.as_ref()));
        // As `live_consume` reads the envelope's time from these trades.
        self.last_raw_ts_ns = trades
            .last()
            .filter(|_| *source == SourceExchange::Cdc && !ended)
            .and_then(|((ts, _), _)| u64::try_from(*ts).ok());
        let trades = trades.into_iter().map(|(_, update)| update);
        self.updates.splice(start..start, trades);
    }

    /// Ends the run of deltas before the update at `end`.
    fn flush_run(&mut self, end: usize) {
        if self.run.is_empty() {
            return;
        }
        let content = self.content(end - self.run.len(), end);
        let mut update = MarketDataUpdate::multi_level_book_update(
            self.identity.instrument.clone(),
            MultiLevelBookUpdate::new(self.timestamp_ns, std::mem::take(&mut self.run)),
        );
        update.header.book_content = content;
        self.stamp(&mut update.header, None);
        self.updates.push(update);
    }

    /// The content of the updates from `from` up to `to`, if a row describes
    /// exactly those.
    fn content(&mut self, from: usize, to: usize) -> Option<Arc<BookContent>> {
        let index = self
            .rows
            .binary_search_by_key(&from, |row| row.0 as usize)
            .ok()?;
        let row = &mut self.rows[index];
        row.2.take_if(|_| row.1 as usize == to)
    }
}

const NOT_FINITE: &str = "a market data frame holds a number that is not finite";

/// The rest of a payload.
struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn bytes(&mut self, len: usize) -> Result<&[u8]> {
        self.0
            .split_off(..len)
            .ok_or_else(|| anyhow!("a market data frame is cut short"))
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (array, rest) = self
            .0
            .split_first_chunk::<N>()
            .ok_or_else(|| anyhow!("a market data frame is cut short"))?;
        self.0 = rest;
        Ok(*array)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        self.array().map(u16::from_le_bytes)
    }

    fn u32(&mut self) -> Result<u32> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64> {
        self.array().map(u64::from_le_bytes)
    }

    fn i64(&mut self) -> Result<i64> {
        self.array().map(i64::from_le_bytes)
    }

    fn f64(&mut self) -> Result<f64> {
        let value = f64::from_bits(self.u64()?);
        ensure!(value.is_finite(), NOT_FINITE);
        Ok(value)
    }

    fn text(&mut self) -> Result<&str> {
        let len = self.u16()?;
        std::str::from_utf8(self.bytes(usize::from(len))?)
            .context("a market data frame holds text that is not UTF-8")
    }

    fn u64_if(&mut self, present: bool) -> Result<Option<u64>> {
        present.then(|| self.u64()).transpose()
    }

    fn f64_if(&mut self, present: bool) -> Result<Option<f64>> {
        present.then(|| self.f64()).transpose()
    }

    fn content(&mut self) -> Result<BookContent> {
        let flags = self.u8()?;
        let known = CONTENT_FULL_SNAPSHOT | CONTENT_SYNTHETIC_IMAGE | CONTENT_DEPTH_INVALIDATION;
        ensure!(flags & !known == 0, "unknown book content flags {flags:#x}");
        let depths = (0..self.u8()?)
            .map(|_| {
                Ok(DepthStamp {
                    depth_id: self.u16()?,
                    seq: self.u64()?,
                    content_ts_ms: self.i64()?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(BookContent {
            depths,
            bid_bands: self.bands()?,
            ask_bands: self.bands()?,
            is_full_snapshot: flags & CONTENT_FULL_SNAPSHOT != 0,
            is_synthetic_image: flags & CONTENT_SYNTHETIC_IMAGE != 0,
            is_depth_invalidation: flags & CONTENT_DEPTH_INVALIDATION != 0,
        })
    }

    fn bands(&mut self) -> Result<SmallVec<[OwnerBand; 3]>> {
        (0..self.u8()?)
            .map(|_| {
                Ok(OwnerBand {
                    limit_px_bits: self.u64()?,
                    depth: self.u8()?,
                })
            })
            .collect()
    }

    fn sides(&mut self, has_counts: bool) -> Result<(Vec<FeedBookLevel>, Vec<FeedBookLevel>)> {
        let (bids, asks) = (self.u32()? as usize, self.u32()? as usize);
        Ok((
            self.levels(bids, has_counts)?,
            self.levels(asks, has_counts)?,
        ))
    }

    fn levels(&mut self, count: usize, has_counts: bool) -> Result<Vec<FeedBookLevel>> {
        // Checked before allocating.
        ensure!(
            count <= self.0.len() / LEVEL_BYTES,
            "a market data frame is cut short"
        );
        if !has_counts {
            let (levels, _) = self.bytes(count * LEVEL_BYTES)?.as_chunks::<LEVEL_BYTES>();
            let mut finite = true;
            let levels = levels.iter().map(|level| {
                let level = u128::from_le_bytes(*level);
                let price = f64::from_bits(level as u64);
                let quantity = f64::from_bits((level >> 64) as u64);
                finite &= price.is_finite() && quantity.is_finite();
                FeedBookLevel::aggregate(price, quantity)
            });
            let levels = levels.collect();
            ensure!(finite, NOT_FINITE);
            return Ok(levels);
        }
        let mut levels = Vec::with_capacity(count);
        for _ in 0..count {
            let (price, quantity) = (self.f64()?, self.f64()?);
            let counted = self.u8()? != 0;
            let order_count = counted.then(|| self.u32()).transpose()?;
            levels.push(FeedBookLevel::aggregate(price, quantity).with_order_count(order_count));
        }
        Ok(levels)
    }

    fn typed_trade(
        &mut self,
        tag: u8,
        flags: u8,
        side: Side,
        identity: &RingIdentity,
    ) -> Result<MarketDataUpdate> {
        let said = |shift: u8| match (flags >> shift) & 0b11 {
            0b00 => Ok(None),
            0b10 => Ok(Some(false)),
            0b11 => Ok(Some(true)),
            _ => Err(anyhow!("a trade's flags are not a known state")),
        };
        let timestamp_ns = self.u64()?;
        let (price, size) = (self.f64()?, self.f64()?);
        let mut header = MarketUpdateHeader::new(
            timestamp_ns,
            identity.instrument.clone(),
            SourceEventType::Generic(GenericSourceEventType::PublicTrade),
        );
        header.venue_timestamp_ns = self.u64_if(flags & HAS_HEADER_VENUE_TS != 0)?;
        let trade_update = TradeUpdate::new(timestamp_ns, side, price, size)
            .with_venue_time(self.u64_if(flags & TYPED_TRADE_HAS_VENUE_TS != 0)?);
        let trade = match tag {
            TAG_BINANCE_TRADE => PublicTradeUpdate::Binance(BinanceTradeUpdate {
                trade_update,
                buyer_is_maker: said(FIRST_TRISTATE_SHIFT)?,
            }),
            TAG_RPI_TRADE => PublicTradeUpdate::Rpi(trade_update),
            _ => PublicTradeUpdate::Bybit(BybitTradeUpdate {
                trade_update,
                block_trade: said(FIRST_TRISTATE_SHIFT)?,
                rpi: said(SECOND_TRISTATE_SHIFT)?,
            }),
        };
        Ok(MarketDataUpdate::new(
            header,
            MarketDataUpdatePayload::PublicTrade(trade),
        ))
    }

    fn recorder_snapshot(
        &mut self,
        flags: u8,
        identity: &RingIdentity,
    ) -> Result<MarketDataUpdate> {
        let timestamp_ns = self.u64()?;
        let event_type = if flags & SNAPSHOT_IS_RECORDER_EVENT != 0 {
            GenericSourceEventType::RecorderBookSnapshot
        } else {
            GenericSourceEventType::BookSnapshot
        };
        let mut header = MarketUpdateHeader::new(
            timestamp_ns,
            identity.instrument.clone(),
            SourceEventType::Generic(event_type),
        );
        header.venue_timestamp_ns = self.u64_if(flags & HAS_HEADER_VENUE_TS != 0)?;
        if flags & SNAPSHOT_HAS_CONTENT != 0 {
            header.book_content = Some(Arc::new(self.content()?));
        }
        let (bids, asks) = self.sides(flags & SNAPSHOT_HAS_ORDER_COUNTS != 0)?;
        let snapshot = BookSnapshot::new(timestamp_ns, identity.instrument.clone(), bids, asks);
        Ok(MarketDataUpdate::new(
            header,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)),
        ))
    }
}

/// The tag of each update in a payload.
#[cfg(test)]
pub(super) fn update_tags(payload: &[u8], identity: &RingIdentity) -> Result<Vec<u8>> {
    let mut tags = Vec::new();
    decode_with(payload, identity, |tag| tags.push(tag))?;
    Ok(tags)
}
