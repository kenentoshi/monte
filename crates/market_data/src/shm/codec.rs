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
use super::layout::RingMeta;
use crate::instrument_metadata::InstrumentMetadataCatalog;
use crate::live_consume::{EnvelopeMeta, ParsedEnvelope};
use crate::live_publish::{LiveBookLevel, LiveBookRow, LiveMarketDataUpdate, LiveSide};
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
use std::borrow::Borrow;

/// The bytes before the content rows.
pub(super) const ENVELOPE_HEADER_BYTES: usize = 56;
const PUBLISHED_TS_AT: usize = 32;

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

/// Appends an envelope to `out`, which the caller clears, for
/// [`stamp_published`] to put a time on. On an error, what was appended is not
/// an envelope.
pub(super) fn encode<U: Borrow<LiveMarketDataUpdate>>(
    out: &mut Vec<u8>,
    ring_instrument: &InstrumentId,
    fields: &FrameFields,
    updates: &[U],
    rows: &[LiveBookRow],
) -> Result<()> {
    let row_count = u16::try_from(rows.len()).context("too many book content rows")?;
    let update_count = u32::try_from(updates.len()).context("too many updates")?;
    let env_flags = if fields.source_sequence.is_some() {
        HAS_SOURCE_SEQ
    } else {
        0
    };
    out.reserve(ENVELOPE_HEADER_BYTES + updates.len() * 32);
    put_u64(out, fields.publisher_sequence);
    put_u64(out, fields.event_ts_ns);
    put_u64(out, fields.received_ts_ns);
    put_u64(out, fields.normalized_ts_ns);
    put_u64(out, 0);
    out.extend_from_slice(&fields.source_sequence.unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&env_flags.to_le_bytes());
    out.extend_from_slice(&row_count.to_le_bytes());
    put_u32(out, update_count);
    for row in rows {
        put_u32(
            out,
            u32::try_from(row.from).context("a book row starts too late")?,
        );
        put_u32(
            out,
            u32::try_from(row.to).context("a book row ends too late")?,
        );
        put_content(out, &row.content)?;
    }
    for update in updates {
        put_update(out, ring_instrument, update.borrow())?;
    }
    Ok(())
}

/// Says when an encoded envelope is published: last, so the time a reader
/// sees since receipt covers encoding too.
pub(super) fn stamp_published(payload: &mut [u8], published_ts_ns: u64) {
    payload[PUBLISHED_TS_AT..PUBLISHED_TS_AT + 8].copy_from_slice(&published_ts_ns.to_le_bytes());
}

/// When a payload was published, if it is long enough to say.
pub(super) fn published_ts_ns(payload: &[u8]) -> Option<u64> {
    let header = payload.get(..ENVELOPE_HEADER_BYTES)?;
    let bytes = header[PUBLISHED_TS_AT..PUBLISHED_TS_AT + 8].try_into();
    Some(u64::from_le_bytes(bytes.expect("eight bytes")))
}

/// The envelope sequence a payload holds, if it is long enough to say.
pub(super) fn publisher_sequence(payload: &[u8]) -> Option<u64> {
    let header = payload.get(..ENVELOPE_HEADER_BYTES)?;
    Some(u64::from_le_bytes(
        header[..8].try_into().expect("eight bytes"),
    ))
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_finite(out: &mut Vec<u8>, name: &str, value: f64) -> Result<()> {
    ensure!(value.is_finite(), "{name} must be finite, not {value}");
    put_u64(out, value.to_bits());
    Ok(())
}

fn put_text(out: &mut Vec<u8>, name: &str, text: &str) -> Result<()> {
    let len = u16::try_from(text.len()).with_context(|| format!("{name} is too long"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(text.as_bytes());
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

fn put_level_counts(out: &mut Vec<u8>, bids: usize, asks: usize) -> Result<()> {
    put_u32(out, u32::try_from(bids).context("too many bids")?);
    put_u32(out, u32::try_from(asks).context("too many asks")?);
    Ok(())
}

fn put_level(
    out: &mut Vec<u8>,
    price: f64,
    quantity: f64,
    has_counts: bool,
    order_count: Option<u32>,
) -> Result<()> {
    put_finite(out, "a level's price", price)?;
    put_finite(out, "a level's quantity", quantity)?;
    if has_counts {
        out.push(u8::from(order_count.is_some()));
        if let Some(order_count) = order_count {
            put_u32(out, order_count);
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
            if let Some(level) = level {
                put_u64(out, *level);
            }
        }
        LiveMarketDataUpdate::BookSnapshot { bids, asks } => {
            let has_counts = bids
                .iter()
                .chain(asks)
                .any(|level| level.order_count.is_some());
            out.push(TAG_BOOK_SNAPSHOT);
            out.push(flag(has_counts, SNAPSHOT_HAS_ORDER_COUNTS));
            put_level_counts(out, bids.len(), asks.len())?;
            for LiveBookLevel {
                price,
                quantity,
                order_count,
            } in bids.iter().chain(asks)
            {
                put_level(out, *price, *quantity, has_counts, *order_count)?;
            }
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
        LiveMarketDataUpdate::Scalar { key, value } => {
            let value = value.filter(|value| value.is_finite());
            out.push(TAG_SCALAR);
            out.push(flag(value.is_some(), SCALAR_HAS_VALUE));
            put_text(out, "a scalar's key", key)?;
            if let Some(value) = value {
                put_u64(out, value.to_bits());
            }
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
    if plain_header(&update.header, ring_instrument) {
        match &update.payload {
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Binance(trade))
                if plain_trade(&update.header, &trade.trade_update) =>
            {
                let said = tristate(trade.buyer_is_maker) << FIRST_TRISTATE_SHIFT;
                put_typed_trade(
                    out,
                    TAG_BINANCE_TRADE,
                    said,
                    &update.header,
                    &trade.trade_update,
                );
                return Ok(());
            }
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::Bybit(trade))
                if plain_trade(&update.header, &trade.trade_update) =>
            {
                let said = tristate(trade.block_trade) << FIRST_TRISTATE_SHIFT
                    | tristate(trade.rpi) << SECOND_TRISTATE_SHIFT;
                put_typed_trade(
                    out,
                    TAG_BYBIT_TRADE,
                    said,
                    &update.header,
                    &trade.trade_update,
                );
                return Ok(());
            }
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot))
                if plain_snapshot(&update.header, snapshot) =>
            {
                return put_recorder_snapshot(out, &update.header, snapshot);
            }
            _ => {}
        }
    }
    let json = serde_json::to_vec(update).context("cannot serialize a whole update")?;
    out.push(TAG_UPDATE_JSON);
    out.push(0);
    put_u32(
        out,
        u32::try_from(json.len()).context("a whole update is too long")?,
    );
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

fn plain_snapshot(header: &MarketUpdateHeader, snapshot: &BookSnapshot) -> bool {
    recorder_event(&header.source_event_type).is_some()
        && snapshot.timestamp == header.timestamp_ns
        && snapshot.instrument == header.instrument
        && snapshot.curves.is_none()
        && snapshot.bids.iter().chain(&snapshot.asks).all(|level| {
            let quantity = level.quantity();
            level.price.is_finite()
                && quantity.is_finite()
                && *level
                    == FeedBookLevel::aggregate(level.price, quantity)
                        .with_order_count(level.order_count)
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
    if let Some(venue_ts_ns) = header.venue_timestamp_ns {
        put_u64(out, venue_ts_ns);
    }
    if let Some(venue_ts_ns) = trade.venue_timestamp_ns {
        put_u64(out, venue_ts_ns);
    }
}

fn put_recorder_snapshot(
    out: &mut Vec<u8>,
    header: &MarketUpdateHeader,
    snapshot: &BookSnapshot,
) -> Result<()> {
    let levels = || snapshot.bids.iter().chain(&snapshot.asks);
    let has_counts = levels().any(|level| level.order_count.is_some());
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
    if let Some(venue_ts_ns) = header.venue_timestamp_ns {
        put_u64(out, venue_ts_ns);
    }
    if let Some(content) = &header.book_content {
        put_content(out, content)?;
    }
    put_level_counts(out, snapshot.bids.len(), snapshot.asks.len())?;
    for level in levels() {
        put_level(
            out,
            level.price,
            level.quantity(),
            has_counts,
            level.order_count,
        )?;
    }
    Ok(())
}

/// What every envelope of a ring shares, worked out once when a reader opens
/// the ring.
pub(super) struct RingIdentity {
    pub instrument: InstrumentId,
    exchange: String,
    feed_id: String,
    channel: String,
    market_type: Option<String>,
    publisher_session_id: String,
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
            exchange: meta.exchange.to_ascii_uppercase(),
            feed_id: format!(
                "{}.{}",
                crate::live_publish::envelope_instrument_id(&meta.exchange, &meta.instrument),
                meta.channel
            ),
            channel: meta.channel.clone(),
            market_type: meta.market_type.clone(),
            publisher_session_id: meta.publisher_session_id.clone(),
            quantity_multiplier,
            seq_gated: source.trades_lead_the_book_by_sequence(),
            is_onchain: source.is_onchain(),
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
        rows.push((from, to, Some(Box::new(input.content()?))));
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
    };
    for index in 0..update_count {
        builder.take(index as usize, input.update(identity)?, input.0.len());
    }
    builder.flush_run(update_count as usize);
    ensure!(input.0.is_empty(), "a market data frame has trailing bytes");

    let meta = EnvelopeMeta {
        feed_id: identity.feed_id.clone(),
        exchange: identity.exchange.clone(),
        instrument: identity.instrument.clone(),
        channel: identity.channel.clone(),
        market_type: identity.market_type.clone(),
        publisher_sequence: Some(publisher_sequence),
        publisher_session_id: Some(identity.publisher_session_id.clone()),
        event_ts_ns: Some(event_ts_ns),
        received_ts_ns: Some(received_ts_ns),
        normalized_ts_ns: Some(normalized_ts_ns),
        published_ts_ns: Some(published_ts_ns),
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
type ContentRows = SmallVec<[(u32, u32, Option<Box<BookContent>>); 4]>;

/// One decoded update, before the envelope's own times are put on it.
enum Item {
    Delta {
        side: Side,
        price: f64,
        qty_before: Option<f64>,
        qty_after: f64,
        level: Option<u64>,
    },
    Snapshot {
        bids: Vec<FeedBookLevel>,
        asks: Vec<FeedBookLevel>,
    },
    Trade {
        side: Side,
        price: f64,
        quantity: f64,
        trade_id: Option<u64>,
        /// The core sequence in an Atlas trade ID.
        core_sequence: Option<u64>,
        venue_ts_ns: Option<Timestamp>,
    },
    Scalar {
        key: String,
        value: Option<f64>,
    },
    /// Ends a run of deltas and is nothing itself.
    Boundary,
    Whole(Box<MarketDataUpdate>),
}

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
}

impl Builder<'_> {
    /// Takes the update at `index`, with `bytes_left` of the frame after it.
    fn take(&mut self, index: usize, item: Item, bytes_left: usize) {
        let timestamp_ns = self.timestamp_ns;
        let instrument = &self.identity.instrument;
        let mut update = match item {
            Item::Delta {
                side,
                price,
                qty_before,
                qty_after,
                level,
            } => {
                let mut update = BookUpdate::new(
                    timestamp_ns,
                    side,
                    price,
                    qty_before.unwrap_or(0.0),
                    qty_after,
                );
                if let Some(level) = level {
                    update = update.with_level(level as usize);
                }
                if self.run.is_empty() {
                    // The shortest delta takes 18 bytes.
                    self.run.reserve_exact(1 + (bytes_left / 18).min(256));
                }
                self.run.push(update);
                return;
            }
            Item::Boundary => return self.flush_run(index),
            Item::Snapshot { bids, asks } => {
                let mut update = MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp_ns,
                    instrument.clone(),
                    bids,
                    asks,
                ));
                update.header.book_content = self.content(index, index + 1);
                if self.identity.seq_gated {
                    update.header.source_sequence = self.source_sequence;
                    update.header.venue_timestamp_ns = self.venue_ts_ns;
                }
                update
            }
            Item::Trade {
                side,
                price,
                quantity,
                trade_id,
                core_sequence,
                venue_ts_ns,
            } => {
                let mut update = MarketDataUpdate::trade_update(
                    instrument.clone(),
                    TradeUpdate::new(timestamp_ns, side, price, quantity)
                        .with_venue_time(venue_ts_ns)
                        .with_trade_id(trade_id),
                );
                if self.identity.seq_gated {
                    update.header.source_sequence = core_sequence.or(self.source_sequence);
                    update.header.venue_timestamp_ns = self.venue_ts_ns;
                }
                update
            }
            Item::Scalar { key, value } => MarketDataUpdate::scalar_update(ScalarUpdate::new(
                timestamp_ns,
                instrument.clone(),
                key,
                value,
            )),
            Item::Whole(update) => *update,
        };
        self.flush_run(index);
        if self.identity.is_onchain {
            // An on-chain recorder stamps whole updates with block time.
            update.set_timestamp(timestamp_ns);
        }
        self.updates.push(update);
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
        if self.identity.seq_gated {
            update.header.source_sequence = self.source_sequence;
            update.header.venue_timestamp_ns = self.venue_ts_ns;
        }
        self.updates.push(update);
    }

    /// The content of the updates from `from` up to `to`, if a row describes
    /// exactly those.
    fn content(&mut self, from: usize, to: usize) -> Option<Box<BookContent>> {
        let index = self
            .rows
            .binary_search_by_key(&from, |row| row.0 as usize)
            .ok()?;
        let row = &mut self.rows[index];
        row.2.take_if(|_| row.1 as usize == to)
    }
}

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
        ensure!(
            value.is_finite(),
            "a market data frame holds a number that is not finite"
        );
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

    fn bands(&mut self) -> Result<SmallVec<[OwnerBand; 2]>> {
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
        // Checked before allocating: a level takes at least 16 bytes.
        ensure!(
            count <= self.0.len() / 16,
            "a market data frame is cut short"
        );
        let mut levels = Vec::with_capacity(count);
        for _ in 0..count {
            let (price, quantity) = (self.f64()?, self.f64()?);
            let order_count = match has_counts && self.u8()? != 0 {
                true => Some(self.u32()?),
                false => None,
            };
            levels.push(FeedBookLevel::aggregate(price, quantity).with_order_count(order_count));
        }
        Ok(levels)
    }

    fn update(&mut self, identity: &RingIdentity) -> Result<Item> {
        let [tag, flags] = self.array()?;
        let side = if flags & SELL != 0 {
            Side::Sell
        } else {
            Side::Buy
        };
        Ok(match tag {
            TAG_BOOK_DELTA => Item::Delta {
                side,
                price: self.f64()?,
                qty_after: self.f64()?,
                qty_before: (flags & DELTA_HAS_QTY_BEFORE != 0)
                    .then(|| self.f64())
                    .transpose()?,
                level: self.u64_if(flags & DELTA_HAS_LEVEL != 0)?,
            },
            TAG_BOOK_SNAPSHOT => {
                let (bids, asks) = self.sides(flags & SNAPSHOT_HAS_ORDER_COUNTS != 0)?;
                Item::Snapshot { bids, asks }
            }
            TAG_TRADE => {
                let (price, quantity) = (self.f64()?, self.f64()?);
                let (trade_id, core_sequence) = if flags & TRADE_HAS_ID != 0 {
                    let id = self.text()?;
                    let core_sequence = identity
                        .seq_gated
                        .then(|| crate::atlas::parse_trade_core_seq(id))
                        .flatten();
                    (id.parse().ok(), core_sequence)
                } else {
                    (None, None)
                };
                let venue_ts_ns = if flags & TRADE_HAS_VENUE_MS != 0 {
                    u64::try_from(self.i64()?)
                        .ok()
                        .and_then(|ms| ms.checked_mul(1_000_000))
                } else {
                    None
                };
                Item::Trade {
                    side,
                    price,
                    quantity,
                    trade_id,
                    core_sequence,
                    venue_ts_ns,
                }
            }
            TAG_SCALAR => Item::Scalar {
                key: self.text()?.to_owned(),
                value: (flags & SCALAR_HAS_VALUE != 0)
                    .then(|| self.f64())
                    .transpose()?,
            },
            TAG_STATUS | TAG_ROW_BOUNDARY => Item::Boundary,
            TAG_BINANCE_TRADE | TAG_BYBIT_TRADE => {
                Item::Whole(Box::new(self.typed_trade(tag, flags, side, identity)?))
            }
            TAG_RECORDER_SNAPSHOT => {
                Item::Whole(Box::new(self.recorder_snapshot(flags, identity)?))
            }
            TAG_UPDATE_JSON => {
                let len = self.u32()? as usize;
                let update =
                    serde_json::from_slice(self.bytes(len)?).context("invalid MarketDataUpdate")?;
                Item::Whole(update)
            }
            other => bail!("unknown update tag {other}"),
        })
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
        let trade = if tag == TAG_BINANCE_TRADE {
            PublicTradeUpdate::Binance(BinanceTradeUpdate {
                trade_update,
                buyer_is_maker: said(FIRST_TRISTATE_SHIFT)?,
            })
        } else {
            PublicTradeUpdate::Bybit(BybitTradeUpdate {
                trade_update,
                block_trade: said(FIRST_TRISTATE_SHIFT)?,
                rpi: said(SECOND_TRISTATE_SHIFT)?,
            })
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
            header.book_content = Some(Box::new(self.content()?));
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
    let mut input = Input(&payload[ENVELOPE_HEADER_BYTES..]);
    let row_count = u16::from_le_bytes([payload[50], payload[51]]);
    for _ in 0..row_count {
        input.u64()?;
        input.content()?;
    }
    let mut tags = Vec::new();
    while let Some(&tag) = input.0.first() {
        tags.push(tag);
        input.update(identity)?;
    }
    Ok(tags)
}
