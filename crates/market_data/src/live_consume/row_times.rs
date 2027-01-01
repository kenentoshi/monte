//! The two optional envelope keys that say when an envelope's updates were
//! true on the venue: `book_content`, which depth supplied each price of each
//! book row and when, and `trade_ts_ms`, when each trade was matched.
//!
//! They sit beside `updates` rather than in it, so a consumer that does not
//! know them reads the same updates as before. An envelope without them, or
//! with one that does not fit its updates, decodes to updates without these
//! times and never fails: a queue estimate then waits instead of guessing.
use super::update_type;
use super::wire::{FlatUpdate, WireUpdate};
use monte_core::Timestamp;
use monte_feed::{BookContent, DepthStamp, OwnerBand};
use serde::{Deserialize, Deserializer};
use serde_json::Value as JsonValue;
use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The flag bits of a `book_content` row.
pub(crate) const FULL_SNAPSHOT: u64 = 1;
pub(crate) const SYNTHETIC_IMAGE: u64 = 1 << 1;
pub(crate) const DEPTH_INVALIDATION: u64 = 1 << 2;

/// Whether a row holds flags this consumer does not know, whose meaning it
/// could only get wrong.
pub(super) fn unknown_flags(flags: u64) -> bool {
    flags & !(FULL_SNAPSHOT | SYNTHETIC_IMAGE | DEPTH_INVALIDATION) != 0
}

/// The content of the updates from `from` up to `to`.
pub(super) struct ContentRow {
    pub from: u32,
    pub to: u32,
    /// Taken by the update it describes.
    pub content: Option<Arc<BookContent>>,
}

/// An envelope's content rows in order. Nearly every envelope has one or two.
pub(super) type ContentRows = SmallVec<[ContentRow; 8]>;

/// One entry per trade in the envelope's updates, less those that carry their
/// own `trade_ts_ns`. Those are the only ones a raw batch reorders, so the
/// order of the rest is still the publisher's.
pub(super) type TradeTimes = Vec<Option<i64>>;

static TRADE_TS_MISALIGNED: AtomicU64 = AtomicU64::new(0);

/// How many envelopes this process read whose `trade_ts_ms` did not hold one
/// time per trade. Their trades count as having no venue time.
pub fn trade_ts_misaligned_total() -> u64 {
    TRADE_TS_MISALIGNED.load(Ordering::Relaxed)
}

/// Gives each decoded update the times its envelope holds for it.
#[derive(Default)]
pub(super) struct RowTimes {
    rows: ContentRows,
    trades: TradeTimes,
    next_trade: usize,
}

impl RowTimes {
    pub(super) fn new(
        rows: Option<ContentRows>,
        trades: Option<TradeTimes>,
        updates: &[WireUpdate],
    ) -> Self {
        let trades = trades.filter(|times| {
            let aligned = times.len() == updates.iter().filter(|u| is_trade(u)).count();
            if !aligned {
                TRADE_TS_MISALIGNED.fetch_add(1, Ordering::Relaxed);
            }
            aligned
        });
        Self {
            rows: rows.unwrap_or_default(),
            trades: trades.unwrap_or_default(),
            next_trade: 0,
        }
    }

    /// The content of the book row made of the updates from `from` up to
    /// `to`, if the envelope describes exactly that row.
    pub(super) fn content(&mut self, from: usize, to: usize) -> Option<Arc<BookContent>> {
        let index = self
            .rows
            .binary_search_by_key(&from, |row| row.from as usize)
            .ok()?;
        let row = &mut self.rows[index];
        row.content.take_if(|_| row.to as usize == to)
    }

    /// The venue time of the next trade, asked for once per trade in order.
    pub(super) fn next_trade(&mut self) -> Option<Timestamp> {
        let ts_ms = self.trades.get(self.next_trade).copied().flatten();
        self.next_trade += 1;
        u64::try_from(ts_ms?).ok()?.checked_mul(1_000_000)
    }
}

fn is_trade(update: &WireUpdate) -> bool {
    match update {
        WireUpdate::Flat(FlatUpdate::Trade { trade_ts_ns, .. }) => trade_ts_ns.is_none(),
        WireUpdate::Legacy(value) => update_type(value).is_ok_and(|kind| kind == "trade"),
        WireUpdate::Flat(_) | WireUpdate::Update(_) => false,
    }
}

pub(super) fn content_row(
    (from, to, flags): (u32, u32, u64),
    depths: SmallVec<[DepthStamp; 2]>,
    bid_bands: SmallVec<[OwnerBand; 3]>,
    ask_bands: SmallVec<[OwnerBand; 3]>,
) -> ContentRow {
    ContentRow {
        from,
        to,
        content: Some(Arc::new(BookContent {
            depths,
            bid_bands,
            ask_bands,
            is_full_snapshot: flags & FULL_SNAPSHOT != 0,
            is_synthetic_image: flags & SYNTHETIC_IMAGE != 0,
            is_depth_invalidation: flags & DEPTH_INVALIDATION != 0,
        })),
    }
}

type SerdeBands = SmallVec<[(u64, u8); 3]>;
type SerdeRow = (
    u32,
    u32,
    u64,
    SmallVec<[(u16, u64, i64); 2]>,
    SerdeBands,
    SerdeBands,
);

/// `book_content` through serde. One this cannot read is as good as none.
pub(super) fn serde_content_rows<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ContentRows>, D::Error> {
    let value = JsonValue::deserialize(deserializer)?;
    let Ok(rows) = serde_json::from_value::<Vec<SerdeRow>>(value) else {
        return Ok(None);
    };
    if rows.iter().any(|row| unknown_flags(row.2)) {
        return Ok(None);
    }
    let bands = |bands: SerdeBands| {
        bands
            .into_iter()
            .map(|(limit_px_bits, depth)| OwnerBand {
                limit_px_bits,
                depth,
            })
            .collect()
    };
    Ok(Some(
        rows.into_iter()
            .map(|(from, to, flags, depths, bids, asks)| {
                let depths = depths
                    .into_iter()
                    .map(|(depth_id, seq, content_ts_ms)| DepthStamp {
                        depth_id,
                        seq,
                        content_ts_ms,
                    })
                    .collect();
                content_row((from, to, flags), depths, bands(bids), bands(asks))
            })
            .collect(),
    ))
}

/// `trade_ts_ms` through serde. One this cannot read is an empty list, which
/// fits no envelope with a trade and so is counted as misaligned.
pub(super) fn serde_trade_times<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<TradeTimes>, D::Error> {
    let value = JsonValue::deserialize(deserializer)?;
    if value.is_null() {
        return Ok(None);
    }
    Ok(Some(serde_json::from_value(value).unwrap_or_default()))
}
