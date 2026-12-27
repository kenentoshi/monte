//! Compares the two clocks Binance gives an order's entry by: the time in the
//! reply to `order.place`, and the time in the `NEW` event on the user data
//! stream.
//!
//! A queue estimate takes the first of the two to arrive as when the order
//! entered the book. A reply that is earlier than the event would let a book
//! frame from before the entry pass for one from after it, so a host watches
//! [`BinancePlaceClockDiag::place_earlier_than_stream_total`] before it relies
//! on such an estimate.
//!
//! The session's worker writes here and the host reads from another thread.
//! Only the first order of a market allocates.

use super::Category;
use serde::Serialize;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Orders of one market that can wait for their other half.
const REMEMBERED_ORDERS: usize = 256;
/// Binance allows a `clientOrderId` 36 bytes.
const KEY_BYTES: usize = 40;

/// How the entry times of one market's post-only orders compare.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct BinancePlaceClockDiag {
    /// Orders whose reply and `NEW` event both came with a time.
    pub place_vs_stream_samples: u64,
    /// Those whose reply has the earlier time.
    pub place_earlier_than_stream_total: u64,
    /// The least and the most, in milliseconds, that a reply's time was after
    /// its event's. `None` without a sample.
    pub place_vs_stream_min_ms: Option<i64>,
    pub place_vs_stream_max_ms: Option<i64>,
    /// Orders forgotten with only one of the two seen.
    pub evicted_unpaired_total: u64,
    /// Times not recorded because the `clientOrderId` was too long.
    pub oversized_key_total: u64,
}

/// Where an entry time came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EntryClock {
    PlaceReply,
    StreamNew,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ClientOrderKey {
    bytes: [u8; KEY_BYTES],
    len: u8,
}

impl ClientOrderKey {
    fn new(client_order_id: &str) -> Option<Self> {
        let mut bytes = [0; KEY_BYTES];
        bytes
            .get_mut(..client_order_id.len())?
            .copy_from_slice(client_order_id.as_bytes());
        Some(Self {
            bytes,
            len: client_order_id.len() as u8,
        })
    }
}

#[derive(Clone, Copy)]
struct Entry {
    key: ClientOrderKey,
    place_ms: Option<u64>,
    stream_ms: Option<u64>,
}

struct Market {
    category: Category,
    symbol: String,
    /// The last orders seen; `next` is the oldest once it is full.
    entries: Vec<Entry>,
    next: usize,
    diag: BinancePlaceClockDiag,
}

impl Market {
    fn new(category: Category, symbol: &str) -> Self {
        Self {
            category,
            symbol: symbol.to_owned(),
            entries: Vec::with_capacity(REMEMBERED_ORDERS),
            next: 0,
            diag: BinancePlaceClockDiag::default(),
        }
    }

    fn is(&self, category: Category, symbol: &str) -> bool {
        self.category == category && self.symbol == symbol
    }

    fn note(&mut self, clock: EntryClock, client_order_id: &str, venue_ms: u64) {
        let Some(key) = ClientOrderKey::new(client_order_id) else {
            self.diag.oversized_key_total += 1;
            return;
        };
        let index = self
            .entries
            .iter()
            .position(|entry| entry.key == key)
            .unwrap_or_else(|| self.remember(key));
        let entry = &mut self.entries[index];
        let time = match clock {
            EntryClock::PlaceReply => &mut entry.place_ms,
            EntryClock::StreamNew => &mut entry.stream_ms,
        };
        // A repeated report is not another sample.
        if time.is_some() {
            return;
        }
        *time = Some(venue_ms);
        if let (Some(place_ms), Some(stream_ms)) = (entry.place_ms, entry.stream_ms) {
            self.diag.compare(place_ms as i64 - stream_ms as i64);
        }
    }

    /// Makes room for `key`, over the oldest order if need be.
    fn remember(&mut self, key: ClientOrderKey) -> usize {
        let entry = Entry {
            key,
            place_ms: None,
            stream_ms: None,
        };
        if self.entries.len() < REMEMBERED_ORDERS {
            self.entries.push(entry);
            return self.entries.len() - 1;
        }
        let index = self.next;
        self.next = (index + 1) % REMEMBERED_ORDERS;
        let oldest = std::mem::replace(&mut self.entries[index], entry);
        let unpaired = oldest.place_ms.is_none() || oldest.stream_ms.is_none();
        self.diag.evicted_unpaired_total += u64::from(unpaired);
        index
    }
}

impl BinancePlaceClockDiag {
    fn compare(&mut self, place_after_stream_ms: i64) {
        let ms = place_after_stream_ms;
        self.place_vs_stream_samples += 1;
        self.place_earlier_than_stream_total += u64::from(ms < 0);
        self.place_vs_stream_min_ms =
            Some(self.place_vs_stream_min_ms.map_or(ms, |min| min.min(ms)));
        self.place_vs_stream_max_ms =
            Some(self.place_vs_stream_max_ms.map_or(ms, |max| max.max(ms)));
    }
}

/// One entry per market traded by this process, so a scan is short.
static MARKETS: Mutex<Vec<Market>> = Mutex::new(Vec::new());

fn markets() -> MutexGuard<'static, Vec<Market>> {
    // The counts are only read by people, so a panic elsewhere spoils nothing.
    MARKETS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Records when `clock` says a post-only order entered the book. `None` is a
/// report that came without a time.
pub(super) fn note_entry(
    category: Category,
    symbol: &str,
    clock: EntryClock,
    client_order_id: &str,
    venue_ms: Option<u64>,
) {
    let Some(venue_ms) = venue_ms.filter(|&ms| ms > 0) else {
        return;
    };
    let mut markets = markets();
    let index = markets
        .iter()
        .position(|market| market.is(category, symbol))
        .unwrap_or_else(|| {
            markets.push(Market::new(category, symbol));
            markets.len() - 1
        });
    markets[index].note(clock, client_order_id, venue_ms);
}

/// What this process has counted for one market. Spot and the perpetual of
/// the same symbol are separate.
pub fn binance_place_clock_diag(category: Category, symbol: &str) -> BinancePlaceClockDiag {
    markets()
        .iter()
        .find(|market| market.is(category, symbol))
        .map_or_else(BinancePlaceClockDiag::default, |market| market.diag)
}

#[cfg(test)]
pub fn reset_for_market(category: Category, symbol: &str) {
    markets().retain(|market| !market.is(category, symbol));
}

#[cfg(test)]
mod tests {
    use super::EntryClock::{PlaceReply, StreamNew};
    use super::*;

    #[test]
    fn a_pair_is_compared_once_whichever_half_comes_first() {
        let (category, symbol) = (Category::Perp, "DIAGPAIR");
        reset_for_market(category, symbol);
        let note = |clock, id, ms| note_entry(category, symbol, clock, id, Some(ms));
        note(PlaceReply, "a", 1_000);
        note(StreamNew, "a", 1_003);
        note(StreamNew, "b", 2_000);
        note(PlaceReply, "b", 2_005);
        note(PlaceReply, "b", 2_009);
        note_entry(category, symbol, PlaceReply, "c", None);
        note(StreamNew, "c", 3_000);
        assert_eq!(
            binance_place_clock_diag(category, symbol),
            BinancePlaceClockDiag {
                place_vs_stream_samples: 2,
                place_earlier_than_stream_total: 1,
                place_vs_stream_min_ms: Some(-3),
                place_vs_stream_max_ms: Some(5),
                evicted_unpaired_total: 0,
                oversized_key_total: 0,
            }
        );
    }

    #[test]
    fn only_an_order_forgotten_unpaired_counts_as_evicted() {
        let (category, symbol) = (Category::Perp, "DIAGEVICT");
        reset_for_market(category, symbol);
        let note = |clock, id: &str| note_entry(category, symbol, clock, id, Some(1_000));
        note(PlaceReply, "paired");
        note(StreamNew, "paired");
        note(PlaceReply, "alone");
        for order in 0..REMEMBERED_ORDERS {
            note(PlaceReply, &format!("later-{order}"));
        }
        let diag = binance_place_clock_diag(category, symbol);
        assert_eq!(diag.place_vs_stream_samples, 1);
        assert_eq!(diag.evicted_unpaired_total, 1);
        // The other half of a forgotten order pairs with nothing.
        note(StreamNew, "alone");
        let diag = binance_place_clock_diag(category, symbol);
        assert_eq!(diag.place_vs_stream_samples, 1);
        assert_eq!(diag.evicted_unpaired_total, 2);
    }

    #[test]
    fn a_client_order_id_longer_than_binance_allows_is_skipped() {
        let (category, symbol) = (Category::Spot, "DIAGLONG");
        reset_for_market(category, symbol);
        let longest = "x".repeat(KEY_BYTES);
        note_entry(category, symbol, PlaceReply, &longest, Some(1_000));
        note_entry(category, symbol, StreamNew, &longest, Some(1_000));
        let longer = "x".repeat(KEY_BYTES + 1);
        note_entry(category, symbol, PlaceReply, &longer, Some(1_000));
        let diag = binance_place_clock_diag(category, symbol);
        assert_eq!(diag.place_vs_stream_samples, 1);
        assert_eq!(diag.oversized_key_total, 1);
    }
}
