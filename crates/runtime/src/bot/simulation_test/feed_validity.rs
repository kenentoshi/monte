//! Whether the strategy may price against a feed, judged from the envelopes
//! delivered to it alone, by the rules of `docs/architecture/feed-validity.md`:
//! a feed is valid once seeded, outside a gap hold, and not crossed. Staleness
//! is not judged here.
//!
//! The book is kept only far enough to tell when it crosses. On a level venue
//! that is every level, uncrossed as the engine uncrosses it: a level update
//! batch removes the other side's levels its own resting levels cross, unless
//! they cross each other, and a trade on a venue whose trades lead its book
//! removes the levels it printed through. On an order-by-order venue, every
//! order update removes the other side's orders through it, and every trade
//! those through its price, so only a book snapshot can leave the book
//! crossed, and any order update or trade is taken to clear it (a crossing
//! deeper than the update goes unseen there).

use monte_core::{InstrumentId, Side};
use monte_engine::{BookSnapshot, MarketDataPacket, SourceExchange};
use monte_feed::{
    BookUpdate, CrossingEvidence, FeedBookLevel, LEVEL_UPDATES_TO_SEED, evidence_crosses_itself,
};
use monte_market_data::live_consume::EnvelopeMeta;
use std::collections::BTreeMap;

/// How long a sequence skip holds a feed invalid, as the live loop does.
const GAP_HOLD_NS: u64 = crate::live_feed_health::DEFAULT_FEED_GAP_HOLD_NS;

/// A packet that reveals a gap must carry a nonempty snapshot to count
/// toward recovery. A later contiguous packet can also supply a delta.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Recovery {
    Ineligible,
    SnapshotOnly,
    AnyBook,
}

pub(super) struct FeedValidity {
    exchange: SourceExchange,
    seeded: bool,
    /// A snapshot may seed the book while a gap timer still blocks trading.
    pub(super) seeded_by_snapshot: bool,
    /// Level updates since the last snapshot applied, which seed a venue
    /// that snapshots only on subscribe.
    level_updates: u32,
    crossed: bool,
    /// Publisher session and highest sequence seen by this process.
    sequence: Option<(Option<String>, u64)>,
    gap_hold_until_ns: Option<u64>,
    awaiting_book: bool,
    /// The publisher session changed and no snapshot has re-seeded the feed.
    reseeding: bool,
    /// A level venue's book; `None` on an order-by-order venue.
    levels: Option<LevelBook>,
}

impl FeedValidity {
    pub(super) fn new(instrument: &InstrumentId) -> Self {
        let exchange = SourceExchange::from_instrument(instrument);
        let levels = (!exchange.is_order_by_order()).then(LevelBook::default);
        Self {
            exchange,
            seeded: false,
            seeded_by_snapshot: false,
            level_updates: 0,
            crossed: false,
            sequence: None,
            gap_hold_until_ns: None,
            awaiting_book: false,
            reseeding: false,
            levels,
        }
    }

    /// Why the feed is invalid at `now_ns`, if it is.
    pub(super) fn invalid_reason(&self, now_ns: u64) -> Option<&'static str> {
        if !self.seeded {
            Some("unseeded")
        } else if self.awaiting_book || self.gap_hold_until_ns.is_some_and(|until| now_ns < until) {
            Some("gapped")
        } else if self.crossed {
            Some("crossed")
        } else {
            None
        }
    }

    /// Account for one envelope delivered at `now_ns`.
    pub(super) fn on_envelope(
        &mut self,
        now_ns: u64,
        meta: &EnvelopeMeta,
        packet: Option<&MarketDataPacket>,
    ) {
        let recovery = self.observe_sequence(now_ns, meta);
        let Some(packet) = packet else {
            return;
        };
        for update in packet.updates() {
            if let Some(snapshot) = update.as_book_snapshot() {
                if self.applies_snapshot(now_ns, update.is_recorder_book_snapshot()) {
                    self.apply_snapshot(snapshot);
                    if recovery != Recovery::Ineligible
                        && (!snapshot.bids.is_empty() || !snapshot.asks.is_empty())
                    {
                        self.awaiting_book = false;
                    }
                }
                continue;
            }
            if recovery == Recovery::AnyBook && update.updates_book() {
                self.awaiting_book = false;
            }
            if update.as_order_book_update().is_some() {
                // Before `as_book_update`, which also answers for an order update.
                self.crossed = false;
            } else if let Some(batch) = update.as_multi_level_book_update() {
                self.apply_level_updates(&batch.updates);
            } else if let Some(level) = update.as_book_update() {
                self.apply_level_updates(std::slice::from_ref(level));
            } else if let Some(trade) = update.as_trade_update() {
                self.apply_trade(trade.price);
            }
        }
    }

    /// A skip in the publisher sequence holds the feed invalid; a new
    /// session that does not start at 0 skips what came before it.
    fn observe_sequence(&mut self, now_ns: u64, meta: &EnvelopeMeta) -> Recovery {
        let Some(sequence) = meta.publisher_sequence else {
            return Recovery::Ineligible;
        };
        let session = meta.publisher_session_id.clone();
        let Some((last_session, last_sequence)) = &mut self.sequence else {
            self.sequence = Some((session, sequence));
            return Recovery::Ineligible;
        };
        let missing = if *last_session != session {
            *last_session = session;
            *last_sequence = sequence;
            self.reseeding = true;
            sequence
        } else if sequence <= *last_sequence {
            return Recovery::Ineligible;
        } else {
            let missing = sequence - *last_sequence - 1;
            *last_sequence = sequence;
            missing
        };
        if missing > 0 {
            self.gap_hold_until_ns = Some(now_ns.saturating_add(GAP_HOLD_NS));
            self.awaiting_book = true;
            Recovery::SnapshotOnly
        } else {
            Recovery::AnyBook
        }
    }

    /// The live loop drops a recorder snapshot once the feed is valid, unless
    /// it is the first of a new publisher session, and a venue snapshot on a
    /// seeded order-by-order feed.
    fn applies_snapshot(&mut self, now_ns: u64, from_recorder: bool) -> bool {
        if from_recorder {
            if self.reseeding {
                self.reseeding = false;
                return true;
            }
            return self.invalid_reason(now_ns).is_some();
        }
        !(self.levels.is_none() && self.seeded)
    }

    fn apply_snapshot(&mut self, snapshot: &BookSnapshot) {
        let resting = |levels: &[FeedBookLevel]| {
            levels
                .iter()
                .filter(|level| level.quantity() > 0.0)
                .map(|level| (level.price, level.quantity()))
                .collect::<Vec<_>>()
        };
        let (bids, asks) = (resting(&snapshot.bids), resting(&snapshot.asks));
        // A snapshot with no levels means the recorder lost the book.
        self.seeded = !bids.is_empty() || !asks.is_empty();
        self.seeded_by_snapshot = self.seeded;
        if self.seeded && self.levels.is_some() {
            self.reseeding = false;
        }
        self.level_updates = 0;
        match &mut self.levels {
            Some(book) => {
                *book = LevelBook::from_levels(&bids, &asks);
                self.crossed = book.is_crossed();
            }
            None => {
                let best_bid = bids.iter().map(|(price, _)| *price).reduce(f64::max);
                let best_ask = asks.iter().map(|(price, _)| *price).reduce(f64::min);
                self.crossed = matches!((best_bid, best_ask), (Some(bid), Some(ask)) if bid > ask);
            }
        }
    }

    fn apply_level_updates(&mut self, updates: &[BookUpdate]) {
        let Some(book) = &mut self.levels else {
            return;
        };
        book.apply_batch(updates);
        self.crossed = book.is_crossed();
        self.level_updates = self
            .level_updates
            .saturating_add(u32::try_from(updates.len()).unwrap_or(u32::MAX));
        if !self.exchange.feed_waits_for_a_snapshot() && self.level_updates >= LEVEL_UPDATES_TO_SEED
        {
            self.seeded = true;
        }
    }

    fn apply_trade(&mut self, price: f64) {
        match &mut self.levels {
            Some(book) if self.exchange.trades_lead_the_book() => {
                book.remove_through(CrossingEvidence::Trade { price });
                self.crossed = book.is_crossed();
            }
            Some(_) => {}
            None => self.crossed = false,
        }
    }
}

/// A level venue's resting levels by price. Prices are positive, so their
/// bit patterns sort as the prices do.
#[derive(Default)]
struct LevelBook {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
}

impl LevelBook {
    fn from_levels(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> Self {
        let side = |levels: &[(f64, f64)]| {
            levels
                .iter()
                .map(|&(price, quantity)| (price.to_bits(), quantity))
                .collect()
        };
        Self {
            bids: side(bids),
            asks: side(asks),
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut BTreeMap<u64, f64> {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    fn is_crossed(&self) -> bool {
        matches!(
            (self.bids.last_key_value(), self.asks.first_key_value()),
            (Some((bid, _)), Some((ask, _))) if f64::from_bits(*bid) > f64::from_bits(*ask)
        )
    }

    /// Apply one venue message's level updates, then remove what its own
    /// resting levels cross, unless they cross each other.
    fn apply_batch(&mut self, updates: &[BookUpdate]) {
        for update in updates {
            let side = self.side_mut(update.side);
            if update.qty_after > 0.0 {
                side.insert(update.price.to_bits(), update.qty_after);
            } else {
                side.remove(&update.price.to_bits());
            }
        }
        if !self.is_crossed() {
            return;
        }
        let evidence: Vec<_> = updates
            .iter()
            .filter(|update| {
                let side = match update.side {
                    Side::Buy => &self.bids,
                    Side::Sell => &self.asks,
                };
                side.contains_key(&update.price.to_bits())
            })
            .map(|update| CrossingEvidence::RestingOrder {
                side: update.side,
                price: update.price,
            })
            .collect();
        if evidence_crosses_itself(&evidence) {
            return;
        }
        for evidence in evidence {
            self.remove_through(evidence);
        }
    }

    fn remove_through(&mut self, evidence: CrossingEvidence) {
        for side in [Side::Buy, Side::Sell] {
            self.side_mut(side)
                .retain(|price, _| !evidence.crosses(side, f64::from_bits(*price)));
        }
    }
}
