//! Bybit's book, merged from several depths of the same venue stream.
//!
//! Bybit sends a book at fixed depths, each on its own cadence, for spot and
//! linear alike: 1 level every 10 ms, 50 every 20 ms, 200 every 100 ms and
//! 1000 every 200 ms. No one depth is both deep and fresh: 50 levels of the
//! BTCUSDT perp reach about 1.5 bps, and 1000 levels change only five times a
//! second. The recorder subscribes to several and keeps each depth's book as
//! Bybit specifies it (a snapshot, then deltas), then merges them: each price
//! comes from the most recently generated book whose window reaches it.
//!
//! - A depth's window runs from its best bid down to its lowest bid, and from
//!   its best ask up to its highest ask, and includes everything better than
//!   its best price: a fresher book saying the best bid is 100 says nothing
//!   rests above it. A side holding fewer levels than the depth is the whole
//!   side, and reaches every price.
//! - "Most recently generated" is Bybit's cross sequence `seq`, which Bybit
//!   documents for comparing depths. Arrival order is not: a 1000-level
//!   message often arrives after a shallower one generated later.
//! - Each depth keeps its own book because a truncated book deletes a level
//!   that only left its window. Applied to one shared book, as
//!   hftbacktest's fused depth does, that delete removes a level that is
//!   still resting.
//!
//! Over five minutes of BTC, ETH and MON spot and perp on 2026-10-28, depths
//! reporting the same `seq` agreed on every level they shared, and the merged
//! book's top 50 levels matched the next 1000-level message 54-85% of the
//! time, against at most 11% for the 1000-level book alone.

use crate::level_events::{Level, LevelChange};
use monte_core::Side;
use anyhow::{Result, bail};
use std::collections::BTreeMap;

/// The depths Bybit serves for spot and linear books.
pub(super) const BYBIT_DEPTHS: [u16; 4] = [1, 50, 200, 1000];

/// One depth's `orderbook` message.
pub(super) struct DepthMessage {
    pub depth: u16,
    pub snapshot: bool,
    pub seq: Option<i64>,
    pub update_id: Option<i64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

/// What a message did to the merged book.
#[derive(Debug, PartialEq)]
pub(super) enum MergedUpdate {
    /// The merged book whole: the first of a session, after a depth deeper
    /// than one restarts from a venue snapshot, and with no levels once every
    /// depth has lost its book.
    Snapshot { bids: Vec<Level>, asks: Vec<Level> },
    /// The levels whose merged quantity changed, zero for a removed level.
    /// Empty when the merged book did not change.
    Changes(Vec<LevelChange>),
}

/// The result of applying one message.
#[derive(Debug, PartialEq)]
pub(super) struct Applied {
    pub update: MergedUpdate,
    /// The message's depth skipped a delta, so its book is dropped until a
    /// new venue snapshot; the recorder resubscribes to get one.
    pub lost_delta: bool,
    /// Whether the message was applied to a synced depth book (false when
    /// dropped because the depth was unsynced or lost a delta).
    pub accepted: bool,
}

/// Aggregate levels by price. Bybit prices are positive, so ordering their
/// bit patterns orders the prices.
type Levels = BTreeMap<u64, f64>;

struct DepthBook {
    depth: u16,
    bids: Levels,
    asks: Levels,
    /// Whether the book holds a venue snapshot and every delta since.
    synced: bool,
    seq: Option<i64>,
    update_id: Option<i64>,
}

impl DepthBook {
    fn new(depth: u16) -> Self {
        Self {
            depth,
            bids: Levels::new(),
            asks: Levels::new(),
            synced: false,
            seq: None,
            update_id: None,
        }
    }

    /// The lowest bid this book vouches for, as a key: its lowest level, or
    /// every price when it holds the whole side.
    fn bid_floor(&self) -> u64 {
        match self.bids.first_key_value() {
            Some((price, _)) if self.bids.len() >= usize::from(self.depth) => *price,
            _ => 0,
        }
    }

    /// Just past the highest ask this book vouches for, as [`Self::bid_floor`].
    fn ask_ceiling(&self) -> u64 {
        match self.asks.last_key_value() {
            Some((price, _)) if self.asks.len() >= usize::from(self.depth) => *price + 1,
            _ => u64::MAX,
        }
    }

    fn side(&self, side: Side) -> &Levels {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }
}

/// The book that supplies the merged book's prices in `[lo, hi)` (as keys)
/// on one side.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Band {
    book: usize,
    lo: u64,
    hi: u64,
}

/// Which book supplies each price of the merged book, freshest book first.
/// Bands on a side never overlap, and a price in none is in no merged level.
#[derive(Default)]
struct Owners {
    bids: Vec<Band>,
    asks: Vec<Band>,
}

impl Owners {
    fn side(&self, side: Side) -> &[Band] {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }
}

/// The book whose band holds `key`.
fn owner(bands: &[Band], key: u64) -> Option<usize> {
    bands
        .iter()
        .find(|band| (band.lo..band.hi).contains(&key))
        .map(|band| band.book)
}

pub(super) struct MergedBook {
    /// One book per subscribed depth.
    books: Vec<DepthBook>,
    /// The merged book as last written.
    bids: Levels,
    asks: Levels,
    /// Whether the merged book has been written whole since it was last lost.
    started: bool,
    /// Who supplied the merged book as last written.
    owners: Owners,
}

impl MergedBook {
    pub(super) fn new(depths: &[u16]) -> Self {
        Self {
            books: depths.iter().copied().map(DepthBook::new).collect(),
            bids: Levels::new(),
            asks: Levels::new(),
            started: false,
            owners: Owners::default(),
        }
    }

    pub(super) fn apply(&mut self, message: DepthMessage) -> Result<Applied> {
        let Some(index) = self
            .books
            .iter()
            .position(|book| book.depth == message.depth)
        else {
            bail!("Bybit orderbook depth {} is not subscribed", message.depth);
        };
        let book = &mut self.books[index];
        // The prices whose level in this book the message may change.
        let mut touched_bids: Vec<u64> = message.bids.iter().map(|l| l.price.to_bits()).collect();
        let mut touched_asks: Vec<u64> = message.asks.iter().map(|l| l.price.to_bits()).collect();
        let mut lost_delta = false;
        if message.snapshot {
            touched_bids.extend(book.bids.keys());
            touched_asks.extend(book.asks.keys());
            book.bids.clear();
            book.asks.clear();
            book.synced = true;
        } else if !book.synced {
            // Deltas still arriving for a book already dropped.
            return Ok(Applied {
                update: MergedUpdate::Changes(Vec::new()),
                lost_delta: false,
                accepted: false,
            });
        } else if let (Some(previous), Some(update_id)) = (book.update_id, message.update_id)
            && update_id != previous + 1
        {
            // The book leaves the merge whole, so the change of owners
            // covers every price it supplied.
            book.bids.clear();
            book.asks.clear();
            book.synced = false;
            lost_delta = true;
        }
        let accepted = book.synced;
        if book.synced {
            for level in &message.bids {
                set_level(&mut book.bids, level.price, level.size);
            }
            for level in &message.asks {
                set_level(&mut book.asks, level.price, level.size);
            }
            book.seq = message.seq;
            book.update_id = message.update_id;
        }
        // A shallow book restarting says nothing new about the depth beyond
        // it, and depth 1 sends nothing but venue snapshots.
        let restarted = message.snapshot && message.depth > 1;
        Ok(Applied {
            update: self.merge(restarted, index, [touched_bids, touched_asks]),
            lost_delta,
            accepted,
        })
    }

    /// Drop the books of the depths `lost` names, whose connection is gone,
    /// until each has a new venue snapshot. The depths left supply the prices
    /// those did.
    pub(super) fn drop_depths(&mut self, lost: impl Fn(u16) -> bool) -> MergedUpdate {
        let mut dropped = None;
        for (index, book) in self.books.iter_mut().enumerate() {
            if book.synced && lost(book.depth) {
                *book = DepthBook::new(book.depth);
                dropped = Some(index);
            }
        }
        match dropped {
            // A dropped book leaves the merge whole, so the change of owners
            // covers every price it supplied: no price need be named.
            Some(index) => self.merge(false, index, [Vec::new(), Vec::new()]),
            None => MergedUpdate::Changes(Vec::new()),
        }
    }

    /// True once the merged book holds a synced book.
    pub(super) fn is_started(&self) -> bool {
        self.started
    }

    /// The merged book, best first on each side, as a venue snapshot lists
    /// them; `None` before it has been written whole.
    pub(super) fn image(&self) -> Option<(Vec<Level>, Vec<Level>)> {
        self.started.then(|| {
            (
                self.bids.iter().rev().map(level).collect(),
                self.asks.iter().map(level).collect(),
            )
        })
    }

    /// The `seq` of the freshest book merged in.
    pub(super) fn seq(&self) -> Option<i64> {
        self.books
            .iter()
            .filter(|book| book.synced)
            .filter_map(|book| book.seq)
            .max()
    }

    /// Who supplies each price now: each book supplies the prices its window
    /// reaches that no fresher book's does.
    fn owners(&self) -> Owners {
        let mut synced = (0..self.books.len())
            .filter(|index| self.books[*index].synced)
            .collect::<Vec<_>>();
        // Freshest first. Depths at the same `seq` agree, so which goes first
        // there only has to be fixed: the deeper one.
        synced.sort_by(|a, b| {
            let (a, b) = (&self.books[*a], &self.books[*b]);
            b.seq.cmp(&a.seq).then(b.depth.cmp(&a.depth))
        });
        let mut owners = Owners::default();
        // Bid keys at or above `bid_hi`, and ask keys below `ask_lo`, already
        // come from a fresher book.
        let (mut bid_hi, mut ask_lo) = (u64::MAX, 0);
        for index in synced {
            let book = &self.books[index];
            let bid_lo = bid_hi.min(book.bid_floor());
            if bid_lo < bid_hi {
                owners.bids.push(Band {
                    book: index,
                    lo: bid_lo,
                    hi: bid_hi,
                });
            }
            bid_hi = bid_lo;
            let ask_hi = ask_lo.max(book.ask_ceiling());
            if ask_lo < ask_hi {
                owners.asks.push(Band {
                    book: index,
                    lo: ask_lo,
                    hi: ask_hi,
                });
            }
            ask_lo = ask_hi;
        }
        owners
    }

    /// The merged side `owners` supply, built whole.
    fn rebuilt(&self, owners: &Owners, side: Side) -> Levels {
        owners
            .side(side)
            .iter()
            .flat_map(|band| {
                self.books[band.book]
                    .side(side)
                    .range(band.lo..band.hi)
                    .map(|(price, size)| (*price, *size))
            })
            .collect()
    }

    /// Merge after book `changed` changed, at most at the `touched` prices
    /// (bids, then asks). Each message changes few levels and moves few
    /// owners, so this compares only where either happened, rather than
    /// rebuilding a merged book of up to a thousand levels a side.
    fn merge(&mut self, restarted: bool, changed: usize, touched: [Vec<u64>; 2]) -> MergedUpdate {
        if self.books.iter().all(|book| !book.synced) {
            self.bids.clear();
            self.asks.clear();
            self.owners = Owners::default();
            let was_started = std::mem::take(&mut self.started);
            return if was_started {
                MergedUpdate::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                }
            } else {
                MergedUpdate::Changes(Vec::new())
            };
        }
        let owners = self.owners();
        if restarted || !self.started {
            self.started = true;
            self.bids = self.rebuilt(&owners, Side::Buy);
            self.asks = self.rebuilt(&owners, Side::Sell);
            self.owners = owners;
            let (bids, asks) = self.image().expect("just started");
            return MergedUpdate::Snapshot { bids, asks };
        }
        let mut changes = Vec::new();
        let [touched_bids, touched_asks] = touched;
        for (side, touched) in [(Side::Buy, touched_bids), (Side::Sell, touched_asks)] {
            let diffs = side_diffs(
                &self.books,
                match side {
                    Side::Buy => &self.bids,
                    Side::Sell => &self.asks,
                },
                side,
                (self.owners.side(side), owners.side(side)),
                changed,
                touched,
            );
            let merged = match side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            for &(price, size) in &diffs {
                if size > 0.0 {
                    merged.insert(price, size);
                } else {
                    merged.remove(&price);
                }
            }
            changes.extend(diffs.into_iter().map(|(price, size)| LevelChange {
                side,
                price: f64::from_bits(price),
                size,
            }));
        }
        self.owners = owners;
        MergedUpdate::Changes(changes)
    }
}

/// The levels, in price order, whose merged size changes on one `side`, zero
/// for a removed level: wherever the owner moved from `old` to `new`, and
/// at each `touched` price that `changed` supplies before and after.
fn side_diffs(
    books: &[DepthBook],
    merged: &Levels,
    side: Side,
    (old, new): (&[Band], &[Band]),
    changed: usize,
    mut touched: Vec<u64>,
) -> Vec<(u64, f64)> {
    let mut diffs = Vec::new();
    let mut bounds = old
        .iter()
        .chain(new)
        .flat_map(|band| [band.lo, band.hi])
        .collect::<Vec<_>>();
    bounds.sort_unstable();
    bounds.dedup();
    for segment in bounds.windows(2) {
        let (lo, hi) = (segment[0], segment[1]);
        let owner_now = owner(new, lo);
        if owner(old, lo) == owner_now {
            continue;
        }
        let supplied = owner_now.map(|book| books[book].side(side).range(lo..hi));
        diff_levels(
            merged.range(lo..hi),
            supplied.into_iter().flatten(),
            &mut diffs,
        );
    }
    touched.sort_unstable();
    touched.dedup();
    let book = books[changed].side(side);
    for price in touched {
        let owner_now = owner(new, price);
        if owner_now != Some(changed) || owner(old, price) != owner_now {
            // Another book's levels did not change, and a moved owner is
            // compared above.
            continue;
        }
        let (was, now) = (merged.get(&price), book.get(&price));
        if was != now {
            diffs.push((price, now.copied().unwrap_or(0.0)));
        }
    }
    diffs.sort_unstable_by_key(|(price, _)| *price);
    diffs
}

fn set_level(side: &mut Levels, price: f64, size: f64) {
    if size > 0.0 {
        side.insert(price.to_bits(), size);
    } else {
        side.remove(&price.to_bits());
    }
}

/// The levels that turn `old` into `new`, both in price order, zero for a
/// removed level.
fn diff_levels<'a>(
    old: impl Iterator<Item = (&'a u64, &'a f64)>,
    new: impl Iterator<Item = (&'a u64, &'a f64)>,
    diffs: &mut Vec<(u64, f64)>,
) {
    let mut old = old.peekable();
    let mut new = new.peekable();
    loop {
        let change = match (old.peek(), new.peek()) {
            (None, None) => break,
            (Some((old_price, _)), Some((new_price, _))) if old_price < new_price => {
                let (price, _) = old.next().unwrap();
                Some((*price, 0.0))
            }
            (Some((old_price, old_size)), Some((new_price, new_size)))
                if old_price == new_price =>
            {
                let changed = (old_size != new_size).then_some((**new_price, **new_size));
                old.next();
                new.next();
                changed
            }
            (_, Some(_)) => {
                let (price, size) = new.next().unwrap();
                Some((*price, *size))
            }
            (Some(_), None) => {
                let (price, _) = old.next().unwrap();
                Some((*price, 0.0))
            }
        };
        if let Some(change) = change {
            diffs.push(change);
        }
    }
}

fn level((price, size): (&u64, &f64)) -> Level {
    Level {
        price: f64::from_bits(*price),
        size: *size,
    }
}

#[cfg(test)]
#[path = "merged_book_tests.rs"]
mod tests;
