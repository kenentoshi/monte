//! Per-packet book-truth oracle for the live-bot simulation.
//!
//! After every packet applied by `LiveRuntime`, every valid feed in the
//! strategy's `MarketDataEngine` must match the retained public book at
//! that packet's source timestamp (including trade impact on leading-trade
//! venues), with strictly ordered, positive, finite, uncrossed levels.

use super::feed::BookFaults;
use super::market::{Book, MarketEvent, MarketEventKind};
use monte_core::{InstrumentId, Side};
use monte_engine::{MarketDataEngine, MarketDataPacket};
use monte_feed::{DEFAULT_MAX_BOOK_DEPTH_BPS, FeedBookLevel, SourceExchange};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const PRICE_TOLERANCE: f64 = 1e-12;
/// Matches `TRADE_IMPACT_QTY_EPSILON` in `monte_feed`.
const QTY_TOLERANCE: f64 = 1e-9;

/// Precomputed un-faulted book truth for every instrument and market event.
#[derive(Default)]
pub(super) struct BookTruthOracle {
    /// Per instrument: `(at_ns, is_trade)` -> expected book after that event.
    truth: BTreeMap<InstrumentId, BTreeMap<(u64, bool), Book>>,
    /// Key into `truth[inst]` for the last packet applied in the current process.
    last_expected: BTreeMap<InstrumentId, (u64, bool)>,
    /// Last expected book after depth trimming on capped venues.
    retained: BTreeMap<InstrumentId, Book>,
    /// Queued packet verified once `StrategyRunner` finishes applying it.
    pending: Option<(InstrumentId, u64, bool, bool)>,
    faults: BookFaults,
    /// Stateful instruments whose book diverged due to a synthetic drop/garble,
    /// an injected crossed fault on an incremental stream, or a mid-stream
    /// restart without a snapshot; cleared on the next clean full snapshot.
    tainted_until_snapshot: BTreeSet<InstrumentId>,
    process: usize,
    violations: Vec<String>,
}

impl BookTruthOracle {
    pub(super) fn new(market: &[MarketEvent], faults: BookFaults) -> Self {
        let mut truth: BTreeMap<InstrumentId, BTreeMap<(u64, bool), Book>> = BTreeMap::new();
        for event in market {
            let instrument = InstrumentId::from(AsRef::<str>::as_ref(&event.instrument));
            let exchange = SourceExchange::from_instrument(&instrument);
            let timeline = truth.entry(instrument.clone()).or_default();
            let (is_trade, book) = match &event.kind {
                MarketEventKind::Book(book) => (false, book.clone()),
                MarketEventKind::Trade {
                    side,
                    price,
                    quantity,
                    ..
                } => {
                    let mut book = timeline.values().next_back().cloned().unwrap_or(Book {
                        bids: Vec::new(),
                        asks: Vec::new(),
                    });
                    if exchange.trades_lead_the_book()
                        || super::market::reports_maker_fill(&exchange)
                    {
                        apply_trade_impact(&mut book, *side, *price, *quantity);
                    }
                    (true, book)
                }
            };
            timeline.insert((event.at_ns, is_trade), book);
        }
        Self {
            truth,
            faults,
            ..Self::default()
        }
    }

    pub(super) fn begin_process(&mut self, process: usize) {
        self.process = process;
        self.last_expected.clear();
        self.retained.clear();
        self.tainted_until_snapshot.clear();
        // Even the first process can miss the initial image. Subscribe-only
        // feeds may seed from deltas without seeing all unchanged levels.
        for inst in &self.faults.stateful {
            if !SourceExchange::from_instrument(inst).feed_waits_for_a_snapshot() {
                self.tainted_until_snapshot.insert(inst.clone());
            }
        }
        self.pending = None;
    }

    pub(super) fn violations(&self) -> &[String] {
        &self.violations
    }

    /// Save just the event key before the runner consumes the packet.
    pub(super) fn before_packet(&mut self, packet: &MarketDataPacket) {
        assert!(self.pending.is_none(), "previous packet was never checked");
        let is_trade = packet
            .updates()
            .iter()
            .any(|u| u.as_trade_update().is_some());
        let is_snapshot = packet
            .updates()
            .iter()
            .any(|u| u.as_book_snapshot().is_some());
        self.pending = Some((
            packet.instrument().clone(),
            packet.timestamp(),
            is_trade,
            is_snapshot,
        ));
    }

    pub(super) fn after_packet(&mut self, market_data: &MarketDataEngine) {
        let (instrument, packet_ts, is_trade, is_snapshot) = self
            .pending
            .take()
            .expect("packet queued before application");
        let Some(matched) = self
            .truth
            .get(&instrument)
            .and_then(|timeline| timeline.range(..=(packet_ts, is_trade)).next_back())
            .map(|(&key, _)| key)
        else {
            self.violations.push(format!(
                "process {} {instrument}@{packet_ts} (trade={is_trade}): no market truth entry",
                self.process
            ));
            return;
        };
        let is_crossed_fault = self
            .faults
            .crossed
            .contains(&(instrument.clone(), packet_ts));
        let previous = self.last_expected.insert(instrument.clone(), matched);
        if let Some(previous) = previous
            && let Some(lost) = self.faults.lost_stateful.get(&instrument)
            && lost
                .iter()
                .any(|&event| event > previous && event < matched)
        {
            self.tainted_until_snapshot.insert(instrument.clone());
        }
        if !is_trade {
            if is_crossed_fault && self.faults.stateful.contains(&instrument) {
                self.tainted_until_snapshot.insert(instrument.clone());
            }
            if is_snapshot && !is_crossed_fault {
                self.tainted_until_snapshot.remove(&instrument);
            }
        }
        if SourceExchange::from_instrument(&instrument).caps_book_depth() {
            let timeline = &self.truth[&instrument];
            let mut expected = timeline[&matched].clone();
            if !is_snapshot && let Some(previous) = previous {
                let full = &timeline[&previous];
                let kept = &self.retained[&instrument];
                // The recorder republishes a leading trade's affected touch
                // even when the next book keeps the exact post-trade size.
                let before_trade = previous.1.then(|| &timeline[&(previous.0, false)]);
                keep_updates(
                    &mut expected.bids,
                    &full.bids,
                    &kept.bids,
                    true,
                    is_trade,
                    before_trade.and_then(|b| b.bids.first()),
                );
                keep_updates(
                    &mut expected.asks,
                    &full.asks,
                    &kept.asks,
                    false,
                    is_trade,
                    before_trade.and_then(|b| b.asks.first()),
                );
            }
            if !is_trade {
                trim_to_depth(&mut expected);
            }
            self.retained.insert(instrument.clone(), expected);
        }

        for (inst, feed) in market_data.feeds.iter() {
            if !market_data.feed_is_valid(inst) {
                continue;
            }
            let (bids, asks) = (feed.buy_book().levels(), feed.sell_book().levels());
            if let (Some(bid), Some(ask)) = (bids.front(), asks.front())
                && bid.price > ask.price
            {
                self.violations.push(format!(
                    "process {} {inst} valid at {instrument}@{packet_ts}: crossed {} > {}",
                    self.process, bid.price, ask.price
                ));
                continue;
            }
            for (side, actual, descending) in [("bids", bids, true), ("asks", asks, false)] {
                if let Some(err) = check_side_structure(side, actual, descending) {
                    self.violations.push(format!(
                        "process {} {inst} valid at {instrument}@{packet_ts}: {err}",
                        self.process
                    ));
                }
            }
            let Some(&expected_key) = self.last_expected.get(inst) else {
                self.violations.push(format!(
                    "process {} {inst} valid at {instrument}@{packet_ts} before any packet applied",
                    self.process
                ));
                continue;
            };
            if self.tainted_until_snapshot.contains(inst)
                || self
                    .faults
                    .crossed
                    .contains(&(inst.clone(), expected_key.0))
            {
                continue;
            }
            let expected = self
                .retained
                .get(inst)
                .unwrap_or_else(|| &self.truth[inst][&expected_key]);
            for (side, actual, want) in [
                ("bids", bids, expected.bids.as_slice()),
                ("asks", asks, expected.asks.as_slice()),
            ] {
                if let Some(err) = check_side_values(side, actual, want) {
                    self.violations.push(format!(
                        "process {} {inst} (book@{}, trigger {instrument}@{packet_ts} trade={is_trade}): {err}",
                        self.process, expected_key.0
                    ));
                }
            }
        }
    }
}

/// A delta can restore a trimmed price only when its quantity changes or
/// the price is newly listed. Derive those changes from the market, without
/// using the encoder's output as the expected book.
fn keep_updates(
    next: &mut Vec<(f64, f64)>,
    previous: &[(f64, f64)],
    kept: &[(f64, f64)],
    descending: bool,
    is_trade: bool,
    before_trade: Option<&(f64, f64)>,
) {
    if previous.len() == kept.len() {
        return;
    }
    let refreshed = before_trade.filter(|level| Some(*level) != previous.first());
    let price_key = |price: f64| if descending { -price } else { price };
    let mut old = previous.iter().peekable();
    let mut retained = kept.iter().peekable();
    next.retain(|level| {
        let price = price_key(level.0);
        while old.next_if(|l| price_key(l.0) < price).is_some() {}
        while retained.next_if(|l| price_key(l.0) < price).is_some() {}
        // A trade can remove or reduce a retained level, never add one.
        retained.peek().is_some_and(|l| l.0 == level.0)
            || (!is_trade
                && (old.peek() != Some(&level) || refreshed.is_some_and(|l| l.0 == level.0)))
    });
}

/// Simulation feeds use the default depth policy.
fn trim_to_depth(book: &mut Book) {
    // A capped feed keeps at least the nearest 20 levels on each side.
    const MIN_RETAINED_LEVELS: usize = 20;
    let (Some(&(bid, _)), Some(&(ask, _))) = (book.bids.first(), book.asks.first()) else {
        return;
    };
    let midpoint = (bid + ask) / 2.0;
    if bid > ask || !midpoint.is_finite() || midpoint <= 0.0 {
        return;
    }
    for side in [&mut book.bids, &mut book.asks] {
        if let Some(first_outside) = side.iter().position(|&(price, _)| {
            (price - midpoint).abs() / midpoint * 10_000.0 > DEFAULT_MAX_BOOK_DEPTH_BPS
        }) {
            side.truncate(first_outside.max(MIN_RETAINED_LEVELS));
        }
    }
}

fn apply_trade_impact(book: &mut Book, aggressor_side: Side, price: f64, size: f64) {
    if size <= 0.0 {
        return;
    }
    book.bids.retain(|(p, _)| *p <= price);
    book.asks.retain(|(p, _)| *p >= price);

    let levels = match aggressor_side {
        Side::Buy => &mut book.asks,
        Side::Sell => &mut book.bids,
    };
    if let Some(i) = levels
        .iter()
        .position(|(p, _)| (*p - price).abs() <= PRICE_TOLERANCE)
    {
        let remaining = levels[i].1 - size;
        if remaining <= QTY_TOLERANCE {
            levels.remove(i);
        } else {
            levels[i].1 = remaining;
        }
    }
}

fn check_side_structure(
    side: &str,
    actual: &VecDeque<FeedBookLevel>,
    descending: bool,
) -> Option<String> {
    let mut prev = None::<f64>;
    for (idx, level) in actual.iter().enumerate() {
        let (p, q) = (level.price, level.quantity());
        if !p.is_finite() || p <= 0.0 || !q.is_finite() || q <= 0.0 {
            return Some(format!("{side}[{idx}] non-positive/non-finite ({p}, {q})"));
        }
        if let Some(last) = prev
            && (if descending { last <= p } else { last >= p })
        {
            return Some(format!("{side} out of order: {last} vs {p}"));
        }
        prev = Some(p);
    }
    None
}

fn check_side_values(
    side: &str,
    actual: &VecDeque<FeedBookLevel>,
    expected: &[(f64, f64)],
) -> Option<String> {
    if actual.len() != expected.len() {
        let pairs: Vec<_> = actual.iter().map(|l| (l.price, l.quantity())).collect();
        return Some(format!(
            "{side} level count {} != expected {}: actual={pairs:?} expected={expected:?}",
            actual.len(),
            expected.len()
        ));
    }
    for (idx, (level, &(ep, eq))) in actual.iter().zip(expected).enumerate() {
        let (ap, aq) = (level.price, level.quantity());
        if (ap - ep).abs() > PRICE_TOLERANCE || (aq - eq).abs() > QTY_TOLERANCE {
            return Some(format!(
                "{side}[{idx}] mismatch: actual=({ap}, {aq}) expected=({ep}, {eq})"
            ));
        }
    }
    None
}
