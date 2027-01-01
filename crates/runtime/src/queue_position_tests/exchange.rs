//! A venue that matches by price and then time, order by order, and records
//! what it would have sent. It is the truth the tracker is judged by, so it
//! shares no code with what it judges.
//!
//! Prices are whole ticks and quantities whole steps. On both sides a higher
//! `rank` is a better price, so one set of rules covers both.

use monte_core::Side;
use std::collections::{BTreeMap, VecDeque};

/// Levels a `books50` frame covers.
pub const DEPTH: usize = 50;
const OURS: u32 = 0;

struct Resting {
    id: u32,
    qty: i64,
}

#[derive(Default)]
struct BookSide(BTreeMap<i64, VecDeque<Resting>>);

impl BookSide {
    fn best(&self) -> Option<i64> {
        self.0.last_key_value().map(|(rank, _)| *rank)
    }

    fn qty(&self, rank: i64) -> i64 {
        self.0
            .get(&rank)
            .map_or(0, |queue| queue.iter().map(|order| order.qty).sum())
    }

    /// Whether someone else rests at a level other than `rank`.
    fn has_others_beyond(&self, rank: i64) -> bool {
        self.0
            .iter()
            .any(|(at, queue)| *at != rank && queue.iter().any(|order| order.id != OURS))
    }

    fn top(&self, levels: usize) -> Vec<(i64, i64)> {
        self.0
            .iter()
            .rev()
            .take(levels)
            .map(|(rank, queue)| (*rank, queue.iter().map(|order| order.qty).sum()))
            .collect()
    }
}

fn rank(side: Side, tick: i64) -> i64 {
    match side {
        Side::Buy => tick,
        Side::Sell => -tick,
    }
}

/// `(tick, quantity)` levels, best first.
pub type Levels = Vec<(i64, i64)>;

pub struct BestFrame {
    pub ms: i64,
    pub seq: i64,
    pub bid: (i64, i64),
    pub ask: (i64, i64),
}

/// The top of the book at `ms`, and how it differs from the frame before it.
pub struct DeepFrame {
    pub ms: i64,
    pub previous_seq: i64,
    pub seq: i64,
    pub bids: Levels,
    pub asks: Levels,
    pub bid_changes: Levels,
    pub ask_changes: Levels,
}

#[derive(Clone, Copy)]
pub struct Trade {
    pub ms: i64,
    pub id: u64,
    pub aggressor: Side,
    pub tick: i64,
    pub qty: i64,
}

/// What the private stream says of our order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Report {
    Accepted,
    Rejected,
    Filled { qty: i64 },
    Amended { number: usize },
    AmendRejected { number: usize },
    Canceled,
    CancelRejected,
}

/// What we ask of the venue.
#[derive(Clone, Copy, Debug)]
pub enum Request {
    Submit {
        tick: i64,
        qty: i64,
    },
    /// `qty` is the order's whole size, filled part included.
    Amend {
        number: usize,
        tick: i64,
        qty: i64,
        keeps_queue: bool,
    },
    Cancel,
}

pub struct Venue {
    bids: BookSide,
    asks: BookSide,
    next_id: u32,
    pub now_ms: i64,
    seq: i64,
    trade_id: u64,
    our_side: Side,
    /// Tick of our resting order, how much of it traded, and its size.
    our_tick: Option<i64>,
    our_filled: i64,
    our_size: i64,
    /// An amendment sent on top of a refused one is refused too.
    refused: bool,
    pub best_frames: Vec<BestFrame>,
    pub deep_frames: Vec<DeepFrame>,
    pub trades: Vec<Trade>,
    pub reports: Vec<(i64, Report)>,
    /// The quantity ahead of our order after each event, `None` while it is
    /// not on the book.
    pub ahead: Vec<(i64, Option<i64>)>,
    /// Each time our order joined the back of a level: when, at what tick,
    /// and behind how much.
    pub entries: Vec<(i64, i64, i64)>,
}

impl Venue {
    pub fn new(our_side: Side, seq: i64, trade_id: u64) -> Self {
        Self {
            bids: BookSide::default(),
            asks: BookSide::default(),
            next_id: OURS + 1,
            now_ms: 0,
            seq,
            trade_id,
            our_side,
            our_tick: None,
            our_filled: 0,
            our_size: 0,
            refused: false,
            best_frames: Vec::new(),
            deep_frames: Vec::new(),
            trades: Vec::new(),
            reports: Vec::new(),
            ahead: Vec::new(),
            entries: Vec::new(),
        }
    }

    fn side(&self, side: Side) -> &BookSide {
        match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut BookSide {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    pub fn best(&self, side: Side) -> Option<i64> {
        self.side(side).best().map(|best| rank(side, best))
    }

    pub fn our_tick(&self) -> Option<i64> {
        self.our_tick
    }

    /// The size our order rests with, its filled part included.
    pub fn our_size(&self) -> i64 {
        self.our_size
    }

    pub fn is_ours_open(&self) -> bool {
        self.our_tick.is_some()
    }

    /// The quantity ahead of our order at the end of millisecond `ms`:
    /// `None` before it first rested, `Some(None)` while it does not.
    pub fn ahead_at(&self, ms: i64) -> Option<Option<i64>> {
        let after = self.ahead.partition_point(|(at, _)| *at <= ms);
        Some(self.ahead[after.checked_sub(1)?].1)
    }

    fn crosses(&self, side: Side, tick: i64) -> bool {
        let opposite = other(side);
        self.best(opposite).is_some_and(|best| match side {
            Side::Buy => tick >= best,
            Side::Sell => tick <= best,
        })
    }

    fn rest(&mut self, side: Side, tick: i64, id: u32, qty: i64) {
        self.side_mut(side)
            .0
            .entry(rank(side, tick))
            .or_default()
            .push_back(Resting { id, qty });
    }

    fn enter(&mut self, tick: i64, qty: i64) {
        let side = self.our_side;
        let ahead = self.side(side).qty(rank(side, tick));
        self.entries.push((self.now_ms, tick, ahead));
        self.our_tick = Some(tick);
        self.rest(side, tick, OURS, qty);
    }

    /// Someone else's order joins the back of its level, unless it would
    /// trade.
    pub fn join(&mut self, side: Side, tick: i64, qty: i64) {
        if !self.crosses(side, tick) {
            let id = self.next_id;
            self.next_id += 1;
            self.rest(side, tick, id, qty);
        }
    }

    /// Someone takes up to `qty` from the best levels against `aggressor`,
    /// no further than `limit` levels.
    pub fn take(&mut self, aggressor: Side, mut qty: i64, limit: usize) {
        let maker = other(aggressor);
        for _ in 0..limit {
            let best = self.side(maker).best().unwrap();
            // Someone else always stays, so a best price remains without us.
            if qty == 0 || !self.side(maker).has_others_beyond(best) {
                return;
            }
            while qty > 0 {
                let queue = self.side_mut(maker).0.get_mut(&best).unwrap();
                let Some(front) = queue.front_mut() else {
                    break;
                };
                let traded = qty.min(front.qty);
                front.qty -= traded;
                qty -= traded;
                let id = front.id;
                if front.qty == 0 {
                    queue.pop_front();
                }
                self.trade_id += 1;
                self.trades.push(Trade {
                    ms: self.now_ms,
                    id: self.trade_id,
                    aggressor,
                    tick: rank(maker, best),
                    qty: traded,
                });
                if id == OURS {
                    self.our_filled += traded;
                    self.report(Report::Filled { qty: traded });
                    if self.our_filled == self.our_size {
                        self.our_tick = None;
                    }
                }
            }
            let book = self.side_mut(maker);
            if book.0[&best].is_empty() {
                book.0.remove(&best);
            }
        }
    }

    /// Someone else's order at `tick`, the `pick`th of them, shrinks by `qty`
    /// or leaves.
    pub fn leave(&mut self, side: Side, tick: i64, pick: usize, qty: i64) {
        let book = self.side_mut(side);
        let stays = book.has_others_beyond(rank(side, tick));
        let Some(queue) = book.0.get_mut(&rank(side, tick)) else {
            return;
        };
        let others = queue.iter().filter(|order| order.id != OURS).count();
        if others == 0 || (others == 1 && !stays) {
            return;
        }
        let index = queue
            .iter()
            .enumerate()
            .filter(|(_, order)| order.id != OURS)
            .nth(pick % others)
            .unwrap()
            .0;
        queue[index].qty -= qty.min(queue[index].qty);
        if queue[index].qty == 0 {
            queue.remove(index);
        }
        if queue.is_empty() {
            book.0.remove(&rank(side, tick));
        }
    }

    fn report(&mut self, report: Report) {
        self.reports.push((self.now_ms, report));
    }

    fn remove_ours(&mut self) {
        let Some(tick) = self.our_tick.take() else {
            return;
        };
        let side = self.our_side;
        let rank = rank(side, tick);
        let book = self.side_mut(side);
        let queue = book.0.get_mut(&rank).unwrap();
        queue.retain(|order| order.id != OURS);
        if queue.is_empty() {
            book.0.remove(&rank);
        }
    }

    /// A request of ours arrives. `refuse` turns an amendment or a cancel
    /// down.
    pub fn receive(&mut self, request: Request, refuse: bool) {
        match request {
            Request::Submit { tick, qty } => {
                if self.crosses(self.our_side, tick) {
                    self.report(Report::Rejected);
                    return;
                }
                self.our_size = qty;
                self.enter(tick, qty);
                self.report(Report::Accepted);
            }
            Request::Amend {
                number,
                tick,
                qty,
                keeps_queue,
            } => {
                let Some(current) = self.our_tick else {
                    self.report(Report::AmendRejected { number });
                    return;
                };
                if refuse || self.refused || self.crosses(self.our_side, tick) {
                    self.refused = true;
                    self.report(Report::AmendRejected { number });
                    return;
                }
                if qty <= self.our_filled {
                    self.remove_ours();
                    self.report(Report::Canceled);
                    return;
                }
                self.our_size = qty;
                let open = qty - self.our_filled;
                if keeps_queue {
                    assert_eq!(tick, current);
                    let rank = rank(self.our_side, tick);
                    let queue = self.side_mut(self.our_side).0.get_mut(&rank).unwrap();
                    let ours = queue.iter_mut().find(|order| order.id == OURS).unwrap();
                    assert!(open <= ours.qty, "only a reduction keeps the queue");
                    ours.qty = open;
                } else {
                    self.remove_ours();
                    self.enter(tick, open);
                }
                self.report(Report::Amended { number });
            }
            Request::Cancel if !self.is_ours_open() => {}
            Request::Cancel if refuse => self.report(Report::CancelRejected),
            Request::Cancel => {
                self.remove_ours();
                self.report(Report::Canceled);
            }
        }
    }

    /// No amendment is in flight any more.
    pub fn forget_refusals(&mut self) {
        self.refused = false;
    }

    /// Ends one event: counts it, notes the truth, and sends `books1` if the
    /// best level changed.
    pub fn settle(&mut self) {
        self.seq += 1;
        let ahead = self.our_tick.map(|tick| {
            let queue = &self.side(self.our_side).0[&rank(self.our_side, tick)];
            queue
                .iter()
                .take_while(|order| order.id != OURS)
                .map(|order| order.qty)
                .sum()
        });
        let is_new = match self.ahead.last() {
            Some((_, last)) => *last != ahead,
            None => ahead.is_some(),
        };
        if is_new {
            self.ahead.push((self.now_ms, ahead));
        }
        let best = |side| {
            let book = self.side(side);
            let best = book.best().unwrap();
            (rank(side, best), book.qty(best))
        };
        let (bid, ask) = (best(Side::Buy), best(Side::Sell));
        let last = self.best_frames.last();
        if last.is_none_or(|last| (last.bid, last.ask) != (bid, ask)) {
            self.best_frames.push(BestFrame {
                ms: self.now_ms,
                seq: self.seq,
                bid,
                ask,
            });
        }
    }

    /// Sends `books50` if the top of the book changed since it last did.
    pub fn send_deep(&mut self) {
        let top = |side| -> Levels {
            let levels = self.side(side).top(DEPTH);
            let ticks = levels.into_iter().map(|(at, qty)| (rank(side, at), qty));
            ticks.collect()
        };
        let (bids, asks) = (top(Side::Buy), top(Side::Sell));
        let empty = Levels::new();
        let (previous_seq, old_bids, old_asks) = match self.deep_frames.last() {
            Some(last) => (last.seq, &last.bids, &last.asks),
            None => (0, &empty, &empty),
        };
        let (bid_changes, ask_changes) = (changes(old_bids, &bids), changes(old_asks, &asks));
        if (bid_changes.is_empty() && ask_changes.is_empty()) || self.seq == previous_seq {
            return;
        }
        self.deep_frames.push(DeepFrame {
            ms: self.now_ms,
            previous_seq,
            seq: self.seq,
            bids,
            asks,
            bid_changes,
            ask_changes,
        });
    }
}

pub fn other(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

fn changes(old: &Levels, new: &Levels) -> Levels {
    let gone = old
        .iter()
        .filter(|(tick, _)| new.iter().all(|level| level.0 != *tick))
        .map(|(tick, _)| (*tick, 0));
    let set = new.iter().filter(|level| !old.contains(level)).copied();
    gone.chain(set).collect()
}
