//! T-06: over random order flow, delays, and faults, the bound is never below
//! the quantity [`exchange`](super::exchange) says is ahead.

use super::exchange::{DeepFrame, Report, Request, Trade, Venue, other};
use super::{Consumer, STEP, has_key, root, with_key};
use monte_core::Side;
use monte_core::queue_position::{QueueOnAmend, QueueQuality, QueueTracker};
use monte_engine::MarketDataUpdate;
use monte_market_data::bitget::testing::{TestRecorder, TestTrade};
use monte_signals::SignalRegistry;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Sequences a normal test run plays. The acceptance run sets
/// `MONTE_QUEUE_SEQUENCES` to 100,000 or more.
const SEQUENCES: u64 = 4_000;
/// Seeds that failed once, against the tracker or the harness. Always played.
const REGRESSION_SEEDS: &[u64] = &[23_887, 109_028, 117_369, 127_546];
const DEEP_INTERVAL_MS: i64 = 20;

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// From `low` to `high`, both included.
    fn within(&mut self, low: i64, high: i64) -> i64 {
        low + (self.next() % (high - low + 1) as u64) as i64
    }

    fn chance(&mut self, percent: f64) -> bool {
        (self.next() >> 11) as f64 / (1_u64 << 53) as f64 * 100.0 < percent
    }
}

fn px(tick: i64) -> f64 {
    tick as f64 / 10.0
}

fn qty(steps: i64) -> f64 {
    steps as f64 / 100.0
}

/// What happened at the venue, and what we asked of it when.
struct Story {
    side: Side,
    venue: Venue,
    sends: Vec<(i64, Request)>,
    /// Longest a private report takes, in microseconds.
    report_delay_us: i64,
}

/// Where a request would leave the order if it succeeds.
#[derive(Clone, Copy)]
struct Asked {
    tick: i64,
    qty: i64,
}

struct Author<'a> {
    rng: &'a mut Rng,
    side: Side,
    venue: Venue,
    sends: Vec<(i64, Request)>,
    arriving: VecDeque<(i64, Request, bool)>,
    asked: Asked,
    amendments: usize,
}

impl Author<'_> {
    fn send(&mut self, now_ms: i64, request: Request, refuse: bool) {
        let earliest = self.arriving.back().map_or(0, |last| last.0);
        let at = (now_ms + self.rng.within(1, 8)).max(earliest);
        self.arriving.push_back((at, request, refuse));
        self.sends.push((now_ms, request));
    }

    /// `ticks` better than the best price of `side`.
    fn improved(&self, side: Side, ticks: i64) -> i64 {
        let best = self.venue.best(side).unwrap();
        match side {
            Side::Buy => best + ticks,
            Side::Sell => best - ticks,
        }
    }

    fn amend(&mut self, now_ms: i64) {
        let Asked { tick, qty } = self.asked;
        let kind = self.rng.within(0, 2);
        let asked = match kind {
            0 => Asked {
                tick,
                qty: (qty * self.rng.within(30, 90) / 100).max(1),
            },
            1 => Asked {
                tick,
                qty: qty + self.rng.within(1, 100),
            },
            _ => Asked {
                tick: tick + [-3, -2, -1, 1, 2, 3][self.rng.within(0, 5) as usize],
                qty,
            },
        };
        let request = Request::Amend {
            number: self.amendments,
            tick: asked.tick,
            qty: asked.qty,
            keeps_queue: kind == 0 && asked.qty < qty,
        };
        self.amendments += 1;
        self.asked = asked;
        let refuse = self.rng.chance(8.0);
        self.send(now_ms, request, refuse);
    }

    /// One thing someone else does.
    fn others(&mut self) {
        let side = if self.rng.chance(60.0) {
            self.side
        } else {
            other(self.side)
        };
        let ours = self
            .venue
            .our_tick()
            .filter(|_| side == self.side && self.rng.chance(50.0));
        match self.rng.within(0, 99) {
            0..45 => {
                let offset = match self.rng.within(0, 9) {
                    0 => 1,
                    1..5 => 0,
                    _ => -self.rng.within(1, 4),
                };
                let tick = ours.unwrap_or_else(|| self.improved(side, offset));
                let size = self.rng.within(1, 300);
                self.venue.join(side, tick, size);
            }
            45..75 => {
                let offset = -self.rng.within(0, 4);
                let tick = ours.unwrap_or_else(|| self.improved(side, offset));
                let (pick, size) = (self.rng.within(0, 7), self.rng.within(1, 400));
                self.venue.leave(side, tick, pick as usize, size);
            }
            _ => {
                let (size, levels) = (self.rng.within(1, 250), self.rng.within(1, 2));
                self.venue.take(other(side), size, levels as usize);
            }
        }
        self.venue.settle();
    }
}

fn write_story(rng: &mut Rng, first_seq: i64) -> Story {
    let side = if rng.chance(50.0) {
        Side::Buy
    } else {
        Side::Sell
    };
    let report_delay_us = [3_000, 15_000, 60_000][rng.within(0, 2) as usize];
    // Few levels, or about as many as `books50` shows.
    let is_deep = rng.chance(8.0);
    let mut venue = Venue::new(side, first_seq, first_seq as u64);
    let spread = rng.within(1, 4);
    for (book, best, away) in [(Side::Buy, 10_000, -1), (Side::Sell, 10_000 + spread, 1)] {
        let levels = if is_deep {
            rng.within(47, 53)
        } else {
            rng.within(2, 8)
        };
        for level in 0..levels {
            for _ in 0..rng.within(1, 3) {
                venue.join(book, best + away * level, rng.within(10, 300));
            }
        }
        // Nobody reaches this one, so neither side ever empties.
        venue.join(book, best + away * 400, 100);
    }
    venue.settle();
    venue.send_deep();

    let span = rng.within(150, 400);
    let deep_phase = rng.within(0, DEEP_INTERVAL_MS - 1);
    let submit_ms = rng.within(10, 60);
    let mut author = Author {
        rng,
        side,
        venue,
        sends: Vec::new(),
        arriving: VecDeque::new(),
        asked: Asked { tick: 0, qty: 0 },
        amendments: 0,
    };
    // When each amendment or cancel is sent. One sent before the last was
    // answered builds on it.
    let mut answered_by = i64::MAX;
    let mut amend_ms = submit_ms + author.rng.within(1, 150);
    let mut amends_left = author.rng.within(0, 3);
    let cancels = author.rng.chance(35.0);
    let mut improve_ms = None;
    let mut crowd_ms = None;

    for ms in 0..span {
        author.venue.now_ms = ms;
        let mut steps = vec![0_u8; [0, 0, 1, 1, 2][author.rng.within(0, 4) as usize]];
        if (ms - deep_phase) % DEEP_INTERVAL_MS == 0 && ms > 0 {
            steps.push(1);
        }
        let arrived = author
            .arriving
            .iter()
            .take_while(|sent| sent.0 <= ms)
            .count();
        steps.extend(std::iter::repeat_n(2, arrived));
        for last in (1..steps.len()).rev() {
            steps.swap(last, author.rng.within(0, last as i64) as usize);
        }
        if ms == submit_ms {
            let offset = match author.rng.within(0, 9) {
                0 => 1,
                1..6 => 0,
                _ => -author.rng.within(1, 3),
            };
            let offset = if is_deep {
                -author.rng.within(46, 50)
            } else {
                offset
            };
            author.asked = Asked {
                tick: author.improved(side, offset),
                qty: author.rng.within(20, 200),
            };
            let Asked { tick, qty } = author.asked;
            author.send(ms, Request::Submit { tick, qty }, false);
            crowd_ms = author.rng.chance(70.0).then_some(ms);
        }
        if ms == answered_by {
            // What we now know the order to be, refused amendments undone.
            author.venue.forget_refusals();
            if let Some(tick) = author.venue.our_tick() {
                author.asked = Asked {
                    tick,
                    qty: author.venue.our_size(),
                };
            }
            answered_by = i64::MAX;
        }
        if ms == amend_ms && ms > submit_ms {
            if amends_left > 0 {
                amends_left -= 1;
                author.amend(ms);
                if author.rng.chance(30.0) {
                    amend_ms = ms + author.rng.within(1, 3);
                } else {
                    let answer = author.arriving.back().unwrap().0 + report_delay_us / 1_000;
                    answered_by = answer + 1;
                    amend_ms = answered_by + author.rng.within(0, 60);
                }
            } else if cancels {
                let answer = author.arriving.back().map_or(ms, |last| last.0.max(ms))
                    + report_delay_us / 1_000;
                if author.arriving.is_empty() {
                    let refuse = author.rng.chance(10.0);
                    author.send(ms, Request::Cancel, refuse);
                    amend_ms = i64::MAX;
                } else {
                    amend_ms = answer + 1;
                }
            }
        }
        // Often someone joins our level while our order is on its way.
        if crowd_ms == Some(ms) {
            let (tick, size) = (author.asked.tick, author.rng.within(1, 300));
            author.venue.join(side, tick, size);
            author.venue.settle();
        }
        for step in steps {
            match step {
                0 => author.others(),
                1 => author.venue.send_deep(),
                _ => {
                    let entries = author.venue.entries.len();
                    let (_, request, refuse) = author.arriving.pop_front().unwrap();
                    author.venue.receive(request, refuse);
                    author.venue.settle();
                    if author.venue.entries.len() > entries && author.rng.chance(50.0) {
                        improve_ms = Some(ms + author.rng.within(1, 10));
                    }
                }
            }
        }
        // Often someone improves on us soon after we join the best price.
        if improve_ms == Some(ms) {
            let tick = author.improved(side, 1);
            author.venue.join(side, tick, 50);
            author.venue.settle();
        }
    }
    Story {
        side,
        sends: author.sends,
        venue: author.venue,
        report_delay_us,
    }
}

/// What went wrong between the venue and us in one sequence.
struct Faults {
    lost_deep: Option<usize>,
    repeats_trades: bool,
    repeats_best: bool,
    disconnect_us: Option<i64>,
    images_us: Vec<i64>,
    loses_envelopes: bool,
}

impl Faults {
    fn draw(rng: &mut Rng, venue: &Venue) -> Self {
        let span_us = venue.now_ms * 1_000;
        let frames = venue.deep_frames.len() as i64;
        Self {
            lost_deep: (frames > 2 && rng.chance(12.0)).then(|| rng.within(1, frames - 2) as usize),
            repeats_trades: rng.chance(8.0),
            repeats_best: rng.chance(8.0),
            disconnect_us: rng.chance(4.0).then(|| rng.within(30_000, span_us)),
            images_us: (0..rng.within(0, 9) / 8)
                .map(|_| rng.within(20_000, span_us))
                .collect(),
            loses_envelopes: rng.chance(8.0),
        }
    }
}

/// Venue frames on one channel, in order, with when each reaches us.
fn arrivals(rng: &mut Rng, frames: impl Iterator<Item = i64>, delay_us: i64) -> Vec<i64> {
    let mut last = 0;
    frames
        .map(|ms| {
            last = last.max(ms * 1_000 + rng.within(200, delay_us));
            last
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Frame {
    Best(usize),
    Deep(usize),
    Trade(usize),
    /// The snapshot a new `books50` subscription begins with.
    Resync(usize),
    Disconnect,
    Image,
}

/// Runs the venue's frames through the recorder. Returns its envelopes and
/// when each reaches the strategy, in microseconds.
fn record(
    recorder: &mut TestRecorder,
    rng: &mut Rng,
    venue: &Venue,
    base_ms: i64,
) -> Vec<(i64, Vec<u8>)> {
    let faults = Faults::draw(rng, venue);
    let trade_delay_us = [2_000, 30_000][rng.within(0, 1) as usize];
    let best_us = arrivals(rng, venue.best_frames.iter().map(|frame| frame.ms), 3_000);
    let mut deep_us = arrivals(rng, venue.deep_frames.iter().map(|frame| frame.ms), 8_000);
    let trade_us = arrivals(
        rng,
        venue.trades.iter().map(|trade| trade.ms),
        trade_delay_us,
    );
    let mut others: VecDeque<(i64, Frame)> = VecDeque::new();
    others.extend(faults.disconnect_us.map(|at| (at, Frame::Disconnect)));
    others.extend(faults.images_us.iter().map(|at| (*at, Frame::Image)));
    others.make_contiguous().sort_by_key(|frame| frame.0);
    let mut resync: Option<(i64, usize)> = Some((0, 0));
    let (mut best, mut deep, mut trade) = (0, 0, 0);
    let mut now_us = 0;
    let mut delivered_us = 0;
    let mut delivered = Vec::new();

    loop {
        // One socket read takes what has arrived by its end.
        let read_us = if rng.chance(50.0) {
            rng.within(0, 6_000)
        } else {
            0
        };
        let mut read_until = None;
        loop {
            let next = [
                best_us.get(best).map(|at| (*at, Frame::Best(best))),
                deep_us.get(deep).map(|at| (*at, Frame::Deep(deep))),
                trade_us.get(trade).map(|at| (*at, Frame::Trade(trade))),
                resync.map(|(at, frame)| (at, Frame::Resync(frame))),
                others.front().copied(),
            ];
            let Some((at, frame)) = next.into_iter().flatten().min_by_key(|next| next.0) else {
                break;
            };
            let until = *read_until.get_or_insert_with(|| now_us.max(at) + read_us + 1);
            if at > until {
                break;
            }
            let received_ns = base_ms * 1_000_000 + until * 1_000;
            match frame {
                Frame::Best(index) => {
                    best += 1;
                    // A frame sent again, or overtaken by the next.
                    let again = faults.repeats_best && index > 0 && rng.chance(20.0);
                    let frames = &venue.best_frames;
                    for frame in [Some(index), again.then(|| index - 1)]
                        .into_iter()
                        .flatten()
                    {
                        let frame = &frames[frame];
                        let level = |(tick, steps)| (px(tick), qty(steps));
                        let (bid, ask) = (level(frame.bid), level(frame.ask));
                        recorder
                            .books1(frame.seq, base_ms + frame.ms, received_ns, bid, ask)
                            .unwrap();
                    }
                }
                Frame::Deep(index) => {
                    deep += 1;
                    if recorder.books50_is_synced()
                        && resync.is_none()
                        && faults.lost_deep != Some(index)
                    {
                        let frame = &venue.deep_frames[index];
                        recorder
                            .books50_update(
                                (frame.previous_seq, frame.seq),
                                base_ms + frame.ms,
                                received_ns,
                                &levels(&frame.bid_changes),
                                &levels(&frame.ask_changes),
                            )
                            .unwrap();
                    }
                }
                Frame::Resync(index) => {
                    resync = None;
                    snapshot(recorder, &venue.deep_frames[index], base_ms, received_ns);
                    deep = index + 1;
                    for later in &mut deep_us[deep..] {
                        *later = (*later).max(at);
                    }
                }
                Frame::Trade(index) => {
                    trade += 1;
                    send_trade(recorder, &venue.trades[index], base_ms, received_ns);
                    if faults.repeats_trades && rng.chance(20.0) {
                        let earlier = rng.within(0, index as i64) as usize;
                        send_trade(recorder, &venue.trades[earlier], base_ms, received_ns);
                    }
                }
                Frame::Disconnect => {
                    others.pop_front();
                    recorder.disconnect(received_ns).unwrap();
                }
                Frame::Image => {
                    others.pop_front();
                    recorder.minute_image(received_ns).unwrap();
                }
            }
            if resync.is_none() && !recorder.books50_is_synced() {
                // The venue may answer with a book it cached a while ago.
                let at = until + rng.within(500, 30_000);
                let sent = venue
                    .deep_frames
                    .partition_point(|frame| frame.ms * 1_000 <= at);
                let index = sent as i64 - 1 - rng.within(0, 2);
                resync = Some((at, index.max(0) as usize));
            }
        }
        let Some(until) = read_until else {
            return delivered;
        };
        now_us = until;
        for mut envelope in recorder.take_envelopes() {
            if faults.loses_envelopes && rng.chance(3.0) {
                continue;
            }
            if has_key(&envelope, "trade_ts_ms") && rng.chance(1.0) {
                envelope = without_trade_time(&envelope, rng.chance(50.0));
            }
            delivered_us = (now_us + rng.within(50, 2_000)).max(delivered_us + 1);
            delivered.push((delivered_us, envelope));
        }
    }
}

fn levels(levels: &[(i64, i64)]) -> Vec<(f64, f64)> {
    levels
        .iter()
        .map(|&(tick, steps)| (px(tick), qty(steps)))
        .collect()
}

fn snapshot(recorder: &mut TestRecorder, frame: &DeepFrame, base_ms: i64, received_ns: i64) {
    let (bids, asks) = (levels(&frame.bids), levels(&frame.asks));
    recorder
        .books50_snapshot(frame.seq, base_ms + frame.ms, received_ns, &bids, &asks)
        .unwrap();
}

fn send_trade(recorder: &mut TestRecorder, trade: &Trade, base_ms: i64, received_ns: i64) {
    let trade = TestTrade {
        id: trade.id,
        venue_ms: base_ms + trade.ms,
        aggressor: trade.aggressor,
        price: px(trade.tick),
        size: qty(trade.qty),
    };
    recorder.trades(&[trade], received_ns).unwrap();
}

/// The envelope without the venue time of its first trade, or of any.
fn without_trade_time(envelope: &[u8], of_any: bool) -> Vec<u8> {
    if of_any {
        return with_key(envelope, "trade_ts_ms", None);
    }
    let text = std::str::from_utf8(envelope).unwrap();
    let (before, after) = text.split_once("\"trade_ts_ms\":[").unwrap();
    let rest = &after[after.find([',', ']']).unwrap()..];
    format!("{before}\"trade_ts_ms\":[null{rest}").into_bytes()
}

/// Which of the situations that decide the bound one sequence went through.
#[derive(Clone, Copy, Default)]
struct Situations([bool; 6]);

const SITUATIONS: [&str; 6] = [
    "1  less shown before entry than was ahead at entry",
    "2  bounded again after an amendment that lost the queue",
    "3  handed to books50 before its first frame after entry",
    "4  a trade at our price that the book showed first",
    "5a trades of different times in one envelope",
    "5b trades and book rows in one envelope",
];

#[derive(Default)]
struct Tally {
    situations: [u64; 6],
    checks: u64,
    resting_us: i64,
    bounded_us: i64,
    tight_below: u64,
    sequences: u64,
}

impl Tally {
    fn add(&mut self, other: &Self) {
        for (total, count) in self.situations.iter_mut().zip(other.situations) {
            *total += count;
        }
        self.checks += other.checks;
        self.resting_us += other.resting_us;
        self.bounded_us += other.bounded_us;
        self.tight_below += other.tight_below;
        self.sequences += other.sequences;
    }
}

struct InFlight {
    number: usize,
    qty_before: i64,
    answer: Option<Answer>,
}

#[derive(Clone, Copy)]
enum Answer {
    Effective(i64),
    Refused,
}

/// What an order manager knows of our order, and tells the tracker.
#[derive(Default)]
struct Order {
    qty: i64,
    filled: i64,
    canceling: bool,
    in_flight: Vec<InFlight>,
}

impl Order {
    fn remaining(&self) -> f64 {
        qty((self.qty - self.filled).max(0))
    }

    fn floor(&self) -> f64 {
        if self.canceling {
            0.0
        } else {
            self.remaining()
        }
    }

    fn send(&mut self, tracker: &mut QueueTracker, side: Side, request: Request, now_ns: u64) {
        match request {
            Request::Submit { tick, qty: size } => {
                self.qty = size;
                tracker.on_submit(root(), side, px(tick), qty(size), now_ns);
            }
            Request::Amend {
                number,
                tick,
                qty,
                keeps_queue,
            } => {
                self.in_flight.push(InFlight {
                    number,
                    qty_before: self.qty,
                    answer: None,
                });
                self.qty = qty;
                let effect = match (keeps_queue, number % 2) {
                    (true, _) => QueueOnAmend::KeepsQueue,
                    (false, 0) => QueueOnAmend::LosesQueue,
                    (false, _) => QueueOnAmend::Unknown,
                };
                tracker.on_amended(&root(), px(tick), self.remaining(), effect);
            }
            Request::Cancel => {
                self.canceling = true;
                tracker.on_own_qty_changed(&root(), self.remaining(), 0.0);
            }
        }
    }

    fn receive(&mut self, tracker: &mut QueueTracker, report: Report, venue_ms: i64) {
        match report {
            Report::Accepted => tracker.on_accepted(&root(), venue_ms),
            Report::Rejected | Report::Canceled => tracker.on_removed(&root()),
            Report::Filled { qty: steps } => {
                self.filled += steps;
                tracker.on_own_fill(
                    &root(),
                    qty(steps),
                    Some(venue_ms),
                    self.remaining(),
                    self.floor(),
                );
            }
            Report::Amended { number } => self.answer(tracker, number, Answer::Effective(venue_ms)),
            Report::AmendRejected { number } => self.answer(tracker, number, Answer::Refused),
            Report::CancelRejected => {
                self.canceling = false;
                tracker.on_own_qty_changed(&root(), self.remaining(), self.remaining());
            }
        }
        if self.in_flight.is_empty() && self.filled >= self.qty {
            tracker.on_removed(&root());
        }
    }

    /// Only the answer to the latest amendment says where the order is; that
    /// of an earlier one counts once the later ones are refused.
    fn answer(&mut self, tracker: &mut QueueTracker, number: usize, answer: Answer) {
        let Some(answered) = self.in_flight.iter_mut().find(|sent| sent.number == number) else {
            return;
        };
        answered.answer = Some(answer);
        while let Some(last) = self.in_flight.last() {
            match last.answer {
                None => return,
                Some(Answer::Refused) => {
                    self.qty = last.qty_before;
                    self.in_flight.pop();
                    tracker.on_amend_rejected(&root());
                }
                Some(Answer::Effective(updated_ms)) => {
                    tracker.on_amend_effective(&root(), updated_ms);
                    // The other of REST and the private stream says it later.
                    tracker.on_amend_effective(&root(), updated_ms + 3);
                    self.in_flight.clear();
                }
            }
        }
    }
}

/// Compares the tracker with the venue after everything that can change
/// either.
struct Judge<'a> {
    story: &'a Story,
    base_ms: i64,
    /// Latest venue time the tracker has seen. The quantity ahead only falls
    /// while we rest, so the truth then is the strictest thing to ask for.
    evidence_ms: i64,
    last_owner: Option<u16>,
    bounded_entry: Option<usize>,
    situations: Situations,
    tally: Tally,
}

impl Judge<'_> {
    fn entry(&self) -> Option<(usize, (i64, i64, i64))> {
        let entries = &self.story.venue.entries;
        let after = entries.partition_point(|entry| entry.0 <= self.evidence_ms);
        let index = after.checked_sub(1)?;
        Some((index, entries[index]))
    }

    fn saw(&mut self, tracker: &QueueTracker, update: &MarketDataUpdate) {
        let side = self.story.side;
        if let Some(content) = update
            .header
            .book_content
            .as_deref()
            .filter(|content| !content.is_synthetic_image)
        {
            for depth in &content.depths {
                self.evidence_ms = self.evidence_ms.max(depth.content_ts_ms - self.base_ms);
            }
            if let Some((_, (entry_ms, tick, _))) = self.entry() {
                let owner = content.owner(side, px(tick));
                let entry_ms = self.base_ms + entry_ms;
                if let Some(owner) = owner
                    && owner.depth_id == 50
                    && owner.content_ts_ms <= entry_ms
                    && self.last_owner == Some(1)
                    && content
                        .depth(1)
                        .is_some_and(|best| best.content_ts_ms > entry_ms)
                {
                    self.situations.0[2] = true;
                }
                self.last_owner = owner.map(|owner| owner.depth_id);
            }
        }
        if let Some(trade) = update.as_trade_update()
            && let Some(venue_ns) = trade.venue_timestamp_ns
        {
            let trade_ms = (venue_ns / 1_000_000) as i64;
            self.evidence_ms = self.evidence_ms.max(trade_ms - self.base_ms);
            if let Some((_, (entry_ms, tick, _))) = self.entry()
                && trade.price == px(tick)
                && trade.side != side
                && trade_ms > self.base_ms + entry_ms
                && tracker.quality(&root()) == Some(QueueQuality::Bounded)
                && tracker
                    .base_stamp(&root())
                    .is_some_and(|base| base.content_ts_ms >= trade_ms)
            {
                self.situations.0[3] = true;
            }
        }
        self.check(tracker);
    }

    fn check(&mut self, tracker: &QueueTracker) {
        let Some(queue) = tracker.get(&root()) else {
            return;
        };
        self.tally.checks += 1;
        let ahead = self
            .story
            .venue
            .ahead_at(self.evidence_ms)
            .expect("no estimate before the order was on the book");
        if let Some(ahead) = ahead {
            let ahead = qty(ahead);
            assert!(
                queue.ahead_qty_upper >= ahead - STEP / 100.0,
                "{ahead} ahead at {}, but {queue:?}",
                self.evidence_ms
            );
            self.tally.tight_below += u64::from(queue.ahead_qty_upper_tight < ahead - STEP / 100.0);
        }
        let (index, (_, _, ahead_at_entry)) = self.entry().unwrap();
        if self.bounded_entry != Some(index) {
            self.bounded_entry = Some(index);
            let shown = tracker.pre_entry_max(&root()).unwrap();
            self.situations.0[0] |= shown > 0.0 && shown < qty(ahead_at_entry) - STEP / 2.0;
            self.situations.0[1] |= index > 0;
        }
    }

    fn pass(&mut self, tracker: &QueueTracker, from_us: i64, to_us: i64) {
        let resting = self.story.venue.ahead_at(from_us / 1_000).flatten();
        if resting.is_some() {
            self.tally.resting_us += to_us - from_us;
            if tracker.get(&root()).is_some() {
                self.tally.bounded_us += to_us - from_us;
            }
        }
    }
}

enum Local {
    Send(Request),
    Report(i64, Report),
    Envelope(Vec<u8>),
}

struct Stage {
    recorder: TestRecorder,
    registry: SignalRegistry,
    base_ms: i64,
}

impl Stage {
    fn new() -> Self {
        Self {
            recorder: TestRecorder::new(Path::new("unused")).unwrap(),
            registry: SignalRegistry::with_builtins(),
            base_ms: super::BASE_MS,
        }
    }

    fn play(&mut self, seed: u64) -> Tally {
        let rng = &mut Rng(seed);
        self.base_ms += 10_000;
        let base_ms = self.base_ms;
        self.recorder.disconnect(base_ms * 1_000_000).unwrap();
        self.recorder.take_envelopes();
        let story = write_story(rng, base_ms);
        let mut events: Vec<(i64, Local)> = record(&mut self.recorder, rng, &story.venue, base_ms)
            .into_iter()
            .map(|(at, envelope)| (at, Local::Envelope(envelope)))
            .collect();
        for (ms, request) in &story.sends {
            events.push((ms * 1_000, Local::Send(*request)));
        }
        let mut last_us = 0;
        for (ms, report) in &story.venue.reports {
            last_us = last_us.max(ms * 1_000 + rng.within(300, story.report_delay_us));
            events.push((last_us, Local::Report(*ms, *report)));
        }
        events.sort_by_key(|event| event.0);

        let mut consumer = Consumer::new(&self.registry);
        let mut order = Order::default();
        let mut judge = Judge {
            story: &story,
            base_ms,
            evidence_ms: 0,
            last_owner: None,
            bounded_entry: None,
            situations: Situations::default(),
            tally: Tally::default(),
        };
        let mut now_us = 0;
        for (at_us, event) in events {
            judge.pass(&consumer.tracker, now_us, at_us);
            now_us = at_us;
            let now_ns = (base_ms * 1_000_000 + at_us * 1_000) as u64;
            match event {
                Local::Send(request) => {
                    order.send(&mut consumer.tracker, story.side, request, now_ns);
                }
                Local::Report(ms, report) => {
                    order.receive(&mut consumer.tracker, report, base_ms + ms);
                }
                Local::Envelope(envelope) => {
                    let mut trade_times = Vec::new();
                    let mut rows = 0;
                    consumer.deliver(&envelope, now_ns, |tracker, update| {
                        judge.saw(tracker, update);
                        rows += usize::from(update.updates_book());
                        if let Some(trade) = update.as_trade_update() {
                            trade_times.extend(trade.venue_timestamp_ns);
                        }
                    });
                    judge.situations.0[5] |= rows > 0 && !trade_times.is_empty();
                    trade_times.dedup();
                    judge.situations.0[4] |= trade_times.len() > 1;
                }
            }
            judge.check(&consumer.tracker);
        }
        // Let every contradiction still waiting for a report be settled.
        let end_ns = (base_ms * 1_000_000 + now_us * 1_000) as u64;
        consumer.tracker.on_packet(end_ns + 2_100_000_000);
        let counters = consumer.tracker.counters();
        assert_eq!(counters.upper_breach_total, 0, "{counters:?}");
        assert_eq!(counters.upper_gate_falsified_total, 0, "{counters:?}");
        assert_eq!(counters.trade_book_order_falsified_total, 0, "{counters:?}");
        judge.tally.sequences = 1;
        for (count, went) in judge.tally.situations.iter_mut().zip(judge.situations.0) {
            *count += u64::from(went);
        }
        judge.tally
    }
}

/// Plays one seed in a new stage, naming it if it fails.
fn play(stage: &mut Stage, seed: u64) -> Tally {
    let played = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stage.play(seed)));
    played.unwrap_or_else(|panic| {
        eprintln!("sequence with seed {seed} failed; add it to REGRESSION_SEEDS");
        std::panic::resume_unwind(panic)
    })
}

#[test]
fn sequences_that_failed_once_pass() {
    let mut stage = Stage::new();
    for seed in REGRESSION_SEEDS {
        play(&mut stage, *seed);
    }
}

#[test]
fn the_bound_is_never_below_what_is_ahead() {
    let sequences =
        std::env::var("MONTE_QUEUE_SEQUENCES").map_or(SEQUENCES, |count| count.parse().unwrap());
    let next = AtomicU64::new(0);
    let workers = std::thread::available_parallelism().unwrap().get();
    let mut total = Tally::default();
    std::thread::scope(|scope| {
        let work = || {
            let mut stage = Stage::new();
            let mut tally = Tally::default();
            loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= sequences {
                    return tally;
                }
                tally.add(&play(&mut stage, seed));
            }
        };
        let workers: Vec<_> = (0..workers).map(|_| scope.spawn(work)).collect();
        for worker in workers {
            total.add(&worker.join().unwrap());
        }
    });
    println!(
        "{} sequences, {} estimates checked",
        total.sequences, total.checks
    );
    for (name, count) in SITUATIONS.iter().zip(total.situations) {
        println!("{count:>8} sequences: {name}");
    }
    println!(
        "bounded for {:.1}% of the time on the book; tight below the truth {} times",
        100.0 * total.bounded_us as f64 / total.resting_us as f64,
        total.tight_below
    );
    assert_eq!(total.sequences, sequences);
    assert!(total.bounded_us > 0);
    for (name, count) in SITUATIONS.iter().zip(total.situations) {
        assert!(count >= 1_000.min(sequences / 40), "only {count}: {name}");
    }
}
