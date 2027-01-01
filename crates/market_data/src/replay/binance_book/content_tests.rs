//! What [`BinanceBookState::content`] says of the quantities consumers hold,
//! against a venue whose book after every update is known, and what a
//! [`QueueTracker`] makes of it.

use super::*;
use monte_core::InternalOrderId;
use monte_core::queue_position::{
    BookRowChange, CONFIRM_NS, QueueQuality, QueueTracker, RowLevels,
};
use std::collections::VecDeque;

fn lvl(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn chg(side: Side, price: f64, size: f64) -> LevelChange {
    LevelChange { side, price, size }
}

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

const FIRST_U: i64 = 1_000;
const FIRST_MS: i64 = 1_700_000_000_000;
const TICKS: usize = 60;
/// Fewest levels a side keeps, so that it always has a best.
const FEWEST: usize = 3;

fn price(tick: usize) -> f64 {
    100.0 + tick as f64 * 0.5
}

/// Sizes by tick, `0.0` where there is no level: bids up to `bid`, asks from
/// `ask`.
#[derive(Clone)]
struct Book {
    sizes: [f64; TICKS],
    bid: usize,
    ask: usize,
}

impl Book {
    fn best(&self, side: Side) -> usize {
        match side {
            Side::Buy => self.bid,
            Side::Sell => self.ask,
        }
    }

    fn set_best(&mut self, side: Side, tick: usize) {
        match side {
            Side::Buy => self.bid = tick,
            Side::Sell => self.ask = tick,
        }
    }

    fn size(&self, side: Side, tick: usize) -> f64 {
        let is_side = match side {
            Side::Buy => tick <= self.bid,
            Side::Sell => tick >= self.ask,
        };
        if is_side { self.sizes[tick] } else { 0.0 }
    }

    /// The ticks of `side`'s levels, best first.
    fn ticks(&self, side: Side) -> Vec<usize> {
        let has_level = |tick: &usize| self.size(side, *tick) > 0.0;
        match side {
            Side::Buy => (0..=self.bid).rev().filter(has_level).collect(),
            Side::Sell => (self.ask..TICKS).filter(has_level).collect(),
        }
    }

    fn levels(&self, side: Side) -> Vec<Level> {
        let ticks = self.ticks(side).into_iter();
        ticks
            .map(|tick| lvl(price(tick), self.sizes[tick]))
            .collect()
    }

    fn top(&self) -> [f64; 4] {
        let (bid, ask) = (self.bid, self.ask);
        [price(bid), self.sizes[bid], price(ask), self.sizes[ask]]
    }
}

/// The matching engine: its book after each update id, when that was, and
/// which levels the update touched.
struct Venue {
    rng: Lcg,
    books: Vec<Book>,
    times: Vec<i64>,
    touched: Vec<(Side, usize)>,
}

impl Venue {
    fn new(seed: u64) -> Self {
        let mut rng = Lcg(seed);
        let mut sizes = [0.0; TICKS];
        for (tick, size) in sizes.iter_mut().enumerate() {
            if !(28..=31).contains(&tick) {
                *size = 1.0 + rng.below(6) as f64;
            }
        }
        let (bid, ask) = (27, 32);
        Self {
            rng,
            books: vec![Book { sizes, bid, ask }],
            times: vec![FIRST_MS],
            touched: vec![(Side::Buy, bid)],
        }
    }

    fn last_u(&self) -> i64 {
        FIRST_U + self.books.len() as i64 - 1
    }

    fn book(&self, u: i64) -> &Book {
        &self.books[(u - FIRST_U) as usize]
    }

    fn ms(&self, u: i64) -> i64 {
        self.times[(u - FIRST_U) as usize]
    }

    /// One more update: the best improves, or goes, or some level changes.
    fn step(&mut self) {
        let mut book = self.books.last().unwrap().clone();
        let size = 1.0 + self.rng.below(6) as f64;
        let side = [Side::Buy, Side::Sell][self.rng.below(2) as usize];
        let ticks = book.ticks(side);
        let toward = |tick: usize, by: usize| match side {
            Side::Buy => tick + by,
            Side::Sell => tick - by,
        };
        let away = |tick: usize, by: usize| match side {
            Side::Buy => tick.saturating_sub(by),
            Side::Sell => (tick + by).min(TICKS - 1),
        };
        let best = book.best(side);
        let tick = match self.rng.below(8) {
            0 | 1 if book.ask - book.bid > 1 => {
                let tick = toward(best, 1);
                book.set_best(side, tick);
                book.sizes[tick] = size;
                tick
            }
            2 | 3 if ticks.len() > FEWEST => {
                book.sizes[best] = 0.0;
                book.set_best(side, ticks[1]);
                best
            }
            _ => {
                let tick = away(best, self.rng.below(12) as usize);
                let empties = tick != best && ticks.len() > FEWEST && self.rng.one_in(4);
                book.sizes[tick] = if empties { 0.0 } else { size };
                tick
            }
        };
        let ms = self.times.last().unwrap() + self.rng.below(3) as i64;
        self.times.push(ms);
        self.books.push(book);
        self.touched.push((side, tick));
    }

    /// The diff of the updates in `(previous, last]`. A level that ended as
    /// it began is in it too, or no book could be seeded amid a diff.
    fn diff(&self, (previous, last): (i64, i64)) -> Vec<LevelChange> {
        let mut changes = BTreeMap::new();
        for u in previous + 1..=last {
            let (side, tick) = self.touched[(u - FIRST_U) as usize];
            let size = self.book(last).size(side, tick);
            changes.insert((side == Side::Sell, tick), chg(side, price(tick), size));
        }
        changes.into_values().collect()
    }
}

/// What a run came across. Its checks mean nothing where these are zero.
#[derive(Debug, Default)]
struct Met {
    /// The branches of `apply_l2_update`.
    plain: u64,
    behind_fast: u64,
    exact_fast: u64,
    behind_bbo: u64,
    caught_up: u64,
    fast_leads: u64,
    fast_lost: u64,
    bbo_refused: u64,
    /// A better bid or ask, and that leaving a level without an owner.
    bbo_inward: u64,
    hole_after_inward_bbo: u64,
    bbo_outward: u64,
    reseeded: u64,
    cut_seeds: u64,
    minute_images: u64,
    /// Prices past a cut-off snapshot that the recorder has a level at and
    /// never told consumers of.
    untold_past_cut: u64,
    owned: u64,
    unowned: u64,
}

#[derive(Clone, Copy, Default)]
struct Streams {
    fast: bool,
    bbo: bool,
}

/// One market's frames, each on its way from a stream that lags as it likes,
/// and the recorder's book of them.
struct Run {
    venue: Venue,
    streams: Streams,
    state: BinanceBookState,
    /// What a consumer that applies every row holds.
    consumer: LocalBook,
    canonical: VecDeque<(i64, i64)>,
    fast: VecDeque<(i64, i64)>,
    bbo: VecDeque<i64>,
    canonical_cut: i64,
    fast_cut: i64,
    /// The last canonical frame that arrived.
    canonical_u: i64,
    stamps: Vec<DepthStamp>,
    met: Met,
    /// Prices whose claimed content is not what the venue had, and the first.
    wrong: u64,
    first_wrong: String,
}

impl Run {
    fn new(seed: u64, streams: Streams) -> Self {
        let mut run = Self {
            venue: Venue::new(seed),
            streams,
            state: BinanceBookState::default(),
            consumer: LocalBook::default(),
            canonical: VecDeque::new(),
            fast: VecDeque::new(),
            bbo: VecDeque::new(),
            canonical_cut: FIRST_U,
            fast_cut: FIRST_U,
            canonical_u: FIRST_U,
            stamps: Vec::new(),
            met: Met::default(),
            wrong: 0,
            first_wrong: String::new(),
        };
        run.seed(FIRST_U, 1_000);
        run
    }

    /// Runs `steps` updates of the venue.
    fn finish(mut self, steps: usize) -> Self {
        for _ in 0..steps {
            self.step();
        }
        self
    }

    fn step(&mut self) {
        self.venue.step();
        let u = self.venue.last_u();
        let rng = &mut self.venue.rng;
        let ends_canonical = rng.one_in(8);
        // Half the canonical frames end where a fast one does.
        let ends_fast = rng.one_in(3) || (ends_canonical && rng.one_in(2));
        if self.streams.fast && ends_fast {
            self.fast.push_back((self.fast_cut, u));
            self.fast_cut = u;
        }
        if ends_canonical {
            self.canonical.push_back((self.canonical_cut, u));
            self.canonical_cut = u;
        }
        if self.streams.bbo && self.venue.book(u).top() != self.venue.book(u - 1).top() {
            self.bbo.push_back(u);
        }
        for _ in 0..self.venue.rng.below(4) {
            match self.venue.rng.below(4) {
                0 => self.receive_canonical(),
                1 | 2 => self.receive_fast(),
                _ => self.receive_bbo(),
            }
        }
        while self.canonical.len() > 3 {
            self.receive_canonical();
        }
        while self.fast.len() > 6 {
            self.receive_fast();
        }
        while self.bbo.len() > 6 {
            self.receive_bbo();
        }
        if self.venue.rng.one_in(40) {
            self.check_minute_image();
        }
        if self.venue.rng.one_in(150) {
            self.reseed();
        }
    }

    fn receive_canonical(&mut self) {
        let Some(frame) = self.canonical.pop_front() else {
            return;
        };
        let (_, u) = frame;
        self.canonical_u = u;
        if self
            .state
            .last_depth_update_id
            .is_some_and(|last| u <= last)
        {
            // The snapshot had it already.
            return;
        }
        let fast_u = self.state.last_fast_depth_update_id;
        let bbo_leads = self.state.last_bbo.is_some_and(|bbo| u < bbo.update_id);
        let met = if !self.state.has_active_overlay() {
            &mut self.met.plain
        } else if fast_u.is_some_and(|fast_u| u < fast_u) {
            &mut self.met.behind_fast
        } else if fast_u == Some(u) {
            &mut self.met.exact_fast
        } else if bbo_leads {
            &mut self.met.behind_bbo
        } else {
            &mut self.met.caught_up
        };
        *met += 1;
        let changes = self.venue.diff(frame);
        let ms = Some(self.venue.ms(u));
        let deltas = self.state.apply_l2_update(Some(u), ms, &changes);
        self.consumer.apply(&deltas);
        self.check();
    }

    fn receive_fast(&mut self) {
        let Some(frame) = self.fast.pop_front() else {
            return;
        };
        let (previous, u) = frame;
        let held = [
            self.state.last_depth_update_id,
            self.state.last_fast_depth_update_id,
        ];
        let held = held.into_iter().flatten().max().unwrap();
        // The recorder holds back a frame that does not continue the book.
        if self.venue.rng.one_in(30) || previous > held {
            self.met.fast_lost += 1;
            return;
        }
        self.met.fast_leads += u64::from(u > held);
        let changes = self.venue.diff(frame);
        let ms = Some(self.venue.ms(u));
        let deltas = self
            .state
            .apply_fast_l2_update(u, ms, Some(previous), &changes);
        self.consumer.apply(&deltas);
        self.check();
    }

    fn receive_bbo(&mut self) {
        let Some(u) = self.bbo.pop_front() else {
            return;
        };
        let was = self.state.last_bbo;
        let is_refused = self.state.latest_update_id().is_some_and(|last| u <= last);
        self.met.bbo_refused += u64::from(is_refused);
        let [bid, bid_size, ask, ask_size] = self.venue.book(u).top();
        let ms = Some(self.venue.ms(u));
        let deltas = self
            .state
            .apply_bbo(Some(u), ms, bid, bid_size, ask, ask_size);
        assert!(!is_refused || deltas.is_empty());
        self.consumer.apply(&deltas);
        if let Some(was) = was.filter(|_| !is_refused) {
            let content = self.state.content(false, false, false).unwrap();
            let has_hole = |bands: &[OwnerBand]| bands.iter().any(|band| band.depth == NO_OWNER);
            let bid_in = bid > was.bid_price;
            let ask_in = ask < was.ask_price;
            self.met.bbo_inward += u64::from(bid_in || ask_in);
            self.met.hole_after_inward_bbo += u64::from(
                (bid_in && has_hole(&content.bid_bands))
                    || (ask_in && has_hole(&content.ask_bands)),
            );
            self.met.bbo_outward += u64::from(bid < was.bid_price || ask > was.ask_price);
        }
        self.check();
    }

    /// The recorder loses the book, hears the other streams meanwhile, and
    /// seeds it from REST at an update the canonical stream continues from.
    fn reseed(&mut self) {
        let (bids, asks) = self.state.apply_snapshot(None, None, None, &[], &[]);
        self.consumer.reset(&bids, &asks);
        assert_eq!(self.state.content(false, false, false), None);
        let cleared = self.state.content(false, false, true).unwrap();
        assert!(cleared.is_depth_invalidation && cleared.depths.is_empty());
        let u = self.venue.last_u();
        let [bid, bid_size, ask, ask_size] = self.venue.book(u).top();
        let deltas = self
            .state
            .apply_bbo(Some(u), Some(1), bid, bid_size, ask, ask_size);
        assert!(deltas.is_empty());
        assert!(
            self.state
                .apply_fast_l2_update(u, Some(1), Some(u), &[])
                .is_empty()
        );
        assert_eq!(self.state.content(false, false, false), None);

        let behind = self.venue.rng.below((u - self.canonical_u + 1) as u64) as i64;
        let limit = [8, 1_000][self.venue.rng.below(2) as usize];
        self.met.cut_seeds += u64::from(limit == 8);
        self.met.reseeded += 1;
        self.seed(u - behind, limit);
    }

    fn seed(&mut self, u: i64, limit: u16) {
        let cut = |side| {
            let mut levels = self.venue.book(u).levels(side);
            levels.truncate(limit.into());
            levels
        };
        let (bids, asks) = (cut(Side::Buy), cut(Side::Sell));
        let ms = Some(self.venue.ms(u));
        let (bids, asks) = self
            .state
            .apply_snapshot(Some(u), ms, Some(limit), &bids, &asks);
        self.consumer.reset(&bids, &asks);
        self.stamps.clear();
        self.check();
    }

    /// Every price a depth is said to have holds what the venue had at that
    /// depth's update id, and that id's time is the one given.
    fn check(&mut self) {
        let content = self.state.content(false, false, false).unwrap();
        for stamp in &content.depths {
            assert_eq!(stamp.content_ts_ms, self.venue.ms(stamp.seq as i64));
            let was = self
                .stamps
                .iter()
                .find(|was| was.depth_id == stamp.depth_id);
            assert!(was.is_none_or(|was| {
                was.seq <= stamp.seq && was.content_ts_ms <= stamp.content_ts_ms
            }));
        }
        let still_has = |was: &DepthStamp| content.depth(was.depth_id).is_some();
        assert!(self.stamps.iter().all(still_has), "a depth went missing");
        self.stamps = content.depths.to_vec();
        for side in [Side::Buy, Side::Sell] {
            for tick in 0..TICKS {
                let held = self.consumer.size_at(side, price(tick));
                if held != self.state.consumer_size(side, price(tick)) {
                    let bits = price(tick).to_bits();
                    let is_past_cut = match side {
                        Side::Buy => self
                            .state
                            .bid_truncated_limit_bits
                            .is_some_and(|c| bits < c),
                        Side::Sell => self
                            .state
                            .ask_truncated_limit_bits
                            .is_some_and(|c| bits > c),
                    };
                    assert!(is_past_cut, "{side:?} {} was not told", price(tick));
                    self.met.untold_past_cut += 1;
                }
                let Some(owner) = content.owner(side, price(tick)) else {
                    self.met.unowned += 1;
                    continue;
                };
                self.met.owned += 1;
                let had = self.venue.book(owner.seq as i64).size(side, tick);
                if held != had {
                    self.wrong += 1;
                    if self.wrong == 1 {
                        self.first_wrong = format!(
                            "{side:?} {} holds {held}, but had {had} at {owner:?}\n{content:?}",
                            price(tick)
                        );
                    }
                }
            }
        }
    }

    fn check_minute_image(&mut self) {
        self.met.minute_images += 1;
        let mut updates = self
            .state
            .minute_image_live(1, InstrumentId::from("BINANCE.BTCUSDTP"));
        let Some(LiveMarketDataUpdate::Update(image)) = updates.pop() else {
            panic!("not one whole update");
        };
        assert!(updates.is_empty());
        let content = image.header.book_content.as_deref();
        assert_eq!(content, self.state.content(false, true, false).as_ref());
        assert!(content.unwrap().is_synthetic_image && !content.unwrap().is_full_snapshot);
    }
}

fn run_all(streams: Streams, seeds: std::ops::Range<u64>) -> Met {
    let mut all = Met::default();
    for seed in seeds {
        let run = Run::new(seed, streams).finish(800);
        assert_eq!(run.wrong, 0, "seed {seed}: {}", run.first_wrong);
        let met = run.met;
        all.plain += met.plain;
        all.behind_fast += met.behind_fast;
        all.exact_fast += met.exact_fast;
        all.behind_bbo += met.behind_bbo;
        all.caught_up += met.caught_up;
        all.fast_leads += met.fast_leads;
        all.fast_lost += met.fast_lost;
        all.bbo_refused += met.bbo_refused;
        all.bbo_inward += met.bbo_inward;
        all.hole_after_inward_bbo += met.hole_after_inward_bbo;
        all.bbo_outward += met.bbo_outward;
        all.reseeded += met.reseeded;
        all.cut_seeds += met.cut_seeds;
        all.minute_images += met.minute_images;
        all.untold_past_cut += met.untold_past_cut;
        all.owned += met.owned;
        all.unowned += met.unowned;
    }
    println!("{all:?}");
    all
}

/// Whatever order the three streams arrive in, a price a depth is said to
/// have holds the venue's quantity as of that depth's own update.
#[test]
fn every_owned_price_holds_what_the_venue_had_at_its_stamp() {
    let streams = Streams {
        fast: true,
        bbo: true,
    };
    let met = run_all(streams, 0..40);
    for (what, times) in [
        ("plain", met.plain),
        ("behind fast", met.behind_fast),
        ("exactly at fast", met.exact_fast),
        ("behind BBO", met.behind_bbo),
        ("caught up", met.caught_up),
        ("fast leads", met.fast_leads),
        ("fast lost", met.fast_lost),
        ("BBO refused", met.bbo_refused),
        ("BBO inward", met.bbo_inward),
        ("a hole after BBO went inward", met.hole_after_inward_bbo),
        ("BBO outward", met.bbo_outward),
        ("reseeded", met.reseeded),
        ("seeded from a cut-off snapshot", met.cut_seeds),
        ("minute images", met.minute_images),
        ("owned prices", met.owned),
        ("prices without an owner", met.unowned),
    ] {
        assert!(times > 0, "never met: {what}");
    }
}

#[test]
fn every_owned_price_is_right_with_fewer_streams() {
    let canonical = run_all(Streams::default(), 100..115);
    assert!(canonical.plain > 0);
    let other = canonical.behind_fast + canonical.exact_fast + canonical.behind_bbo;
    assert_eq!(other + canonical.caught_up, 0);

    let with_bbo = Streams {
        bbo: true,
        ..Streams::default()
    };
    let with_bbo = run_all(with_bbo, 200..215);
    assert!(with_bbo.behind_bbo > 0 && with_bbo.hole_after_inward_bbo > 0);
    assert_eq!(with_bbo.behind_fast + with_bbo.exact_fast, 0);

    let with_fast = Streams {
        fast: true,
        ..Streams::default()
    };
    let with_fast = run_all(with_fast, 300..315);
    assert!(with_fast.behind_fast > 0 && with_fast.exact_fast > 0);
    assert_eq!(with_fast.behind_bbo + with_fast.hole_after_inward_bbo, 0);
}

struct Row(Vec<LevelChange>);

impl RowLevels for Row {
    fn qty_after(&self, side: Side, px: f64) -> Option<f64> {
        let mut changes = self.0.iter();
        changes
            .find(|change| change.side == side && change.price == px)
            .map(|change| change.size)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// The recorder's book of one market and a tracker of our bid in it, given
/// each row as consumers get it.
struct Desk {
    state: BinanceBookState,
    tracker: QueueTracker,
    now: Timestamp,
    /// Pretend that no price is without an owner, as if depth had them all.
    fills_holes: bool,
}

const MS: Timestamp = 1_000_000;

fn order() -> InternalOrderId {
    InternalOrderId::from("bid")
}

impl Desk {
    fn new() -> Self {
        Self {
            state: BinanceBookState::default(),
            tracker: QueueTracker::new(0.01),
            now: 0,
            fills_holes: false,
        }
    }

    fn row(&mut self, content: Option<BookContent>, changes: Vec<LevelChange>, is_snapshot: bool) {
        if changes.is_empty() && !is_snapshot {
            // The recorder publishes nothing.
            return;
        }
        let content = content.map(|mut content| {
            if self.fills_holes {
                for band in content.bid_bands.iter_mut() {
                    if band.depth == NO_OWNER {
                        band.depth = BOOK_IDX;
                    }
                }
            }
            content
        });
        self.now += MS;
        self.tracker.on_packet(self.now);
        let row = Row(changes);
        let change = if is_snapshot {
            BookRowChange::Snapshot(&row)
        } else {
            BookRowChange::Delta(&row)
        };
        self.tracker.on_book_row(content.as_ref(), change);
    }

    fn snapshot(
        &mut self,
        u: i64,
        ms: i64,
        limit: Option<u16>,
        (bids, asks): (&[Level], &[Level]),
    ) {
        let (bids, asks) = self
            .state
            .apply_snapshot(Some(u), Some(ms), limit, bids, asks);
        let bids = bids.iter().map(|l| chg(Side::Buy, l.price, l.size));
        let asks = asks.iter().map(|l| chg(Side::Sell, l.price, l.size));
        let content = self.state.content(true, false, false);
        self.row(content, bids.chain(asks).collect(), true);
    }

    fn depth(&mut self, u: i64, ms: Option<i64>, changes: &[LevelChange]) {
        let deltas = self.state.apply_l2_update(Some(u), ms, changes);
        self.row(self.state.content(false, false, false), deltas, false);
    }

    fn bbo(&mut self, u: Option<i64>, ms: Option<i64>, bid: (f64, f64), ask: (f64, f64)) {
        let deltas = self.state.apply_bbo(u, ms, bid.0, bid.1, ask.0, ask.1);
        self.row(self.state.content(false, false, false), deltas, false);
    }

    fn trade(&mut self, ms: i64, px: f64, qty: f64) {
        self.now += MS;
        self.tracker.on_packet(self.now);
        self.tracker.on_trade(None, px, qty, Side::Sell, Some(ms));
    }

    /// Long enough for every contradiction to be judged.
    fn settle(&mut self) {
        self.now += 2 * CONFIRM_NS;
        self.tracker.on_packet(self.now);
    }

    fn quality(&self) -> QueueQuality {
        self.tracker.quality(&order()).unwrap()
    }

    fn has_content(&self) -> bool {
        self.state.content(false, false, false).is_some()
    }
}

const ASKS: [(f64, f64); 2] = [(103.0, 6.0), (104.0, 7.0)];

fn asks() -> Vec<Level> {
    ASKS.iter().map(|&(price, size)| lvl(price, size)).collect()
}

/// A better bid leaves our price with the quantity an earlier `@bookTicker`
/// gave it, which already lacks a trade that an older diff does not know of.
/// Were that quantity the diff's, the trade would be taken off it twice.
#[test]
fn a_level_the_bbo_left_behind_bounds_nothing() {
    let run = |fills_holes: bool| {
        let mut desk = Desk::new();
        desk.fills_holes = fills_holes;
        // Ours is 1.0 of the 3.0 at 100.
        let bids = [lvl(100.0, 3.0), lvl(99.0, 5.0)];
        desk.snapshot(200, 1_000, Some(1_000), (&bids, &asks()));
        desk.tracker.on_submit(order(), Side::Buy, 100.0, 1.0, 0);
        // 1.5 traded between T=1004 and T=1005.
        desk.bbo(Some(205), Some(1_005), (100.0, 1.5), ASKS[0]);
        desk.bbo(Some(207), Some(1_007), (102.0, 1.0), ASKS[0]);
        desk.tracker.on_accepted(&order(), 1_000);
        desk.depth(204, Some(1_004), &[chg(Side::Buy, 99.0, 4.0)]);
        let bounded = desk.quality();
        desk.trade(1_005, 100.0, 1.5);
        desk.settle();
        (bounded, desk)
    };
    let (quality, mut desk) = run(false);
    assert_eq!(quality, QueueQuality::AwaitingBook);
    assert_eq!(desk.tracker.base_stamp(&order()), None);
    assert_eq!(desk.tracker.counters().upper_breach_total, 0);
    assert!(!desk.tracker.upper_disabled());
    // Depth catches up, and says what the level held.
    let changes = [chg(Side::Buy, 100.0, 1.5), chg(Side::Buy, 102.0, 1.0)];
    desk.depth(208, Some(1_008), &changes);
    assert_eq!(desk.quality(), QueueQuality::Bounded);
    let queue = desk.tracker.get(&order()).unwrap();
    assert_eq!(queue.ahead_qty_upper, 0.5);

    let (quality, desk) = run(true);
    assert_eq!(quality, QueueQuality::Bounded);
    assert_eq!(desk.tracker.counters().upper_breach_total, 1);
    assert!(desk.tracker.upper_disabled());
}

/// A diff without a matching-engine time leaves the book without content
/// until the next one with it. An order that had a bound waits for a whole
/// book.
#[test]
fn a_diff_without_a_match_time_takes_the_content_away() {
    let mut desk = Desk::new();
    let bids = [lvl(100.0, 3.0), lvl(99.0, 5.0)];
    desk.snapshot(200, 1_000, Some(1_000), (&bids, &asks()));
    desk.tracker.on_submit(order(), Side::Buy, 100.0, 1.0, 0);
    desk.tracker.on_accepted(&order(), 1_000);
    desk.depth(201, Some(1_001), &[chg(Side::Buy, 100.0, 4.0)]);
    assert_eq!(desk.quality(), QueueQuality::Bounded);

    desk.depth(202, None, &[chg(Side::Buy, 99.0, 4.0)]);
    assert!(!desk.has_content());
    assert_eq!(desk.quality(), QueueQuality::Stale);
    desk.depth(203, Some(1_003), &[chg(Side::Buy, 100.0, 3.5)]);
    assert!(desk.has_content());
    assert_eq!(desk.quality(), QueueQuality::Stale);
    desk.snapshot(204, 1_004, Some(1_000), (&bids, &asks()));
    assert_eq!(desk.quality(), QueueQuality::Bounded);
    assert_eq!(desk.tracker.counters().recovered_restarts_total, 1);
    assert_eq!(desk.tracker.get(&order()).unwrap().ahead_qty_upper, 2.0);
}

/// A `@bookTicker` without a matching-engine time does so too, and once depth
/// catches up its depth is missing from the content, which is a gap.
#[test]
fn a_bbo_without_a_match_time_is_a_gap_once_depth_catches_up() {
    for had_bound in [true, false] {
        let mut desk = Desk::new();
        let bids = [lvl(100.0, 3.0), lvl(99.0, 5.0)];
        desk.snapshot(200, 1_000, Some(1_000), (&bids, &asks()));
        desk.tracker.on_submit(order(), Side::Buy, 100.0, 1.0, 0);
        if had_bound {
            desk.tracker.on_accepted(&order(), 1_000);
        }
        desk.bbo(Some(201), Some(1_001), (100.0, 4.0), ASKS[0]);
        desk.bbo(Some(202), None, (100.0, 3.5), ASKS[0]);
        assert!(!desk.has_content());
        let expected = if had_bound {
            QueueQuality::Stale
        } else {
            QueueQuality::AwaitingBook
        };
        assert_eq!(desk.quality(), expected);

        desk.depth(203, Some(1_003), &[chg(Side::Buy, 100.0, 3.25)]);
        let content = desk.state.content(false, false, false).unwrap();
        assert!(content.depth(DEPTH_ID_BBO).is_none());
        assert_eq!(desk.quality(), QueueQuality::Stale);
        desk.depth(204, Some(1_004), &[chg(Side::Buy, 100.0, 3.0)]);
        assert_eq!(desk.quality(), QueueQuality::Stale);
        desk.tracker.on_accepted(&order(), 1_000);
        desk.snapshot(205, 1_005, Some(1_000), (&bids, &asks()));
        assert_eq!(desk.quality(), QueueQuality::Bounded);
    }

    // Before any `@bookTicker` with a time, none is missed.
    let mut desk = Desk::new();
    let bids = [lvl(100.0, 3.0)];
    desk.snapshot(200, 1_000, Some(1_000), (&bids, &asks()));
    desk.tracker.on_submit(order(), Side::Buy, 100.0, 1.0, 0);
    desk.bbo(Some(202), None, (100.0, 3.5), ASKS[0]);
    desk.depth(203, Some(1_003), &[chg(Side::Buy, 100.0, 3.25)]);
    assert!(desk.has_content());
    assert_eq!(desk.quality(), QueueQuality::AwaitingBook);
}

/// A frame that changed the book at no known point of the sequence leaves
/// nothing to say when any quantity is from.
#[test]
fn a_frame_without_an_update_id_takes_every_stamp() {
    let seeded = || {
        let mut state = BinanceBookState::default();
        state.apply_snapshot(Some(200), Some(1_000), None, &[lvl(100.0, 3.0)], &asks());
        let (ask, ask_size) = ASKS[0];
        state.apply_bbo(Some(201), Some(1_001), 100.0, 4.0, ask, ask_size);
        assert_eq!(state.content(false, false, false).unwrap().depths.len(), 2);
        (state, ask, ask_size)
    };
    let (mut state, ask, ask_size) = seeded();
    let deltas = state.apply_bbo(None, Some(1_002), 100.0, 2.0, ask, ask_size);
    assert_eq!(deltas.len(), 1);
    assert_eq!((state.book_stamp, state.bbo_stamp), (None, None));
    assert_eq!(state.content(false, false, false), None);

    let (mut state, ..) = seeded();
    state.apply_l2_update(None, Some(1_002), &[chg(Side::Buy, 100.0, 2.0)]);
    assert_eq!(state.book_stamp, None);
    assert_eq!(state.content(false, false, false), None);
}

/// A diff that repeats or goes back in the sequence has still changed the
/// book, which then has no one stamp until the next diff.
#[test]
fn a_plain_diff_that_does_not_advance_takes_the_stamp() {
    for u in [200, 199] {
        let mut state = BinanceBookState::default();
        state.apply_snapshot(Some(200), Some(1_000), None, &[lvl(100.0, 3.0)], &asks());
        state.apply_l2_update(Some(u), Some(1_001), &[chg(Side::Buy, 100.0, 2.0)]);
        assert_eq!(state.content(false, false, false), None);
        state.apply_l2_update(Some(201), Some(1_002), &[chg(Side::Buy, 100.0, 1.0)]);
        let content = state.content(false, false, false).unwrap();
        assert_eq!(content.owner(Side::Buy, 100.0).unwrap().seq, 201);
    }
}

/// A matching-engine time that goes back is passed on as it is, for the
/// tracker to refuse.
#[test]
fn a_match_time_that_goes_back_is_not_hidden() {
    let mut desk = Desk::new();
    let bids = [lvl(100.0, 3.0), lvl(99.0, 5.0)];
    desk.snapshot(200, 1_000, Some(1_000), (&bids, &asks()));
    desk.depth(201, Some(1_010), &[chg(Side::Buy, 100.0, 4.0)]);
    desk.depth(202, Some(1_005), &[chg(Side::Buy, 100.0, 5.0)]);
    let content = desk.state.content(false, false, false).unwrap();
    assert_eq!(
        content.owner(Side::Buy, 100.0).unwrap().content_ts_ms,
        1_005
    );
    assert_eq!(desk.tracker.counters().regressed_rows_total, 1);
}

/// A REST snapshot of 1000 levels a side says nothing of what lies past
/// them: an order there is not one the book forgot.
#[test]
fn an_order_past_a_cut_off_snapshot_awaits_the_book() {
    let bids: Vec<_> = (0..1_000)
        .map(|i| lvl(1_000.0 - f64::from(i) * 0.5, 2.0))
        .collect();
    let asks: Vec<_> = (1..=1_000)
        .map(|i| lvl(1_000.0 + f64::from(i) * 0.5, 2.0))
        .collect();
    let past = 1_000.0 - 1_000.0 * 0.5;
    let run = |limit: Option<u16>| {
        let mut desk = Desk::new();
        desk.tracker.on_submit(order(), Side::Buy, past, 5.0, 0);
        desk.tracker.on_accepted(&order(), 1_000);
        desk.snapshot(200, 1_001, limit, (&bids, &asks));
        desk.depth(201, Some(1_002), &[chg(Side::Buy, 1_000.0, 3.0)]);
        desk.settle();
        desk
    };
    let desk = run(Some(1_000));
    assert_eq!(desk.quality(), QueueQuality::AwaitingBook);
    assert_eq!(desk.tracker.counters().upper_gate_falsified_total, 0);
    let content = desk.state.content(false, false, false).unwrap();
    assert!(content.owner(Side::Buy, past + 0.5).is_some());
    assert!(content.owner(Side::Buy, past).is_none());
    assert!(content.owner(Side::Sell, 1_500.0).is_some());
    assert!(content.owner(Side::Sell, 1_500.5).is_none());

    // Not cut off, it would mean that the level is empty.
    for limit in [None, Some(1_001)] {
        let desk = run(limit);
        assert_eq!(desk.tracker.counters().upper_gate_falsified_total, 1);
    }
}

/// Minute images from replay, which no live book meets: one older than the
/// fast depth the book holds leaves the fresher stamp in place.
#[test]
fn an_image_older_than_fast_depth_keeps_the_stamp() {
    let mut state = BinanceBookState::default();
    let bids = [lvl(100.0, 3.0), lvl(99.0, 5.0)];
    state.apply_snapshot(Some(200), Some(1_000), None, &bids, &asks());
    state.apply_fast_l2_update(205, Some(1_005), Some(200), &[chg(Side::Buy, 100.0, 4.0)]);
    let before = state.content(false, false, false);
    state.apply_snapshot(Some(202), None, None, &bids, &asks());
    assert_eq!(state.content(false, false, false), before);
    assert_eq!(state.consumer_size(Side::Buy, 100.0), 4.0);
}
