//! Queue estimates over the path live data takes: venue frames into the
//! recorder, its envelopes over the wire format, and the live runtime's
//! sequencing and packet checks into the tracker.

use crate::live_feed_health::{FeedAgePolicy, LiveFeedHealth, PreparePacketOutcome};
use monte_core::queue_position::{QueueOnAmend, QueueQuality, QueueTracker};
use monte_core::{InstrumentId, InternalOrderId, Side};
use monte_engine::{MarketDataEngine, MarketDataUpdate};
use monte_market_data::bitget::testing::{TEST_INSTRUMENT, TestRecorder, TestTrade};
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_signals::SignalRegistry;
use std::collections::BTreeMap;
use std::path::Path;

mod exchange;
mod random;

const BASE_MS: i64 = 1_700_000_000_000;
const STEP: f64 = 0.01;

fn root() -> InternalOrderId {
    InternalOrderId::from("root")
}

/// Applies envelopes as the live runtime does, up to the tracker.
struct Consumer {
    tracker: QueueTracker,
    market_data: MarketDataEngine,
    health: LiveFeedHealth,
}

impl Consumer {
    fn new(registry: &SignalRegistry) -> Self {
        let instrument = InstrumentId::from(TEST_INSTRUMENT);
        Self {
            tracker: QueueTracker::new(STEP),
            market_data: MarketDataEngine::from_signal_configs(&[], [instrument], registry)
                .unwrap(),
            health: LiveFeedHealth::new(
                FeedAgePolicy::default(),
                &BTreeMap::new(),
                1_000_000_000,
            ),
        }
    }

    /// Applies one envelope received at `now_ns`. `seen` runs after each
    /// update the tracker is given.
    fn deliver(
        &mut self,
        envelope: &[u8],
        now_ns: u64,
        mut seen: impl FnMut(&QueueTracker, &MarketDataUpdate),
    ) {
        let envelope = parse_market_data_envelope(envelope).unwrap().unwrap();
        let sequence_change = self.health.observe_envelope(
            &mut self.market_data,
            envelope.as_feed_health_ref(),
            envelope.packet.as_ref(),
            now_ns,
        );
        if sequence_change.is_some() {
            self.lose_place();
        }
        let Some(packet) = envelope.packet else {
            return;
        };
        self.tracker.on_packet(now_ns);
        let is_synthetic_image = packet.is_synthetic_image();
        match self.health.prepare_packet(
            &mut self.market_data,
            packet,
            Some(envelope.meta.as_feed_health_ref()),
            now_ns,
        ) {
            PreparePacketOutcome::DroppedOutOfOrder(_) => {
                if !is_synthetic_image {
                    self.lose_place();
                }
            }
            PreparePacketOutcome::Processed { packet, .. } => {
                let Some(packet) = packet else {
                    return;
                };
                for update in packet.updates() {
                    monte_feed::track_queue(&mut self.tracker, update);
                    seen(&self.tracker, update);
                }
                self.market_data.on_packet(packet);
            }
        }
    }

    fn lose_place(&mut self) {
        self.tracker.on_gap(self.tracker.conn_epoch() + 1);
    }
}

/// The envelope with the value of a top-level key replaced, or with the key
/// removed.
fn with_key(envelope: &[u8], key: &str, value: Option<&str>) -> Vec<u8> {
    let text = std::str::from_utf8(envelope).unwrap();
    let start = text.find(&format!("\"{key}\":[")).unwrap();
    let mut depth = 0;
    let len = text[start..]
        .find(|c| {
            depth += i32::from(c == '[') - i32::from(c == ']');
            c == ']' && depth == 0
        })
        .unwrap();
    let rest = &text[start + len + 1..];
    match value {
        Some(value) => format!("{}\"{key}\":{value}{rest}", &text[..start]),
        None => format!("{}{}", &text[..start], rest.strip_prefix(',').unwrap()),
    }
    .into_bytes()
}

fn has_key(envelope: &[u8], key: &str) -> bool {
    std::str::from_utf8(envelope)
        .unwrap()
        .contains(&format!("\"{key}\":["))
}

/// The price `ticks` behind the best one of `side`; negative is better.
fn px(side: Side, ticks: i64) -> f64 {
    let tick = match side {
        Side::Buy => 10_000 - ticks,
        Side::Sell => 10_010 + ticks,
    };
    tick as f64 / 10.0
}

fn opposite(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

const SIDES: [Side; 2] = [Side::Buy, Side::Sell];
/// Where our order rests, in ticks behind the best price.
const OURS: i64 = 5;

/// Venue events of the side our order of 1.0 rests on, each published and
/// consumed at once unless batched. Times are milliseconds after [`BASE_MS`].
struct Chain {
    side: Side,
    recorder: TestRecorder,
    consumer: Consumer,
    /// The last `books50` sequence, and the last of any channel.
    deep_seq: i64,
    seq: i64,
    received_ns: i64,
    batching: bool,
    /// Rewrites envelopes on their way.
    edit: fn(Vec<u8>) -> Vec<u8>,
    images_seen: usize,
}

impl Chain {
    fn new(side: Side) -> Self {
        let mut chain = Self {
            side,
            recorder: TestRecorder::new(Path::new("unused")).unwrap(),
            consumer: Consumer::new(&SignalRegistry::with_builtins()),
            deep_seq: 0,
            seq: 0,
            received_ns: BASE_MS * 1_000_000,
            batching: false,
            edit: |envelope| envelope,
            images_seen: 0,
        };
        chain.submit(OURS);
        chain
    }

    fn accepted(side: Side, created_ms: i64) -> Self {
        let mut chain = Self::new(side);
        chain.accept(created_ms);
        chain
    }

    fn submit(&mut self, ticks: i64) {
        let price = px(self.side, ticks);
        let tracker = &mut self.consumer.tracker;
        tracker.on_removed(&root());
        tracker.on_submit(root(), self.side, price, 1.0, 0);
    }

    fn accept(&mut self, created_ms: i64) {
        self.consumer
            .tracker
            .on_accepted(&root(), BASE_MS + created_ms);
    }

    /// Takes the next sequence number for a frame of `ms`, and the time the
    /// recorder gets it: after the venue sent it.
    fn begin(&mut self, ms: i64) -> i64 {
        self.seq += 1;
        if !self.batching {
            let sent_ns = (BASE_MS + ms) * 1_000_000;
            self.received_ns = sent_ns.max(self.received_ns + 700_000) + 300_000;
        }
        self.received_ns
    }

    fn end(&mut self) {
        if !self.batching {
            self.publish();
        }
    }

    /// Ends the envelope and delivers it.
    fn publish(&mut self) -> usize {
        let envelopes = self.recorder.take_envelopes();
        let published = envelopes.len();
        for envelope in envelopes {
            self.deliver(&envelope);
        }
        published
    }

    fn deliver(&mut self, envelope: &[u8]) {
        let images_seen = &mut self.images_seen;
        self.consumer.deliver(
            &(self.edit)(envelope.to_vec()),
            self.received_ns as u64 + 1_000,
            |_, update| {
                let content = update.header.book_content.as_deref();
                *images_seen += usize::from(content.is_some_and(|c| c.is_synthetic_image));
            },
        );
    }

    /// Everything in `events` goes out in one envelope.
    fn in_one_envelope(&mut self, events: impl FnOnce(&mut Self)) {
        self.received_ns += 50_000_000;
        self.batching = true;
        events(self);
        self.batching = false;
        assert_eq!(self.publish(), 1);
    }

    /// `books1` with `qty` at the best price of our side. The other side
    /// differs each time: a frame that changes nothing publishes no row.
    fn best(&mut self, ms: i64, ticks: i64, qty: f64) {
        let received_ns = self.begin(ms);
        let ours = (px(self.side, ticks), qty);
        let other = (px(opposite(self.side), 0), 5.0 + self.seq as f64);
        let (bid, ask) = match self.side {
            Side::Buy => (ours, other),
            Side::Sell => (other, ours),
        };
        self.recorder
            .books1(self.seq, BASE_MS + ms, received_ns, bid, ask)
            .unwrap();
        self.end();
    }

    fn levels(&self, levels: &[(i64, f64)]) -> Vec<(f64, f64)> {
        let mut levels: Vec<_> = levels.to_vec();
        levels.sort_by_key(|level| level.0);
        levels
            .into_iter()
            .map(|(ticks, qty)| (px(self.side, ticks), qty))
            .collect()
    }

    fn whole(&mut self, ms: i64, levels: &[(i64, f64)]) {
        let received_ns = self.begin(ms);
        let ours = self.levels(levels);
        let other = [(px(opposite(self.side), 0), 5.0)];
        let (bids, asks): (&[_], &[_]) = match self.side {
            Side::Buy => (&ours, &other),
            Side::Sell => (&other, &ours),
        };
        self.recorder
            .books50_snapshot(self.seq, BASE_MS + ms, received_ns, bids, asks)
            .unwrap();
        self.deep_seq = self.seq;
        self.end();
    }

    fn deep(&mut self, ms: i64, levels: &[(i64, f64)]) {
        self.deep_from(self.deep_seq, ms, levels);
    }

    /// A `books50` update that follows a state we never got.
    fn deep_gap(&mut self, ms: i64) {
        self.deep_from(self.deep_seq + 1_000, ms, &[(9, 1.0)]);
        assert!(!self.recorder.books50_is_synced());
    }

    fn deep_from(&mut self, previous: i64, ms: i64, levels: &[(i64, f64)]) {
        let received_ns = self.begin(ms);
        let ours = self.levels(levels);
        let (bids, asks): (&[_], &[_]) = match self.side {
            Side::Buy => (&ours, &[]),
            Side::Sell => (&[], &ours),
        };
        self.recorder
            .books50_update((previous, self.seq), BASE_MS + ms, received_ns, bids, asks)
            .unwrap();
        self.deep_seq = self.seq;
        self.end();
    }

    /// Someone trades against our side.
    fn trade(&mut self, id: u64, ms: i64, ticks: i64, size: f64) {
        self.print(id, ms, ticks, size, opposite(self.side));
    }

    fn print(&mut self, id: u64, ms: i64, ticks: i64, size: f64, aggressor: Side) {
        let received_ns = self.begin(ms);
        let trade = TestTrade {
            id,
            venue_ms: BASE_MS + ms,
            aggressor,
            price: px(self.side, ticks),
            size,
        };
        self.recorder.trades(&[trade], received_ns).unwrap();
        self.end();
    }

    /// Whatever is published by `events` is lost on the way.
    fn lost(&mut self, events: impl FnOnce(&mut Self)) {
        self.received_ns += 50_000_000;
        self.batching = true;
        events(self);
        self.batching = false;
        assert_eq!(self.recorder.take_envelopes().len(), 1);
    }

    fn upper(&self) -> Option<f64> {
        self.consumer
            .tracker
            .get(&root())
            .map(|queue| (queue.ahead_qty_upper * 1e9).round() / 1e9)
    }

    fn base_upper(&self) -> Option<f64> {
        self.consumer.tracker.base_upper(&root())
    }

    fn quality(&self) -> QueueQuality {
        self.consumer.tracker.quality(&root()).unwrap()
    }

    fn state(&self) -> (QueueQuality, Option<f64>) {
        (self.quality(), self.upper())
    }

    fn base_ms(&self) -> i64 {
        let stamp = self.consumer.tracker.base_stamp(&root()).unwrap();
        stamp.content_ts_ms - BASE_MS
    }
}

const AWAITING: (QueueQuality, Option<f64>) = (QueueQuality::AwaitingBook, None);
const STALE: (QueueQuality, Option<f64>) = (QueueQuality::Stale, None);

/// T-01.
#[test]
fn a_frame_from_before_entry_gives_no_estimate() {
    for side in SIDES {
        let mut chain = Chain::accepted(side, 1_000);
        chain.whole(999, &[(OURS, 10.0)]);
        assert_eq!(chain.state(), AWAITING);
        chain.deep(1_001, &[(OURS, 11.0)]);
        assert_eq!(chain.upper(), Some(10.0));
    }
}

/// An order of ours with 10 ahead, in a book from 1001.
fn ten_ahead(side: Side) -> Chain {
    let mut chain = Chain::accepted(side, 1_000);
    chain.whole(1_001, &[(OURS, 11.0)]);
    assert_eq!(chain.upper(), Some(10.0));
    chain
}

/// T-02: the book shows a trade before the trade arrives. Whatever later
/// trade or frame shares its envelope, it carries its own time and takes
/// nothing off twice.
#[test]
fn a_trade_the_book_already_shows_is_not_taken_off_again() {
    for side in SIDES {
        let mut chain = ten_ahead(side);
        chain.deep(1_005, &[(OURS, 9.0)]);
        chain.trade(1, 1_005, OURS, 2.0);
        assert_eq!((chain.upper(), chain.base_upper()), (Some(8.0), Some(8.0)));

        // The trade first.
        let mut chain = ten_ahead(side);
        chain.trade(1, 1_005, OURS, 2.0);
        assert_eq!((chain.upper(), chain.base_upper()), (Some(8.0), Some(10.0)));
        chain.deep(1_005, &[(OURS, 9.0)]);
        assert_eq!((chain.upper(), chain.base_upper()), (Some(8.0), Some(8.0)));

        // A: a later trade away from us in the same envelope.
        let mut chain = ten_ahead(side);
        chain.deep(1_005, &[(OURS, 9.0)]);
        chain.in_one_envelope(|chain| {
            chain.trade(1, 1_005, OURS, 2.0);
            chain.print(2, 1_021, OURS - 1, 1.0, side);
        });
        assert_eq!(chain.upper(), Some(8.0));

        // C: the frame that shows it in the same envelope, on either side.
        for trade_first in [true, false] {
            let mut chain = ten_ahead(side);
            chain.in_one_envelope(|chain| {
                if trade_first {
                    chain.trade(1, 1_005, OURS, 2.0);
                }
                chain.deep(1_005, &[(OURS, 9.0)]);
                if !trade_first {
                    chain.trade(1, 1_005, OURS, 2.0);
                }
            });
            assert_eq!(chain.upper(), Some(8.0), "trade first: {trade_first}");
            assert_eq!(chain.base_upper(), Some(8.0));
        }
    }
}

/// T-02 B: a trade whose venue time the publisher does not send takes nothing
/// off, and is no evidence of a breach.
#[test]
fn a_trade_without_its_venue_time_takes_nothing_off() {
    let mut chain = ten_ahead(Side::Buy);
    chain.deep(1_005, &[(OURS, 9.0)]);
    chain.edit = |envelope| with_key(&envelope, "trade_ts_ms", None);
    chain.trade(1, 1_005, OURS, 2.0);
    assert_eq!(chain.upper(), Some(8.0));
    chain.trade(2, 1_009, OURS, 9.0);
    assert_eq!(chain.upper(), Some(8.0));
    chain.received_ns += 3_000_000_000;
    chain.edit = |envelope| envelope;
    chain.deep(4_000, &[(9, 1.0)]);
    let counters = chain.consumer.tracker.counters();
    assert_eq!(counters.void_missing_trade_ts_total, 1);
    assert_eq!(counters.upper_breach_total, 0);
}

/// T-02 and T-71: envelopes of a recorder that has neither key never give an
/// estimate.
#[test]
fn envelopes_without_the_new_keys_give_no_estimate() {
    let mut chain = Chain::accepted(Side::Buy, 990);
    chain.edit = |mut envelope| {
        for key in ["book_content", "trade_ts_ms"] {
            if has_key(&envelope, key) {
                envelope = with_key(&envelope, key, None);
            }
        }
        envelope
    };
    chain.whole(1_000, &[(OURS, 11.0)]);
    assert_eq!(chain.state(), AWAITING);
    chain.best(1_003, OURS, 10.0);
    assert_eq!(chain.state(), AWAITING);
    chain.deep(1_005, &[(OURS, 9.0)]);
    assert_eq!(chain.state(), AWAITING);
    chain.trade(1, 1_005, OURS, 2.0);
    assert_eq!(chain.state(), AWAITING);
    chain.recorder.minute_image(chain.received_ns + 1).unwrap();
    chain.publish();
    assert_eq!(chain.upper(), None);
}

/// How our order gets to its price in T-69.
#[derive(Clone, Copy, PartialEq)]
enum Entry {
    Submitted,
    /// An amendment that loses the queue, in effect at 990.
    Amended,
}

/// T-69: our price is the best and `books1` supplies it; then someone
/// improves, and `books50`, last sent before our entry, does.
struct Handover {
    side: Side,
    entry: Entry,
    /// 5 more join at 985, before us.
    joined: bool,
    /// `books1` sends a frame from after our entry before the handover.
    seen_first: bool,
}

impl Handover {
    fn start(&self) -> Chain {
        let mut chain = Chain::new(self.side);
        if self.entry == Entry::Amended {
            chain.submit(8);
            chain.accept(900);
        }
        chain.whole(980, &[(OURS, 10.0), (8, 3.0)]);
        if self.entry == Entry::Amended {
            assert_eq!(chain.upper(), Some(2.0));
            chain.consumer.tracker.on_amended(
                &root(),
                px(self.side, OURS),
                1.0,
                QueueOnAmend::LosesQueue,
            );
        }
        chain
    }

    fn report(&self, chain: &mut Chain) {
        match self.entry {
            Entry::Submitted => chain.accept(990),
            Entry::Amended => chain
                .consumer
                .tracker
                .on_amend_effective(&root(), BASE_MS + 990),
        }
    }

    fn before_report(&self, chain: &mut Chain) {
        if self.joined {
            chain.best(985, OURS, 15.0);
        }
        chain.best(990, OURS, self.level());
    }

    fn level(&self) -> f64 {
        if self.joined { 16.0 } else { 11.0 }
    }

    fn after_report(&self, chain: &mut Chain) {
        if self.seen_first {
            chain.best(991, OURS, self.level());
        }
        chain.best(993, OURS - 1, 2.0);
    }
}

#[test]
fn a_price_handed_to_an_older_depth_is_judged_by_that_depths_time() {
    for side in SIDES {
        for entry in [Entry::Submitted, Entry::Amended] {
            for joined in [true, false] {
                let case = Handover {
                    side,
                    entry,
                    joined,
                    seen_first: false,
                };
                let ahead = case.level() - 1.0;
                let mut chain = case.start();
                case.before_report(&mut chain);
                case.report(&mut chain);
                assert_eq!(chain.state(), AWAITING);
                case.after_report(&mut chain);
                assert_eq!(chain.state(), AWAITING, "the row's own time says 9");
                chain.deep(1_000, &[(OURS, case.level())]);
                assert_eq!(chain.upper(), Some(ahead));
                assert_eq!(chain.base_ms(), 1_000);

                let case = Handover {
                    seen_first: true,
                    ..case
                };
                let mut chain = case.start();
                case.before_report(&mut chain);
                case.report(&mut chain);
                chain.best(991, OURS, case.level());
                assert_eq!(chain.upper(), Some(ahead));
                chain.best(993, OURS - 1, 2.0);
                assert_eq!(chain.upper(), Some(ahead));
                assert_eq!(chain.base_ms(), 991);
            }
        }
    }
}

/// T-69 E: one envelope or many, the rows and trades mean the same; only the
/// trade later than the last frame of our price shows.
#[test]
fn one_envelope_means_what_many_do() {
    for side in SIDES {
        for seen_first in [false, true] {
            let run = |together: bool| {
                let case = Handover {
                    side,
                    entry: Entry::Submitted,
                    joined: true,
                    seen_first,
                };
                let mut chain = case.start();
                case.report(&mut chain);
                let events = |chain: &mut Chain| {
                    case.before_report(chain);
                    case.after_report(chain);
                    chain.trade(1, 998, OURS, 1.0);
                    chain.deep(1_000, &[(OURS, 16.0)]);
                    chain.trade(2, 1_003, OURS, 2.0);
                };
                if together {
                    chain.in_one_envelope(events);
                } else {
                    events(&mut chain);
                }
                assert_eq!(chain.base_ms(), 1_000);
                (chain.state(), chain.base_upper())
            };
            let expected = ((QueueQuality::Bounded, Some(13.0)), Some(15.0));
            assert_eq!(run(false), expected);
            assert_eq!(run(true), expected);
        }
    }
}

/// T-69 F and G: the outermost price of each depth is still that depth's, and
/// one tick further is nobody's.
#[test]
fn the_outermost_price_of_a_depth_belongs_to_it() {
    for side in SIDES {
        let depth_at = |ticks: i64, best_ms: i64| {
            let mut chain = Chain::new(side);
            chain.submit(ticks);
            chain.accept(990);
            let fifty: Vec<_> = (1..=50).map(|ticks| (ticks, 16.0)).collect();
            chain.whole(1_000, &fifty);
            chain.best(best_ms, 1, 16.0);
            let stamp = chain.consumer.tracker.base_stamp(&root());
            (chain.upper(), stamp.map(|stamp| stamp.depth_id))
        };
        assert_eq!(depth_at(50, 1_001), (Some(15.0), Some(50)));
        assert_eq!(depth_at(51, 1_001), (None, None));
        assert_eq!(depth_at(2, 1_001), (Some(15.0), Some(50)));
        assert_eq!(depth_at(1, 1_001), (Some(15.0), Some(1)));
    }
}

/// T-70: `books50` loses its place while `books1` keeps its own. Only the
/// snapshot of the new subscription restores the estimate, and at once only
/// if it is from after our entry.
#[test]
fn a_lost_depth_ends_the_estimate_until_its_snapshot() {
    for side in SIDES {
        for (snapshot_ms, expected) in [
            (985, AWAITING),
            (990, AWAITING),
            (995, (QueueQuality::Bounded, Some(12.0))),
        ] {
            let mut chain = Chain::accepted(side, 990);
            chain.whole(991, &[(OURS, 16.0)]);
            chain.best(992, OURS - 1, 2.0);
            assert_eq!(chain.upper(), Some(15.0));
            chain.deep_gap(1_000);
            assert_eq!(chain.state(), STALE);
            chain.best(1_001, OURS, 9.0);
            chain.best(1_002, OURS, 8.0);
            assert_eq!(chain.state(), STALE);
            chain.whole(snapshot_ms, &[(OURS - 1, 1.0), (OURS, 13.0)]);
            assert_eq!(chain.state().0, expected.0, "a snapshot from {snapshot_ms}");
            if expected == AWAITING {
                assert_eq!(chain.upper(), None);
                chain.deep(1_010, &[(OURS, 12.0)]);
                assert_eq!(chain.upper(), Some(11.0));
            }
        }
    }
}

/// T-70 A: both depths hold only our price, so losing one changes no level
/// and publishes no row. The next row shows it.
#[test]
fn a_lost_depth_that_changes_nothing_shows_in_the_next_row() {
    for side in SIDES {
        let mut chain = Chain::accepted(side, 990);
        chain.whole(991, &[(OURS, 16.0)]);
        chain.best(992, OURS, 16.0);
        assert_eq!(chain.upper(), Some(15.0));
        chain.batching = true;
        chain.deep_gap(1_000);
        chain.batching = false;
        assert_eq!(chain.publish(), 0);
        chain.best(1_001, OURS, 9.0);
        assert_eq!(chain.state(), STALE);
        chain.whole(1_010, &[(OURS, 9.0)]);
        assert_eq!(chain.upper(), Some(8.0));
    }
}

/// T-70 B: the envelope that said so is lost. The gap in the publisher's
/// sequence ends the estimate before the next packet is applied.
#[test]
fn a_lost_envelope_ends_the_estimate_before_the_next_packet() {
    let mut chain = ten_ahead(Side::Buy);
    chain.lost(|chain| chain.deep(1_004, &[(OURS, 20.0)]));
    chain.in_one_envelope(|chain| chain.deep(1_006, &[(9, 1.0)]));
    assert_eq!(chain.state(), STALE);

    let mut chain = ten_ahead(Side::Buy);
    chain.best(1_002, OURS - 1, 1.0);
    chain.lost(|chain| chain.deep_gap(1_004));
    chain.batching = true;
    chain.best(1_006, OURS, 3.0);
    chain.batching = false;
    let envelope = chain.recorder.take_envelopes().remove(0);
    let mut qualities = Vec::new();
    let now_ns = chain.received_ns as u64;
    chain.consumer.deliver(&envelope, now_ns, |tracker, _| {
        qualities.push(tracker.quality(&root()).unwrap());
    });
    assert!(!qualities.is_empty());
    assert!(qualities.iter().all(|q| *q == QueueQuality::Stale));
}

/// T-70 C: a price that falls out of the fifty levels has no estimate, not
/// one of zero, and one again when it is back.
#[test]
fn a_price_that_leaves_the_visible_depth_has_no_estimate() {
    for side in SIDES {
        let mut chain = Chain::new(side);
        chain.submit(50);
        chain.accept(990);
        let fifty: Vec<_> = (1..=50).map(|ticks| (ticks, 16.0)).collect();
        chain.whole(1_000, &fifty);
        assert_eq!(chain.upper(), Some(15.0));
        chain.deep(1_020, &[(0, 1.0), (50, 0.0)]);
        assert_eq!(chain.state(), AWAITING);
        chain.deep(1_040, &[(1, 15.0)]);
        assert_eq!(chain.state(), AWAITING);
        chain.deep(1_060, &[(0, 0.0), (50, 12.0)]);
        assert_eq!(chain.upper(), Some(11.0));
    }
}

/// T-71: the minute image carries the recorder's clock and quantities from
/// before our entry. In any state it changes nothing.
#[test]
fn a_minute_image_changes_nothing() {
    for side in SIDES {
        for state in [
            QueueQuality::AwaitingBook,
            QueueQuality::Bounded,
            QueueQuality::Stale,
        ] {
            let mut chain = Chain::new(side);
            chain.whole(980, &[(OURS, 10.0)]);
            chain.accept(990);
            match state {
                QueueQuality::AwaitingBook => {}
                QueueQuality::Bounded => chain.deep(991, &[(OURS, 16.0)]),
                QueueQuality::Stale => chain.consumer.lose_place(),
            }
            assert_eq!(chain.quality(), state);
            let tracker = &chain.consumer.tracker;
            let before = (tracker.get(&root()), tracker.base_stamp(&root()));
            chain.received_ns += 5_000_000;
            chain.recorder.minute_image(chain.received_ns).unwrap();
            chain.publish();
            assert_eq!(chain.images_seen, 1);
            let tracker = &chain.consumer.tracker;
            let after = (tracker.get(&root()), tracker.base_stamp(&root()));
            assert_eq!((chain.quality(), after), (state, before));
        }
    }
}

/// T-71: after a lost envelope the image restores the feed. The estimate still waits for the venue's own snapshot.
#[test]
fn a_minute_image_that_reseeds_the_feed_does_not_restore_the_estimate() {
    let mut chain = ten_ahead(Side::Buy);
    chain.lost(|chain| chain.deep(1_004, &[(OURS, 20.0)]));
    chain.deep(1_006, &[(9, 1.0)]);
    chain.received_ns += 5_000_000;
    chain.recorder.minute_image(chain.received_ns).unwrap();
    chain.publish();
    assert_eq!(chain.images_seen, 1);
    assert_eq!(chain.state(), STALE);
    chain.deep(1_020, &[(OURS, 9.0)]);
    assert_eq!(chain.state(), STALE);
    chain.whole(1_030, &[(OURS, 9.0)]);
    assert_eq!(chain.upper(), Some(8.0));
}

/// An image carries the time its last book frame arrived. After a trade that
/// is out of order, and the image is dropped. Unlike a venue snapshot, it
/// takes no book with it.
#[test]
fn a_dropped_minute_image_does_not_end_the_estimate() {
    let mut chain = ten_ahead(Side::Buy);
    chain.deep(1_005, &[(9, 1.0)]);
    chain.trade(1, 1_007, OURS - 1, 1.0);
    chain.received_ns += 5_000_000;
    chain.recorder.minute_image(chain.received_ns).unwrap();
    chain.publish();
    assert_eq!(chain.images_seen, 0);
    assert_eq!(chain.upper(), Some(10.0));

    chain.received_ns = BASE_MS * 1_000_000;
    chain.whole(1_004, &[(OURS, 11.0)]);
    assert_eq!(chain.state(), STALE);
}
