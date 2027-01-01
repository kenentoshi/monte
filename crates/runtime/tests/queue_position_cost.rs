//! T-58: what queue estimates add to the live path. Reading an envelope may
//! allocate once per book row for its content and once for its trade times,
//! and nothing else here allocates at all. Time it with
//! `cargo test --release -p monte-runtime --test queue_position_cost -- --ignored --nocapture`.

use monte_actors::{OrderIntent, RestingOrder};
use monte_core::queue_position::QueueQuality;
use monte_core::{ActorId, InstrumentId, Side, VenueOrderId};
use monte_execution::{OrderEvent, OrderManager};
use monte_feed::MarketDataPacket;
use monte_market_data::bitget::testing::{TEST_INSTRUMENT, TestRecorder, TestTrade};
use monte_market_data::live_consume::parse_market_data_envelope;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

/// The system allocator, counting each thread's allocations.
struct Counts;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn note() {
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
}

// SAFETY: every call goes to `System` unchanged.
unsafe impl GlobalAlloc for Counts {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note();
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counts = Counts;

fn allocations<T>(run: impl FnOnce() -> T) -> (usize, T) {
    let before = ALLOCATIONS.with(Cell::get);
    let made = black_box(run());
    (ALLOCATIONS.with(Cell::get) - before, made)
}

const BASE_MS: i64 = 1_700_000_000_000;
/// As many orders a side as a tracker is meant for.
const ORDERS: usize = 8;

fn px(side: Side, level: usize) -> f64 {
    match side {
        Side::Buy => (10_000 - level) as f64 / 10.0,
        Side::Sell => (10_010 + level) as f64 / 10.0,
    }
}

/// A millisecond of the market an envelope: `books1` in each, trades in every
/// fourth, and `books50` in every twentieth.
fn envelopes(count: usize) -> Vec<Vec<u8>> {
    let mut recorder = TestRecorder::new(Path::new("unused")).unwrap();
    let side = |side, levels: usize, salt: usize| -> Vec<(f64, f64)> {
        let size = |level| 1_000.0 + ((salt + level) % 97) as f64;
        (0..levels)
            .map(|level| (px(side, level), size(level)))
            .collect()
    };
    let (mut published, mut deep_seq) = (Vec::with_capacity(count), 1);
    for i in 0..count {
        let seq = i as i64 + 1;
        let (venue_ms, received_ns) = (BASE_MS + seq, (BASE_MS + seq) * 1_000_000 + 300_000);
        if i == 0 {
            let (bids, asks) = (side(Side::Buy, 50, i), side(Side::Sell, 50, i));
            recorder
                .books50_snapshot(seq, venue_ms, received_ns, &bids, &asks)
                .unwrap();
        } else if i % 20 == 0 {
            let (bids, asks) = (side(Side::Buy, 20, i), side(Side::Sell, 20, i));
            recorder
                .books50_update((deep_seq, seq), venue_ms, received_ns, &bids, &asks)
                .unwrap();
            deep_seq = seq;
        }
        let (bids, asks) = (side(Side::Buy, 1, i), side(Side::Sell, 1, i));
        recorder
            .books1(seq, venue_ms, received_ns, bids[0], asks[0])
            .unwrap();
        if i % 4 == 0 {
            let trade = |n: u64| TestTrade {
                id: i as u64 * 4 + n,
                venue_ms,
                aggressor: if n.is_multiple_of(2) {
                    Side::Sell
                } else {
                    Side::Buy
                },
                price: px(
                    if n.is_multiple_of(2) {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    0,
                ),
                size: 0.001,
            };
            recorder
                .trades(&[trade(0), trade(1), trade(2)], received_ns)
                .unwrap();
        }
        published.extend(recorder.take_envelopes());
    }
    published
}

/// The envelope as a recorder that knows neither key writes it.
fn without_times(envelope: &[u8]) -> Vec<u8> {
    let mut text = String::from_utf8(envelope.to_vec()).unwrap();
    for key in ["\"book_content\":[", "\"trade_ts_ms\":["] {
        let Some(start) = text.find(key) else {
            continue;
        };
        let mut depth = 0;
        let len = text[start..]
            .find(|c| {
                depth += i32::from(c == '[') - i32::from(c == ']');
                c == ']' && depth == 0
            })
            .unwrap();
        assert_eq!(text.as_bytes()[start + len + 1], b',');
        text.replace_range(start..start + len + 2, "");
    }
    text.into_bytes()
}

fn parse(envelope: &[u8]) -> MarketDataPacket {
    let parsed = parse_market_data_envelope(envelope).unwrap().unwrap();
    parsed.packet.unwrap()
}

/// An order manager with [`ORDERS`] tracked orders a side, and the orders as
/// their actors see them.
struct Tracked {
    manager: OrderManager,
    instrument: InstrumentId,
    orders: Vec<RestingOrder>,
}

impl Tracked {
    fn new() -> Self {
        let instrument = InstrumentId::from(TEST_INSTRUMENT);
        let mut manager = OrderManager::new("Strategy:test");
        manager.track_queue_on(instrument.clone(), 0.01);
        let mut orders = Vec::new();
        for level in 0..ORDERS {
            let actor_id = ActorId::from(format!("Quoter:q{level}"));
            for side in [Side::Buy, Side::Sell] {
                let submit = OrderIntent::SubmitLimit {
                    actor_id: actor_id.clone(),
                    instrument: instrument.clone(),
                    side,
                    price: px(side, level),
                    quantity: 1.0,
                    post_only: true,
                };
                let requests = manager.apply_intents([submit], 0).unwrap();
                let id = requests[0].internal_order_id().clone();
                let accepted = OrderEvent::Accepted {
                    timestamp: 1,
                    venue_order_id: VenueOrderId::from(format!("venue-{id}")),
                    internal_order_id: id,
                    transaction_hash: None,
                };
                let created_ns = BASE_MS as u64 * 1_000_000;
                manager
                    .apply_timed_order_event(accepted, Some(created_ns))
                    .unwrap();
            }
            orders.extend(manager.resting_orders_for(&actor_id, &instrument));
        }
        Self {
            manager,
            instrument,
            orders,
        }
    }

    /// What a strategy does with a packet before its feeds apply it.
    fn track(&mut self, packet: &MarketDataPacket) {
        for tracker in self.manager.queue_trackers_mut() {
            tracker.on_packet(packet.timestamp());
        }
        let tracker = self.manager.queue_tracker_mut(&self.instrument).unwrap();
        for update in packet.updates() {
            monte_feed::track_queue(tracker, update);
        }
        self.manager
            .refresh_queue_estimates(&self.instrument, &mut self.orders);
    }

    /// Every order had its estimate to the end, so the trackers did all their
    /// work.
    fn assert_all_bounded(&self) {
        let tracker = self.manager.queue_tracker(&self.instrument).unwrap();
        assert!(!tracker.upper_disabled() && !tracker.trades_disabled());
        assert_eq!(self.orders.len(), 2 * ORDERS);
        for order in &self.orders {
            let quality = tracker.quality(&order.internal_order_id);
            assert_eq!(quality, Some(QueueQuality::Bounded));
            assert!(order.queue.is_some());
        }
    }
}

#[test]
fn queue_estimates_allocate_only_the_times_an_envelope_carries() {
    let mut tracked = Tracked::new();
    let envelopes = envelopes(4_000);
    // The header is remembered, and the buffer updates are parsed into has
    // grown to what the largest envelope needs, before anything is counted.
    for envelope in &envelopes {
        parse(envelope);
    }
    let (mut rows_seen, mut trades_seen) = (0, 0);
    for envelope in &envelopes {
        let (with_times, packet) = allocations(|| parse(envelope));
        let old = without_times(envelope);
        let (without, old_packet) = allocations(|| parse(&old));
        assert_eq!(packet.updates().len(), old_packet.updates().len());
        let rows = (packet.updates().iter())
            .filter(|update| update.header.book_content.is_some())
            .count();
        let has_trade_times = envelope
            .windows(13)
            .any(|window| window == b"\"trade_ts_ms\"");
        assert!(rows <= 8);
        let allowed = rows + usize::from(has_trade_times);
        assert!(
            with_times <= without + allowed,
            "{with_times} allocations with times and {without} without: {}",
            String::from_utf8_lossy(envelope)
        );
        rows_seen += rows;
        trades_seen += usize::from(has_trade_times);

        assert_eq!(allocations(|| tracked.track(&packet)).0, 0);
    }
    assert!(rows_seen >= envelopes.len() && trades_seen >= envelopes.len() / 5);
    tracked.assert_all_bounded();
}

fn p99_and_max(mut values: Vec<i64>) -> String {
    let worst = (0..values.len()).max_by_key(|&at| values[at]).unwrap();
    values.sort_unstable();
    let p99 = values[(values.len() - 1) * 99 / 100];
    let max = values[values.len() - 1];
    format!("n={} P99={p99}ns Max={max}ns at {worst}", values.len())
}

/// Plays the same envelopes several times. What the code costs an envelope it
/// costs it every time, and what the machine does to one it does not, so the
/// least time of each envelope is printed beside every time measured.
#[test]
#[ignore = "a measurement, for a release build on a quiet machine"]
fn time_queue_estimates() {
    const PASSES: usize = 7;
    const NAMES: [&str; 4] = [
        "parse with times",
        "parse without",
        "added to parse",
        "queue track",
    ];
    let envelopes = envelopes(100_000);
    let old: Vec<_> = envelopes
        .iter()
        .map(|envelope| without_times(envelope))
        .collect();
    let nanos = |start: Instant| start.elapsed().as_nanos() as i64;
    let time = |envelope: &[u8]| {
        let start = Instant::now();
        let packet = black_box(parse(envelope));
        (nanos(start), packet)
    };
    // Reading the first envelope of an instrument sets up its name.
    println!("first envelope: {}ns", time(&old[0]).0);
    let mut raw = [const { Vec::new() }; 4];
    let mut least = vec![[i64::MAX; 4]; envelopes.len()];
    for pass in 0..PASSES {
        let mut tracked = Tracked::new();
        for (i, (envelope, old)) in envelopes.iter().zip(&old).enumerate() {
            // Whichever goes second finds warmer caches, so they take turns.
            let ((with_times, packet), (without, _)) = if (i + pass) % 2 == 0 {
                let new = time(envelope);
                (new, time(old))
            } else {
                let old = time(old);
                (time(envelope), old)
            };
            let start = Instant::now();
            tracked.track(&packet);
            let track = nanos(start);
            let least = &mut least[i];
            for (at, ns) in [with_times, without, with_times - without, track]
                .into_iter()
                .enumerate()
            {
                raw[at].push(ns);
                least[at] = least[at].min(ns);
            }
        }
        tracked.assert_all_bounded();
    }
    for times in &mut least {
        times[2] = times[0] - times[1];
    }
    for (at, name) in NAMES.into_iter().enumerate() {
        let least = least.iter().map(|times| times[at]).collect();
        println!(
            "{name}: every time {}",
            p99_and_max(std::mem::take(&mut raw[at]))
        );
        println!("{name}: least of {PASSES} {}", p99_and_max(least));
    }
}
