//! What a consumer pays for an envelope from its bytes to the bound on each
//! resting order: `live_consume`, the queue trackers, and the feed. Time it
//! on one core of a quiet machine:
//! `taskset -c 3 cargo test --release -p monte-runtime --test queue_track_bench -- --ignored --nocapture --test-threads=1`.

mod binance;
mod bitget;

use monte_actors::OrderSizeRules;
use monte_config::StrategyConfig;
use monte_core::{Side, VenueOrderId};
use monte_execution::{OrderEvent, OrderRequest};
use monte_feed::{BookSnapshot, FeedBookLevel, MarketDataPacket};
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_signals::SignalRegistry;
use monte_strategy::{RuntimeBuildOptions, StrategyEngine};
use serde_json::json;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;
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
const REFERENCE: &str = "REF.ETHUSDT";
/// As many orders a side as a tracker is meant for.
const ORDERS: usize = 8;
/// Envelopes played before any is timed: they grow the buffers and learn the
/// instrument.
const WARM_UP: usize = 1_000;

/// The price `level` ticks behind the best of `side`; negative is better.
fn px(side: Side, level: i64) -> f64 {
    match side {
        Side::Buy => (10_000 - level) as f64 / 10.0,
        Side::Sell => (10_010 + level) as f64 / 10.0,
    }
}

fn parse(envelope: &[u8]) -> Option<MarketDataPacket> {
    parse_market_data_envelope(envelope)
        .unwrap()
        .unwrap()
        .packet
}

/// An engine that was given `first`, the snapshot of `instrument`, and then
/// had [`ORDERS`] orders a side accepted on it, one a level from the best
/// price out. Only orders sent after the content was first seen are tracked.
fn quoting_engine(instrument: &str, first: MarketDataPacket) -> StrategyEngine {
    let quoter = |level: usize| {
        // Just inside the level, which quotes round away from the middle.
        let edge = 0.5 + 0.1 * level as f64 - 0.02;
        json!({
            "id": format!("Quoter:q{level}"), "type": "Quoter", "valuation": "Midpoint:fair",
            "instrument": instrument, "quantity": 1, "iterations_widen": 50,
            "iterations_max": 100, "baseline_edge_bps": edge / 1_000.5 * 1e4,
            "prop_skew_entry": 0.0, "prop_skew_exit": 0.0, "prop_maintain": 0.3,
            "post_only": true
        })
    };
    let config = json!({
        "actors": (0..ORDERS).map(quoter).collect::<Vec<_>>(),
        "signals": [{"id": "Midpoint:fair", "type": "Midpoint", "instrument": REFERENCE}],
        "feeds": [{"instrument": instrument}, {"instrument": REFERENCE}],
        "pnl_monitor_params": {
            "drawdown_reduce": 500, "drawdown_shutdown": 1500, "pnl_mark_resume_delay_seconds": 0
        }
    });
    let config = StrategyConfig::from_json(&config.to_string()).unwrap();
    let rules = OrderSizeRules {
        size_units: Some(100.0),
        min_notional: 0.0,
        min_quantity: 0.0,
    };
    let options = RuntimeBuildOptions::new(0.1).with_order_rules(instrument, rules);
    let registry = SignalRegistry::with_builtins();
    let mut engine = StrategyEngine::from_config(&config, &options, &registry).unwrap();

    let created_ns = BASE_MS as u64 * 1_000_000 + 1_500_000;
    let level = |side| [FeedBookLevel::aggregate(px(side, 0), 1_000.0)];
    let reference = BookSnapshot::new(created_ns, REFERENCE, level(Side::Buy), level(Side::Sell));
    let mut requests = Vec::new();
    for packet in [first, MarketDataPacket::book_snapshot(reference)] {
        requests.extend(engine.on_market_data_packet(packet).unwrap().order_requests);
    }
    let mut prices = [Vec::new(), Vec::new()];
    let mut accepted = Vec::new();
    for request in &requests {
        let OrderRequest::Submit(submit) = request else {
            panic!("expected submits, got {request:?}");
        };
        prices[usize::from(submit.side == Side::Sell)].push(submit.price);
        let event = OrderEvent::Accepted {
            timestamp: created_ns,
            internal_order_id: submit.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(format!("venue-{}", accepted.len())),
            transaction_hash: None,
        };
        accepted.push((event, Some(created_ns)));
    }
    let levels = |side| {
        (0..ORDERS as i64)
            .map(|level| px(side, level))
            .collect::<Vec<_>>()
    };
    assert_eq!(prices, [levels(Side::Buy), levels(Side::Sell)]);
    engine.on_timed_order_events(accepted).unwrap();
    engine
}

/// How many resting orders have a bound.
fn bounded(engine: &StrategyEngine) -> usize {
    let actors = engine.strategy.actors().iter();
    actors
        .flat_map(|slot| &slot.resting_orders)
        .filter(|order| order.queue.is_some())
        .count()
}

/// The envelope as a recorder that says nothing of its content writes it.
fn without_content(envelope: &[u8]) -> Vec<u8> {
    let mut text = String::from_utf8(envelope.to_vec()).unwrap();
    let key = "\"book_content\":[";
    if let Some(start) = text.find(key) {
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

/// What one pass over the envelopes took, in nanoseconds an envelope.
struct Pass {
    p50: u64,
    p99: u64,
    max: u64,
    allocations: usize,
}

/// Plays `envelopes` to a new engine, which ends with `bounds` of its orders
/// bounded.
fn play(instrument: &str, envelopes: &[Vec<u8>], bounds: usize) -> Pass {
    let (first, envelopes) = envelopes.split_first().unwrap();
    let mut engine = quoting_engine(instrument, parse(first).unwrap());
    let mut deliver = |envelope: &[u8]| {
        if let Some(packet) = parse(envelope) {
            black_box(engine.warm_up_market_data_packet(packet));
        }
    };
    let (warm_up, timed) = envelopes.split_at(WARM_UP);
    warm_up.iter().for_each(|envelope| deliver(envelope));
    let mut nanos = Vec::with_capacity(timed.len());
    let (allocations, ()) = allocations(|| {
        for envelope in timed {
            let start = Instant::now();
            deliver(envelope);
            nanos.push(start.elapsed().as_nanos() as u64);
        }
    });
    assert_eq!(bounded(&engine), bounds);
    nanos.sort_unstable();
    let at = |percent: usize| nanos[(nanos.len() - 1) * percent / 100];
    Pass {
        p50: at(50),
        p99: at(99),
        max: at(100),
        allocations,
    }
}

/// One line for the passes of one input: medians over them, and the longest
/// envelope of all.
fn report(name: &str, passes: &[Pass]) {
    let median = |of: fn(&Pass) -> u64| {
        let mut values: Vec<_> = passes.iter().map(of).collect();
        values.sort_unstable();
        values[values.len() / 2]
    };
    let maxes: Vec<_> = passes.iter().map(|pass| pass.max).collect();
    println!(
        "{name}: P50={}ns P99={}ns median Max={}ns Max={}ns allocations={} (Max of each {maxes:?})",
        median(|pass| pass.p50),
        median(|pass| pass.p99),
        median(|pass| pass.max),
        maxes.iter().max().unwrap(),
        passes[0].allocations,
    );
}
