//! What a signal is handed at a packet's end: the feeds, for one that asks
//! for them, and the callback it always had for one that does not.
//!
//! The graph alone is driven here, so every feed is `None` unless a test hands
//! some over; `monte-engine`'s tests of the same name read a book.

use monte_config::SignalConfig;
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::{BookUpdate, Feed, FeedBookLevel, FeedBookUpdate};
use monte_signals::{
    BuildError, PacketFeeds, Signal, SignalContext, SignalGraph, SignalNotification,
    SignalRegistry, SignalUpdate, SignalValue, required_id,
};
use proptest::prelude::*;
use serde_json::{Map, Value, json};
use std::cell::RefCell;

const BOOK: &str = "TEST.BTCUSD";

fn cfg(id: &str, signal_type: &str, params: Value) -> SignalConfig {
    let params: Map<String, Value> = serde_json::from_value(params).unwrap();
    SignalConfig {
        id: Some(SignalId::from(id)),
        signal_type: Some(signal_type.to_owned()),
        params,
    }
}

thread_local! {
    /// The value each call of a [`Counts`] left, in order.
    static CALLS: RefCell<Vec<f64>> = const { RefCell::new(Vec::new()) };
    /// What each call of a [`Looks`] found, in order.
    static FOUND: RefCell<Vec<Option<InstrumentId>>> = const { RefCell::new(Vec::new()) };
}

/// Implements the callback without feeds alone. Its value is how often that
/// was called; it says so on every call but each third.
struct Counts {
    id: SignalId,
    calls: f64,
}

impl Signal for Counts {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        true
    }

    fn on_before_end_of_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.calls += 1.0;
        CALLS.with_borrow_mut(|calls| calls.push(self.calls));
        SignalUpdate {
            value_dirty: self.calls % 3.0 != 0.0,
            validity_changed: false,
        }
    }

    fn value(&self) -> SignalValue {
        SignalValue::Number(self.calls)
    }

    fn is_valid(&self) -> bool {
        true
    }
}

fn build_counts(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(Counts {
        id: required_id(config)?,
        calls: 0.0,
    }))
}

/// Implements the callback with feeds, and looks for two instruments.
struct Looks {
    id: SignalId,
}

impl Signal for Looks {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        true
    }

    fn on_before_end_of_packet_with_feeds(
        &mut self,
        _ctx: &SignalContext,
        feeds: &dyn PacketFeeds,
    ) -> SignalUpdate {
        for instrument in [BOOK, "TEST.NOWHERE"] {
            let found = feeds.feed(&InstrumentId::from(instrument));
            FOUND.with_borrow_mut(|all| all.push(found.map(|feed| feed.instrument().clone())));
        }
        SignalUpdate::none()
    }

    fn value(&self) -> SignalValue {
        SignalValue::default()
    }

    fn is_valid(&self) -> bool {
        false
    }
}

fn build_looks(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(Looks {
        id: required_id(config)?,
    }))
}

fn registry() -> SignalRegistry {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("Counts", build_counts);
    registry.register("Looks", build_looks);
    registry
}

/// No feed at all, as a graph without an engine has.
struct Nothing;

impl PacketFeeds for Nothing {
    fn feed(&self, _instrument: &InstrumentId) -> Option<&Feed> {
        None
    }
}

/// One feed, by its own instrument.
struct One(Feed);

impl PacketFeeds for One {
    fn feed(&self, instrument: &InstrumentId) -> Option<&Feed> {
        (self.0.instrument() == instrument).then_some(&self.0)
    }
}

fn a_feed() -> Feed {
    Feed::from_levels(
        BOOK,
        vec![FeedBookLevel::aggregate(100.0, 10.0)],
        vec![FeedBookLevel::aggregate(101.0, 10.0)],
    )
}

#[test]
fn a_signal_without_the_feeds_is_called_as_before_once_a_packet() {
    let configs = [
        cfg("Counts", "Counts", json!({})),
        cfg(
            "Twice",
            "LinearCombination",
            json!({"weights": [2.0], "signals": ["Counts"]}),
        ),
    ];
    let mut graph = SignalGraph::from_configs(&configs, &registry()).unwrap();
    let feeds = One(a_feed());
    CALLS.take();
    let dirty = |id: &str| SignalNotification {
        id: SignalId::from(id),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        },
    };
    for packet in 1..=12_u32 {
        let mut said = Vec::new();
        graph.on_before_end_of_packet_with_feeds_into(&feeds, &mut said);
        graph.on_after_packet();
        assert_eq!(CALLS.take(), [f64::from(packet)], "called once a packet");
        // What it returned is what went on: told to the caller, and to the
        // signal that reads it, on every packet but each third.
        let own: Vec<_> = said.iter().filter(|n| n.id.as_str() == "Counts").collect();
        let snapshot = graph.signal_snapshot(&SignalId::from("Counts")).unwrap();
        let twice = graph.signal_snapshot(&SignalId::from("Twice")).unwrap();
        if packet % 3 == 0 {
            assert!(said.is_empty(), "packet {packet}: {said:?}");
            assert_eq!(snapshot.value, SignalValue::Number(f64::from(packet - 1)));
        } else {
            assert_eq!(own, [&dirty("Counts")], "packet {packet}");
            assert!(
                said.iter()
                    .any(|n| n.id.as_str() == "Twice" && n.update.value_dirty)
            );
            assert_eq!(snapshot.value, SignalValue::Number(f64::from(packet)));
            assert_eq!(twice.value, SignalValue::Number(2.0 * f64::from(packet)));
        }
    }
}

#[test]
fn a_graph_without_an_engine_has_no_feed_to_hand_over() {
    let mut graph =
        SignalGraph::from_configs(&[cfg("Looks", "Looks", json!({}))], &registry()).unwrap();
    FOUND.take();
    assert!(graph.on_before_end_of_packet().is_empty());
    let mut said = Vec::new();
    graph.on_before_end_of_packet_into(&mut said);
    assert!(said.is_empty());
    assert_eq!(FOUND.take(), [None, None, None, None]);
    // Handed some, it finds the one that is there and no other.
    graph.on_before_end_of_packet_with_feeds_into(&One(a_feed()), &mut said);
    assert_eq!(FOUND.take(), [Some(InstrumentId::from(BOOK)), None]);
}

/// A graph over one book in which each built-in type with a callback at a
/// packet's end reads others that have one, or do not, as `picks` draws.
fn drawn_graph(picks: &[(u8, u8, u8, u8)]) -> Vec<SignalConfig> {
    let mut configs = vec![
        cfg("Mid", "Midpoint", json!({"instrument": BOOK})),
        cfg(
            "BidQty",
            "BookField",
            json!({"instrument": BOOK, "side": "bid", "field": "quantity", "level": 0}),
        ),
        cfg("One", "Constant", json!({"value": 1.0})),
        cfg("Zero", "Constant", json!({"value": 0.0})),
    ];
    for (k, &(kind, a, b, c)) in picks.iter().enumerate() {
        let of = |pick: u8| {
            configs[usize::from(pick) % configs.len()]
                .id
                .clone()
                .unwrap()
        };
        let (a, b, c) = (of(a), of(b), of(c));
        let id = format!("S{k}");
        let modes = [
            "sum", "delta", "min", "max", "mean", "first", "last", "count",
        ];
        let mode = modes[k % modes.len()];
        configs.push(match kind % 6 {
            0 => cfg(
                &id,
                "Accumulator",
                json!({"input_signal": a, "snap_signal": b}),
            ),
            1 => cfg(
                &id,
                "Accumulator",
                json!({"input_signal": a, "snap_signal": b, "reset_signal": c}),
            ),
            2 => cfg(&id, "Aggregate", json!({"input_signal": a, "mode": mode})),
            3 => cfg(&id, "PreviousPacket", json!({"input_signal": a})),
            4 => cfg(
                &id,
                "LinearCombination",
                json!({"weights": [1.0, -0.5], "signals": [a, b]}),
            ),
            _ => cfg(
                &id,
                "Cond",
                json!({"condition": a, "signal_if_true": b, "signal_if_false": c}),
            ),
        });
    }
    // All three, whatever was drawn, over the last one drawn.
    let last = configs.last().unwrap().id.clone().unwrap();
    configs.push(cfg(
        "Acc",
        "Accumulator",
        json!({"input_signal": last, "snap_signal": "One", "reset_signal": "Zero"}),
    ));
    configs.push(cfg(
        "Agg",
        "Aggregate",
        json!({"input_signal": "Acc", "mode": "sum"}),
    ));
    configs.push(cfg(
        "Prev",
        "PreviousPacket",
        json!({"input_signal": "Agg"}),
    ));
    configs
}

/// What a graph said of its signals, value and validity read bit for bit.
fn read(graph: &SignalGraph, configs: &[SignalConfig]) -> Vec<(bool, String)> {
    configs
        .iter()
        .map(|config| {
            let snapshot = graph.signal_snapshot(config.id.as_ref().unwrap()).unwrap();
            let value = match snapshot.value {
                SignalValue::Number(value) => format!("{:016x}", value.to_bits()),
                other => format!("{other:?}"),
            };
            (snapshot.is_valid, value)
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// The old way in, and the new one with no feed to hand over, say the same
    /// of the same graph and packets, one notification after another.
    #[test]
    fn both_ways_in_say_the_same_of_any_graph(
        picks in prop::collection::vec(any::<(u8, u8, u8, u8)>(), 0..12),
        packets in prop::collection::vec(
            prop::collection::vec((any::<bool>(), 0..8_u8, 0..4_u8), 0..4),
            1..30,
        ),
    ) {
        let configs = drawn_graph(&picks);
        let build = || SignalGraph::from_configs(&configs, &registry()).unwrap();
        let (mut old, mut new) = (build(), build());
        let mut feed = a_feed();
        let mut told = 0;
        for (at, packet) in packets.iter().enumerate() {
            let timestamp = 1_000 * (at as u64 + 1);
            let (mut by_old, mut by_new) = (Vec::new(), Vec::new());
            for graph in [&mut old, &mut new] {
                graph.set_now_ns(timestamp);
            }
            for &(buy, away, quantity) in packet {
                let (side, price) = match buy {
                    true => (Side::Buy, 100.0 - f64::from(away)),
                    false => (Side::Sell, 101.0 + f64::from(away)),
                };
                let update = BookUpdate::new(timestamp, side, price, 0.0, f64::from(quantity));
                feed.apply_book_update(&update);
                let event = FeedBookUpdate::new(&feed, update);
                old.on_book_update_into(&event, &mut by_old);
                new.on_book_update_into(&event, &mut by_new);
            }
            old.on_before_end_of_packet_into(&mut by_old);
            new.on_before_end_of_packet_with_feeds_into(&Nothing, &mut by_new);
            prop_assert_eq!(read(&old, &configs), read(&new, &configs));
            old.on_after_packet_into(&mut by_old);
            new.on_after_packet_into(&mut by_new);
            prop_assert_eq!(&by_old, &by_new);
            prop_assert_eq!(read(&old, &configs), read(&new, &configs));
            told += by_new.len();
        }
        // `Acc` adds its input every packet, so a run is never silent for long.
        prop_assert!(told > 0 || packets.iter().all(Vec::is_empty) || packets.len() < 3);
    }
}
