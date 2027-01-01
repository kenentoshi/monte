//! What a run does when a feed loses messages, where a signal asked to hear of
//! it and where none did.

use super::*;
use crate::bot::hooks::SharedHooks;
use anyhow::Context;
use monte_core::clock::SimulatedClock;
use monte_core::{Side, SignalId};
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, FeedBookUpdate, TradeUpdate};
use monte_signals::{Signal, SignalContext, SignalUpdate, SignalValue};
use std::cell::RefCell;

const OKX: &str = "OKX.XAUUSDTP";
const SEEDED: [&str; 3] = [OKX, "BINANCE.XAUTUSDTP", "KURU2.XAUT0USDC"];
const BASE_NS: u64 = 1_750_000_000_000_000_000;
const SECOND: u64 = 1_000_000_000;

thread_local! {
    /// Every gap a `GapMid` on this thread was told of.
    static HEARD: RefCell<Vec<InstrumentId>> = const { RefCell::new(Vec::new()) };
}

/// How many gaps this test's `GapMid` signals have been told of.
pub(in crate::bot) fn gaps_heard() -> usize {
    HEARD.with_borrow(Vec::len)
}

/// When the first timed hold on a feed of `runtime` ends.
pub(in crate::bot) fn next_hold_expiry_ns<V: LiveVenue>(runtime: &LiveRuntime<V>) -> Option<u64> {
    runtime.feed_sequences.next_hold_expiry_ns()
}

/// The middle of its feed's touch, forgotten at a gap until the book's next
/// update. That update may be a level away from the touch, so on its own it
/// would then price against the touch from before the gap.
struct GapMid {
    id: SignalId,
    instrument: InstrumentId,
    mid: Option<f64>,
}

impl Signal for GapMid {
    fn id(&self) -> &SignalId {
        &self.id
    }
    fn dependencies(&self) -> &[SignalId] {
        &[]
    }
    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        std::slice::from_ref(&self.instrument)
    }
    fn feed_gap_subscriptions(&self) -> &[InstrumentId] {
        std::slice::from_ref(&self.instrument)
    }
    fn on_book_update(&mut self, _: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        let touch = event.feed.best_bid().zip(event.feed.best_ask());
        let mid = touch.map(|(bid, ask)| (bid.price + ask.price) / 2.0);
        let validity_changed = mid.is_some() != self.mid.is_some();
        let value_dirty = mid != self.mid;
        self.mid = mid;
        SignalUpdate {
            value_dirty,
            validity_changed,
        }
    }
    fn on_feed_gap(&mut self, _: &SignalContext, instrument: &InstrumentId) -> SignalUpdate {
        HEARD.with_borrow_mut(|heard| heard.push(instrument.clone()));
        SignalUpdate {
            value_dirty: false,
            validity_changed: self.mid.take().is_some(),
        }
    }
    fn value(&self) -> SignalValue {
        SignalValue::Number(self.mid.unwrap_or(0.0))
    }
    fn is_valid(&self) -> bool {
        self.mid.is_some()
    }
}

/// The built-in signals and `GapMid`.
pub(in crate::bot) fn gap_registry() -> SignalRegistry {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("GapMid", |config| {
        Ok(Box::new(GapMid {
            id: monte_signals::required_id(config)?,
            instrument: InstrumentId::from(
                monte_signals::required_string_param(config, "instrument")?.as_str(),
            ),
            mid: None,
        }))
    });
    registry
}

/// `runtime_config_json`, valued at OKX's middle. With `listens` the signal
/// that reads it asks to hear of the feed's gaps.
fn config(listens: bool) -> RuntimeConfig {
    let mut json: serde_json::Value = serde_json::from_str(runtime_config_json()).unwrap();
    let strategy = &mut json["strategy"];
    let signal_type = if listens { "GapMid" } else { "Midpoint" };
    let id = format!("{signal_type}:okx");
    strategy["signals"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id": id, "type": signal_type, "instrument": OKX
        }));
    strategy["actors"][0]["valuation"] = id.into();
    strategy["pnl_monitor_params"]["pnl_mark_resume_delay_seconds"] = 0.0.into();
    let registry = gap_registry().validation_registry();
    RuntimeConfig::from_json_with_registry(&json.to_string(), &registry).unwrap()
}

/// OKX's envelope `sequence` of `session`.
fn okx(session: &str, sequence: u64, packet: Option<MarketDataPacket>) -> ParsedEnvelope {
    ParsedEnvelope {
        meta: EnvelopeMeta {
            feed_id: OKX.to_owned(),
            exchange: "OKX".to_owned(),
            instrument: InstrumentId::from(OKX),
            channel: "default".to_owned(),
            market_type: None,
            source_sequence: None,
            publisher_sequence: Some(sequence),
            publisher_session_id: Some(session.to_owned()),
            event_ts_ns: None,
            received_ts_ns: None,
            normalized_ts_ns: None,
            published_ts_ns: None,
        },
        packet,
    }
}

fn whole(instrument: &str, ts: u64, bid: f64) -> MarketDataUpdate {
    MarketDataUpdate::book_snapshot(BookSnapshot::new(
        ts,
        instrument,
        vec![FeedBookLevel::aggregate(bid, 1.0)],
        vec![FeedBookLevel::aggregate(bid + 1.0, 1.0)],
    ))
}

/// A bid well below the touch.
fn level(ts: u64) -> MarketDataUpdate {
    MarketDataUpdate::book_update(OKX, BookUpdate::new(ts, Side::Buy, 2300.0, 0.0, 5.0))
}

fn trade(ts: u64) -> MarketDataUpdate {
    MarketDataUpdate::trade_update(OKX, TradeUpdate::new(ts, Side::Buy, 2401.0, 0.1))
}

/// A live run whose quotes rest, with OKX's feed at sequence 40 of session "a".
struct Run {
    clock: SimulatedClock,
    venue: ThreadedVenue,
    runtime: LiveRuntime<ThreadedVenue>,
    comms: strategy_control::StrategyComms,
    stats: ShadowLiveStats,
    resting: Vec<InternalOrderId>,
}

impl Run {
    fn new(listens: bool) -> Self {
        let clock = SimulatedClock::install(BASE_NS);
        HEARD.with_borrow_mut(Vec::clear);
        let venue = ThreadedVenue::default();
        let config = config(listens);
        let hooks: Option<&SharedHooks> = None;
        let engine = build_engine(&config, &gap_registry(), 0, hooks).unwrap();
        let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
        let runner = StrategyRunner::new(engine, venue.clone(), sink);
        let mut runtime = LiveRuntime::new(runner, &config, Duration::ZERO, None).unwrap();
        runtime.feed_subjects = feed_subjects(&config, &[]).unwrap().expected_by_instrument;
        runtime.apply_initial_mode(Some(StrategyMode::Normal));
        for instrument in SEEDED {
            let packet = MarketDataPacket::single(whole(instrument, BASE_NS, 2400.0));
            let lifecycle = ActionLifecycleTimestamps::default();
            runtime
                .on_market_data_packet(packet, BASE_NS, lifecycle, None)
                .unwrap();
        }
        let comms = strategy_control::StrategyComms::offline("Strategy:test");
        let mut stats = ShadowLiveStats::default();
        let resting = acknowledge_submits(&venue, &mut runtime, &comms, &mut stats);
        assert!(!resting.is_empty(), "a seeded strategy quotes");
        let mut run = Self {
            clock,
            venue,
            runtime,
            comms,
            stats,
            resting,
        };
        assert!(run.envelope(okx("a", 40, None)).is_empty());
        run
    }

    /// Move the clock to `seconds` after the start.
    fn at(&self, seconds: f64) -> u64 {
        let now = BASE_NS + (seconds * SECOND as f64) as u64;
        self.clock.advance_to(now);
        now
    }

    fn envelope(&mut self, envelope: ParsedEnvelope) -> Vec<StrategyEngineCycle> {
        let now = now_timestamp_ns();
        self.runtime.process_envelope(envelope, now, None).unwrap()
    }

    /// What the loop does between messages: take the venue's events, let go of
    /// expired holds, then run what is due.
    fn idle(&mut self) {
        between_messages(&mut self.runtime, &self.comms, &mut self.stats).unwrap();
        self.runtime.on_timed_event(now_timestamp_ns()).unwrap();
    }

    /// The venue reports half of the first quote filled before its cancel.
    fn fill_one_late(&mut self) {
        let id = &self.resting[0];
        let order = &self.runtime.runner.engine.order_manager.orders()[id];
        let fill = OrderEvent::Filled {
            timestamp: now_timestamp_ns(),
            internal_order_id: id.clone(),
            fill_id: "late".to_owned(),
            liquidity: monte_execution::FillLiquidity::Passive,
            side: order.side,
            price: order.price,
            quantity: order.remaining_quantity / 2.0,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        };
        self.venue.state().events.insert(0, fill);
    }

    fn canceled(&self) -> Vec<InternalOrderId> {
        self.venue.state().canceled.clone()
    }

    fn submitted(&self) -> usize {
        self.venue.state().submitted.len()
    }

    fn gapped(&self) -> bool {
        let okx = InstrumentId::from(OKX);
        self.runtime.runner.engine.market_data.feed_is_gapped(&okx)
    }

    fn assert_all_canceled(&self, label: &str) {
        self.assert_all_in(self.canceled(), label);
    }

    fn assert_all_in(&self, mut canceled: Vec<InternalOrderId>, label: &str) {
        let mut resting = self.resting.clone();
        canceled.sort();
        resting.sort();
        assert_eq!(
            canceled, resting,
            "{label}: every resting quote goes at once"
        );
    }

    /// Run the loop on `reads` until they are gone, which ends the run and
    /// cancels what still rests. The result is what had been canceled by then,
    /// at the read after the last of them.
    fn read(&mut self, reads: Vec<LiveRead>) -> Vec<InternalOrderId> {
        struct Reads {
            reads: std::vec::IntoIter<LiveRead>,
            venue: ThreadedVenue,
            canceled: Vec<InternalOrderId>,
        }
        impl LiveFeed for Reads {
            fn has_pending_data(&mut self) -> anyhow::Result<bool> {
                Ok(true)
            }
            fn next_message(&mut self, _: Duration, _: bool) -> anyhow::Result<LiveRead> {
                self.canceled = self.venue.state().canceled.clone();
                self.reads.next().context("the feed is gone")
            }
        }
        let mut reads = Reads {
            reads: reads.into_iter(),
            venue: self.venue.clone(),
            canceled: Vec::new(),
        };
        let error = live_loop(
            &mut self.runtime,
            &mut reads,
            &self.comms,
            &mut self.stats,
            &until_the_feed_ends(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("the feed is gone"), "{error}");
        reads.canceled
    }
}

fn undecodable(subject: &str) -> LiveRead {
    LiveRead::Message(monte_market_data::live_consume::NatsMessage {
        subject: subject.to_owned(),
        subscription_id: 1,
        reply: None,
        payload: b"not-a-valid-envelope".to_vec(),
    })
}

/// The subject OKX's messages arrive on.
fn okx_subject() -> String {
    let subjects = feed_subjects(&config(true), &[])
        .unwrap()
        .expected_by_instrument;
    subjects[&InstrumentId::from(OKX)].clone()
}

/// A recorder that restarted may open its session with anything. Every quote
/// goes at once whatever that is, and no receipt brings one back while the feed
/// is held. A whole book in that first envelope ends the hold when its least
/// length is over; anything less leaves it held until one comes.
#[test]
fn a_new_session_holds_a_listening_feed_until_a_whole_book() {
    let packet = |updates: Vec<MarketDataUpdate>| Some(MarketDataPacket::new(updates));
    let ts = BASE_NS + SECOND;
    let cases = [
        ("a level", packet(vec![level(ts)]), false),
        (
            "a trade and a level",
            packet(vec![trade(ts), level(ts)]),
            false,
        ),
        ("nothing", None, false),
        ("a trade", packet(vec![trade(ts)]), false),
        ("the same book", packet(vec![whole(OKX, ts, 2400.0)]), true),
        ("a new book", packet(vec![whole(OKX, ts, 2410.0)]), true),
    ];
    for (label, first, is_whole) in cases {
        let mut run = Run::new(true);
        let submitted = run.submitted();
        run.at(1.0);
        let cycles = run.envelope(okx("b", 0, first));
        assert_eq!(cycles[0].order_requests.len(), run.resting.len(), "{label}");
        for action in &cycles[0].action_records {
            assert_eq!(action.trigger_type, ActionTriggerType::FeedGap, "{label}");
        }
        run.assert_all_canceled(label);
        assert_eq!(gaps_heard(), 1, "{label}");
        assert!(run.gapped(), "{label}");

        run.fill_one_late();
        run.idle();
        assert_eq!(run.runtime.open_order_count(), 0, "{label}");
        run.at(10.99);
        run.idle();
        assert!(run.gapped(), "{label}: the hold has a least length");
        assert_eq!(run.submitted(), submitted, "{label}");

        run.at(11.0);
        run.idle();
        assert_eq!(run.gapped(), !is_whole, "{label}");
        if !is_whole {
            assert_eq!(run.submitted(), submitted, "{label}");
            // Nor do more levels in sequence, however long they go on.
            for sequence in 1..20 {
                let ts = run.at(11.0 + sequence as f64);
                run.envelope(okx("b", sequence, packet(vec![level(ts)])));
                run.idle();
                assert!(run.gapped(), "{label}");
            }
            assert_eq!(run.submitted(), submitted, "{label}");
            let ts = run.at(31.0);
            run.envelope(okx("b", 20, packet(vec![whole(OKX, ts, 2400.0)])));
            run.idle();
            assert!(!run.gapped(), "{label}");
        }
        assert!(run.submitted() > submitted, "{label}: quotes again");
    }
}

/// Losing the recorder a feed is read from directly loses messages too. The
/// signals that listen hear of it, and their feed is then held as at any gap:
/// enough levels to make up a book do not end that. Without such a signal they
/// do, at once.
#[test]
fn a_lost_recorder_holds_a_listening_feed_until_a_whole_book() {
    for listens in [true, false] {
        let mut run = Run::new(listens);
        let now = run.at(1.0);
        let lost = DirectEvent::Lost {
            path: PathBuf::from("/run/md.sock"),
            instruments: vec![InstrumentId::from(OKX)],
            error: "gone".to_owned(),
        };
        run.runtime.on_direct_event(lost, now).unwrap();
        run.assert_all_canceled("a lost recorder");
        assert_eq!(gaps_heard(), usize::from(listens));
        assert!(run.gapped());
        run.idle();
        let submitted = run.submitted();

        let levels = u64::from(monte_feed::LEVEL_UPDATES_TO_SEED) + 1;
        for sequence in 0..levels {
            let ts = run.at(2.0 + sequence as f64 / 1e3);
            let packet = MarketDataPacket::single(level(ts));
            run.envelope(okx("b", sequence, Some(packet)));
        }
        run.idle();
        assert_eq!(run.gapped(), listens);
        if !listens {
            continue;
        }
        run.at(20.0);
        run.idle();
        assert!(run.gapped(), "levels are not a whole book");
        assert_eq!(run.submitted(), submitted);

        let ts = run.at(20.1);
        let book = MarketDataPacket::single(whole(OKX, ts, 2400.0));
        run.envelope(okx("b", levels, Some(book)));
        run.idle();
        assert!(!run.gapped());
        assert!(run.submitted() > submitted, "quotes again");
    }
}

/// A second gap just before the first hold ends starts both waits over, even
/// where the first already had its whole book.
#[test]
fn a_second_gap_near_the_end_of_a_hold_starts_it_over() {
    let packet = |update| Some(MarketDataPacket::single(update));
    let mut run = Run::new(true);
    let ts = run.at(1.0);
    run.envelope(okx("a", 45, packet(whole(OKX, ts, 2400.0))));
    run.assert_all_canceled("a skipped sequence");
    run.idle();
    let submitted = run.submitted();

    let ts = run.at(10.9);
    run.envelope(okx("a", 47, packet(level(ts))));
    assert_eq!(gaps_heard(), 2);
    for seconds in [11.0, 20.8, 20.9, 25.0] {
        run.at(seconds);
        run.idle();
        assert!(run.gapped(), "at {seconds}s");
    }
    assert_eq!(run.submitted(), submitted);
    let ts = run.at(25.1);
    run.envelope(okx("a", 48, packet(whole(OKX, ts, 2400.0))));
    run.idle();
    assert!(!run.gapped());
    assert!(run.submitted() > submitted);
}

/// A message on a listening feed's own subject that cannot be decoded cancels
/// every order before the next read, as an overrun does. One on a subject no
/// feed arrives on is only counted.
#[test]
fn an_undecodable_message_holds_only_the_listening_feed_it_was_for() {
    let mut run = Run::new(true);
    let now = run.at(1.0);
    for subject in ["md.test.book", "", "md"] {
        assert!(
            run.runtime
                .on_undecodable_message(subject, now)
                .unwrap()
                .is_empty()
        );
    }
    assert!(run.canceled().is_empty() && !run.gapped() && gaps_heard() == 0);
    let cycles = run
        .runtime
        .on_undecodable_message(&okx_subject(), now)
        .unwrap();
    assert_eq!(cycles.len(), 1);
    run.assert_all_canceled("an undecodable message");
    assert!(run.gapped());
    drop(run);

    let mut run = Run::new(true);
    run.at(1.0);
    let canceled = run.read(vec![undecodable("md.test.book")]);
    assert!(canceled.is_empty() && !run.gapped(), "an unknown subject");
    drop(run);

    let mut run = Run::new(true);
    run.at(1.0);
    let canceled = run.read(vec![
        undecodable("md.test.book"),
        undecodable(&okx_subject()),
    ]);
    run.assert_all_in(canceled, "an undecodable message");
    assert_eq!((run.stats.bad_envelopes, gaps_heard()), (2, 1));
    assert!(run.gapped());
    let submitted = run.submitted();
    // The envelope after it, in sequence, may carry the book.
    let ts = run.at(2.0);
    let book = Some(MarketDataPacket::single(whole(OKX, ts, 2400.0)));
    run.envelope(okx("a", 41, book));
    assert!(run.gapped() && run.submitted() == submitted);
    run.at(11.0);
    run.idle();
    assert!(!run.gapped());
}

/// The breaker for a stream of undecodable messages still trips where each of
/// them also holds a feed.
#[test]
fn undecodable_messages_on_a_listening_feed_still_trip_the_breaker() {
    struct Undecodable(String);
    impl LiveFeed for Undecodable {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn next_message(&mut self, _: Duration, _: bool) -> anyhow::Result<LiveRead> {
            Ok(undecodable(&self.0))
        }
    }
    let mut run = Run::new(true);
    let error = live_loop(
        &mut run.runtime,
        &mut Undecodable(okx_subject()),
        &run.comms,
        &mut run.stats,
        &until_the_feed_ends(),
    )
    .unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("consecutive malformed market data envelopes"),
        "{message}"
    );
    assert_eq!((run.stats.bad_envelopes, gaps_heard()), (50, 49));
    assert_eq!(run.runtime.open_order_count(), 0);
}

/// An overrun tells the signals too.
#[test]
fn an_overrun_reaches_the_signals_that_listen() {
    let mut run = Run::new(true);
    run.at(1.0);
    let canceled = run.read(vec![LiveRead::Overrun(InstrumentId::from(OKX))]);
    run.assert_all_in(canceled, "an overrun");
    assert_eq!(gaps_heard(), 1);
    assert!(run.gapped());
}

/// A snapshot dropped for being older than what the feed already has leaves
/// the feed's continuity alone, so no signal hears of a gap.
#[test]
fn a_snapshot_dropped_as_older_is_no_feed_gap() {
    let packet = |update| Some(MarketDataPacket::single(update));
    let mut run = Run::new(true);
    let ts = run.at(1.0);
    run.envelope(okx("a", 41, packet(whole(OKX, ts, 2400.0))));
    let canceled = run.canceled();
    run.envelope(okx("a", 42, packet(whole(OKX, ts - 1, 2300.0))));
    let feed = &run.runtime.runner.engine.market_data.feeds[&InstrumentId::from(OKX)];
    assert_eq!(feed.best_bid().unwrap().price, 2400.0, "it was dropped");
    assert_eq!(gaps_heard(), 0);
    assert!(!run.gapped());
    assert_eq!(run.canceled(), canceled);
}

/// Where no signal listens, a new session holds nothing, a gap ends with the
/// first level after it once its hold is over, an overrun waits for a whole
/// book, and an undecodable message is only counted.
#[test]
fn a_feed_no_signal_listens_to_is_held_as_before() {
    let packet = |update| Some(MarketDataPacket::single(update));

    let mut run = Run::new(false);
    let ts = run.at(1.0);
    let cycles = run.envelope(okx("b", 0, packet(level(ts))));
    assert!(cycles.iter().all(|cycle| cycle.order_requests.is_empty()));
    run.idle();
    assert!(run.canceled().is_empty() && !run.gapped(), "a new session");
    assert_eq!(run.runtime.open_order_count(), run.resting.len());
    drop(run);

    let mut run = Run::new(false);
    let ts = run.at(1.0);
    run.envelope(okx("a", 45, packet(level(ts))));
    run.assert_all_canceled("a gap");
    run.idle();
    let ts = run.at(2.0);
    run.envelope(okx("a", 46, packet(level(ts))));
    run.at(10.99);
    run.idle();
    assert!(run.gapped());
    run.at(11.0);
    run.idle();
    assert!(!run.gapped(), "a level is enough after a gap");
    assert!(run.submitted() > run.resting.len());
    drop(run);

    let mut run = Run::new(false);
    run.at(1.0);
    let canceled = run.read(vec![LiveRead::Overrun(InstrumentId::from(OKX))]);
    run.assert_all_in(canceled, "an overrun");
    let ts = run.at(12.0);
    run.envelope(okx("a", 41, packet(level(ts))));
    run.idle();
    assert!(run.gapped(), "a level is not enough after an overrun");
    let ts = run.at(13.0);
    run.envelope(okx("a", 42, packet(whole(OKX, ts, 2400.0))));
    run.idle();
    assert!(!run.gapped());
    drop(run);

    let mut run = Run::new(false);
    run.at(1.0);
    let canceled = run.read(vec![undecodable(&okx_subject())]);
    assert_eq!(run.stats.bad_envelopes, 1);
    assert!(
        canceled.is_empty() && !run.gapped(),
        "an undecodable message"
    );
    assert_eq!(gaps_heard(), 0);
}

/// A shadow run treats a listening feed as a live one does.
#[test]
fn a_shadow_run_holds_a_listening_feed_too() {
    struct Undecodable(Option<String>);
    impl LiveFeed for Undecodable {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn next_message(&mut self, _: Duration, _: bool) -> anyhow::Result<LiveRead> {
            Ok(undecodable(&self.0.take().context("the feed is gone")?))
        }
    }

    for listens in [true, false] {
        for session_change in [true, false] {
            let label = format!("listens={listens} session_change={session_change}");
            let clock = SimulatedClock::install(BASE_NS);
            HEARD.with_borrow_mut(Vec::clear);
            let config = config(listens);
            let sink = open_post_trade_sink(&config, &crate::bot::tests::test_output()).unwrap();
            let mut runtime =
                ShadowRuntime::from_config_with_registry(&config, sink, 0, &gap_registry(), None)
                    .unwrap();
            runtime.feed_subjects = feed_subjects(&config, &[]).unwrap().expected_by_instrument;
            runtime.apply_initial_mode(Some(StrategyMode::Normal));
            for instrument in SEEDED {
                let mut envelope = okx(
                    "a",
                    1,
                    Some(MarketDataPacket::single(whole(instrument, BASE_NS, 2400.0))),
                );
                envelope.meta.instrument = InstrumentId::from(instrument);
                runtime.on_envelope(envelope, BASE_NS).unwrap();
            }
            runtime.poll_venue().unwrap();
            let open = |runtime: &ShadowRuntime| {
                let orders = runtime.runner.engine.order_manager.orders();
                orders.values().filter(|order| order.is_open()).count()
            };
            let resting = open(&runtime);
            assert!(resting > 0, "a seeded strategy quotes");

            let now = BASE_NS + SECOND;
            clock.advance_to(now);
            if session_change {
                let first = Some(MarketDataPacket::single(level(now)));
                runtime.on_envelope(okx("b", 0, first), now).unwrap();
                runtime.poll_venue().unwrap();
            } else {
                let mut stats = ShadowLiveStats::default();
                let error = run_shadow_live_loop(
                    &mut runtime,
                    &strategy_control::StrategyComms::offline("Strategy:test"),
                    &mut Undecodable(Some(okx_subject())),
                    &until_the_feed_ends(),
                    &mut stats,
                )
                .unwrap_err();
                assert!(error.to_string().contains("the feed is gone"), "{error}");
                assert_eq!(stats.bad_envelopes, 1);
            }
            let okx_id = InstrumentId::from(OKX);
            assert_eq!(gaps_heard(), usize::from(listens), "{label}");
            assert_eq!(
                runtime.runner.engine.market_data.feed_is_gapped(&okx_id),
                listens,
                "{label}"
            );
            assert_eq!(open(&runtime), if listens { 0 } else { resting }, "{label}");
            if listens {
                let later = now + 3 * FEED_GAP_HOLD_NS;
                assert!(!runtime.release_expired_feed_holds(later), "{label}");
                let book = Some(MarketDataPacket::single(whole(OKX, later, 2400.0)));
                let (session, sequence) = if session_change { ("b", 1) } else { ("a", 2) };
                runtime
                    .on_envelope(okx(session, sequence, book), later)
                    .unwrap();
                assert!(runtime.release_expired_feed_holds(later), "{label}");
            }
        }
    }
}
