//! The hooks of a live run: their tick, the one way such a run ends, and
//! what the takeover is told.

use super::tests::woken_strategy_runtime;
use super::*;
use crate::bot::hooks::TakeoverLimits;
use crate::bot::tests::{runtime_config_json, test_dir};
use crate::worker_venue::LiveVenueHandles;
use monte_core::{Side, TimeInForce};
use monte_execution::{FatalKind, FillLiquidity};
use monte_venues::bitget::{DcpLease, OrderSnapshot, OrderSnapshotHandle, TrackedOrder};
use std::sync::{Arc, Mutex, MutexGuard};

const INSTRUMENT: &str = "KURU2.XAUT0USDC";
const FEEDS: [&str; 3] = ["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP", INSTRUMENT];

/// A venue that records what it is sent, and hands over what the test leaves.
#[derive(Clone, Default)]
struct TakenVenue(Arc<Mutex<VenueState>>);

#[derive(Default)]
struct VenueState {
    /// Orders, cancels, and batches, as sent.
    sent: Vec<&'static str>,
    submitted: Vec<SubmitOrderRequest>,
    events: Vec<OrderEvent>,
    failure: Option<ExecutionError>,
    /// Fail with this at the next poll, leaving these events for the one
    /// after: a worker that dies while its events are taken.
    dies_at_poll: Option<(ExecutionError, Vec<OrderEvent>)>,
    closed: usize,
    closes_for: Duration,
}

impl TakenVenue {
    fn state(&self) -> MutexGuard<'_, VenueState> {
        self.0.lock().unwrap()
    }
}

impl ExecutionVenue for TakenVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        let mut state = self.state();
        state.sent.push("submit");
        state.submitted.push(request);
        Ok(())
    }

    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.state().sent.push("cancel");
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        let mut state = self.state();
        let events = std::mem::take(&mut state.events);
        if let Some((error, late)) = state.dies_at_poll.take() {
            state.failure = Some(error);
            state.events = late;
        }
        events
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.state().failure.clone().map_or(Ok(()), Err)
    }
}

impl LiveVenue for TakenVenue {
    fn venue_label(&self) -> String {
        "taken".to_owned()
    }

    fn gas_spent_mon(&self) -> f64 {
        0.0
    }

    fn on_market_data_packet(
        _: &mut LiveRunner<Self>,
        _: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        Ok(Vec::new())
    }

    fn close(&mut self) {
        let pause = self.state().closes_for;
        std::thread::sleep(pause);
        self.state().closed += 1;
    }

    fn sweep_after_shutdown(
        &mut self,
        _unresolved: Option<&BTreeSet<InstrumentId>>,
    ) -> Result<Option<String>, CliError> {
        self.state().sent.push("sweep");
        Ok(None)
    }
}

#[derive(Default)]
struct Seen {
    ticks: Vec<HookTickContext>,
    takeovers: Vec<TakeoverContext>,
    /// The venue had been closed, and what it had been sent, by the takeover.
    venue_at_takeover: Vec<(usize, usize)>,
    heartbeats: Vec<Instant>,
    exits: Vec<(Result<(), String>, Option<ShutdownOutcome>)>,
    /// Deadlines the recorder wants a cycle at, and when it was asked.
    wakes_due: Vec<u64>,
    wakes_asked: Vec<u64>,
}

/// What the recorder does at the `n`th tick, from 0.
type OnTick = Box<dyn FnMut(usize) -> HookAction + Send>;
type OnTakeover = Box<dyn FnMut(&TakeoverContext) -> TakeoverOutcome + Send>;

struct Recorder {
    seen: Arc<Mutex<Seen>>,
    venue: TakenVenue,
    on_tick: OnTick,
    on_takeover: OnTakeover,
    exit: Option<ExitCode>,
}

impl LiveExtensionHooks for Recorder {
    fn on_hook_tick(&mut self, ctx: &HookTickContext) -> HookAction {
        let mut seen = self.seen.lock().unwrap();
        seen.ticks.push(ctx.clone());
        (self.on_tick)(seen.ticks.len() - 1)
    }

    fn overlay_wake_interval(&self) -> Option<Duration> {
        Some(WAKE_INTERVAL)
    }

    fn take_overlay_wake(&self, now_ns: u64) -> bool {
        let mut seen = self.seen.lock().unwrap();
        seen.wakes_asked.push(now_ns);
        let waiting = seen.wakes_due.len();
        seen.wakes_due.retain(|due| *due > now_ns);
        seen.wakes_due.len() < waiting
    }

    fn on_shutdown_heartbeat(&mut self, _: &str) {
        self.seen.lock().unwrap().heartbeats.push(Instant::now());
    }

    fn on_takeover_flatten(
        &mut self,
        _: &mut dyn ExecutionVenue,
        ctx: &TakeoverContext,
    ) -> TakeoverOutcome {
        {
            let venue = self.venue.state();
            let mut seen = self.seen.lock().unwrap();
            seen.takeovers.push(ctx.clone());
            seen.venue_at_takeover
                .push((venue.closed, venue.sent.len()));
        }
        (self.on_takeover)(ctx)
    }

    fn on_live_exit(
        &mut self,
        result: &Result<(), String>,
        shutdown: Option<&ShutdownOutcome>,
    ) -> Option<ExitCode> {
        let exit = (result.clone(), shutdown.cloned());
        self.seen.lock().unwrap().exits.push(exit);
        self.exit
    }
}

const WAKE_INTERVAL: Duration = Duration::from_millis(10);

const FLAT: TakeoverOutcome = TakeoverOutcome {
    is_flat: true,
    exit_code: ExitCode::SUCCESS,
    keep_dcp_armed: false,
};

struct Run {
    venue: TakenVenue,
    seen: Arc<Mutex<Seen>>,
    host: SharedHooks,
    handles: LiveVenueHandles,
    runtime: LiveRuntime<TakenVenue>,
    stats: ShadowLiveStats,
    comms: strategy_control::StrategyComms,
}

impl Run {
    /// A run with a lease and a snapshot handle, its strategy quoting if
    /// `quoting` and otherwise flat with no order.
    fn new(quoting: bool, on_tick: OnTick, on_takeover: OnTakeover) -> Self {
        Self::waking(quoting, on_tick, on_takeover, None)
    }

    fn waking(
        quoting: bool,
        on_tick: OnTick,
        on_takeover: OnTakeover,
        wake_interval: Option<Duration>,
    ) -> Self {
        let venue = TakenVenue::default();
        let feeds: &[&str] = if quoting { &FEEDS } else { &[] };
        let mut runtime =
            woken_strategy_runtime(runtime_config_json(), venue.clone(), feeds, wake_interval);
        assert_eq!(!venue.state().submitted.is_empty(), quoting);
        let seen = Arc::new(Mutex::new(Seen::default()));
        let host = HookHost::new(Box::new(Recorder {
            seen: Arc::clone(&seen),
            venue: venue.clone(),
            on_tick,
            on_takeover,
            exit: None,
        }));
        let handles = LiveVenueHandles {
            dcp_lease: Some(Arc::new(DcpLease::default())),
            order_snapshot: Some(Arc::new(OrderSnapshotHandle::default())),
        };
        runtime.extension = Some(LiveExtension::new(
            SharedHooks::clone(&host),
            InstrumentId::from(INSTRUMENT),
            handles.clone(),
            TakeoverLimits {
                qty_step: 0.01,
                min_notional: 5.0,
                max_order_quantity: 2.0,
                max_order_notional: 500.0,
                tick_size: 0.000001,
            },
        ));
        Self {
            venue,
            seen,
            host,
            handles,
            runtime,
            stats: ShadowLiveStats::default(),
            comms: strategy_control::StrategyComms::offline("Strategy:test"),
        }
    }

    fn flat(quoting: bool) -> Self {
        Self::new(
            quoting,
            Box::new(|_| HookAction::Continue),
            Box::new(|_| FLAT),
        )
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap()
    }

    fn lease(&self) -> &DcpLease {
        self.handles.dcp_lease.as_deref().unwrap()
    }

    /// The strategy's resting bid.
    fn bid(&self) -> SubmitOrderRequest {
        let state = self.venue.state();
        let bid = state.submitted.iter().find(|order| order.side == Side::Buy);
        bid.expect("a bid").clone()
    }

    fn between(&mut self) -> Result<Option<String>, CliError> {
        between_messages(&mut self.runtime, &self.comms, &mut self.stats)
    }

    fn drive(
        &mut self,
        feed: &mut impl LiveFeed,
        max_messages: Option<u64>,
    ) -> Result<String, CliError> {
        let settings = ShadowLiveSettings {
            nats_label: "test".to_owned(),
            nats_addr: "127.0.0.1:4222".to_owned(),
            subjects: Vec::new(),
            status_every_messages: 0,
            max_messages,
            strategy_status_subject: None,
            strategy_control_subject: None,
            initial_strategy_mode: None,
            busy_poll: false,
            pin_cpu: None,
            disable_kuru2_reconcile: false,
            ..ShadowLiveSettings::default()
        };
        live_loop(
            &mut self.runtime,
            feed,
            &self.comms,
            &mut self.stats,
            &settings,
        )
    }
}

fn accepted(order: &SubmitOrderRequest) -> OrderEvent {
    OrderEvent::Accepted {
        timestamp: now_timestamp_ns(),
        internal_order_id: order.internal_order_id.clone(),
        venue_order_id: VenueOrderId::from(format!("venue-{}", order.internal_order_id)),
        transaction_hash: None,
    }
}

fn filled(order: &SubmitOrderRequest, fill_id: &str, quantity: f64) -> OrderEvent {
    OrderEvent::Filled {
        timestamp: now_timestamp_ns(),
        internal_order_id: order.internal_order_id.clone(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side: order.side,
        price: order.price,
        quantity,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    }
}

/// A feed of one payload, forever.
struct Repeats(&'static [u8]);

impl LiveFeed for Repeats {
    fn has_pending_data(&mut self) -> anyhow::Result<bool> {
        Ok(true)
    }

    fn next_message(&mut self, _: Duration, _: bool) -> anyhow::Result<LiveRead> {
        Ok(LiveRead::Message(
            monte_market_data::live_consume::NatsMessage {
                subject: "md.test.book".to_owned(),
                subscription_id: 1,
                reply: None,
                payload: self.0.to_vec(),
            },
        ))
    }
}

/// A feed that stays quiet for as long as it may.
struct Quiet<F: FnMut()>(F);

impl<F: FnMut()> LiveFeed for Quiet<F> {
    fn has_pending_data(&mut self) -> anyhow::Result<bool> {
        Ok(false)
    }

    fn next_message(&mut self, timeout: Duration, _: bool) -> anyhow::Result<LiveRead> {
        (self.0)();
        std::thread::sleep(timeout);
        Ok(LiveRead::Idle)
    }
}

const HEARTBEAT: &[u8] = br#"{"packet_type":"heartbeat"}"#;

type Stop = fn(&mut Run) -> Result<String, CliError>;

fn cancel_rejects(run: &mut Run, count: usize) {
    let event = OrderEvent::CancelRejected {
        timestamp: now_timestamp_ns(),
        internal_order_id: InternalOrderId::from("refused"),
        reason: RejectReason::VenueError("rejected".to_owned()),
        transaction_hash: None,
    };
    for _ in 0..count {
        run.runtime
            .cancel_reject_policy
            .record_applied_order_event(&event);
    }
}

fn stopped(result: Result<Option<String>, CliError>) -> Result<String, CliError> {
    result.map(|summary| summary.expect("the run ends"))
}

fn venue_dies(run: &mut Run, kind: FatalKind) -> Result<String, CliError> {
    run.venue.state().failure = Some(ExecutionError::fatal(kind, "the worker stopped"));
    stopped(run.between())
}

/// Whatever ends a run with hooks, quoting or flat with nothing open, it ends
/// in their takeover, once. Nothing is cancelled through the order manager
/// first or swept after, and the venue is closed only then.
#[test]
fn every_way_a_run_ends_is_one_takeover() {
    use TakeoverTrigger::*;
    let ways: &[(&str, TakeoverTrigger, Stop)] = &[
        ("signal", SettleStop, |run| {
            shut_down(&mut run.runtime, &mut run.stats, "signal", SettleStop)
        }),
        ("message limit", SettleStop, |run| {
            run.drive(&mut Repeats(HEARTBEAT), Some(3))
        }),
        ("NATS lost", FeedOrNatsFatal, |run| {
            let error = anyhow::anyhow!("NATS connection closed");
            Err(stop_after_feed_error(
                &mut run.runtime,
                &mut run.stats,
                error,
            ))
        }),
        ("malformed feed", FeedOrNatsFatal, |run| {
            run.drive(&mut Repeats(b"not an envelope"), None)
        }),
        ("failure before the loop", IoFaultRetreat, |run| {
            let error = CliError::Live("cannot pin".to_owned());
            Err(stop_before_loop(
                &mut run.runtime,
                "startup_error",
                IoFaultRetreat,
                error,
            ))
        }),
        ("venue lost", VenueFatal, |run| {
            venue_dies(run, FatalKind::Transport)
        }),
        ("venue stopped", VenueFatal, |run| {
            venue_dies(run, FatalKind::Other)
        }),
        ("foreign order", PositionUntrusted, |run| {
            venue_dies(run, FatalKind::ForeignOrder)
        }),
        ("position mismatch", PositionUntrusted, |run| {
            venue_dies(run, FatalKind::PositionMismatch)
        }),
        ("liquidation", PositionUntrusted, |run| {
            venue_dies(run, FatalKind::Liquidation)
        }),
        ("cancels refused", CancelRejectPolicyStop, |run| {
            cancel_rejects(run, 3);
            stopped(run.between())
        }),
        ("cancels refused at once", CancelRejectPolicyStop, |run| {
            cancel_rejects(run, 6);
            stopped(run.between())
        }),
        ("panic", PositionUntrusted, |run| {
            shut_down_on_panic(&mut run.runtime, &mut run.stats, |_, _| {
                panic!("out of bounds")
            })
        }),
    ];
    for quoting in [false, true] {
        for (name, trigger, stop) in ways {
            let what = format!("{name}, quoting {quoting}");
            let mut run = Run::flat(quoting);
            let sent = run.venue.state().sent.len();
            let result = stop(&mut run);
            {
                let seen = run.seen();
                let [ctx] = seen.takeovers.as_slice() else {
                    panic!("{what}: {} takeovers", seen.takeovers.len());
                };
                assert_eq!(ctx.trigger, *trigger, "{what}");
                assert_eq!(ctx.engine_position, 0.0, "{what}");
                assert_eq!(ctx.open_orders.is_empty(), !quoting, "{what}");
                assert_eq!(
                    ctx.venue_alive,
                    run.venue.state().failure.is_none(),
                    "{what}"
                );
                assert_eq!(seen.venue_at_takeover, [(0, sent)], "{what}");
                assert!(!seen.heartbeats.is_empty(), "{what}");
            }
            let state = run.venue.state();
            assert_eq!(state.closed, 1, "{what}: venue not closed");
            assert_eq!(
                state.sent.len(),
                sent,
                "{what}: sent {:?}",
                &state.sent[sent..]
            );
            drop(state);
            let summary = match &result {
                Ok(summary) => summary.clone(),
                Err(error) => error.to_string(),
            };
            assert!(summary.contains("live takeover"), "{what}: {summary}");
            // A panic after the takeover leads back here: nothing is redone.
            let again = shut_down(&mut run.runtime, &mut run.stats, "panic", SettleStop);
            assert!(
                again.unwrap_err().to_string().contains("had begun"),
                "{what}"
            );
            assert_eq!(run.seen().takeovers.len(), 1, "{what}");
        }
    }
}

/// `runtime_config_json`, with OKX read straight from a recorder.
fn direct_config() -> RuntimeConfig {
    let mut config: Value = serde_json::from_str(runtime_config_json()).unwrap();
    config["feed_overrides"] = serde_json::json!({FEEDS[0]: {"direct_socket": "/run/okx/md.sock"}});
    RuntimeConfig::from_json(&config.to_string()).unwrap()
}

/// A feed whose reader has fallen behind its recorder.
struct Lapped;

impl LiveFeed for Lapped {
    fn has_pending_data(&mut self) -> anyhow::Result<bool> {
        Ok(true)
    }

    fn next_message(&mut self, _: Duration, _: bool) -> anyhow::Result<LiveRead> {
        Ok(LiveRead::Direct(DirectEvent::Lapped {
            subject: "md.okx.xauusdtp.default".to_owned(),
        }))
    }
}

/// Once a venue can trade, whatever goes wrong with reading recorders directly
/// ends a run with hooks in one takeover that says why. A plain run that has
/// not reached its loop has placed nothing, and just ends with the error; one
/// in its loop shuts down gracefully.
#[test]
fn every_failure_to_read_recorders_ends_in_a_takeover() {
    use TakeoverTrigger::*;
    struct Failure {
        reason: &'static str,
        trigger: TakeoverTrigger,
        /// In the error, whatever else it says.
        text: &'static str,
        in_loop: bool,
        stop: Stop,
    }
    let failures = [
        Failure {
            reason: "nats_error",
            trigger: FeedOrNatsFatal,
            text: "127.0.0.1:1",
            in_loop: false,
            stop: |run| {
                let config = direct_config();
                let subjects = live_subjects(&config, &[]).unwrap();
                assert!(!subjects.direct.is_empty() && !subjects.nats.is_empty());
                // Market data's own address goes before the one for the rest,
                // and nothing listens at it.
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let settings = ShadowLiveSettings {
                    nats_addr: listener.local_addr().unwrap().to_string(),
                    market_data_url: Some("127.0.0.1:1".to_owned()),
                    ..ShadowLiveSettings::default()
                };
                connect_market_data(&mut run.runtime, &settings, &subjects)
                    .map(|_| unreachable!("connected"))
            },
        },
        Failure {
            reason: "startup_error",
            trigger: IoFaultRetreat,
            text: "missing strategy_id",
            in_loop: false,
            stop: |run| {
                let mut config = direct_config();
                config.strategy_id = None;
                start_direct_feed(&mut run.runtime, &config, |_| {
                    unreachable!("no name to read by")
                })
                .map(|_| unreachable!("started"))
            },
        },
        Failure {
            reason: "startup_error",
            trigger: IoFaultRetreat,
            text: "no thread to spare",
            in_loop: false,
            stop: |run| {
                let fails = |_: &str| Err(anyhow::anyhow!("no thread to spare"));
                start_direct_feed(&mut run.runtime, &direct_config(), fails)
                    .map(|_| unreachable!("started"))
            },
        },
        Failure {
            reason: "market_data_error",
            trigger: IoFaultRetreat,
            text: "fell so far behind the recorder on md.okx.xauusdtp.default",
            in_loop: true,
            stop: |run| run.drive(&mut Lapped, None),
        },
    ];
    for failure in &failures {
        for quoting in [false, true] {
            let what = format!("{}, quoting {quoting}", failure.text);
            let mut run = Run::flat(quoting);
            let sent = run.venue.state().sent.len();
            let error = (failure.stop)(&mut run).unwrap_err().to_string();
            assert!(error.contains(failure.text), "{what}: {error}");
            assert!(error.contains("live takeover"), "{what}: {error}");
            let seen = run.seen();
            let [ctx] = seen.takeovers.as_slice() else {
                panic!("{what}: {} takeovers", seen.takeovers.len());
            };
            assert_eq!(ctx.reason, failure.reason, "{what}");
            assert_eq!(ctx.trigger, failure.trigger, "{what}");
            assert_eq!(seen.venue_at_takeover, [(0, sent)], "{what}");
            assert_eq!(run.venue.state().closed, 1, "{what}");
        }

        let what = format!("{}, no hooks", failure.text);
        let mut run = Run::flat(false);
        run.runtime.extension = None;
        let error = (failure.stop)(&mut run).unwrap_err().to_string();
        assert!(error.contains(failure.text), "{what}: {error}");
        assert_eq!(
            error.contains("graceful shutdown completed"),
            failure.in_loop,
            "{what}: {error}"
        );
        assert!(run.seen().takeovers.is_empty(), "{what}");
        if !failure.in_loop {
            assert!(!error.contains("fatal live error"), "{what}: {error}");
            assert!(run.venue.state().sent.is_empty(), "{what}");
        }
    }
}

/// A recorder's socket and shared memory rings cannot both be read. That is
/// refused before the venue is built, so there is nothing to take over, and a
/// run that only checks that everything assembles says so too.
#[test]
fn a_recorders_socket_beside_rings_is_refused_before_the_venue_is_built() {
    for max_messages in [None, Some(0)] {
        let settings = ShadowLiveSettings {
            market_data_url: Some("shm://md".to_owned()),
            disable_nats_comms: true,
            max_messages,
            ..ShadowLiveSettings::default()
        };
        let build = |_| -> Result<LiveRuntime<TakenVenue>, CliError> {
            panic!("the venue was built");
        };
        let output = crate::bot::tests::test_output();
        let path = Path::new("config.json");
        let error = run_live(&direct_config(), path, 0, settings, output, None, build)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("direct_socket") && error.contains("shm://"),
            "{max_messages:?}: {error}"
        );
    }
}

/// The last fills of a venue that has failed are still in its queue: its
/// health is read before its events, so the loop never took them. The
/// takeover counts them, and their IDs, and the strategy does not answer them
/// with new orders.
#[test]
fn fills_left_in_a_failed_venues_queue_are_counted() {
    for while_taken in [false, true] {
        let mut run = Run::flat(true);
        let bid = run.bid();
        let half = bid.quantity / 2.0;
        let events = vec![accepted(&bid), filled(&bid, "exec-1", half)];
        let error = ExecutionError::fatal(FatalKind::Transport, "reconnect failed");
        let handle = run.handles.order_snapshot.clone().unwrap();
        handle.write(OrderSnapshot {
            orders: vec![TrackedOrder {
                internal_order_id: bid.internal_order_id.clone(),
                client_oid: Some("c-1".to_owned()),
                venue_order_id: None,
                accepted: true,
                sent_at: Some(Instant::now()),
                filled_qty: half,
            }],
            seen_exec_ids: ["exec-1".to_owned(), "exec-0".to_owned()].into(),
        });
        let result = if while_taken {
            // It fails only as the takeover takes its events, with the last
            // of them, and its snapshot, coming after that poll.
            run.venue.state().dies_at_poll = Some((error, events));
            shut_down(
                &mut run.runtime,
                &mut run.stats,
                "signal",
                TakeoverTrigger::SettleStop,
            )
        } else {
            run.venue.state().events = events;
            run.venue.state().failure = Some(error);
            stopped(run.between())
        };
        assert!(result.is_ok() || !while_taken, "{result:?}");
        let seen = run.seen();
        let ctx = &seen.takeovers[0];
        assert_eq!(ctx.trigger, TakeoverTrigger::VenueFatal);
        assert!(!ctx.venue_alive);
        assert!(
            (ctx.engine_position - half).abs() < 1e-12,
            "while taken {while_taken}: position {} misses the last fill of {half}",
            ctx.engine_position
        );
        assert!(ctx.seen_exec_ids.contains("exec-1"));
        assert!(ctx.seen_exec_ids.contains("exec-0"), "from the snapshot");
        let order = ctx
            .open_orders
            .iter()
            .find(|order| order.internal_order_id == bid.internal_order_id)
            .expect("the bid is still open");
        assert!((order.filled_qty - half).abs() < 1e-12);
        assert!((order.remaining_qty - half).abs() < 1e-12);
        assert_eq!(order.client_oid.as_deref(), Some("c-1"));
        let (_, sent) = seen.venue_at_takeover[0];
        assert_eq!(run.venue.state().sent.len(), sent);
    }
}

/// The venue's last events are counted once each wherever it fails among
/// them: what the loop took before and what the takeover finds add up to what
/// the loop would have counted alone.
#[test]
fn a_takeover_counts_the_same_wherever_the_venue_fails() {
    let events = |run: &Run| {
        let (bid, ask) = {
            let state = run.venue.state();
            let side = |side| {
                let order = state.submitted.iter().find(|order| order.side == side);
                order.expect("a two-sided quote").clone()
            };
            (side(Side::Buy), side(Side::Sell))
        };
        vec![
            accepted(&bid),
            filled(&bid, "b-1", bid.quantity * 0.25),
            accepted(&ask),
            filled(&ask, "a-1", ask.quantity * 0.5),
            // Sent twice by the venue, counted once.
            filled(&bid, "b-1", bid.quantity * 0.25),
            filled(&bid, "b-2", bid.quantity * 0.5),
            OrderEvent::Expired {
                timestamp: now_timestamp_ns(),
                internal_order_id: ask.internal_order_id.clone(),
                transaction_hash: None,
            },
        ]
    };
    let mut expected = None;
    for split in 0..=7 {
        let mut run = Run::flat(true);
        let mut all = events(&run);
        let (bid, ask) = (run.bid(), all[2].internal_order_id().clone());
        let left = all.split_off(split);
        run.venue.state().events = all;
        assert_eq!(run.between().unwrap(), None, "split {split}");
        run.venue.state().events = left;
        let error = ExecutionError::fatal(FatalKind::Transport, "gone");
        run.venue.state().failure = Some(error);
        let _ = run.between();
        let seen = run.seen();
        let ctx = &seen.takeovers[0];
        let mut fills: Vec<_> = ctx.seen_exec_ids.iter().cloned().collect();
        fills.sort();
        let order = |id: &InternalOrderId| {
            let mut orders = ctx.open_orders.iter();
            orders
                .find(|order| &order.internal_order_id == id)
                .map(|order| (order.accepted, order.filled_qty, order.remaining_qty))
        };
        let counted = (
            ctx.engine_position,
            fills,
            order(&bid.internal_order_id),
            order(&ask),
        );
        assert_eq!(counted.1, ["a-1", "b-1", "b-2"], "split {split}");
        assert_eq!(counted.3, None, "split {split}: the ask had ended");
        assert_eq!(
            *expected.get_or_insert(counted.clone()),
            counted,
            "split {split}"
        );
    }
}

/// What the worker left tells an unanswered order from one never written,
/// and one its snapshot does not name stays unknown, with no ID to ask for.
#[test]
fn open_orders_are_told_by_the_workers_snapshot() {
    let sent_at = Instant::now();
    let mut run = Run::flat(true);
    let submitted = run.venue.state().submitted.clone();
    assert_eq!(submitted.len(), 2);
    let tracked = |order: &SubmitOrderRequest, sent_at| TrackedOrder {
        internal_order_id: order.internal_order_id.clone(),
        client_oid: Some(format!("c-{}", order.side as u8)),
        venue_order_id: None,
        accepted: false,
        sent_at,
        filled_qty: 0.0,
    };
    let handle = run.handles.order_snapshot.clone().unwrap();
    handle.write(OrderSnapshot {
        orders: vec![
            tracked(&submitted[0], Some(sent_at)),
            tracked(&submitted[1], None),
        ],
        ..OrderSnapshot::default()
    });
    let _ = venue_dies(&mut run, FatalKind::Transport);
    {
        let seen = run.seen();
        let [order] = seen.takeovers[0].open_orders.as_slice() else {
            panic!("{:?}", seen.takeovers[0].open_orders);
        };
        assert_eq!(order.internal_order_id, submitted[0].internal_order_id);
        assert!(order.outcome_unknown && !order.accepted);
        assert_eq!(order.sent_at, Some(sent_at));
        assert!(order.client_oid.is_some());
    }
    // A worker that died before it could write one.
    let mut run = Run::flat(true);
    let _ = venue_dies(&mut run, FatalKind::Other);
    let seen = run.seen();
    let ctx = &seen.takeovers[0];
    assert_eq!(ctx.open_orders.len(), 2);
    for order in &ctx.open_orders {
        assert!(order.outcome_unknown);
        assert_eq!((&order.client_oid, &order.venue_order_id), (&None, &None));
    }
    assert!(ctx.order_snapshot.is_some(), "to read again");
    assert_eq!(
        (ctx.max_order_quantity, ctx.max_order_notional),
        (2.0, 500.0)
    );
    assert_eq!(ctx.qty_step, 0.01);
}

/// The hooks tick every 250 ms on a feed that brings nothing and a status
/// that does not change, the first time at once, and the lease is touched on
/// every pass in between.
#[test]
fn hooks_tick_on_their_own_timer_and_every_pass_touches_the_lease() {
    let ticks = 5;
    let on_tick: OnTick = Box::new(move |n| {
        if n + 1 < ticks {
            HookAction::Continue
        } else {
            HookAction::TakeoverFlatten {
                trigger: TakeoverTrigger::HardRiskHalt,
                reason: "limit".to_owned(),
            }
        }
    });
    let mut run = Run::new(false, on_tick, Box::new(|_| FLAT));
    // Shorter than a tick: only a touch on every pass keeps it valid.
    let lease = Arc::new(DcpLease::new(Duration::from_millis(200)));
    let extension = run.runtime.extension.as_mut().unwrap();
    extension.venues[0].handles.dcp_lease = Some(Arc::clone(&lease));
    let started = Instant::now();
    let mut passes = 0;
    let summary = run
        .drive(
            &mut Quiet(|| {
                passes += 1;
                assert!(
                    lease.is_valid(Instant::now()),
                    "pass {passes} did not touch it"
                );
            }),
            None,
        )
        .unwrap();
    assert!(
        summary.contains("reason=limit trigger=HardRiskHalt"),
        "{summary}"
    );
    let seen = run.seen();
    assert_eq!(seen.ticks.len(), ticks);
    assert!(seen.ticks[0].now - started < Duration::from_millis(100));
    for pair in seen.ticks.windows(2) {
        let gap = pair[1].now - pair[0].now;
        assert!(
            gap >= HOOK_TICK_INTERVAL && gap < HOOK_TICK_INTERVAL + Duration::from_millis(90),
            "{gap:?} between ticks"
        );
    }
    let first = &seen.ticks[0];
    assert!(Arc::ptr_eq(first.dcp_lease.as_ref().unwrap(), &lease));
    assert_eq!(first.snapshot.instrument.as_str(), INSTRUMENT);
    assert_eq!(first.snapshot.mode, StrategyMode::Normal);
    assert_eq!(
        (first.snapshot.position, first.snapshot.open_orders),
        (0.0, 0)
    );
    assert!(!first.snapshot.feeds_valid);
    assert_eq!(seen.takeovers[0].trigger, TakeoverTrigger::HardRiskHalt);
}

/// A busy feed does not hold the tick back either.
#[test]
fn hooks_tick_through_a_busy_feed() {
    struct Busy(Repeats);
    impl LiveFeed for Busy {
        fn has_pending_data(&mut self) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn next_message(&mut self, timeout: Duration, busy: bool) -> anyhow::Result<LiveRead> {
            std::thread::sleep(Duration::from_millis(5));
            self.0.next_message(timeout, busy)
        }
    }
    let mut run = Run::flat(false);
    run.drive(&mut Busy(Repeats(HEARTBEAT)), Some(120)).unwrap();
    let seen = run.seen();
    assert!(
        (3..=8).contains(&seen.ticks.len()),
        "{} ticks",
        seen.ticks.len()
    );
    assert!(seen.ticks.last().unwrap().snapshot.messages > 0);
}

/// The dead-man switch can be disarmed only by a takeover that ended flat and
/// permitted it. One that left anything, or panicked, has the lease revoked,
/// whatever it permitted before.
#[test]
fn only_a_flat_takeover_leaves_the_switch_to_be_disarmed() {
    let outcome = |is_flat, keep_dcp_armed| TakeoverOutcome {
        is_flat,
        keep_dcp_armed,
        exit_code: ExitCode::from(79),
    };
    let cases: [(Option<TakeoverOutcome>, bool); 4] = [
        (Some(outcome(true, false)), true),
        (Some(outcome(true, true)), false),
        (Some(outcome(false, false)), false),
        (None, false),
    ];
    for (outcome, disarms) in cases {
        let on_takeover: OnTakeover = Box::new(move |ctx| {
            ctx.dcp_lease.as_ref().unwrap().permit_disarm();
            outcome.unwrap_or_else(|| panic!("the takeover broke"))
        });
        let mut run = Run::new(true, Box::new(|_| HookAction::Continue), on_takeover);
        let result = shut_down(
            &mut run.runtime,
            &mut run.stats,
            "signal",
            TakeoverTrigger::SettleStop,
        );
        assert_eq!(run.lease().can_disarm(), disarms, "{outcome:?}");
        assert_eq!(run.lease().is_revoked(), !disarms, "{outcome:?}");
        assert_eq!(run.venue.state().closed, 1, "{outcome:?}");
        assert_eq!(
            result.is_ok(),
            outcome.is_some_and(|outcome| outcome.is_flat),
            "{result:?}"
        );
    }
}

/// Closing the venue can take its whole closing sweep. The hooks hear that
/// the process is alive all the while.
#[test]
fn the_hooks_hear_heartbeats_while_the_venue_closes() {
    let mut run = Run::flat(false);
    run.venue.state().closes_for = Duration::from_millis(900);
    let start = Instant::now();
    shut_down(
        &mut run.runtime,
        &mut run.stats,
        "signal",
        TakeoverTrigger::SettleStop,
    )
    .unwrap();
    let seen = run.seen();
    let closing: Vec<_> = seen.heartbeats[1..].iter().map(|at| *at - start).collect();
    assert!(closing.len() >= 4, "{closing:?}");
    assert!(
        closing
            .windows(2)
            .all(|pair| pair[1] - pair[0] < Duration::from_millis(400)),
        "{closing:?}"
    );
}

/// The exit code is the hooks' last word, else the takeover's. A run that
/// never traded has no takeover, and only a live run is told of its end.
#[test]
fn the_exit_code_is_the_last_hooks_then_the_takeovers() {
    let ended: Result<(), String> = Err("residual".to_owned());
    let seen = Arc::new(Mutex::new(Seen::default()));
    let host = |exit| {
        HookHost::new(Box::new(Recorder {
            seen: Arc::clone(&seen),
            venue: TakenVenue::default(),
            on_tick: Box::new(|_| HookAction::Continue),
            on_takeover: Box::new(|_| FLAT),
            exit,
        }))
    };
    let shutdown = ShutdownOutcome {
        trigger: TakeoverTrigger::VenueFatal,
        reason: "venue_error".to_owned(),
        takeover: TakeoverOutcome {
            exit_code: ExitCode::from(74),
            ..FLAT
        },
    };
    let quiet = host(None);
    assert_eq!(quiet.exit_code(&ended), None);
    assert!(seen.lock().unwrap().exits.is_empty(), "not a live run");
    quiet.start_live();
    assert_eq!(quiet.exit_code(&ended), None, "nothing traded");
    quiet.set_outcome(shutdown.clone());
    assert_eq!(quiet.exit_code(&ended), Some(ExitCode::from(74)));
    let latched = host(Some(ExitCode::from(79)));
    latched.start_live();
    latched.set_outcome(shutdown.clone());
    assert_eq!(latched.exit_code(&ended), Some(ExitCode::from(79)));
    assert_eq!(
        seen.lock().unwrap().exits,
        [
            (ended.clone(), None),
            (ended.clone(), Some(shutdown.clone())),
            (ended, Some(shutdown)),
        ]
    );
}

/// The hooks build the engine, with the options they chose, even for a dry
/// run, and their refusal fails it.
#[test]
fn the_hooks_build_the_engine_of_a_dry_run() {
    struct Builds(Arc<Mutex<Vec<String>>>, bool);
    impl LiveExtensionHooks for Builds {
        fn configure_build_options(
            &mut self,
            options: monte_strategy::RuntimeBuildOptions,
        ) -> monte_strategy::RuntimeBuildOptions {
            self.0.lock().unwrap().push("options".to_owned());
            options.with_strategy_id("Strategy:hooked")
        }
        fn build_strategy_engine(
            &mut self,
            config: &monte_config::StrategyConfig,
            options: &monte_strategy::RuntimeBuildOptions,
            registry: &SignalRegistry,
        ) -> Result<StrategyEngine, String> {
            if self.1 {
                return Err("no such Actor".to_owned());
            }
            let engine = StrategyEngine::from_config(config, options, registry)
                .map_err(|error| format!("{error:?}"))?;
            self.0
                .lock()
                .unwrap()
                .push(engine.order_manager.strategy_id().to_string());
            Ok(engine)
        }
        fn on_takeover_flatten(
            &mut self,
            _: &mut dyn ExecutionVenue,
            _: &TakeoverContext,
        ) -> TakeoverOutcome {
            unreachable!("a dry run trades nothing")
        }
    }
    let dir = test_dir("hooks-dry-run");
    let mut runtime: Value = serde_json::from_str(runtime_config_json()).unwrap();
    let strategy = runtime.as_object_mut().unwrap().remove("strategy").unwrap();
    let (config, strategy_path) = (dir.join("runtime.json"), dir.join("strategy.json"));
    fs::write(&config, runtime.to_string()).unwrap();
    fs::write(&strategy_path, strategy.to_string()).unwrap();
    let dry_run = |host: &SharedHooks| {
        let args = [
            "--config".to_owned(),
            config.to_string_lossy().into_owned(),
            "--strategy".to_owned(),
            strategy_path.to_string_lossy().into_owned(),
            "--dry-run".to_owned(),
        ];
        run_with_registry(
            args,
            &SignalRegistry::with_builtins(),
            None,
            Some(host),
            None,
        )
    };
    let calls = Arc::new(Mutex::new(Vec::new()));
    let host = HookHost::new(Box::new(Builds(Arc::clone(&calls), false)));
    assert!(
        dry_run(&host)
            .unwrap()
            .starts_with("dry-run runtime assembled")
    );
    assert_eq!(*calls.lock().unwrap(), ["options", "Strategy:hooked"]);
    assert_eq!(host.exit_code(&Ok(())), None, "a dry run has no live exit");
    let host = HookHost::new(Box::new(Builds(calls, true)));
    let error = dry_run(&host).unwrap_err().to_string();
    assert!(error.contains("no such Actor"), "{error}");
}

/// A config the application loaded itself is the one that runs, whatever the
/// files it names have become since, or whether they are there at all.
#[test]
fn a_preloaded_config_runs_whatever_its_files_say_now() {
    struct Sees(Arc<Mutex<Vec<f64>>>);
    impl LiveExtensionHooks for Sees {
        fn build_strategy_engine(
            &mut self,
            config: &monte_config::StrategyConfig,
            options: &monte_strategy::RuntimeBuildOptions,
            registry: &SignalRegistry,
        ) -> Result<StrategyEngine, String> {
            let drawdown = config.pnl_monitor_params.drawdown_shutdown;
            self.0.lock().unwrap().push(drawdown.unwrap());
            StrategyEngine::from_config(config, options, registry)
                .map_err(|error| format!("{error:?}"))
        }
        fn on_takeover_flatten(
            &mut self,
            _: &mut dyn ExecutionVenue,
            _: &TakeoverContext,
        ) -> TakeoverOutcome {
            unreachable!("a dry run trades nothing")
        }
    }
    let with_drawdown = |drawdown: f64| {
        let mut json: Value = serde_json::from_str(runtime_config_json()).unwrap();
        json["strategy"]["pnl_monitor_params"]["drawdown_shutdown"] = drawdown.into();
        json
    };
    let dir = test_dir("hooks-preloaded");
    let paths = [dir.join("runtime.json"), dir.join("strategy.json")];
    let write = |mut json: Value| {
        let strategy = json.as_object_mut().unwrap().remove("strategy").unwrap();
        fs::write(&paths[0], json.to_string()).unwrap();
        fs::write(&paths[1], strategy.to_string()).unwrap();
    };
    let args = || -> Vec<String> {
        let [config, strategy] = paths.each_ref().map(|path| path.display().to_string());
        ["--config", &config, "--strategy", &strategy, "--dry-run"]
            .map(str::to_owned)
            .to_vec()
    };
    let registry = SignalRegistry::with_builtins();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hooks = || Box::new(Sees(Arc::clone(&seen)));
    let loaded = RuntimeConfig::from_json(&with_drawdown(98_765.0).to_string()).unwrap();

    write(with_drawdown(43_210.0));
    assert_eq!(
        run_cli_with_hooks(args(), &registry, None, hooks()),
        ExitCode::SUCCESS
    );
    assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), [43_210.0]);

    let changes: [&dyn Fn(); 3] = [
        &|| {},
        &|| {
            for path in &paths {
                fs::write(path, "not json").unwrap();
            }
        },
        &|| {
            for path in &paths {
                fs::remove_file(path).unwrap();
            }
        },
    ];
    for change in changes {
        change();
        let code = run_cli_with_hooks_and_config(args(), &registry, None, hooks(), loaded.clone());
        assert_eq!(code, ExitCode::SUCCESS);
        let engine = build_engine_from_preloaded(&loaded, &registry, 7, Some(hooks())).unwrap();
        assert!(engine.order_manager.orders().is_empty());
        assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), [98_765.0; 2]);
    }
    assert_eq!(
        run_cli_with_hooks(args(), &registry, None, hooks()),
        ExitCode::FAILURE,
        "the files themselves no longer load"
    );

    // One with a signal the registry does not have is refused, as on loading.
    let mut unknown = loaded;
    unknown.strategy.signals[0].signal_type = Some("NoSuchSignal".to_owned());
    assert!(build_engine_from_preloaded(&unknown, &registry, 0, None).is_err());
    let code = run_cli_with_hooks_and_config(args(), &registry, None, hooks(), unknown);
    assert_eq!(code, ExitCode::FAILURE);
    assert!(seen.lock().unwrap().is_empty());
}

/// Without hooks nothing changes: the run ends through its graceful shutdown.
#[test]
fn a_run_without_hooks_still_shuts_down_gracefully() {
    let mut run = Run::flat(true);
    run.runtime.extension = None;
    let submitted = run.venue.state().submitted.clone();
    run.venue.state().events = submitted.iter().map(accepted).collect();
    assert_eq!(run.between().unwrap(), None);
    let result = shut_down(
        &mut run.runtime,
        &mut run.stats,
        "signal",
        TakeoverTrigger::SettleStop,
    );
    let state = run.venue.state();
    assert!(
        state.sent.contains(&"cancel") && state.sent.contains(&"sweep"),
        "{:?}",
        state.sent
    );
    assert_eq!(state.closed, 0);
    assert!(result.unwrap().contains("live graceful shutdown"));
    drop(state);
    assert!(run.seen().takeovers.is_empty());
    assert_eq!(run.host.exit_code(&Ok(())), None);
    assert!(
        run.venue
            .state()
            .submitted
            .iter()
            .all(|order| { order.time_in_force == TimeInForce::Gtc && !order.reduce_only })
    );
}

/// Without hooks the loop itself keeps the lease a venue's dead-man switch is
/// refreshed under, on every pass and while it cancels at the end.
#[test]
fn a_run_without_hooks_touches_its_venues_leases() {
    let lease = Arc::new(DcpLease::new(Duration::from_millis(200)));
    let mut run = Run::flat(true);
    run.runtime.extension = None;
    run.runtime.engine_leases = vec![Arc::clone(&lease)];
    let venue = run.venue.clone();
    let mut passes = 0;
    let started = Instant::now();
    let result = run.drive(
        &mut Quiet(|| {
            passes += 1;
            assert!(
                lease.is_valid(Instant::now()),
                "pass {passes} did not touch it"
            );
            if started.elapsed() > Duration::from_millis(600) {
                venue.state().failure = Some(ExecutionError::new("enough"));
            }
        }),
        None,
    );
    assert!(result.unwrap_err().to_string().contains("enough"));

    std::thread::sleep(Duration::from_millis(210));
    assert!(!lease.is_valid(Instant::now()));
    run.venue.state().failure = None;
    let _ = shut_down(
        &mut run.runtime,
        &mut run.stats,
        "signal",
        TakeoverTrigger::SettleStop,
    );
    assert!(
        lease.is_valid(Instant::now()),
        "not touched while cancelling"
    );
}

/// The cycles the timed events of 50 ms run, from `after_ms` from now, asked
/// for at each millisecond.
fn timed_cycles(run: &mut Run, after_ms: u64) -> Vec<StrategyEngineCycle> {
    let from = now_timestamp_ns() + after_ms * 1_000_000;
    let at = (0..50).map(|ms| from + ms * 1_000_000);
    at.flat_map(|now| run.runtime.on_timed_event(now).unwrap())
        .collect()
}

/// A deadline of the application's runs one cycle with no market data, within
/// one interval of it; without one the timer only asks.
#[test]
fn a_wake_the_hooks_want_runs_one_cycle_without_market_data() {
    let mut run = Run::waking(
        true,
        Box::new(|_| HookAction::Continue),
        Box::new(|_| FLAT),
        Some(WAKE_INTERVAL),
    );
    assert!(timed_cycles(&mut run, 0).is_empty());
    let asked = std::mem::take(&mut run.seen().wakes_asked);
    assert!((4..=6).contains(&asked.len()), "{asked:?}");

    let due = asked.last().unwrap() + 15_000_000;
    run.seen().wakes_due = vec![due, due + 1];
    let mut woken_at = None;
    for ms in 0..60 {
        let now = asked.last().unwrap() + ms * 1_000_000;
        let cycles = run.runtime.on_timed_event(now).unwrap();
        if !cycles.is_empty() {
            assert_eq!((cycles.len(), woken_at.replace(now)), (1, None));
        }
    }
    let late = woken_at.expect("a cycle") - due;
    assert!(late <= WAKE_INTERVAL.as_nanos() as u64, "{late} ns late");
    assert!(run.seen().wakes_due.is_empty());
}

/// Nobody is asked while the strategy is stopped, or once the takeover began;
/// what was due then is taken as the strategy runs again.
#[test]
fn a_stopped_strategy_is_not_woken() {
    let mut run = Run::waking(
        true,
        Box::new(|_| HookAction::Continue),
        Box::new(|_| FLAT),
        Some(WAKE_INTERVAL),
    );
    run.seen().wakes_due = vec![1];
    let set_mode = |run: &mut Run, mode| {
        let state = &mut run.runtime.runner.engine.strategy.state;
        state.set_mode(
            mode,
            monte_strategy::ModeChangeCause::ControlCommand,
            "test",
        );
    };
    set_mode(&mut run, StrategyMode::Stopped);
    assert!(timed_cycles(&mut run, 0).is_empty());
    assert!(run.seen().wakes_asked.is_empty());
    set_mode(&mut run, StrategyMode::Normal);
    assert_eq!(timed_cycles(&mut run, 100).len(), 1);

    run.seen().wakes_asked.clear();
    run.seen().wakes_due = vec![1];
    let extension = run.runtime.extension.as_mut().unwrap();
    assert!(extension.begin_takeover().is_some());
    assert!(timed_cycles(&mut run, 200).is_empty());
    assert!(run.seen().wakes_asked.is_empty());
}

/// A run whose hooks give no interval has no such timer.
#[test]
fn hooks_are_not_asked_for_a_cycle_by_default() {
    let mut run = Run::flat(true);
    run.seen().wakes_due = vec![1];
    assert!(timed_cycles(&mut run, 0).is_empty());
    assert!(run.seen().wakes_asked.is_empty());
}
