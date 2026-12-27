//! One run of a plan: the market, the venue, and the feed, and the bot's
//! processes trading on them one after another on a simulated clock.
//!
//! A process is the real live loop (`drive_live`) with its runtime and
//! strategy; its post-trade records and telemetry go nowhere. It trades
//! until the market data runs out or the connection fails, then shuts down
//! gracefully; or it is killed. A killed process does nothing more, and
//! the requests it sent still land. After `restart.delay_ms` the next
//! process starts up as production does: it refuses to start while
//! requests are pending, cancels what the account rests
//! (`monte_venues::resting_at_startup`), reads the account's position,
//! and starts from it, `Stopped` until an operator resumes it.

use super::feed::{Crashed, SimFeed};
use super::plan::{Plan, TRADED};
use super::venue::{Key, SimVenue, Venue};
use super::*;
use monte_core::clock::SimulatedClock;
use crate::build_strategy_engine_starting_at;
use monte_venues::resting_at_startup::{
    RestingAtStartup, RestingOrders, cancel_resting_at_startup,
};
use std::cell::RefCell;
use std::rc::Rc;

/// What a run left behind.
pub(super) struct Run {
    /// The strategy's position as the last process left it.
    pub(super) strategy_position: f64,
    /// The account's position less fills still on their way to the last
    /// process: what it should believe.
    pub(super) venue_position: f64,
    /// Orders the account still rests.
    pub(super) resting: usize,
    pub(super) processes: usize,
    pub(super) fills: usize,
    /// Simulated time from the run's start to its end.
    pub(super) simulated_ns: u64,
    /// Everything that happened, each line stamped with when, in time
    /// order: a form two runs of the same plan must agree on.
    pub(super) record: Vec<String>,
}

/// A bound on restarts, so a plan that never lets a process start ends.
const MAX_PROCESSES: usize = 64;

pub(super) fn run(plan: &Plan, config: &RuntimeConfig) -> Run {
    let clock = Rc::new(SimulatedClock::install(plan.run.start_ns));
    let ms = |at_ms: u64| plan.run.start_ns + at_ms * 1_000_000;
    let traded = InstrumentId::from(TRADED);
    let market = Rc::new(market::generate(plan));
    let venue = Rc::new(RefCell::new(Venue::new(plan, Rc::clone(&market))));
    let mut feed = SimFeed::new(plan, &market, Rc::clone(&clock));
    let mut crashes = plan.crashes_at_ms.iter().map(|at_ms| ms(*at_ms)).peekable();
    let restart_delay_ns = plan.restart.delay_ms * 1_000_000;
    let mut record = Vec::new();
    let seconds = |at_ns: u64| format!("{:.6}s", (at_ns - plan.run.start_ns) as f64 / 1e9);
    let crashes_at = match plan.crashes_at_ms.as_slice() {
        [] => "no crashes".to_owned(),
        at_ms => {
            let at: Vec<_> = at_ms.iter().map(|at_ms| seconds(ms(*at_ms))).collect();
            format!("crashes at {}", at.join(", "))
        }
    };
    record.push(format!(
        "{} run starts: {} over {}ms; {crashes_at}; restarts after {}ms, operator resume {}; \
         NATS disconnect {}",
        plan.run.start_ns,
        count(market.len(), "market event"),
        plan.run.duration_ms,
        plan.restart.delay_ms,
        plan.restart
            .resume_after_ms
            .map_or("none".to_owned(), |after_ms| format!(
                "{after_ms}ms after a restart"
            )),
        plan.feed
            .disconnect_at_ms
            .map_or("none".to_owned(), |at_ms| format!(
                "at {}",
                seconds(ms(at_ms))
            )),
    ));

    let mut process = 0;
    let strategy_position = loop {
        assert!(
            process < MAX_PROCESSES,
            "{MAX_PROCESSES} processes never finished the run"
        );
        if process > 0 {
            let now = clock.now_ns();
            record.push(format!(
                "{now} process {process} restart triggered: starts up after {}ms, at {}",
                plan.restart.delay_ms,
                seconds(now + restart_delay_ns)
            ));
            clock.advance_to(now + restart_delay_ns);
        }
        {
            let mut venue = venue.borrow_mut();
            venue.catch_up();
            record.push(format!(
                "{} process {process} starting up: {} resting, {} pending, venue position {}",
                clock.now_ns(),
                count(venue.resting_count(), "order"),
                count(venue.pending_requests(), "request"),
                venue.position
            ));
        }
        let position = match start_up(&venue) {
            Ok(position) => position,
            Err(error) => {
                record.push(format!(
                    "{} process {process} startup refused: {error}",
                    clock.now_ns()
                ));
                process += 1;
                continue;
            }
        };
        let ready_ns = clock.now_ns();
        record.push(format!(
            "{ready_ns} process {process} starts at position {position}"
        ));
        let remaining = feed.begin_process(process);
        if remaining == 0 && plan.feed.disconnect_at_ms.is_none() {
            record.push(format!(
                "{ready_ns} process {process} ended: no market data left"
            ));
            break position;
        }

        let mut comms = strategy_control::StrategyComms::offline("Strategy:simulation");
        comms.context.session_id = format!("simulation-{process}");
        // An operator resumes a restarted process.
        let resume = plan
            .restart
            .resume_after_ms
            .filter(|_| process > 0)
            .map(|after_ms| {
                (
                    ready_ns + after_ms * 1_000_000,
                    serde_json::json!({"command": "set_mode", "mode": "Normal"}),
                )
            });
        let resume_ns = resume.as_ref().map(|(at_ns, _)| *at_ns);
        feed.operator
            .restart(comms.control_sender(), ready_ns, resume);
        while crashes.next_if(|at_ns| *at_ns < ready_ns).is_some() {}
        feed.crash_ns = crashes.next();

        let engine = build_strategy_engine_starting_at(
            config,
            &SignalRegistry::with_builtins(),
            0,
            BTreeMap::from([(traded.clone(), position)]),
            // The simulated venue publishes no size grid or minimums.
            BTreeMap::new(),
        )
        .expect("the plan's strategy builds");
        let sink = RuntimePostTradeSink::disconnected();
        let runner = StrategyRunner::new(engine, SimVenue::new(Rc::clone(&venue), process), sink);
        let mut runtime = LiveRuntime::new(
            runner,
            config,
            Duration::from_millis(plan.run.shutdown_grace_ms),
            None,
        )
        .expect("the live runtime builds");
        runtime.apply_initial_mode(Some(match process {
            0 => StrategyMode::Normal,
            _ => StrategyMode::Stopped,
        }));
        let settings = ShadowLiveSettings {
            // Without a disconnect, a process ends after the last message.
            max_messages: plan
                .feed
                .disconnect_at_ms
                .is_none()
                .then_some(remaining as u64),
            ..ShadowLiveSettings::default()
        };
        record.push(format!(
            "{ready_ns} process {process} runs: mode {:?}, crash {}, operator resume {}, {} left",
            if process == 0 {
                StrategyMode::Normal
            } else {
                StrategyMode::Stopped
            },
            feed.crash_ns
                .map_or("none".to_owned(), |at_ns| format!("at {}", seconds(at_ns))),
            resume_ns.map_or("none".to_owned(), |at_ns| format!("at {}", seconds(at_ns))),
            count(remaining, "message"),
        ));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drive_live(&mut runtime, &mut feed, &comms, &settings, "simulation")
        }));
        let outcome = match result {
            Err(payload) if payload.is::<Crashed>() => {
                let venue = venue.borrow();
                record.push(format!(
                    "{} process {process} crashed: killed by the plan with {} resting, {} in \
                     flight; strategy position {}, venue position {}",
                    clock.now_ns(),
                    count(venue.resting_count(), "order"),
                    count(venue.pending_requests(), "request"),
                    runtime
                        .runner
                        .engine
                        .strategy
                        .position_for_instrument(&traded),
                    venue.position
                ));
                process += 1;
                continue;
            }
            Err(payload) => std::panic::resume_unwind(payload),
            Ok(Ok(summary)) => summary,
            Ok(Err(error)) => error.to_string(),
        };
        // Less the loop's statistics, some timed on the real clock.
        let outcome = outcome.split(" shadow-live ").next().unwrap_or_default();
        record.push(format!(
            "{} process {process} ended: {outcome}",
            clock.now_ns()
        ));
        break runtime
            .runner
            .engine
            .strategy
            .position_for_instrument(&traded);
    };

    let mut venue = venue.borrow_mut();
    venue.catch_up();
    record.extend(feed.log);
    record.extend(feed.operator.log);
    record.extend(venue.log.iter().cloned());
    // The feed's faults are planned for the whole market, but the run may
    // end first. Each source logs in its own order, and the venue only once
    // the bot next looks; a stable sort puts every line in time order.
    let end_ns = clock.now_ns();
    record.retain(|line| stamp_ns(line) <= end_ns);
    record.sort_by_key(|line| stamp_ns(line));
    record.push(format!(
        "{} run ends after {}: {} resting, strategy position {strategy_position}, venue \
         position {}, {}",
        clock.now_ns(),
        count(process + 1, "process"),
        count(venue.resting_count(), "order"),
        venue.position,
        count(venue.fills, "fill")
    ));
    Run {
        strategy_position,
        venue_position: venue.position - venue.unreported_quantity(process),
        resting: venue.resting_count(),
        processes: process + 1,
        fills: venue.fills,
        simulated_ns: clock.now_ns() - plan.run.start_ns,
        record,
    }
}

/// Production startup: refuse a pending request, cancel what the account
/// rests or refuse to start, then read the position.
fn start_up(venue: &Rc<RefCell<Venue>>) -> Result<f64, String> {
    struct Startup<'a>(&'a Rc<RefCell<Venue>>);

    impl RestingAtStartup for Startup<'_> {
        type Order = Key;

        fn resting_orders(&mut self) -> Result<RestingOrders<Key>, ExecutionError> {
            let mut venue = self.0.borrow_mut();
            venue.catch_up();
            Ok(RestingOrders::own_only(venue.resting_keys()))
        }

        fn cancel(&mut self, orders: &[Key]) -> Result<(), ExecutionError> {
            let landed_ns = self.0.borrow_mut().startup_cancels(orders);
            let now = monte_core::clock::simulated_now_ns().expect("a simulated clock");
            monte_core::clock::sleep(Duration::from_nanos(landed_ns.saturating_sub(now)));
            Ok(())
        }
    }

    {
        let mut venue = venue.borrow_mut();
        venue.catch_up();
        let pending = venue.pending_requests();
        if pending > 0 {
            return Err(format!("{pending} requests pending"));
        }
    }
    cancel_resting_at_startup(&mut Startup(venue), "simulated")
        .map_err(|error| error.to_string())?;
    let mut venue = venue.borrow_mut();
    venue.catch_up();
    Ok(venue.position)
}

/// When a record line happened: the nanoseconds it starts with.
pub(super) fn stamp_ns(line: &str) -> u64 {
    line.split_once(' ')
        .and_then(|(stamp, _)| stamp.parse().ok())
        .unwrap_or_else(|| panic!("a record line starts with its time: {line:?}"))
}

/// `n` of `noun`, plural unless one: "1 order", "2 orders".
fn count(n: usize, noun: &str) -> String {
    match (n, noun.ends_with('s')) {
        (1, _) => format!("1 {noun}"),
        (_, true) => format!("{n} {noun}es"),
        _ => format!("{n} {noun}s"),
    }
}
