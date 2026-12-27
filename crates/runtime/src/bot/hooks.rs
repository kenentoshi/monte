//! What an application built on the live bot can hook into: building the
//! strategy engine, standing in front of the venue, watching the run, and
//! taking the position over when the run ends.
//!
//! Pass [`LiveExtensionHooks`] to [`run_cli_with_hooks`](super::run_cli_with_hooks).
//! The bot then differs from a plain one in how it stops. A plain run cancels
//! its orders through the order manager and leaves the position. A run with
//! hooks stops the strategy first, then hands the venue and what is known of
//! the position and the orders to
//! [`LiveExtensionHooks::on_takeover_flatten`], once, whatever stopped it and
//! whatever it holds: a fill can arrive while the last orders are being
//! cancelled, so a run that looks flat goes the same way. After that the bot
//! sends nothing more itself; it closes the venue and exits with the code the
//! takeover chose.
//!
//! Hooks run one venue, which must trade from a worker thread: the takeover
//! deals with one position, and KURU2's bookkeeping cannot be wrapped. Hooks
//! that also implement [`DualTakeover`] may run two such venues, and then take
//! both over at once: when one venue fails, the other's connection stays up
//! until they are done with it.

use crate::worker_venue::LiveVenueHandles;
use monte_config::StrategyConfig;
use monte_core::queue_position::QueueTrackerSnapshot;
use monte_core::{InstrumentId, InternalOrderId, Side, VenueOrderId};
use monte_execution::{ExecutionError, ExecutionVenue, FatalKind};
use monte_signals::SignalRegistry;
use monte_strategy::{RuntimeBuildOptions, StrategyEngine, StrategyMetrics, StrategyMode};
use monte_venues::bitget::{DcpLease, OrderSnapshotHandle};
use std::cell::{Cell, RefCell, RefMut};
use std::collections::HashSet;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How often [`LiveExtensionHooks::on_hook_tick`] runs, and
/// [`LiveExtensionHooks::on_shutdown_heartbeat`] while the venue closes.
pub const HOOK_TICK_INTERVAL: Duration = Duration::from_millis(250);

/// The run as of one hook tick.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveStatusSnapshot {
    /// Wall-clock time of the tick.
    pub timestamp_ns: u64,
    pub instrument: InstrumentId,
    pub mode: StrategyMode,
    /// Signed position, in base units, the fills add up to.
    pub position: f64,
    /// Orders not known to have ended.
    pub open_orders: usize,
    /// The instrument's PnL mark, if it has a valid one.
    pub mark_price: Option<f64>,
    /// Every feed is seeded, fresh, and uncrossed.
    pub feeds_valid: bool,
    pub metrics: Option<StrategyMetrics>,
    /// Market data messages taken so far, heartbeats included.
    pub messages: u64,
    /// The instrument's queue tracker, if its orders are tracked.
    pub queue: Option<QueueTrackerSnapshot>,
}

/// What a hook tick is given: one venue's side of the run.
#[derive(Clone, Debug)]
pub struct HookTickContext {
    pub now: Instant,
    pub snapshot: LiveStatusSnapshot,
    /// The lease the venue's dead-man switch is refreshed under, if the venue
    /// takes one. The loop touches it; a panic hook may keep it to revoke.
    pub dcp_lease: Option<Arc<DcpLease>>,
    pub order_snapshot: Option<Arc<OrderSnapshotHandle>>,
}

/// What the run does after a hook tick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HookAction {
    Continue,
    /// Stop the strategy and take the position over.
    TakeoverFlatten {
        trigger: TakeoverTrigger,
        reason: String,
    },
}

/// What ended the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TakeoverTrigger {
    /// Asked to stop: a signal, or the message limit.
    SettleStop,
    /// A hard risk limit of the application's was breached.
    HardRiskHalt,
    /// The strategy stopped itself and still holds a position.
    StrategyStoppedWithPosition,
    /// The run itself failed: a record could not be written, or the strategy's
    /// state refused an event or a request.
    IoFaultRetreat,
    /// Market data is gone: the NATS connection failed, or feeds stayed stale.
    FeedOrNatsFatal,
    /// The venue stopped, and nothing suggests the position is not what we
    /// count. In a run of two venues the one that still trades is given this
    /// too when the other stopped; [`TakeoverContext::venue_alive`] tells them
    /// apart.
    VenueFatal,
    /// The position may not be what we count: someone else trades the account,
    /// the venue liquidated it or reports another position, or the run
    /// panicked halfway through an update. An order sized from our count could
    /// open or flip a position.
    PositionUntrusted,
    /// The account's margin or loss passed a limit of the application's.
    MarginOrLossEscalation,
    /// The venue kept refusing cancels.
    CancelRejectPolicyStop,
}

impl TakeoverTrigger {
    /// The trigger for a venue that stopped with an error of `kind`.
    pub fn for_venue_fatal(kind: FatalKind) -> Self {
        if kind.position_untrusted() {
            Self::PositionUntrusted
        } else {
            Self::VenueFatal
        }
    }
}

/// An order that may still rest or fill as the takeover begins. Orders the
/// venue's worker says it never wrote are left out: the venue cannot have
/// them.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenOrderRef {
    pub internal_order_id: InternalOrderId,
    pub venue_order_id: Option<VenueOrderId>,
    /// The client order ID the venue knows the order by, from the worker's
    /// [`OrderSnapshotHandle`]: only once the venue has stopped.
    pub client_oid: Option<String>,
    /// Whether the venue ever acknowledged the order. It cannot then claim
    /// the order never existed.
    pub accepted: bool,
    /// When the placement was written, from the worker's snapshot; `None`
    /// where that is not known.
    pub sent_at: Option<Instant>,
    pub instrument: InstrumentId,
    pub side: Side,
    /// The fills already counted in [`TakeoverContext::engine_position`].
    pub filled_qty: f64,
    pub remaining_qty: f64,
    /// The placement was never answered: the order may or may not exist.
    pub outcome_unknown: bool,
}

/// What is known as the strategy stops. Everything the venue had reported by
/// then is counted.
#[derive(Clone, Debug)]
pub struct TakeoverContext {
    pub trigger: TakeoverTrigger,
    pub reason: String,
    /// The process was asked to stop (SIGTERM or SIGINT), so a supervisor is
    /// waiting for it: never wait for a person. A signal can also arrive
    /// during the takeover; see [`shutdown_requested`](super::shutdown_requested).
    pub is_signal_stop: bool,
    pub instrument: InstrumentId,
    /// Signed position, in base units, the counted fills add up to.
    pub engine_position: f64,
    pub open_orders: Vec<OpenOrderRef>,
    /// The fills counted in `engine_position`, by the venue's fill ID. A fill
    /// read back from the venue is new only if it is not here.
    pub seen_exec_ids: HashSet<String>,
    /// Read this again if the venue fails during the takeover: its worker
    /// leaves its snapshot only then, and `open_orders` and `seen_exec_ids`
    /// are from before.
    pub order_snapshot: Option<Arc<OrderSnapshotHandle>>,
    /// The venue's size step; 0 if it sets none.
    pub qty_step: f64,
    /// The least an order may be worth, in quote; 0 for no minimum.
    pub min_notional: f64,
    /// The most one order may be, in base units; infinite without a limit.
    /// The venue refuses a larger one, a reduce-only order too.
    pub max_order_quantity: f64,
    /// The most one order may be worth, in quote; infinite without a limit.
    pub max_order_notional: f64,
    pub tick_size: f64,
    /// The last valid PnL mark seen, and when.
    pub last_mark_price: Option<f64>,
    pub last_mark_at: Option<Instant>,
    pub feeds_valid: bool,
    /// Whether the venue still takes requests. `false` once its worker has
    /// stopped: it answers nothing more, and orders must go another way.
    pub venue_alive: bool,
    pub dcp_lease: Option<Arc<DcpLease>>,
}

/// How a takeover ended.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TakeoverOutcome {
    /// No position, no open order, and none whose outcome is unknown.
    pub is_flat: bool,
    pub exit_code: ExitCode,
    /// Leave the venue's dead-man switch armed as the venue closes. It stays
    /// armed whenever `is_flat` is false.
    pub keep_dcp_armed: bool,
}

/// How a run with hooks ended, for [`LiveExtensionHooks::on_live_exit`].
#[derive(Clone, Debug, PartialEq)]
pub struct ShutdownOutcome {
    pub trigger: TakeoverTrigger,
    pub reason: String,
    pub takeover: TakeoverOutcome,
}

/// One of the two venues a [`DualTakeover`] is handed.
pub struct TakeoverVenue<'a> {
    /// What is known of this venue: its instrument, position, orders, and
    /// lease. Nothing in it is the other venue's.
    pub ctx: TakeoverContext,
    /// This venue alone. While `ctx.venue_alive`, its connection is up and
    /// takes cancels and orders, and answers them, whatever became of the
    /// other venue.
    pub venue: &'a mut dyn ExecutionVenue,
    /// Why the venue stopped, if it has.
    pub failure: Option<ExecutionError>,
}

/// The takeover of a run of two venues; see
/// [`LiveExtensionHooks::dual_takeover`].
pub trait DualTakeover {
    /// [`LiveExtensionHooks::on_takeover_flatten`] for both venues, in config
    /// order, called once in its place. Neither venue is closed before this
    /// returns, so it has to bound its own time, and to touch both leases
    /// meanwhile. The outcome is that of both: `is_flat` only if neither has a
    /// position or an open order left.
    fn on_dual_takeover(&mut self, venues: [TakeoverVenue<'_>; 2]) -> TakeoverOutcome;
}

/// Hooks of an application built on the live bot; see the module docs.
pub trait LiveExtensionHooks: Send {
    /// Adjust the options the strategy engine is built with.
    fn configure_build_options(&mut self, options: RuntimeBuildOptions) -> RuntimeBuildOptions {
        options
    }

    /// Build the strategy engine, for a strategy with Actors the config does
    /// not name. Called in every mode that builds one, a dry run included.
    fn build_strategy_engine(
        &mut self,
        config: &StrategyConfig,
        options: &RuntimeBuildOptions,
        registry: &SignalRegistry,
    ) -> Result<StrategyEngine, String> {
        StrategyEngine::from_config(config, options, registry).map_err(|error| format!("{error:?}"))
    }

    /// Stand in front of the venue. A wrapper must pass on every method of
    /// [`ExecutionVenue`], and must never hold back a cancel or a reduce-only
    /// order.
    fn wrap_live_venue(
        &mut self,
        _instrument: &InstrumentId,
        venue: Box<dyn ExecutionVenue>,
        _label: &str,
    ) -> Result<Box<dyn ExecutionVenue>, String> {
        Ok(venue)
    }

    /// Runs on the loop's thread every [`HOOK_TICK_INTERVAL`], the first time
    /// as the loop starts, whether or not market data arrives or the status
    /// changes. In a run of two venues it runs for each, in config order, until
    /// one says to stop.
    fn on_hook_tick(&mut self, _ctx: &HookTickContext) -> HookAction {
        HookAction::Continue
    }

    /// How often to ask [`Self::take_overlay_wake`], asked once as a live run
    /// is built. `None`, the default, never asks, and adds no timer.
    fn overlay_wake_interval(&self) -> Option<Duration> {
        None
    }

    /// Whether something the application's Actors waited for has come due by
    /// `now_ns`, the wall clock, so that the strategy should run a cycle
    /// though no market data arrived. Answering takes what was due: the same
    /// deadline must not be answered twice. Not asked while the strategy is
    /// stopped or once the takeover has begun.
    fn take_overlay_wake(&self, _now_ns: u64) -> bool {
        false
    }

    /// The run is ending and still alive: called before the takeover, and then
    /// every [`HOOK_TICK_INTERVAL`] while the venue closes, which can take as
    /// long as its closing sweep. The takeover reports its own progress.
    fn on_shutdown_heartbeat(&mut self, _reason: &str) {}

    /// Cancel what is open, bring the position to zero or leave it, and say
    /// which. The strategy has stopped and is not told of anything `venue`
    /// reports from here on, so the fills are this call's to count. Called
    /// once; the bot sends nothing after it. If it panics, the position counts
    /// as not flat.
    ///
    /// The venue's dead-man switch is refreshed only while
    /// [`TakeoverContext::dcp_lease`] is touched, and disarmed only after its
    /// `permit_disarm`.
    fn on_takeover_flatten(
        &mut self,
        venue: &mut dyn ExecutionVenue,
        ctx: &TakeoverContext,
    ) -> TakeoverOutcome;

    /// These hooks as the takeover of two venues, for those that can stop each
    /// on its own. Without it, a run of two venues is refused at startup. The
    /// answer must be the same throughout a run.
    fn dual_takeover(&mut self) -> Option<&mut dyn DualTakeover> {
        None
    }

    /// The last call of a live run, after its venue has closed. `result` is
    /// what the run ended with; `shutdown` is `None` if it failed before its
    /// venue could trade. Returns the exit code to use instead of the
    /// takeover's, or of the plain success or failure without one.
    fn on_live_exit(
        &mut self,
        _result: &Result<(), String>,
        _shutdown: Option<&ShutdownOutcome>,
    ) -> Option<ExitCode> {
        None
    }
}

/// The hooks, shared by the parts of a run that call them.
pub(super) struct HookHost {
    hooks: RefCell<Box<dyn LiveExtensionHooks>>,
    /// Set once a live run starts; the other modes end without an exit call.
    live: Cell<bool>,
    outcome: RefCell<Option<ShutdownOutcome>>,
}

pub(super) type SharedHooks = Rc<HookHost>;

impl HookHost {
    pub(super) fn new(hooks: Box<dyn LiveExtensionHooks>) -> SharedHooks {
        Rc::new(Self {
            hooks: RefCell::new(hooks),
            live: Cell::new(false),
            outcome: RefCell::new(None),
        })
    }

    pub(super) fn hooks(&self) -> RefMut<'_, Box<dyn LiveExtensionHooks>> {
        self.hooks.borrow_mut()
    }

    pub(super) fn start_live(&self) {
        self.live.set(true);
    }

    pub(super) fn set_outcome(&self, outcome: ShutdownOutcome) {
        *self.outcome.borrow_mut() = Some(outcome);
    }

    /// The exit code the hooks give a run that ended with `result`, if any.
    pub(super) fn exit_code(&self, result: &Result<(), String>) -> Option<ExitCode> {
        if !self.live.get() {
            return None;
        }
        let outcome = self.outcome.borrow();
        self.hooks()
            .on_live_exit(result, outcome.as_ref())
            .or(outcome.as_ref().map(|outcome| outcome.takeover.exit_code))
    }
}

/// Call `f` with the hooks of `host`, or with none.
pub(super) fn with_hooks<R>(
    host: Option<&SharedHooks>,
    f: impl FnOnce(Option<&mut dyn LiveExtensionHooks>) -> R,
) -> R {
    match host {
        Some(host) => f(Some(&mut **host.hooks())),
        None => f(None),
    }
}

/// The venue's order rules, for the takeover.
#[derive(Clone, Copy, Debug)]
pub(super) struct TakeoverLimits {
    pub(super) qty_step: f64,
    pub(super) min_notional: f64,
    pub(super) max_order_quantity: f64,
    pub(super) max_order_notional: f64,
    pub(super) tick_size: f64,
}

/// A venue the hooks take over as the run ends.
pub(super) struct HookedVenue {
    pub(super) instrument: InstrumentId,
    pub(super) handles: LiveVenueHandles,
    pub(super) limits: TakeoverLimits,
    pub(super) last_mark: Option<(f64, Instant)>,
}

impl HookedVenue {
    pub(super) fn saw_mark(&mut self, price: Option<f64>, now: Instant) {
        if let Some(price) = price {
            self.last_mark = Some((price, now));
        }
    }
}

/// What the live loop keeps for the hooks.
pub(super) struct LiveExtension {
    pub(super) host: SharedHooks,
    /// One, or the two of a [`DualTakeover`], in config order.
    pub(super) venues: Vec<HookedVenue>,
    next_tick: Option<Instant>,
    takeover_started: bool,
}

impl LiveExtension {
    pub(super) fn new(
        host: SharedHooks,
        instrument: InstrumentId,
        handles: LiveVenueHandles,
        limits: TakeoverLimits,
    ) -> Self {
        let mut extension = Self {
            host,
            venues: Vec::new(),
            next_tick: None,
            takeover_started: false,
        };
        extension.add_venue(instrument, handles, limits);
        extension
    }

    pub(super) fn add_venue(
        &mut self,
        instrument: InstrumentId,
        handles: LiveVenueHandles,
        limits: TakeoverLimits,
    ) {
        self.venues.push(HookedVenue {
            instrument,
            handles,
            limits,
            last_mark: None,
        });
    }

    /// The loop is alive at `now`; says whether a hook tick is due.
    pub(super) fn pass(&mut self, now: Instant) -> bool {
        for venue in &self.venues {
            if let Some(lease) = &venue.handles.dcp_lease {
                lease.touch(now);
            }
        }
        if self.next_tick.is_some_and(|at| now < at) {
            return false;
        }
        self.next_tick = Some(now + HOOK_TICK_INTERVAL);
        true
    }

    /// How long the loop may wait without missing the next tick.
    pub(super) fn until_tick(&self, now: Instant) -> Duration {
        self.next_tick
            .map_or(Duration::ZERO, |at| at.saturating_duration_since(now))
    }

    /// Whether the hooks want a cycle at `now_ns`; not once the run is ending.
    /// The hooks are free again as it returns, for the cycle to call them.
    pub(super) fn take_wake(&self, now_ns: u64) -> bool {
        !self.takeover_started && self.host.hooks().take_overlay_wake(now_ns)
    }

    /// The hooks for the takeover, the first time only: there is one.
    pub(super) fn begin_takeover(&mut self) -> Option<SharedHooks> {
        let started = std::mem::replace(&mut self.takeover_started, true);
        (!started).then(|| SharedHooks::clone(&self.host))
    }
}
