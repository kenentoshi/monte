//! Bitget UTA v3 order entry for USDT-settled perpetuals over the private
//! websocket, on a `bitget-oe` worker thread.
//!
//! Startup, before anything changes on the exchange: read the account
//! settings (unified account, one-way mode, crossed margin, leverage), check
//! the contract and tick against `GET /api/v3/market/instruments`, and read
//! every open order of both categories to the last page, refusing to start on
//! an order in any other market. Only then may it set leverage (when
//! configured), cancel the contract's resting orders over REST, read the
//! position, open the private websocket (`order` and `fill` topics), and arm
//! the account's dead-man switch.
//!
//! Requests leave in priority order: cancels (a cancel of a placement not yet
//! written answers both locally), then placements that reduce the position,
//! then the rest. Ready cancels share one `batch-cancel` frame (up to 20)
//! while a dedicated rate cap allows, and go one by one otherwise. Every send
//! is timed around the socket write; requests answered without a send get
//! default timing.
//!
//! The connection is pinged with a text `"ping"` every 20 s and must answer
//! `"pong"` within 10 s. Bitget drops a connection after 24 hours, so after
//! 23 hours a second one is opened and subscribed while the first keeps
//! trading; both are read until the session is quiet, then orders move to the
//! new one and the old one is closed and drained.
//!
//! With a [`DcpLease`], the dead-man switch is armed and refreshed only while
//! the engine keeps the lease valid, and once a lapsed lease is renewed,
//! opening placements wait until the switch is armed again.
//!
//! A fatal error leaves an [`OrderSnapshot`](super::OrderSnapshot) for whoever
//! takes the position over, then cancels what rests on the contract, unless
//! the account turned out not to be ours alone or not to hold what we count
//! ([`FatalKind::position_untrusted`]): then only our own orders may be
//! cancelled, by their IDs, and the switch stays armed.

pub(super) mod pacer;
mod recovery;
pub(crate) mod rest;

use self::pacer::{BitgetPacer, PacerConfig, PacerDecision};

pub use self::rest::{BitgetAccountSettings, BitgetSymbolConfig};
use self::rest::{BitgetRest, QueryDone, RestingBitgetOrders, foreign_order_error};
use super::dcp_lease::{ArmedTerm, DcpLease};
use super::order_snapshot::OrderSnapshotHandle;
use super::orders::{BitgetOrders, CancelOutcome, Frame, MAX_IN_FLIGHT, Now};
use super::signing::{BitgetCredentials, ws_timestamp_now};
use super::units::OrderUnits;
use super::{
    BitgetDeadManSwitch, BitgetNetwork, Category, MarketDefinition, MarketId, resolve_category,
};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, read_frame, send_text, spawn_session_with, within,
};
use crate::resting_at_startup::cancel_resting_at_startup;
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use monte_core::{InstrumentId, InternalOrderId};
use monte_execution::{ExecutionError, OrderEvent};
use std::future::Future;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until};
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "Bitget";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// The account-wide dead-man switch's countdown, refreshed every
/// [`Timing::dcp_refresh`].
pub(super) const DEAD_MAN_SWITCH_SECS: u64 = 30;
/// `batch-cancel` frames a second unless configured: below the
/// `rateLimit.limit` of 30 that mainnet reports on its `batch-cancel`
/// answers, and raised toward it with `batch_cancel_per_sec`.
pub const DEFAULT_BATCH_CANCEL_PER_SEC: u32 = 5;
/// The `orders_per_second` caps accepted: one frame a second would be all
/// reserve, so openings could never go.
pub const ORDERS_PER_SECOND: RangeInclusive<u32> = 2..=600;
/// REST reads the watchdog runs at once.
const MAX_CONCURRENT_QUERIES: usize = 4;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T>>>;

/// The session's clocks; shortened in tests.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timing {
    pub(crate) ping: Duration,
    pub(crate) pong_timeout: Duration,
    pub(crate) silence: Duration,
    pub(crate) dcp_refresh: Duration,
    pub(crate) dcp_refresh_timeout: Duration,
    pub(crate) watchdog: Duration,
    pub(crate) rotate_after: Duration,
    pub(crate) rotation_connect: Duration,
    pub(crate) rotation_retry: Duration,
    pub(crate) max_rotation_defer: Duration,
    pub(crate) drain_limit: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            ping: Duration::from_secs(20),
            pong_timeout: Duration::from_secs(10),
            silence: Duration::from_secs(60),
            dcp_refresh: Duration::from_secs(15),
            dcp_refresh_timeout: Duration::from_secs(5),
            watchdog: Duration::from_secs(1),
            rotate_after: Duration::from_secs(23 * 3600),
            rotation_connect: Duration::from_secs(15),
            rotation_retry: Duration::from_secs(30),
            max_rotation_defer: Duration::from_secs(30 * 60),
            drain_limit: Duration::from_secs(5),
        }
    }
}

/// Everything the worker needs to trade one Bitget USDT-settled perpetual.
#[derive(Clone, Debug)]
pub struct BitgetLiveConfig {
    pub instrument: InstrumentId,
    pub category: Category,
    /// Bitget native symbol, e.g. `ETHUSDT`.
    pub symbol: String,
    pub tick_size: f64,
    pub network: BitgetNetwork,
    pub credentials: BitgetCredentials,
    /// The contract's cross-margin leverage the account must have.
    pub leverage: u32,
    /// Set `leverage` at startup when the account has another (needs the
    /// key's account-management permission); off, a mismatch refuses startup.
    pub set_leverage_at_startup: bool,
    pub dead_man_switch: BitgetDeadManSwitch,
    /// `batch-cancel` frames a second at most; past it cancels go singly.
    pub batch_cancel_per_sec: u32,
    /// An optional cap on request frames in any one second (`2..=600`; 30%
    /// of it is kept for cancels and position-reducing placements).
    pub orders_per_second: Option<u32>,
    /// The engine's lease on the dead-man switch. Without one the switch is
    /// refreshed as long as the worker runs, and disarmed once its closing
    /// sweep leaves nothing resting.
    pub dcp_lease: Option<Arc<DcpLease>>,
    /// Where to leave what is known of the orders when the worker stops, for
    /// a takeover that then cancels them itself.
    pub order_snapshot: Option<Arc<OrderSnapshotHandle>>,
}

/// What the runtime learns at startup.
#[derive(Clone, Debug)]
pub struct BitgetStartupInfo {
    pub definition: MarketDefinition,
    pub base_lot_step: f64,
    pub min_base_quantity: f64,
    pub min_notional: Option<f64>,
    /// The Bitget account (`uid`) the key trades.
    pub account_uid: String,
    /// The position at startup, in base units.
    pub starting_position: f64,
}

fn block_on<T>(future: impl Future<Output = T>) -> Result<T, ExecutionError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| ExecutionError::new(format!("Bitget runtime init failed: {error}")))?;
    Ok(runtime.block_on(future))
}

/// Read the account's settings without changing anything, so the runtime
/// can claim the account before startup cancels or sets leverage.
pub fn fetch_bitget_account_settings(
    network: &BitgetNetwork,
    credentials: &BitgetCredentials,
) -> Result<BitgetAccountSettings, ExecutionError> {
    let rest =
        BitgetRest::new(network.rest_url(), credentials.clone()).map_err(ExecutionError::new)?;
    block_on(rest.account_settings())?.map_err(|error| ExecutionError::new(error.to_string()))
}

/// The account `uid` the key trades, read-only.
pub fn fetch_bitget_account_uid(
    network: &BitgetNetwork,
    credentials: &BitgetCredentials,
) -> Result<String, ExecutionError> {
    let settings = fetch_bitget_account_settings(network, credentials)?;
    if settings.uid.trim().is_empty() {
        return Err(ExecutionError::new("Bitget account settings carry no uid"));
    }
    Ok(settings.uid)
}

/// Check the account, open the session, and start the `bitget-oe` worker.
pub fn connect_bitget_live_venue(
    config: BitgetLiveConfig,
) -> Result<(WorkerVenue, BitgetStartupInfo), ExecutionError> {
    spawn_live_venue_with(config, RecoveryLimits::default(), Timing::default())
}

pub(crate) fn spawn_live_venue_with(
    config: BitgetLiveConfig,
    limits: RecoveryLimits,
    timing: Timing,
) -> Result<(WorkerVenue, BitgetStartupInfo), ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session_with(
        VENUE,
        "bitget-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, limits, timing, command_rx, output)
                .map(|(info, session)| (info, session.run()))
        },
    )
}

fn check_config(config: &BitgetLiveConfig) -> Result<(), String> {
    if config.category != Category::Perp {
        return Err(
            "Bitget order entry trades USDT-FUTURES perpetuals only; spot is not supported yet"
                .to_owned(),
        );
    }
    if config.leverage == 0 {
        return Err("Bitget leverage must be at least 1".to_owned());
    }
    if config.batch_cancel_per_sec == 0 {
        return Err("Bitget batch_cancel_per_sec must be at least 1".to_owned());
    }
    if let Some(rate) = config.orders_per_second
        && !ORDERS_PER_SECOND.contains(&rate)
    {
        return Err(format!(
            "Bitget orders_per_second {rate} must be within {ORDERS_PER_SECOND:?}"
        ));
    }
    Ok(())
}

/// The read-only checks of the account's settings, before anything changes.
fn check_settings(
    settings: &BitgetAccountSettings,
    config: &BitgetLiveConfig,
) -> Result<(), String> {
    if settings.uid.trim().is_empty() {
        return Err("Bitget account settings carry no uid".to_owned());
    }
    if !settings.account_mode.eq_ignore_ascii_case("unified") {
        return Err(format!(
            "Bitget account mode is {:?}; the unified trading account is required",
            settings.account_mode
        ));
    }
    if !settings.hold_mode.eq_ignore_ascii_case("one_way_mode") {
        return Err(format!(
            "Bitget hold mode is {:?}; one_way_mode is required",
            settings.hold_mode
        ));
    }
    let Some(symbol) = settings.symbol(&config.symbol) else {
        return Err(format!(
            "Bitget account settings list no USDT-FUTURES {}; cannot confirm crossed margin and leverage",
            config.symbol
        ));
    };
    if !symbol.margin_mode.eq_ignore_ascii_case("crossed") {
        return Err(format!(
            "Bitget {} margin mode is {:?}; crossed is required",
            config.symbol, symbol.margin_mode
        ));
    }
    if !config.set_leverage_at_startup
        && !leverage_matches(symbol.leverage.as_deref(), config.leverage)
    {
        return Err(format!(
            "Bitget {} leverage is {:?}, not the configured {}",
            config.symbol, symbol.leverage, config.leverage
        ));
    }
    Ok(())
}

fn leverage_matches(leverage: Option<&str>, configured: u32) -> bool {
    leverage
        .and_then(|text| text.trim().parse::<f64>().ok())
        .is_some_and(|value| value == f64::from(configured))
}

async fn resolve_definition(
    rest: &BitgetRest,
    config: &BitgetLiveConfig,
) -> Result<MarketDefinition, String> {
    let listed = rest.instruments(Category::Perp).await?;
    let market = MarketId {
        category: Category::Perp,
        symbol: config.symbol.clone(),
    };
    let definition = resolve_category(Category::Perp, &[market], &listed)?
        .pop()
        .ok_or_else(|| format!("Bitget does not list {}", config.symbol))?;
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "Bitget {} is {}, not the configured {}",
            config.symbol, definition.instrument, config.instrument
        ));
    }
    Ok(definition)
}

fn start(
    runtime: &tokio::runtime::Runtime,
    config: BitgetLiveConfig,
    limits: RecoveryLimits,
    timing: Timing,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(BitgetStartupInfo, Session), String> {
    check_config(&config)?;
    if config.dead_man_switch == BitgetDeadManSwitch::Off {
        eprintln!(
            "{VENUE}: WARNING: dead-man switch is off; orders stay on the book if this process dies"
        );
    }
    let rest = BitgetRest::new(config.network.rest_url(), config.credentials.clone())?;
    // Read-only checks first: nothing changes on the exchange unless all pass.
    let (account_uid, definition, units) = runtime.block_on(async {
        let settings = rest.account_settings().await?;
        check_settings(&settings, &config)?;
        let definition = resolve_definition(&rest, &config).await?;
        let units = OrderUnits::from_definition(&definition)?;
        units.check_tick_size(config.tick_size)?;
        let (_, foreign) = rest.scan_open_orders(&config.symbol).await?;
        if let Some(order) = foreign {
            return Err(foreign_order_error(&config.symbol, &order)
                .message()
                .to_owned());
        }
        let current = settings
            .symbol(&config.symbol)
            .and_then(|s| s.leverage.clone());
        if config.set_leverage_at_startup && !leverage_matches(current.as_deref(), config.leverage)
        {
            rest.set_leverage(&config.symbol, config.leverage).await?;
            let again = rest.account_settings().await?;
            let now = again
                .symbol(&config.symbol)
                .and_then(|s| s.leverage.clone());
            if !leverage_matches(now.as_deref(), config.leverage) {
                return Err(format!(
                    "Bitget {} leverage reads {now:?} after setting {}",
                    config.symbol, config.leverage
                ));
            }
        }
        Ok::<_, String>((settings.uid, definition, units))
    })?;
    cancel_resting_at_startup(
        &mut RestingBitgetOrders {
            runtime,
            rest: &rest,
            symbol: &config.symbol,
        },
        VENUE,
    )
    .map_err(|error| error.message().to_owned())?;

    let mut orders = BitgetOrders::new(config.instrument.clone(), units, now_timestamp_ns());
    let (socket, backlog, opened, armed_term) = runtime.block_on(async {
        let position = rest.position_steps(orders.units()).await?;
        orders.set_position_steps(position);
        let (socket, backlog) = open_session(config.network.ws_url(), &config.credentials).await?;
        let opened = Instant::now();
        // Startup can outlast the lease: the switch is then armed, and
        // openings let go, once the engine's loop runs and renews it.
        let term = lease_term(config.dcp_lease.as_deref());
        if config.dead_man_switch == BitgetDeadManSwitch::Required && term.is_some() {
            rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS)
                .await
                .map_err(|error| format!("cannot arm the Bitget dead-man switch: {error}"))?;
        }
        Ok::<_, String>((socket, backlog, opened, term))
    })?;
    let info = BitgetStartupInfo {
        definition,
        base_lot_step: orders.units().base_step(),
        min_base_quantity: orders.units().min_base_quantity(),
        min_notional: orders.units().min_notional(),
        account_uid,
        starting_position: orders.units().signed_steps_to_base(orders.position_steps()),
    };
    let epoch = Instant::now();
    let mut session = Session {
        ws_url: config.network.ws_url().to_owned(),
        credentials: config.credentials,
        dcp: config.dead_man_switch,
        lease: config.dcp_lease,
        armed: ArmedTerm::confirmed_in(armed_term),
        order_snapshot: config.order_snapshot,
        rest,
        limits,
        timing,
        orders,
        live: Conn::new(socket, opened),
        pending_rotation: None,
        draining: None,
        rotation_connect: None,
        rotation_retry_at: None,
        queries: FuturesUnordered::new(),
        dcp_refresh: None,
        pacer: BitgetPacer::new(PacerConfig {
            batch_cancel_per_sec: config.batch_cancel_per_sec,
            orders_per_second: config.orders_per_second,
        }),
        commands,
        output,
        untimed: UntimedRequests::default(),
        epoch,
    };
    session
        .take_backlog(backlog)
        .map_err(|end| format!("{end:?}"))?;
    Ok((info, session))
}

/// Open a private websocket, log in, and subscribe to `order` and `fill`.
/// Pushes that arrive before both subscriptions are confirmed are returned
/// with the socket, never dropped.
pub(super) async fn open_session(
    url: &str,
    credentials: &BitgetCredentials,
) -> Result<(Socket, Vec<String>), String> {
    let mut socket = connect(url).await?;
    let login = credentials.ws_login_frame(&ws_timestamp_now());
    within(
        HANDSHAKE_TIMEOUT,
        "Bitget login send",
        send_text(&mut socket, login),
    )
    .await?;
    let mut backlog = Vec::new();
    let mut logged_in = false;
    let mut subscribed = [false, false];
    within(HANDSHAKE_TIMEOUT, "Bitget login and subscribe", async {
        while !(logged_in && subscribed == [true, true]) {
            let frame = socket.next().await;
            let Some(text) = read_frame(&mut socket, frame, VENUE).await? else {
                continue;
            };
            if text.as_str() == "pong" {
                continue;
            }
            let value: serde_json::Value = serde_json::from_str(&text)
                .map_err(|error| format!("Bitget sent invalid JSON ({error}): {text}"))?;
            match value["event"].as_str() {
                Some("login") => {
                    let ok = value["code"].as_i64() == Some(0) || value["code"].as_str() == Some("0");
                    if !ok {
                        return Err(format!("Bitget login refused: {text}"));
                    }
                    logged_in = true;
                    let subscribe = r#"{"op":"subscribe","args":[{"instType":"UTA","topic":"order"},{"instType":"UTA","topic":"fill"}]}"#;
                    send_text(&mut socket, subscribe).await?;
                }
                Some("subscribe") => match value["arg"]["topic"].as_str() {
                    Some("order") => subscribed[0] = true,
                    Some("fill") => subscribed[1] = true,
                    _ => {}
                },
                Some("error") => return Err(format!("Bitget refused the session: {text}")),
                _ => backlog.push(text.as_str().to_owned()),
            }
        }
        Ok(())
    })
    .await?;
    Ok((socket, backlog))
}

/// One private websocket and its heartbeat.
pub(super) struct Conn {
    pub(super) socket: Socket,
    /// When it was logged in and subscribed: Bitget's 24-hour limit counts
    /// from here, however long it then waited to carry orders.
    opened: Instant,
    last_frame: Instant,
    ping_sent: Option<Instant>,
}

impl Conn {
    pub(super) fn new(socket: Socket, opened: Instant) -> Self {
        Self {
            socket,
            opened,
            last_frame: Instant::now(),
            ping_sent: None,
        }
    }

    /// Account for a frame; `true` if it was the `"pong"`.
    fn saw(&mut self, text: Option<&str>) -> bool {
        self.last_frame = Instant::now();
        if text == Some("pong") {
            self.ping_sent = None;
            return true;
        }
        false
    }

    async fn ping(&mut self) -> Result<(), String> {
        send_text(&mut self.socket, "ping").await?;
        self.ping_sent.get_or_insert_with(Instant::now);
        Ok(())
    }

    /// When the connection counts as dead: silent too long, or no `"pong"`.
    fn deadline(&self, timing: &Timing) -> Instant {
        let silence = self.last_frame + timing.silence;
        match self.ping_sent {
            Some(sent) => silence.min(sent + timing.pong_timeout),
            None => silence,
        }
    }
}

/// Which connection a frame came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Which {
    Pending,
    Draining,
}

pub(super) struct Session {
    ws_url: String,
    credentials: BitgetCredentials,
    dcp: BitgetDeadManSwitch,
    lease: Option<Arc<DcpLease>>,
    armed: ArmedTerm,
    order_snapshot: Option<Arc<OrderSnapshotHandle>>,
    rest: BitgetRest,
    limits: RecoveryLimits,
    timing: Timing,
    orders: BitgetOrders,
    live: Conn,
    pending_rotation: Option<Conn>,
    draining: Option<(Conn, Instant)>,
    rotation_connect: Option<BoxFuture<Result<(Socket, Vec<String>), String>>>,
    rotation_retry_at: Option<Instant>,
    queries: FuturesUnordered<BoxFuture<QueryDone>>,
    dcp_refresh: Option<BoxFuture<Result<(), String>>>,
    pacer: BitgetPacer,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    untimed: UntimedRequests,
    epoch: Instant,
}

/// The orders `command` would have placed.
fn new_order_ids(command: &WorkerCommand) -> Option<InternalOrderId> {
    match command {
        WorkerCommand::Submit(request) => Some(request.internal_order_id.clone()),
        WorkerCommand::Replace(request) => Some(request.submit.internal_order_id.clone()),
        WorkerCommand::Cancel(_) | WorkerCommand::CancelAll(_) => None,
    }
}

async fn next_message(
    conn: Option<&mut Conn>,
) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
    match conn {
        Some(conn) => conn.socket.next().await,
        None => std::future::pending().await,
    }
}

/// The term the lease on the dead-man switch is in: the switch may be armed
/// only while there is one. Without a lease there always is.
fn lease_term(lease: Option<&DcpLease>) -> Option<u64> {
    match lease {
        Some(lease) => lease.term(std::time::Instant::now()),
        None => Some(0),
    }
}

async fn lease_renewed(lease: Option<&DcpLease>) {
    match lease {
        Some(lease) => lease.renewed().await,
        None => std::future::pending().await,
    }
}

async fn poll_boxed<T>(future: &mut Option<BoxFuture<T>>) -> T {
    match future {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
}

impl Session {
    fn now(&self) -> Now {
        Now {
            wall: now_timestamp_ns(),
            mono_ms: self.epoch.elapsed().as_millis() as u64,
        }
    }

    async fn run(mut self) {
        let mut end = self.trade().await;
        while let SessionEnd::Disconnected(reason) = end {
            end = match self.recover(reason).await {
                Ok(()) => self.trade().await,
                Err(end) => end,
            };
        }
        match end {
            SessionEnd::Disconnected(_) | SessionEnd::Shutdown => {
                let clean = self.shutdown_cancels().await;
                self.leave_order_snapshot();
                if clean {
                    self.disarm_dead_man_switch().await;
                }
                let _ = self.live.socket.close(None).await;
            }
            SessionEnd::Fatal { error, .. } => {
                eprintln!("{VENUE} venue stopping: {error}");
                let untrusted = error.fatal_kind().position_untrusted();
                // Before the error is reported: whoever sees the venue
                // unhealthy finds the snapshot.
                let untaken = self.refuse_untaken_commands();
                self.leave_order_snapshot();
                self.note_never_sent(untaken);
                self.output.stop(error);
                // Those the strategy queued just before it could see the error.
                let late = self.refuse_untaken_commands();
                self.note_never_sent(late);
                self.untimed.drain(&self.output);
                let deadline = Instant::now() + self.limits.settle;
                if untrusted {
                    // A sweep of the contract would cancel orders that are
                    // not ours, and the switch is all that guards them and
                    // what the account now holds.
                    if self.order_snapshot.is_none() {
                        self.cancel_own_orders(deadline).await;
                    }
                    eprintln!("{VENUE}: the dead-man switch stays armed");
                } else {
                    match self.sweep(deadline).await {
                        Ok(()) => self.disarm_dead_man_switch().await,
                        Err(error) => eprintln!(
                            "{VENUE}: WARNING: fatal sweep could not confirm no orders rest \
                             ({error}); the dead-man switch stays armed"
                        ),
                    }
                }
                while let Some(command) = self.commands.recv().await {
                    self.output.answered_locally(&command);
                    self.note_never_sent(new_order_ids(&command));
                }
            }
        }
    }

    /// Take the requests still queued, none of which will be sent, and return
    /// the orders they would have placed.
    fn refuse_untaken_commands(&mut self) -> Vec<InternalOrderId> {
        let mut orders = Vec::new();
        while let Ok(command) = self.commands.try_recv() {
            self.output.answered_locally(&command);
            orders.extend(new_order_ids(&command));
        }
        orders
    }

    /// Leave what is known of the orders for a takeover, if one is to come.
    fn leave_order_snapshot(&self) {
        if let Some(handle) = &self.order_snapshot {
            handle.write(self.orders.snapshot(self.epoch.into_std()));
        }
    }

    /// Add `orders`, which no placement was written for, to that snapshot.
    fn note_never_sent(&self, orders: impl IntoIterator<Item = InternalOrderId>) {
        if let Some(handle) = &self.order_snapshot {
            handle.add_never_sent(orders);
        }
    }

    /// Whether opening placements must wait: the engine's lease has lapsed,
    /// or lapsed and was renewed, and the dead-man switch, which may have
    /// fired or run out since, has not been armed again.
    fn openings_locked(&self) -> bool {
        self.dcp == BitgetDeadManSwitch::Required
            && !self.armed.guards(lease_term(self.lease.as_deref()))
    }

    /// Start arming the dead-man switch; `false` if the lease forbids it.
    fn start_dcp_refresh(&mut self) -> bool {
        let Some(term) = lease_term(self.lease.as_deref()) else {
            return false;
        };
        self.armed.sent_in(term);
        let rest = self.rest.clone();
        let limit = self.timing.dcp_refresh_timeout;
        self.dcp_refresh = Some(Box::pin(async move {
            within(limit, "Bitget dead-man switch refresh", async move {
                rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS)
                    .await
                    .map_err(String::from)
            })
            .await
        }));
        true
    }

    async fn trade(&mut self) -> SessionEnd {
        let start = Instant::now();
        let mut ping = interval_at(start + self.timing.ping, self.timing.ping);
        let mut dcp = interval_at(start + self.timing.dcp_refresh, self.timing.dcp_refresh);
        let mut watchdog = interval_at(start + self.timing.watchdog, self.timing.watchdog);
        for timer in [&mut ping, &mut dcp, &mut watchdog] {
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        loop {
            // At once, not at the next refresh: until then nothing guards the
            // orders, and openings wait.
            if self.dcp_refresh.is_none() && self.openings_locked() && self.start_dcp_refresh() {
                dcp.reset();
            }
            if let Err(end) = self.flush().await {
                return end;
            }
            let orders = &self.orders;
            self.untimed.settle(&self.output, |id| orders.is_queued(id));
            if let Some(reason) = self.orders.take_needs_recovery() {
                return disconnected(reason);
            }
            self.start_queries();
            let deadline = self.live.deadline(&self.timing);
            let pace = if self.orders.has_queued_work() {
                let urgent = self.orders.next_is_urgent();
                let now = self.epoch.elapsed();
                // A locked opening waits for the switch, not for a frame.
                if urgent || !self.openings_locked() {
                    self.pacer.next_at(urgent, now).map(|at| at - now)
                } else {
                    None
                }
            } else {
                None
            };
            let dcp_on = self.dcp == BitgetDeadManSwitch::Required;
            tokio::select! {
                biased;
                frame = self.live.socket.next() => {
                    match read_frame(&mut self.live.socket, frame, VENUE).await {
                        Ok(Some(text)) => {
                            if !self.live.saw(Some(text.as_str())) {
                                if let Err(end) = self.on_text(&text) {
                                    return end;
                                }
                            }
                        }
                        Ok(None) => {
                            self.live.saw(None);
                        }
                        Err(reason) => return disconnected(reason),
                    }
                }
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return SessionEnd::Shutdown;
                    };
                    self.handle_command(command);
                    while let Ok(more) = self.commands.try_recv() {
                        self.handle_command(more);
                    }
                }
                frame = next_message(self.pending_rotation.as_mut()), if self.pending_rotation.is_some() => {
                    if let Err(end) = self.on_side_frame(Which::Pending, frame).await {
                        return end;
                    }
                }
                frame = next_message(self.draining.as_mut().map(|(conn, _)| conn)), if self.draining.is_some() => {
                    if let Err(end) = self.on_side_frame(Which::Draining, frame).await {
                        return end;
                    }
                }
                done = self.queries.next(), if !self.queries.is_empty() => {
                    if let Some(done) = done {
                        if let Err(end) = self.on_query_done(done) {
                            return end;
                        }
                    }
                }
                result = poll_boxed(&mut self.rotation_connect), if self.rotation_connect.is_some() => {
                    self.rotation_connect = None;
                    match result {
                        Ok((socket, backlog)) => {
                            self.pending_rotation = Some(Conn::new(socket, Instant::now()));
                            if let Err(end) = self.take_backlog(backlog) {
                                return end;
                            }
                        }
                        Err(error) => {
                            eprintln!("{VENUE} rotation connect failed ({error}); retrying later");
                            self.rotation_retry_at = Some(Instant::now() + self.timing.rotation_retry);
                        }
                    }
                }
                result = poll_boxed(&mut self.dcp_refresh), if self.dcp_refresh.is_some() => {
                    self.dcp_refresh = None;
                    if let Err(error) = result {
                        return disconnected(format!("{VENUE} dead-man switch refresh failed: {error}"));
                    }
                    self.armed.confirmed();
                }
                () = lease_renewed(self.lease.as_deref()), if self.lease.is_some() => {}
                _ = ping.tick() => {
                    if let Err(error) = self.live.ping().await {
                        return disconnected(format!("{VENUE} ping failed: {error}"));
                    }
                    if let Some(conn) = self.pending_rotation.as_mut() {
                        if conn.ping().await.is_err() {
                            self.drop_pending("ping failed");
                        }
                    }
                }
                _ = dcp.tick(), if dcp_on => {
                    if self.dcp_refresh.is_some() {
                        return disconnected(format!(
                            "{VENUE} dead-man switch refresh did not finish before the next"
                        ));
                    }
                    self.start_dcp_refresh();
                }
                _ = watchdog.tick() => {
                    let now = self.now();
                    self.orders.tick(now);
                    if let Err(end) = self.rotation_step().await {
                        return end;
                    }
                }
                _ = sleep_until(deadline) => {
                    return disconnected(format!("{VENUE} websocket went silent or missed its pong"));
                }
                _ = sleep(pace.unwrap_or_default()), if pace.is_some() => {}
            }
        }
    }

    fn on_text(&mut self, text: &str) -> Result<(), SessionEnd> {
        let now = self.now();
        match self.orders.on_text(text, now) {
            Ok(events) => {
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
                Ok(())
            }
            Err(error) => Err(SessionEnd::Fatal {
                error,
                connected: true,
            }),
        }
    }

    pub(super) fn take_backlog(&mut self, backlog: Vec<String>) -> Result<(), SessionEnd> {
        for text in backlog {
            self.on_text(&text)?;
        }
        Ok(())
    }

    async fn on_side_frame(
        &mut self,
        which: Which,
        frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<(), SessionEnd> {
        let conn = match which {
            Which::Pending => self.pending_rotation.as_mut(),
            Which::Draining => self.draining.as_mut().map(|(conn, _)| conn),
        };
        let Some(conn) = conn else {
            return Ok(());
        };
        match read_frame(&mut conn.socket, frame, VENUE).await {
            Ok(Some(text)) => {
                if !conn.saw(Some(text.as_str())) {
                    self.on_text(&text)?;
                }
            }
            Ok(None) => {
                conn.saw(None);
            }
            Err(reason) => match which {
                Which::Pending => self.drop_pending(&reason),
                Which::Draining => self.draining = None,
            },
        }
        Ok(())
    }

    fn drop_pending(&mut self, reason: &str) {
        eprintln!(
            "{VENUE} rotation connection dropped before the switch ({reason}); retrying later"
        );
        self.pending_rotation = None;
        self.rotation_retry_at = Some(Instant::now() + self.timing.rotation_retry);
    }

    /// The 23-hour planned rotation, checked once a watchdog tick.
    async fn rotation_step(&mut self) -> Result<(), SessionEnd> {
        let now = Instant::now();
        if self
            .draining
            .as_ref()
            .is_some_and(|(_, until)| now >= *until)
        {
            self.draining = None;
        }
        let pending_dead = self
            .pending_rotation
            .as_ref()
            .is_some_and(|conn| now >= conn.deadline(&self.timing));
        if pending_dead {
            self.drop_pending("silent or missed its pong");
        }
        let age = now.saturating_duration_since(self.live.opened);
        if age >= self.timing.rotate_after + self.timing.max_rotation_defer {
            return Err(disconnected(format!(
                "{VENUE} websocket rotation deferred past {} s; reconnecting",
                age.as_secs()
            )));
        }
        if age < self.timing.rotate_after {
            return Ok(());
        }
        if self.pending_rotation.is_none() && self.rotation_connect.is_none() {
            if self.rotation_retry_at.is_none_or(|at| now >= at) {
                self.rotation_retry_at = None;
                let url = self.ws_url.clone();
                let credentials = self.credentials.clone();
                let limit = self.timing.rotation_connect;
                self.rotation_connect = Some(Box::pin(async move {
                    within(
                        limit,
                        "Bitget rotation connect",
                        open_session(&url, &credentials),
                    )
                    .await
                }));
            }
            return Ok(());
        }
        let quiet =
            self.orders.is_quiescent() && self.queries.is_empty() && !self.orders.has_queued_work();
        if quiet {
            if let Some(new) = self.pending_rotation.take() {
                let mut old = std::mem::replace(&mut self.live, new);
                let _ = old.socket.send(Message::Close(None)).await;
                self.draining = Some((old, now + self.timing.drain_limit));
                eprintln!("{VENUE} websocket rotated to a new connection");
            }
        }
        Ok(())
    }

    fn handle_command(&mut self, command: WorkerCommand) {
        self.untimed.take(&command);
        let now = self.now();
        match command {
            WorkerCommand::Submit(request) => {
                let internal_order_id = request.internal_order_id.clone();
                if let Err(reason) = self.orders.prepare_submit(request) {
                    self.output.emit(OrderEvent::Rejected {
                        timestamp: now.wall,
                        internal_order_id,
                        reason,
                        transaction_hash: None,
                    });
                }
            }
            WorkerCommand::Replace(request) => {
                let events = self.orders.prepare_replace(&request, now);
                self.output.emit_all(events);
            }
            WorkerCommand::Cancel(request) => self.handle_cancel(&request, now),
            WorkerCommand::CancelAll(requests) => {
                for request in &requests {
                    self.handle_cancel(request, now);
                }
            }
        }
    }

    fn handle_cancel(&mut self, request: &monte_execution::CancelOrderRequest, now: Now) {
        match self.orders.prepare_cancel(request, now) {
            CancelOutcome::Queued | CancelOutcome::Covered => {}
            CancelOutcome::AbortedBeforeSend(event) => self.output.emit(event),
            CancelOutcome::Refused(reason) => self.output.emit(OrderEvent::CancelRejected {
                timestamp: now.wall,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }),
        }
    }

    /// Write every queued request the pacing allows, in priority order.
    async fn flush(&mut self) -> Result<(), SessionEnd> {
        while self.orders.in_flight_len() < MAX_IN_FLIGHT {
            let clock = self.epoch.elapsed();
            let now = self.now();
            let ready = self.orders.ready_cancels();
            let frame = if ready > 0 {
                let ready = if self.orders.next_cancel_is_single() {
                    1
                } else {
                    ready
                };
                match self.pacer.cancel(ready, clock) {
                    PacerDecision::Defer { .. } => return Ok(()),
                    PacerDecision::Allow { orders: 1 } => self.orders.build_single_cancel(now),
                    PacerDecision::Allow { orders } => self.orders.build_batch_cancel(orders, now),
                }
            } else {
                let Some(reduces) = self.orders.next_placement_reduces() else {
                    return Ok(());
                };
                if !reduces && self.openings_locked() {
                    return Ok(());
                }
                match self.pacer.place(reduces, clock) {
                    PacerDecision::Defer { .. } => return Ok(()),
                    PacerDecision::Allow { .. } => self.orders.build_submit(!reduces, now),
                }
            };
            let Some(frame) = frame else {
                return Ok(());
            };
            self.send(frame).await?;
        }
        Ok(())
    }

    async fn send(&mut self, frame: Frame) -> Result<(), SessionEnd> {
        let start = now_timestamp_ns();
        let result = send_text(&mut self.live.socket, frame.text).await;
        let done = result.is_ok().then(now_timestamp_ns);
        self.untimed
            .sent(&self.output, &frame.requests, start, done);
        result.map_err(|error| disconnected(format!("{VENUE} send failed: {error}")))
    }

    fn start_queries(&mut self) {
        let free = MAX_CONCURRENT_QUERIES.saturating_sub(self.queries.len());
        if free == 0 {
            return;
        }
        let now = self.now();
        for query in self.orders.take_due_queries(now, free) {
            let rest = self.rest.clone();
            self.queries
                .push(Box::pin(async move { rest.run_query(query).await }));
        }
    }

    fn on_query_done(&mut self, done: QueryDone) -> Result<(), SessionEnd> {
        let now = self.now();
        let mut events = Vec::new();
        let result = match done {
            QueryDone::Info {
                client_oid,
                outcome,
            } => self
                .orders
                .on_order_info(&client_oid, outcome, now, &mut events),
            QueryDone::Fills {
                client_oid,
                outcome,
            } => self
                .orders
                .on_order_fills(&client_oid, outcome, now, &mut events),
        };
        if !events.is_empty() {
            self.output.emit_all(events);
        }
        result.map_err(|error| SessionEnd::Fatal {
            error,
            connected: true,
        })
    }

    /// Disarm the dead-man switch after a clean sweep, unless the lease holds
    /// it armed: the sweep says nothing of the position.
    async fn disarm_dead_man_switch(&mut self) {
        if let Some(refresh) = self.dcp_refresh.take() {
            let _ = refresh.await;
        }
        if self.dcp != BitgetDeadManSwitch::Required {
            return;
        }
        if self.lease.as_ref().is_some_and(|lease| !lease.can_disarm()) {
            eprintln!("{VENUE}: the dead-man switch stays armed; its lease permits no disarm");
            return;
        }
        if let Err(error) = self.rest.countdown_cancel_all(0).await {
            eprintln!("{VENUE} could not disarm the dead-man switch: {error}");
        }
    }
}
