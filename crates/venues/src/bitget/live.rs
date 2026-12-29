//! Bitget UTA v3 order entry for USDT-settled perpetuals over the private
//! websocket, on a `bitget-oe` worker thread.
//!
//! Startup first only reads: the account's modes and leverage, the contract, and
//! every open order of the account, refusing to start on one in any other
//! market. Only then may it set leverage (when configured), cancel the
//! contract's resting orders, open the websocket, and arm the account's
//! dead-man switch.
//!
//! Cancels leave first, then placements that reduce the position, then the
//! rest. Ready cancels share `batch-cancel` frames while their own rate cap
//! allows, and go one by one otherwise. Frames ready together leave in one
//! write.
//!
//! Bitget drops a connection after 24 hours, so after 23 a second one is opened
//! and subscribed while the first keeps trading; both are read until the session
//! is quiet, then orders move to the new one and the old one is closed.
//!
//! All of this is over one connection unless
//! [`BitgetPrivateWsMode::SplitThreeLane`] asks for three ([`split`]).
//!
//! With a [`DcpLease`], the dead-man switch is armed and refreshed only while
//! the engine keeps the lease valid, and once a lapsed lease is renewed,
//! opening placements wait until the switch is armed again.
//!
//! A fatal error leaves an [`OrderSnapshot`](super::OrderSnapshot) for whoever
//! takes the position over, then sweeps the contract, unless the account
//! turned out not to be ours alone or not to hold what we count
//! ([`FatalKind::position_untrusted`](monte_execution::FatalKind::position_untrusted)):
//! then only our own orders may be cancelled, by their IDs, and the switch
//! stays armed.

#[cfg(test)]
mod flush_tests;
pub(super) mod pacer;
mod pacing;
mod recovery;
pub(crate) mod rest;
pub(super) mod split;

use self::pacer::{BitgetPacer, ClassReserve, PacerConfig, PacerDecision, RequestClass};
use self::rest::{BitgetRest, CATEGORY, RestingBitgetOrders};
use self::split::{LANE_TIMING, LaneTiming, SplitTransport};
use super::dcp_lease::{ArmedTerm, DcpLease};
use super::order_snapshot::OrderSnapshotHandle;
use super::orders::{
    BitgetOrders, BitgetStpMode, Frame, MAX_IN_FLIGHT, Now, OrderRead, StpModes, scalar,
};
use super::signing::BitgetCredentials;
use super::units::OrderUnits;
use super::{BitgetNetwork, MarketDefinition, MarketId, block_on, fetch_definitions};
use crate::live_session::{
    RecoveryLimits, SessionEnd, Socket, connect, disconnected, fatal, feed_text, flush_socket,
    pin_order_entry_thread, read_frame, send_text, spawn_session_with, within,
};
use crate::resting_at_startup::cancel_resting_at_startup;
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use futures_util::future::{Either, Fuse, FusedFuture};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, SinkExt, StreamExt};
use monte_core::endpoint_url::{EndpointTransport, check_endpoint_url};
use monte_core::{InstrumentId, InternalOrderId, Timestamp};
use monte_execution::ExecutionError;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

const VENUE: &str = "Bitget";
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
/// Most request frames one write carries.
const MAX_BATCHED_FRAMES: usize = 16;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// The account-wide dead-man switch's countdown.
const DEAD_MAN_SWITCH_SECS: u64 = 30;
/// `batch-cancel` frames a second unless configured, well below the
/// `rateLimit.limit` of 30 mainnet reports on its answers.
pub const DEFAULT_BATCH_CANCEL_PER_SEC: u32 = 5;
const DEAD_MAN_SWITCH_TIMEOUT: Duration = Duration::from_secs(5);
/// Bitget takes one `countdown-cancel-all` a second: a renewed lease arms the
/// switch at once, but no sooner than this after the last call.
const DEAD_MAN_SWITCH_SPACING: Duration = Duration::from_secs(1);
const MAX_ROTATION_DEFER: Duration = Duration::from_secs(30 * 60);
const MAX_CONCURRENT_READS: usize = 4;
const SETTINGS: &str = "/api/v3/account/settings";
const SUBSCRIBE: &str = r#"{"op":"subscribe","args":[{"instType":"UTA","topic":"order"},{"instType":"UTA","topic":"fill"}]}"#;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T>>>;

/// The session's clocks; shortened in tests.
#[derive(Clone, Copy, Debug)]
pub(super) struct Timing {
    pub(super) ping: Duration,
    pub(super) pong_timeout: Duration,
    pub(super) handshake: Duration,
    pub(super) dcp_refresh: Duration,
    pub(super) watchdog: Duration,
    pub(super) rotate_after: Duration,
    pub(super) rotation_retry: Duration,
    /// Those only a session with three connections has.
    pub(super) lanes: LaneTiming,
}

pub(super) const TIMING: Timing = Timing {
    ping: Duration::from_secs(20),
    pong_timeout: Duration::from_secs(10),
    handshake: Duration::from_secs(15),
    dcp_refresh: Duration::from_secs(15),
    watchdog: Duration::from_secs(1),
    rotate_after: Duration::from_secs(23 * 3600),
    rotation_retry: Duration::from_secs(30),
    lanes: LANE_TIMING,
};

/// Over which private websockets a session trades.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BitgetPrivateWsMode {
    /// One for everything.
    #[default]
    Single,
    /// One for the `order` and `fill` pushes, one for placements that are not
    /// reduce-only, and one for cancels and reduce-only placements.
    SplitThreeLane,
}

/// Everything the worker needs to trade one Bitget USDT-settled perpetual; the
/// settings are those of `BitgetVenueConfig`.
#[derive(Clone, Debug)]
pub struct BitgetLiveConfig {
    pub instrument: InstrumentId,
    pub symbol: String,
    pub tick_size: f64,
    pub network: BitgetNetwork,
    pub credentials: BitgetCredentials,
    pub leverage: u32,
    pub set_leverage_at_startup: bool,
    pub dead_man_switch: bool,
    pub batch_cancel_per_sec: u32,
    pub orders_per_second: Option<u32>,
    pub class_reserve: Option<ClassReserve>,
    pub open_max_wait: Option<Duration>,
    /// Refuse at once a resting placement or a modify the cap holds back.
    /// Only a [`BitgetPrivateWsMode::Single`] session does.
    pub fail_fast_passives: bool,
    /// The self-trade prevention a placement that may take liquidity states,
    /// and a post-only one.
    pub stp_mode: BitgetStpMode,
    pub post_only_stp_mode: BitgetStpMode,
    pub private_ws_mode: BitgetPrivateWsMode,
    /// The engine's lease on the dead-man switch. Without one the switch is
    /// refreshed as long as the worker runs, and disarmed once its closing
    /// sweep leaves nothing resting.
    pub dcp_lease: Option<Arc<DcpLease>>,
    /// Where to leave what is known of the orders when the worker stops, for
    /// a takeover that then cancels them itself.
    pub order_snapshot: Option<Arc<OrderSnapshotHandle>>,
}

/// The account `uid` the key trades, read without changing anything.
pub fn fetch_bitget_account_uid(
    network: &BitgetNetwork,
    credentials: &BitgetCredentials,
) -> Result<String, String> {
    let rest = BitgetRest::new(&network.rest_url, credentials.clone())?;
    let settings = block_on(rest.get(SETTINGS))??;
    scalar(&settings, "uid").ok_or_else(|| "Bitget account settings carry no uid".to_owned())
}

/// Check the account, open the session, and start the `bitget-oe` worker.
pub fn connect_bitget_live_venue(
    config: BitgetLiveConfig,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    spawn_live_venue_with(config, RecoveryLimits::default(), TIMING)
}

pub(super) fn spawn_live_venue_with(
    config: BitgetLiveConfig,
    limits: RecoveryLimits,
    timing: Timing,
) -> Result<(WorkerVenue, MarketDefinition), ExecutionError> {
    let (commands, received) = mpsc::channel(COMMAND_CAPACITY);
    let start = move |runtime: &_, output| {
        pin_order_entry_thread()?;
        Ok(match config.private_ws_mode {
            BitgetPrivateWsMode::Single => {
                let started = start(runtime, config, limits, timing, received, output);
                let (definition, session): (_, Session) = started?;
                (definition, Either::Left(session.run()))
            }
            BitgetPrivateWsMode::SplitThreeLane => {
                if config.fail_fast_passives {
                    return Err(format!("{VENUE} fails fast over a single connection only"));
                }
                let started = start(runtime, config, limits, timing, received, output);
                let (definition, session): (_, Session<SplitTransport>) = started?;
                (definition, Either::Right(Box::pin(session.run())))
            }
        })
    };
    spawn_session_with(VENUE, "bitget-oe", commands, STARTUP_TIMEOUT, start)
}

/// Check the account's modes; the contract's leverage there.
fn check_settings(settings: &Value, symbol: &str) -> Result<String, String> {
    let contracts = settings["symbolConfigList"].as_array();
    let contract = contracts
        .into_iter()
        .flatten()
        .find(|row| row["symbol"] == symbol && row["category"] == CATEGORY);
    let contract = contract.ok_or_else(|| format!("Bitget settings do not list {symbol}"))?;
    for (row, field, required) in [
        (settings, "accountMode", "unified"),
        (settings, "holdMode", "one_way_mode"),
        (contract, "marginMode", "crossed"),
    ] {
        let mode = scalar(row, field).unwrap_or_default();
        if !mode.eq_ignore_ascii_case(required) {
            return Err(format!("Bitget {field} is {mode:?}, not {required}"));
        }
    }
    scalar(settings, "uid").ok_or("Bitget account settings carry no uid")?;
    // As a whole number, which Bitget may write with decimals.
    let leverage = scalar(contract, "leverage").and_then(|text| text.parse::<f64>().ok());
    Ok(leverage.unwrap_or_default().to_string())
}

/// The read-only checks, then leverage, the first change on the exchange.
async fn check_account(
    rest: &BitgetRest,
    config: &BitgetLiveConfig,
) -> Result<MarketDefinition, String> {
    let symbol = &config.symbol;
    let mut leverage = check_settings(&rest.get(SETTINGS).await?, symbol)?;
    let market = [MarketId::perp(symbol)];
    let (client, url) = (reqwest::Client::new(), &config.network.rest_url);
    let listed = fetch_definitions(&client, url, &market);
    let mut listed = within(TIMING.handshake, "Bitget instruments", listed).await?;
    let definition = listed.pop().ok_or("no Bitget definition")?;
    if definition.instrument != config.instrument.as_str() {
        let (listed, configured) = (definition.instrument, &config.instrument);
        return Err(format!("Bitget {symbol} is {listed}, not {configured}"));
    }
    OrderUnits::from_definition(&definition)?.check_tick_size(config.tick_size)?;
    if let (_, Some(foreign)) = rest.scan_open_orders(symbol).await? {
        return Err(foreign);
    }
    let wanted = config.leverage.to_string();
    if leverage != wanted && config.set_leverage_at_startup {
        let body = json!({"category": CATEGORY, "symbol": symbol, "leverage": wanted});
        rest.post("/api/v3/account/set-leverage", body).await?;
        leverage = check_settings(&rest.get(SETTINGS).await?, symbol)?;
    }
    if leverage != wanted {
        let why = format!("Bitget {symbol} leverage is {leverage}, not {wanted}");
        return Err(why);
    }
    Ok(definition)
}

fn start<T: Transport>(
    runtime: &tokio::runtime::Runtime,
    config: BitgetLiveConfig,
    limits: RecoveryLimits,
    timing: Timing,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<(MarketDefinition, Session<T>), String> {
    check_endpoint_url(&config.network.ws_url, EndpointTransport::WebSocket)?;
    if !config.dead_man_switch {
        eprintln!("{VENUE}: WARNING: dead-man switch is off; a dead process leaves its orders");
    }
    let rest = BitgetRest::new(&config.network.rest_url, config.credentials.clone())?;
    let definition = runtime.block_on(check_account(&rest, &config))?;
    let mut resting = RestingBitgetOrders(runtime, &rest, &config.symbol);
    cancel_resting_at_startup(&mut resting, VENUE).map_err(|error| error.message().to_owned())?;

    let units = OrderUnits::from_definition(&definition)?;
    let instrument = config.instrument.clone();
    let stp = StpModes {
        taking: config.stp_mode,
        post_only: config.post_only_stp_mode,
    };
    let mut orders = BitgetOrders::new(instrument, units, now_timestamp_ns(), stp);
    let ((transport, backlog), term) = runtime.block_on(async {
        orders.position_steps = rest.position_steps(&orders.units).await?;
        let opened = T::open(&config, timing).await?;
        // Startup can outlast the lease: the switch is then armed, and
        // openings let go, once the engine's loop runs and renews it.
        let term = lease_term(config.dcp_lease.as_deref());
        if config.dead_man_switch && term.is_some() {
            let armed = rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS).await;
            armed.map_err(|error| format!("cannot arm the dead-man switch: {}", error.text))?;
        }
        Ok::<_, String>((opened, term))
    })?;
    let mut session = Session {
        pacer: BitgetPacer::new(PacerConfig {
            batch_cancel_per_sec: config.batch_cancel_per_sec,
            orders_per_second: config.orders_per_second,
            class_reserve: config.class_reserve,
            open_max_wait: config.open_max_wait,
        }),
        armed: ArmedTerm::confirmed_in(term),
        armed_at: (config.dead_man_switch && term.is_some()).then(Instant::now),
        config,
        rest,
        limits,
        timing,
        orders,
        transport,
        reads: FuturesUnordered::new(),
        dcp_refresh: Fuse::terminated(),
        commands,
        output,
        untimed: UntimedRequests::default(),
        epoch: Instant::now(),
    };
    let backlog = session.on_texts(backlog);
    backlog.map_err(|end| format!("{end:?}"))?;
    Ok((definition, session))
}

/// One private websocket and its heartbeat.
struct Conn {
    socket: Socket,
    /// When it was subscribed: Bitget's 24-hour limit counts from here, however
    /// long it then waited to carry orders.
    opened: Instant,
    /// When the `"pong"` of the last `"ping"` is due, until it comes.
    pong_by: Option<Instant>,
}

impl Conn {
    /// The next text, or `None` for a `"pong"` or a frame without one.
    async fn next(&mut self) -> Result<Option<Utf8Bytes>, String> {
        let frame = self.socket.next().await;
        let text = read_frame(&mut self.socket, frame, VENUE).await?;
        if text.as_ref().is_some_and(|text| text.as_str() == "pong") {
            self.pong_by = None;
            return Ok(None);
        }
        Ok(text)
    }

    async fn ping(&mut self, timeout: Duration) -> Result<(), String> {
        within(
            WRITE_TIMEOUT,
            "Bitget ping",
            send_text(&mut self.socket, "ping"),
        )
        .await?;
        self.pong_by.get_or_insert(Instant::now() + timeout);
        Ok(())
    }
}

type Opened = Result<(Conn, Vec<Utf8Bytes>), String>;

/// Open a private websocket, log in, and subscribe to `order` and `fill`; the
/// pushes that came before both were confirmed are returned, never dropped.
async fn open_session(config: BitgetLiveConfig, limit: Duration) -> Opened {
    within(limit, "Bitget login and subscriptions", async {
        let mut conn = Conn {
            socket: connect(&config.network.ws_url).await?,
            opened: Instant::now(),
            pong_by: None,
        };
        let seconds = (now_timestamp_ns() / 1_000_000_000).to_string();
        let login = config.credentials.ws_login_frame(&seconds);
        send_text(&mut conn.socket, login).await?;
        let mut backlog = Vec::new();
        let (mut order, mut fill) = (false, false);
        while !(order && fill) {
            let Some(text) = conn.next().await? else {
                continue;
            };
            let value: Value = serde_json::from_str(&text)
                .map_err(|error| format!("Bitget sent invalid JSON ({error}): {text}"))?;
            match (value["event"].as_str(), value["arg"]["topic"].as_str()) {
                (Some("login"), _) if scalar(&value, "code").as_deref() == Some("0") => {
                    send_text(&mut conn.socket, SUBSCRIBE).await?;
                }
                (Some("login" | "error"), _) => {
                    return Err(format!("Bitget refused the session: {text}"));
                }
                (Some("subscribe"), Some("order")) => order = true,
                (Some("subscribe"), Some("fill")) => fill = true,
                (Some(_), _) => {}
                (None, _) => backlog.push(text),
            }
        }
        conn.opened = Instant::now();
        Ok((conn, backlog))
    })
    .await
}

/// The planned move to a fresh connection.
enum Rotation {
    /// Open one once the live connection is old enough, not before this.
    Waiting(Instant),
    Connecting(BoxFuture<Opened>),
    /// Subscribed, and read beside the live one until the session is quiet.
    Ready(Conn),
}

impl Rotation {
    /// The texts its connection delivers next, a new one's backlog included.
    async fn next(&mut self) -> Result<Vec<Utf8Bytes>, String> {
        match self {
            Self::Waiting(_) => std::future::pending().await,
            Self::Connecting(opening) => {
                let (conn, backlog) = opening.await?;
                *self = Self::Ready(conn);
                Ok(backlog)
            }
            Self::Ready(conn) => Ok(conn.next().await?.into_iter().collect()),
        }
    }
}

/// The private websockets a session trades over, and everything about it that
/// depends on how many they are.
trait Transport: Sized {
    /// Open them for a new session; the pushes that came before they were
    /// ready are returned.
    async fn open(
        config: &BitgetLiveConfig,
        timing: Timing,
    ) -> Result<(Self, Vec<Utf8Bytes>), String>;

    /// Trade until the session ends or must recover.
    async fn trade(session: &mut Session<Self>) -> Result<Infallible, SessionEnd>;

    /// Recovery starts, for `reason`: have done with the connections.
    fn drop_connections(session: &mut Session<Self>, reason: &str);

    /// Open them again for a session that recovers, as [`Self::open`] does.
    async fn reopen(session: &mut Session<Self>) -> Result<Vec<Utf8Bytes>, SessionEnd>;

    /// Wait between recovery reads, still reading the connections.
    async fn wait_poll(session: &mut Session<Self>) -> Result<(), SessionEnd>;

    /// Cancel every open order and wait a while for the answers.
    async fn cancel_at_shutdown(session: &mut Session<Self>);

    async fn close(session: &mut Session<Self>);

    /// What the session counted, for the log as it stops.
    fn summary(_session: &Session<Self>) -> Option<String> {
        None
    }
}

/// One private websocket for everything.
struct SingleTransport {
    live: Conn,
    rotation: Rotation,
}

impl Transport for SingleTransport {
    async fn open(
        config: &BitgetLiveConfig,
        timing: Timing,
    ) -> Result<(Self, Vec<Utf8Bytes>), String> {
        let (live, backlog) = open_session(config.clone(), timing.handshake).await?;
        let rotation = Rotation::Waiting(Instant::now());
        Ok((Self { live, rotation }, backlog))
    }

    async fn trade(session: &mut Session<Self>) -> Result<Infallible, SessionEnd> {
        session.trade_on_one().await
    }

    fn drop_connections(session: &mut Session<Self>, _reason: &str) {
        session.transport.rotation = Rotation::Waiting(Instant::now());
    }

    async fn reopen(session: &mut Session<Self>) -> Result<Vec<Utf8Bytes>, SessionEnd> {
        session.reopen_one().await
    }

    async fn wait_poll(session: &mut Session<Self>) -> Result<(), SessionEnd> {
        session.wait_poll_on_one().await
    }

    async fn cancel_at_shutdown(session: &mut Session<Self>) {
        session.cancel_all_on_one().await;
    }

    async fn close(session: &mut Session<Self>) {
        let socket = &mut session.transport.live.socket;
        let _ = tokio::time::timeout(WRITE_TIMEOUT, socket.close(None)).await;
    }
}

struct Session<T = SingleTransport> {
    config: BitgetLiveConfig,
    rest: BitgetRest,
    limits: RecoveryLimits,
    timing: Timing,
    orders: BitgetOrders,
    transport: T,
    reads: FuturesUnordered<BoxFuture<(String, OrderRead)>>,
    dcp_refresh: Fuse<BoxFuture<Result<(), String>>>,
    /// In which lease term Bitget last confirmed the switch armed.
    armed: ArmedTerm,
    /// When the switch was last asked to arm, for its rate limit.
    armed_at: Option<Instant>,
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

impl<T: Transport> Session<T> {
    fn now(&self) -> Now {
        let mono_ms = self.epoch.elapsed().as_millis() as u64;
        let wall = now_timestamp_ns();
        Now { wall, mono_ms }
    }

    async fn run(mut self) {
        let mut lost = None;
        let end = loop {
            let Err(end) = self.trade(lost).await;
            let SessionEnd::Disconnected(reason) = end else {
                break end;
            };
            lost = Some(reason);
        };
        if let Some(summary) = T::summary(&self) {
            eprintln!("{summary}");
        }
        if let Some(summary) = self.orders.pacing.sum_up() {
            eprintln!("{summary}");
        }
        let (failed, untrusted) = if let SessionEnd::Fatal { error, .. } = end {
            eprintln!("{VENUE} venue stopping: {error}");
            let untrusted = error.fatal_kind().position_untrusted();
            // Before the error is reported: whoever sees the venue unhealthy
            // finds the snapshot.
            let untaken = self.refuse_untaken_commands();
            self.leave_order_snapshot();
            self.note_never_sent(untaken);
            self.output.stop(error);
            // Those the strategy queued just before it could see the error.
            let late = self.refuse_untaken_commands();
            self.note_never_sent(late);
            self.untimed.drain(&self.output);
            (true, untrusted)
        } else {
            T::cancel_at_shutdown(&mut self).await;
            self.leave_order_snapshot();
            (false, false)
        };
        let deadline = Instant::now() + self.limits.settle;
        if untrusted {
            // A sweep of the contract would cancel orders that are not ours,
            // and the switch is all that guards them and what the account
            // now holds.
            if self.config.order_snapshot.is_none() {
                self.cancel_own_orders(deadline).await;
            }
            eprintln!("{VENUE}: the dead-man switch stays armed");
        } else {
            // Disarmed only once Bitget lists no order on the contract.
            match self.sweep(deadline).await {
                Ok(())
                    if self.config.dead_man_switch && self.orders.has_unconfirmed_placement() =>
                {
                    eprintln!("{VENUE} unconfirmed placement, leaving the dead-man switch armed");
                }
                Ok(()) if self.config.dead_man_switch => self.disarm_dead_man_switch().await,
                Ok(()) => {}
                Err(error) => {
                    eprintln!("{VENUE}: WARNING: orders may rest, the switch armed: {error}");
                }
            }
        }
        if failed {
            while let Some(command) = self.commands.recv().await {
                self.output.answered_locally(&command);
                self.note_never_sent(new_order_ids(&command));
            }
        } else {
            T::close(&mut self).await;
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
        if let Some(handle) = &self.config.order_snapshot {
            handle.write(self.orders.snapshot(self.epoch.into_std()));
        }
    }

    /// Add `orders`, which no placement was written for, to that snapshot.
    fn note_never_sent(&self, orders: impl IntoIterator<Item = InternalOrderId>) {
        if let Some(handle) = &self.config.order_snapshot {
            handle.add_never_sent(orders);
        }
    }

    /// Whether opening placements must wait: the engine's lease has lapsed,
    /// or lapsed and was renewed, and the dead-man switch, which may have
    /// fired or run out since, has not been armed again.
    fn openings_locked(&self) -> bool {
        let term = lease_term(self.config.dcp_lease.as_deref());
        self.config.dead_man_switch && !self.armed.guards(term)
    }

    /// When to arm the switch at once, rather than at the next refresh: while
    /// openings wait for it and no call is under way, but no sooner than
    /// Bitget's rate limit allows.
    fn rearm_at(&self) -> Option<Instant> {
        if !self.dcp_refresh.is_terminated() || !self.openings_locked() {
            return None;
        }
        let spaced = self.armed_at.map(|at| at + DEAD_MAN_SWITCH_SPACING);
        Some(spaced.map_or_else(Instant::now, |at| at.max(Instant::now())))
    }

    /// Start arming the dead-man switch; `false` if the lease forbids it.
    fn start_dcp_refresh(&mut self) -> bool {
        let Some(term) = lease_term(self.config.dcp_lease.as_deref()) else {
            return false;
        };
        self.armed.sent_in(term);
        self.armed_at = Some(Instant::now());
        let rest = self.rest.clone();
        let refresh = async move { Ok(rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS).await?) };
        let what = "the Bitget dead-man switch refresh";
        let refresh = within(DEAD_MAN_SWITCH_TIMEOUT, what, refresh);
        self.dcp_refresh = (Box::pin(refresh) as BoxFuture<_>).fuse();
        true
    }

    /// Disarm the dead-man switch after a clean sweep, unless the lease holds
    /// it armed: the sweep says nothing of the position.
    async fn disarm_dead_man_switch(&mut self) {
        self.finish_refresh().await;
        let lease = self.config.dcp_lease.as_deref();
        if lease.is_some_and(|lease| !lease.can_disarm()) {
            eprintln!("{VENUE}: the dead-man switch stays armed; its lease permits no disarm");
            return;
        }
        if let Err(error) = self.rest.countdown_cancel_all(0).await {
            eprintln!("{VENUE} dead-man switch not disarmed: {}", error.text);
        }
    }

    /// Trade until the session ends, once recovered from what was `lost`.
    async fn trade(&mut self, lost: Option<String>) -> Result<Infallible, SessionEnd> {
        if let Some(reason) = lost {
            self.recover(reason).await?;
        }
        T::trade(self).await
    }

    fn report<R>(&mut self, result: Result<R, ExecutionError>) -> Result<R, SessionEnd> {
        let events = self.orders.take_events();
        if !events.is_empty() {
            self.output.emit_all(events);
        }
        result.map_err(fatal)
    }

    fn on_text(&mut self, text: &str) -> Result<(), SessionEnd> {
        let result = self.orders.on_text(text, self.now());
        self.report(result)
    }

    fn on_texts(&mut self, texts: Vec<Utf8Bytes>) -> Result<(), SessionEnd> {
        texts.iter().try_for_each(|text| self.on_text(text))
    }

    fn handle_command(&mut self, command: WorkerCommand) {
        self.untimed.take(&command);
        let now = self.now();
        match command {
            WorkerCommand::Submit(request) => self.orders.submit(request, now),
            WorkerCommand::Cancel(request) => self.orders.cancel(&request.internal_order_id, now),
            WorkerCommand::CancelAll(requests) => {
                for request in &requests {
                    self.orders.cancel(&request.internal_order_id, now);
                }
            }
            WorkerCommand::Replace(request) => self.orders.replace(request, now),
        }
        let _ = self.report(Ok(()));
    }

    fn start_reads(&mut self) {
        let free = MAX_CONCURRENT_READS - self.reads.len();
        for client_oid in self.orders.take_due_reads(self.now(), free) {
            let rest = self.rest.clone();
            let read = async move {
                let read = rest.read_order(&client_oid).await;
                (client_oid, read)
            };
            self.reads.push(Box::pin(read));
        }
    }

    /// Wait for a refresh under way, so that it cannot run after what follows.
    async fn finish_refresh(&mut self) {
        if !self.dcp_refresh.is_terminated() {
            let _ = (&mut self.dcp_refresh).await;
        }
    }
}

impl Session {
    async fn trade_on_one(&mut self) -> Result<Infallible, SessionEnd> {
        let timing = self.timing;
        let timers = [timing.ping, timing.dcp_refresh, timing.watchdog];
        let [mut ping, mut dcp, mut watchdog] = timers.map(|period| {
            let mut timer = interval_at(Instant::now() + period, period);
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
            timer
        });
        loop {
            if let Some(reason) = self.orders.needs_recovery.take() {
                return Err(disconnected(reason));
            }
            // At once, not at the next refresh: until then nothing guards the
            // orders, and openings wait.
            let rearm = self.rearm_at();
            if rearm.is_some_and(|at| at <= Instant::now()) && self.start_dcp_refresh() {
                dcp.reset();
            }
            self.flush().await?;
            self.drop_overdue_openings()?;
            let orders = &self.orders;
            self.untimed.settle(&self.output, |id| orders.is_queued(id));
            self.start_reads();
            let now = Instant::now();
            let pace = self.pace_on_one();
            let rearm = self.rearm_at().filter(|at| *at > now);
            let pong_by = self.transport.live.pong_by;
            tokio::select! {
                biased;
                text = self.transport.live.next() => self.on_live(text)?,
                command = self.commands.recv() => {
                    self.handle_command(command.ok_or(SessionEnd::Shutdown)?);
                    while let Ok(more) = self.commands.try_recv() {
                        self.handle_command(more);
                    }
                }
                texts = self.transport.rotation.next() => match texts {
                    Ok(texts) => self.on_texts(texts)?,
                    Err(reason) => self.lose_rotation(&reason),
                },
                Some((cloid, read)) = self.reads.next() => {
                    let result = self.orders.on_read(&cloid, &read, false, self.now());
                    self.report(result)?;
                }
                refreshed = &mut self.dcp_refresh => {
                    refreshed.map_err(disconnected)?;
                    self.armed.confirmed();
                }
                () = lease_renewed(self.config.dcp_lease.as_deref()),
                    if self.config.dcp_lease.is_some() => {}
                () = sleep_until(rearm.unwrap_or(now)), if rearm.is_some() => {}
                _ = ping.tick() => {
                    self.transport.live.ping(timing.pong_timeout).await.map_err(disconnected)?;
                    if let Rotation::Ready(conn) = &mut self.transport.rotation
                        && let Err(reason) = conn.ping(timing.pong_timeout).await
                    {
                        self.lose_rotation(&reason);
                    }
                }
                _ = dcp.tick(), if self.config.dead_man_switch => {
                    self.start_dcp_refresh();
                }
                _ = watchdog.tick() => {
                    self.orders.tick(self.now());
                    self.log_pacing();
                    self.rotate().await?;
                }
                () = sleep_until(pong_by.unwrap_or(now)), if pong_by.is_some() => {
                    return Err(disconnected(format!("{VENUE} websocket missed its pong")));
                }
                () = sleep(pace.unwrap_or_default()), if pace.is_some() => {}
            }
        }
    }

    /// How long until the pacing lets the next request go, or drops one, if
    /// that is all it waits for.
    fn pace_on_one(&mut self) -> Option<Duration> {
        let class = self.orders.next_class()?;
        let clock = self.epoch.elapsed();
        // A locked opening waits for the switch, not for a slot.
        let paced = class != RequestClass::OpenReprice || !self.openings_locked();
        let at = paced.then(|| self.pacer.next_at(class, clock)).flatten();
        let goes = at.map(|at| at.saturating_sub(clock));
        goes.into_iter().chain(self.next_drop_in(clock)).min()
    }

    fn on_live(&mut self, text: Result<Option<Utf8Bytes>, String>) -> Result<(), SessionEnd> {
        let text = text.map_err(disconnected)?;
        text.map_or(Ok(()), |text| self.on_text(&text))
    }

    /// The new connection was lost before orders moved to it: try again later.
    fn lose_rotation(&mut self, reason: &str) {
        eprintln!("{VENUE} rotation connection lost ({reason}); retrying later");
        self.transport.rotation = Rotation::Waiting(Instant::now() + self.timing.rotation_retry);
    }

    async fn rotate(&mut self) -> Result<(), SessionEnd> {
        let now = Instant::now();
        let timing = self.timing;
        let age = now.saturating_duration_since(self.transport.live.opened);
        if age >= timing.rotate_after + MAX_ROTATION_DEFER {
            let why = format!("{VENUE} rotation deferred past {age:?}");
            return Err(disconnected(why));
        }
        match &mut self.transport.rotation {
            Rotation::Waiting(from) if age >= timing.rotate_after && now >= *from => {
                let opening = open_session(self.config.clone(), timing.handshake);
                self.transport.rotation = Rotation::Connecting(Box::pin(opening));
            }
            Rotation::Ready(conn) if conn.pong_by.is_some_and(|by| now >= by) => {
                self.lose_rotation("missed its pong");
            }
            Rotation::Ready(conn) if self.orders.is_quiescent() && self.reads.is_empty() => {
                // Subscribed since before, it hears all the old one would.
                std::mem::swap(conn, &mut self.transport.live);
                let _ = tokio::time::timeout(WRITE_TIMEOUT, conn.socket.send(Message::Close(None)))
                    .await;
                eprintln!("{VENUE} websocket rotated to a new connection");
                self.transport.rotation = Rotation::Waiting(now);
            }
            _ => {}
        }
        Ok(())
    }

    /// Write every queued request the pacing allows, in priority order; an
    /// opening placement also waits for the dead-man switch to guard it.
    async fn flush(&mut self) -> Result<(), SessionEnd> {
        self.rank_cancels();
        while self.flush_batch().await? == MAX_BATCHED_FRAMES {}
        Ok(())
    }

    /// Write up to [`MAX_BATCHED_FRAMES`] of those requests at once, and return
    /// how many there were.
    ///
    /// The orders count a request as written once its frame is taken, so each
    /// is taken only as it is fed. If the write fails anywhere, Bitget may
    /// have any of those taken: all stay in flight for recovery to settle,
    /// and the rest stay queued, known never to have been sent.
    async fn flush_batch(&mut self) -> Result<usize, SessionEnd> {
        let mut next = self.next_frame();
        if next.is_none() {
            return Ok(0);
        }
        let mut taken: Vec<(Timestamp, Vec<InternalOrderId>)> = Vec::new();
        let write = async {
            while let Some(frame) = next.take() {
                taken.push((now_timestamp_ns(), frame.ids));
                feed_text(&mut self.transport.live.socket, frame.text).await?;
                if taken.len() < MAX_BATCHED_FRAMES {
                    next = self.next_frame();
                }
            }
            flush_socket(&mut self.transport.live.socket).await
        };
        let result = within(WRITE_TIMEOUT, "Bitget order write", write).await;
        let done = result.is_ok().then(now_timestamp_ns);
        for (start, ids) in &taken {
            self.untimed.sent(&self.output, ids, *start, done);
        }
        result.map_err(|error| disconnected(format!("{VENUE} send failed: {error}")))?;
        Ok(taken.len())
    }

    /// Take the next queued request if it may be written now. What it refuses
    /// on the way is told here, before any write is waited for.
    fn next_frame(&mut self) -> Option<Frame> {
        let frame = self.take_frame();
        if self.config.fail_fast_passives {
            let _ = self.report(Ok(()));
        }
        frame
    }

    /// One question of the pacing, at one time. Failing fast, a placement or a
    /// modify it holds back is refused, and the question asked again of what
    /// is left, until a request may go or only what waits is left.
    fn take_frame(&mut self) -> Option<Frame> {
        if self.orders.in_flight.len() >= MAX_IN_FLIGHT {
            return None;
        }
        let clock = self.epoch.elapsed();
        let now = self.now();
        loop {
            let ready = self.orders.ready_cancels();
            if ready > 0 {
                if let PacerDecision::Allow { orders } = self.pacer.cancel(ready, clock) {
                    return self.orders.build_cancel(orders, now);
                }
                self.sweep_unemittable_passives_fail_fast(clock, now);
                return None;
            }
            let reduces = self.orders.next_placement_reduces()?;
            if !reduces && self.openings_locked() {
                return None;
            }
            if let PacerDecision::Allow { .. } = self.pacer.place(reduces, clock) {
                return self.orders.build_submit(!reduces, now);
            }
            if !self.config.fail_fast_passives {
                return None;
            }
            if !self.orders.refuse_next_held(!reduces, now) {
                // An IOC waits, and nothing may wait behind it.
                self.sweep_unemittable_passives_fail_fast(clock, now);
                return None;
            }
        }
    }

    async fn send(&mut self, frame: Frame) -> Result<(), SessionEnd> {
        let start = now_timestamp_ns();
        let write = send_text(&mut self.transport.live.socket, frame.text);
        let result = within(WRITE_TIMEOUT, "Bitget order write", write).await;
        let done = result.is_ok().then(now_timestamp_ns);
        self.untimed.sent(&self.output, &frame.ids, start, done);
        result.map_err(|error| disconnected(format!("{VENUE} send failed: {error}")))
    }
}
