//! Bitget order entry over three private websockets, so that no request waits
//! behind one it does not depend on, and losing a connection costs only what
//! that one carried:
//!
//! - **push** subscribes to `order` and `fill` and sends nothing but pings;
//! - **primary** carries the placements that are not reduce-only, and modifies;
//! - **urgent** carries cancels and reduce-only placements, and never, whatever
//!   becomes of the others, a placement that is not reduce-only.
//!
//! While the urgent connection is down or suspect the primary one carries its
//! requests too. While the primary one is, placements that are not reduce-only
//! and modifies are refused as not sent, those queued included: none may go out
//! at an old price once it is back, nor take the position through zero. A modify
//! written on it before is never sent again: the order is read back.
//!
//! A request unanswered for too long makes its connection *suspect*. A ping
//! then tells a dead connection, replaced on its own, from a slow exchange,
//! which is only waited for. Losing the push connection, both
//! others at once, or one of them again and again sends the session to the
//! same recovery a session with one connection has.
//!
//! Each connection is replaced before Bitget's 24-hour limit, at its own time.

mod connection;
mod metrics;
mod recovery;
#[cfg(test)]
mod tests;

use self::connection::{LaneConn, LaneError, LaneEvent, Settled, open_push, open_trade};
use self::metrics::{Probe, SplitMetrics};
use super::pacer::{PacerDecision, RequestClass};
use super::{BitgetLiveConfig, BoxFuture, MAX_ROTATION_DEFER, Session, VENUE};
use crate::bitget::orders::{
    Frame, MAX_IN_FLIGHT, MAX_PRIMARY_PLACE_IN_FLIGHT, SubmitRoute, TradeLane,
};
use crate::live_session::{SessionEnd, disconnected, fatal};
use crate::worker::WorkerCommand;
use futures_util::StreamExt;
use futures_util::future::{Fuse, FutureExt};
use monte_core::InternalOrderId;
use monte_execution::{ExecutionError, FatalKind};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until};
use tokio_tungstenite::tungstenite::Utf8Bytes;

/// How far apart the connections' replacements are.
const ROTATION_STAGGER: Duration = Duration::from_secs(600);
/// More losses than this within [`FAULT_WINDOW`], of one trading connection or
/// of both together, and the session recovers as a whole.
const FAULT_WINDOW: Duration = Duration::from_secs(60);
const MAX_LANE_FAULTS: usize = 3;
const MAX_FAULTS: usize = 4;
const FIRST_RETRY: Duration = Duration::from_millis(250);
const LAST_RETRY: Duration = Duration::from_secs(2);

/// A split session's own clocks; shortened in tests.
#[derive(Clone, Copy, Debug)]
pub(in crate::bitget) struct LaneTiming {
    /// How long a connection may take no bytes before it counts as lost.
    pub(in crate::bitget) write: Duration,
    /// One attempt to replace a lost connection, and all of them.
    pub(in crate::bitget) connect: Duration,
    pub(in crate::bitget) reconnect: Duration,
    /// How long a request may go unanswered before its connection is suspect,
    /// well beyond what Bitget takes even when it is slow.
    pub(in crate::bitget) urgent_silence: Duration,
    pub(in crate::bitget) primary_silence: Duration,
    /// How long the pong that clears a suspect connection may take.
    pub(in crate::bitget) probe_pong: Duration,
    /// How long the old push connection is read beside the new one.
    pub(in crate::bitget) push_overlap: Duration,
}

pub(super) const LANE_TIMING: LaneTiming = LaneTiming {
    write: Duration::from_secs(1),
    connect: Duration::from_secs(3),
    reconnect: Duration::from_secs(15),
    urgent_silence: Duration::from_millis(1_500),
    primary_silence: Duration::from_millis(3_000),
    probe_pong: Duration::from_secs(1),
    push_overlap: Duration::from_secs(2),
};

impl LaneTiming {
    fn silence(&self, lane: TradeLane) -> Duration {
        match lane {
            TradeLane::Primary => self.primary_silence,
            TradeLane::Urgent => self.urgent_silence,
        }
    }
}

type Opening<T> = Fuse<BoxFuture<Result<T, LaneError>>>;

/// A connection's planned replacement.
enum Renewal<T> {
    /// Opened once the connection is old enough, not before this.
    Waiting(Instant),
    Opening(Opening<T>),
}

/// The connection the pushes come over.
struct PushLane {
    conn: LaneConn,
    renewal: Renewal<(LaneConn, Vec<Utf8Bytes>)>,
    /// The one before it, and until when it is still read.
    draining: Option<(LaneConn, Instant)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Health {
    Healthy,
    /// Silent for too long: a ping is out, or waits to go, that will tell.
    Suspect,
}

enum Spare {
    Renewing(Renewal<LaneConn>),
    /// Open, and taken into use once nothing is in flight on the old one.
    Ready(LaneConn),
}

struct UpLane {
    conn: LaneConn,
    health: Health,
    spare: Spare,
}

enum LaneState {
    Up(UpLane),
    /// Lost, its replacement being opened.
    Down(Opening<LaneConn>),
}

/// A connection requests go out on.
struct TradeSlot {
    state: LaneState,
    /// When it was lost, of late.
    faults: VecDeque<Instant>,
}

/// The session's connections.
struct Lanes {
    push: PushLane,
    primary: TradeSlot,
    urgent: TradeSlot,
}

pub(super) struct SplitTransport {
    /// `None` while recovery has none open. The trading loop, and a wait or a
    /// shutdown's cancels, take them out for as long as they run.
    lanes: Option<Lanes>,
    metrics: SplitMetrics,
}

/// Whom a [`LaneEvent`] comes from.
#[derive(Clone, Copy, Debug)]
enum Source {
    Push,
    Draining,
    Trade(TradeLane),
    Spare(TradeLane),
}

/// What the session waited for.
enum Event {
    Lane(Source, LaneEvent),
    Command(Option<WorkerCommand>),
    NewPush(Result<(LaneConn, Vec<Utf8Bytes>), LaneError>),
    NewSpare(TradeLane, Result<LaneConn, LaneError>),
    Reopened(TradeLane, Result<LaneConn, LaneError>),
}

/// Which requests a connection carries now.
#[derive(Clone, Copy, Debug)]
struct Duty {
    /// Cancels and reduce-only placements.
    urgent: bool,
    /// The other placements.
    ordinary: bool,
}

/// In the order they are written and read: the urgent one first.
const TRADE_LANES: [TradeLane; 2] = [TradeLane::Urgent, TradeLane::Primary];

impl UpLane {
    fn new(conn: LaneConn) -> Self {
        Self {
            conn,
            health: Health::Healthy,
            spare: Spare::Renewing(Renewal::Waiting(Instant::now())),
        }
    }

    fn conns_mut(&mut self) -> impl Iterator<Item = &mut LaneConn> {
        std::iter::once(&mut self.conn).chain(self.spare.conn_mut())
    }
}

impl Spare {
    fn conn_mut(&mut self) -> Option<&mut LaneConn> {
        match self {
            Self::Ready(conn) => Some(conn),
            Self::Renewing(_) => None,
        }
    }
}

impl TradeSlot {
    fn new(conn: LaneConn) -> Self {
        Self {
            state: LaneState::Up(UpLane::new(conn)),
            faults: VecDeque::new(),
        }
    }

    fn up(&self) -> Option<&UpLane> {
        match &self.state {
            LaneState::Up(up) => Some(up),
            LaneState::Down(_) => None,
        }
    }

    fn up_mut(&mut self) -> Option<&mut UpLane> {
        match &mut self.state {
            LaneState::Up(up) => Some(up),
            LaneState::Down(_) => None,
        }
    }
}

impl Lanes {
    fn new(push: LaneConn, urgent: LaneConn, primary: LaneConn) -> Self {
        Self {
            push: PushLane {
                conn: push,
                renewal: Renewal::Waiting(Instant::now()),
                draining: None,
            },
            primary: TradeSlot::new(primary),
            urgent: TradeSlot::new(urgent),
        }
    }

    fn slot(&self, lane: TradeLane) -> &TradeSlot {
        match lane {
            TradeLane::Primary => &self.primary,
            TradeLane::Urgent => &self.urgent,
        }
    }

    fn slot_mut(&mut self, lane: TradeLane) -> &mut TradeSlot {
        match lane {
            TradeLane::Primary => &mut self.primary,
            TradeLane::Urgent => &mut self.urgent,
        }
    }

    fn up_mut(&mut self, lane: TradeLane) -> Option<&mut UpLane> {
        self.slot_mut(lane).up_mut()
    }

    fn is_healthy(&self, lane: TradeLane) -> bool {
        let up = self.slot(lane).up();
        up.is_some_and(|up| up.health == Health::Healthy)
    }

    /// The connection cancels and reduce-only placements go out on: a healthy
    /// one, else one that is only suspect, and the urgent one before the other.
    fn urgent_target(&self) -> Option<TradeLane> {
        let is_open = |lane: &TradeLane| self.slot(*lane).up().is_some();
        let healthy = TRADE_LANES.into_iter().find(|lane| self.is_healthy(*lane));
        healthy.or_else(|| TRADE_LANES.into_iter().find(is_open))
    }

    /// Every connection open, those not in use included.
    fn conns_mut(&mut self) -> impl Iterator<Item = &mut LaneConn> {
        let PushLane { conn, draining, .. } = &mut self.push;
        let trading = [&mut self.urgent, &mut self.primary].into_iter();
        let trading = trading.filter_map(TradeSlot::up_mut);
        std::iter::once(conn)
            .chain(draining.as_mut().map(|(conn, _)| conn))
            .chain(trading.flat_map(UpLane::conns_mut))
    }

    /// Whether `id` is of a write some connection has not finished.
    fn is_flushing(&self, id: &InternalOrderId) -> bool {
        let up = TRADE_LANES
            .into_iter()
            .filter_map(|lane| self.slot(lane).up());
        up.into_iter().any(|up| up.conn.is_flushing(id))
    }

    /// Read what is in use, pushes first.
    fn poll_lanes(&mut self, cx: &mut Context<'_>) -> Poll<(Source, LaneEvent)> {
        if let Poll::Ready(event) = self.push.conn.poll_io(cx) {
            return Poll::Ready((Source::Push, event));
        }
        if let Some((conn, _)) = &mut self.push.draining
            && let Poll::Ready(event) = conn.poll_io(cx)
        {
            return Poll::Ready((Source::Draining, event));
        }
        for lane in TRADE_LANES {
            if let Some(up) = self.up_mut(lane)
                && let Poll::Ready(event) = up.conn.poll_io(cx)
            {
                return Poll::Ready((Source::Trade(lane), event));
            }
        }
        Poll::Pending
    }

    /// Go on opening what is being opened, and keep reading what waits to be
    /// taken into use.
    fn poll_spares(&mut self, cx: &mut Context<'_>) -> Poll<Event> {
        if let Renewal::Opening(opening) = &mut self.push.renewal
            && let Poll::Ready(opened) = opening.poll_unpin(cx)
        {
            return Poll::Ready(Event::NewPush(opened));
        }
        for lane in TRADE_LANES {
            let event = match &mut self.slot_mut(lane).state {
                LaneState::Down(opening) => {
                    let opened = opening.poll_unpin(cx);
                    opened.map(|opened| Event::Reopened(lane, opened))
                }
                LaneState::Up(up) => match &mut up.spare {
                    Spare::Renewing(Renewal::Waiting(_)) => Poll::Pending,
                    Spare::Renewing(Renewal::Opening(opening)) => {
                        let opened = opening.poll_unpin(cx);
                        opened.map(|opened| Event::NewSpare(lane, opened))
                    }
                    Spare::Ready(conn) => {
                        let event = conn.poll_io(cx);
                        event.map(|event| Event::Lane(Source::Spare(lane), event))
                    }
                },
            };
            if event.is_ready() {
                return event;
            }
        }
        Poll::Pending
    }

    /// What comes first: a push, an answer on the urgent connection, one on
    /// the primary, a command, or news of a connection not in use yet.
    async fn next(&mut self, commands: &mut mpsc::Receiver<WorkerCommand>) -> Event {
        std::future::poll_fn(|cx| {
            if let Poll::Ready((source, event)) = self.poll_lanes(cx) {
                return Poll::Ready(Event::Lane(source, event));
            }
            if let Poll::Ready(command) = commands.poll_recv(cx) {
                return Poll::Ready(Event::Command(command));
            }
            self.poll_spares(cx)
        })
        .await
    }
}

/// How a session ends, or goes to recovery, over `error`.
fn end(error: LaneError) -> SessionEnd {
    match error {
        LaneError::LoginRefused(why) => fatal(ExecutionError::fatal(FatalKind::Other, why)),
        LaneError::Lost(why) => disconnected(why),
    }
}

/// Replace a lost trading connection, trying again for as long as `timing`
/// gives it; its last error.
async fn reopen_trade(config: BitgetLiveConfig, timing: LaneTiming) -> Result<LaneConn, LaneError> {
    let deadline = Instant::now() + timing.reconnect;
    let mut retry = FIRST_RETRY;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let opened = open_trade(config.clone(), timing.write, timing.connect.min(left)).await;
        match opened {
            Err(LaneError::Lost(why)) if Instant::now() + retry < deadline => {
                eprintln!("{VENUE} reconnect failed ({why}); retrying in {retry:?}");
                sleep(retry).await;
                retry = (retry * 2).min(LAST_RETRY);
            }
            opened => return opened,
        }
    }
}

/// `opening`, to be polled until it is done and no longer.
fn opening<T>(opening: impl Future<Output = Result<T, LaneError>> + 'static) -> Opening<T> {
    (Box::pin(opening) as BoxFuture<_>).fuse()
}

impl Session<SplitTransport> {
    /// Trade on `lanes` until the session ends or must recover.
    async fn trade_on(&mut self, lanes: &mut Lanes) -> Result<Infallible, SessionEnd> {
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
            let rearm = self.rearm_at();
            if rearm.is_some_and(|at| at <= Instant::now()) && self.start_dcp_refresh() {
                dcp.reset();
            }
            // Here, and not only as a timer fires below: whatever is ready
            // before a timer keeps it from being looked at.
            self.expire(lanes)?;
            self.flush_lanes(lanes)?;
            self.drop_overdue_openings()?;
            let orders = &self.orders;
            self.untimed.settle(&self.output, |id| {
                orders.is_queued(id) || lanes.is_flushing(id)
            });
            self.start_reads();
            let now = Instant::now();
            let pace = self.pace(lanes);
            let rearm = self.rearm_at().filter(|at| *at > now);
            let deadline = self.next_deadline(lanes);
            tokio::select! {
                biased;
                event = lanes.next(&mut self.commands) => self.on_event(lanes, event)?,
                Some((cloid, read)) = self.reads.next() => {
                    let result = self.orders.on_read(&cloid, &read, false, self.now());
                    self.report(result)?;
                }
                refreshed = &mut self.dcp_refresh => {
                    refreshed.map_err(disconnected)?;
                    self.armed.confirmed();
                }
                () = super::lease_renewed(self.config.dcp_lease.as_deref()),
                    if self.config.dcp_lease.is_some() => {}
                () = sleep_until(rearm.unwrap_or(now)), if rearm.is_some() => {}
                _ = ping.tick() => {
                    lanes.conns_mut().for_each(|conn| conn.want_ping(timing.pong_timeout));
                }
                _ = dcp.tick(), if self.config.dead_man_switch => {
                    self.start_dcp_refresh();
                }
                _ = watchdog.tick() => {
                    self.orders.tick(self.now());
                    self.log_pacing();
                    self.rotate(lanes)?;
                    let overtakes = self.orders.early_cancel_overtakes;
                    if let Some(summary) = self.transport.metrics.summary_if_due(overtakes) {
                        eprintln!("{summary}");
                    }
                }
                // `expire` acts on it.
                () = sleep_until(deadline.unwrap_or(now)), if deadline.is_some() => {}
                () = sleep(pace.unwrap_or_default()), if pace.is_some() => {}
            }
        }
    }

    fn on_event(&mut self, lanes: &mut Lanes, event: Event) -> Result<(), SessionEnd> {
        match event {
            Event::Lane(source, event) => self.on_lane_event(lanes, source, event)?,
            Event::Command(command) => {
                self.handle_command(command.ok_or(SessionEnd::Shutdown)?);
                while let Ok(more) = self.commands.try_recv() {
                    self.handle_command(more);
                }
            }
            Event::NewPush(Ok((conn, backlog))) => {
                // The old one may still bring what Bitget sent just before.
                let old = std::mem::replace(&mut lanes.push.conn, conn);
                let until = Instant::now() + self.timing.lanes.push_overlap;
                if let Some((older, _)) = lanes.push.draining.replace((old, until)) {
                    older.close_now();
                }
                lanes.push.renewal = Renewal::Waiting(Instant::now());
                eprintln!("{VENUE} push websocket rotated to a new connection");
                self.on_texts(backlog)?;
            }
            Event::NewPush(Err(LaneError::Lost(why))) => {
                eprintln!("{VENUE} push rotation connection lost ({why}); retrying later");
                let from = Instant::now() + self.timing.rotation_retry;
                lanes.push.renewal = Renewal::Waiting(from);
            }
            Event::NewSpare(lane, Ok(conn)) => {
                if let Some(up) = lanes.up_mut(lane) {
                    up.spare = Spare::Ready(conn);
                }
            }
            Event::NewSpare(lane, Err(LaneError::Lost(why))) => {
                self.lose_spare(lanes, lane, &why);
            }
            Event::Reopened(lane, Ok(conn)) => {
                eprintln!("{VENUE} {lane} websocket replaced");
                lanes.slot_mut(lane).state = LaneState::Up(UpLane::new(conn));
            }
            Event::NewPush(Err(error))
            | Event::NewSpare(_, Err(error))
            | Event::Reopened(_, Err(error)) => return Err(end(error)),
        }
        Ok(())
    }

    fn on_lane_event(
        &mut self,
        lanes: &mut Lanes,
        source: Source,
        event: LaneEvent,
    ) -> Result<(), SessionEnd> {
        let error = match event {
            LaneEvent::Text(text) => {
                let error = self.orders.on_lane_text(&text, self.now());
                self.report(error)?.map(LaneError::from)
            }
            LaneEvent::Lost(why) => Some(LaneError::Lost(why)),
            LaneEvent::Flushed(write) => {
                self.time(write);
                None
            }
            LaneEvent::Pong => {
                if let Source::Trade(lane) = source {
                    self.clear(lanes, lane);
                }
                None
            }
            LaneEvent::Other => None,
        };
        match (source, error) {
            (_, None) => Ok(()),
            // Its successor is subscribed already, whatever ends it.
            (Source::Draining, Some(_)) => {
                lanes.push.draining = None;
                Ok(())
            }
            (Source::Trade(lane), Some(LaneError::Lost(why))) => self.lose_lane(lanes, lane, &why),
            (Source::Spare(lane), Some(LaneError::Lost(why))) => {
                self.lose_spare(lanes, lane, &why);
                Ok(())
            }
            (_, Some(error)) => Err(end(error)),
        }
    }

    /// Account for the requests of a write that is over.
    fn time(&mut self, (taken, done): Settled) {
        for (start, ids) in &taken {
            self.untimed.sent(&self.output, ids, *start, done);
        }
    }

    /// When a connection counts as lost, turns suspect, or is no longer read,
    /// whichever is first.
    fn next_deadline(&self, lanes: &mut Lanes) -> Option<Instant> {
        let owed = lanes.conns_mut().filter_map(|conn| conn.deadline()).min();
        let overlap = lanes.push.draining.as_ref().map(|(_, until)| *until);
        let healthy = TRADE_LANES
            .into_iter()
            .filter(|lane| lanes.is_healthy(*lane));
        let silent = healthy.filter_map(|lane| {
            let since = self.orders.unanswered_since(lane)?;
            Some(self.epoch + Duration::from_millis(since) + self.timing.lanes.silence(lane))
        });
        owed.into_iter().chain(overlap).chain(silent).min()
    }

    /// Act on every deadline of [`Self::next_deadline`] that has passed.
    fn expire(&mut self, lanes: &mut Lanes) -> Result<(), SessionEnd> {
        let now = Instant::now();
        if let Some(why) = lanes.push.conn.overdue(now) {
            return Err(disconnected(format!("{VENUE} push websocket {why}")));
        }
        let is_over =
            |(conn, until): &mut (LaneConn, Instant)| *until <= now || conn.overdue(now).is_some();
        if let Some((old, _)) = lanes.push.draining.take_if(is_over) {
            old.close_now();
        }
        for lane in TRADE_LANES {
            let Some(up) = lanes.up_mut(lane) else {
                continue;
            };
            if let Some(why) = up.conn.overdue(now) {
                self.lose_lane(lanes, lane, &format!("{VENUE} {lane} websocket {why}"))?;
                continue;
            }
            if let Some(why) = up.spare.conn_mut().and_then(|conn| conn.overdue(now)) {
                self.lose_spare(lanes, lane, &why);
            }
            let silence = self.timing.lanes.silence(lane);
            let since = self.orders.unanswered_since(lane);
            let since = since.map(|since| self.epoch + Duration::from_millis(since));
            if lanes.is_healthy(lane) && since.is_some_and(|since| since + silence <= now) {
                self.suspect(lanes, lane);
            }
        }
        Ok(())
    }

    /// `lane` has been silent for too long: ask it for a pong.
    fn suspect(&mut self, lanes: &mut Lanes, lane: TradeLane) {
        let timing = self.timing.lanes;
        if let Some(up) = lanes.up_mut(lane) {
            up.health = Health::Suspect;
            up.conn.want_ping(timing.probe_pong);
        }
        let silence = timing.silence(lane).as_millis() as u64;
        self.orders.suspect_lane(lane, silence, self.now());
        let line = self.transport.metrics.suspect_probe(lane, Probe::Entered);
        eprintln!("{line}");
    }

    /// `lane` answered a ping: if it was suspect, it is the exchange that is
    /// slow.
    fn clear(&mut self, lanes: &mut Lanes, lane: TradeLane) {
        if let Some(up) = lanes.up_mut(lane)
            && up.health == Health::Suspect
        {
            up.health = Health::Healthy;
            let line = self.transport.metrics.suspect_probe(lane, Probe::PongOk);
            eprintln!("{line}");
        }
    }

    /// `lane` is lost: replace it while the other carries on. `Err` if that
    /// one is down too, or connections are lost too often: only a recovery of
    /// the whole session then knows where it stands.
    fn lose_lane(
        &mut self,
        lanes: &mut Lanes,
        lane: TradeLane,
        why: &str,
    ) -> Result<(), SessionEnd> {
        let now = Instant::now();
        lanes.slot_mut(lane).faults.push_back(now);
        for slot in [&mut lanes.primary, &mut lanes.urgent] {
            slot.faults.retain(|at| *at + FAULT_WINDOW > now);
        }
        let (own, all) = (
            lanes.slot(lane).faults.len(),
            lanes.primary.faults.len() + lanes.urgent.faults.len(),
        );
        if own > MAX_LANE_FAULTS || all > MAX_FAULTS {
            let why = format!("{why}; {all} trading connections lost within {FAULT_WINDOW:?}");
            return Err(disconnected(why));
        }
        if TRADE_LANES
            .iter()
            .all(|other| *other == lane || lanes.slot(*other).up().is_none())
        {
            let why = format!("{why}; no other trading connection");
            return Err(disconnected(why));
        }
        let reopened = opening(reopen_trade(self.config.clone(), self.timing.lanes));
        let state = &mut lanes.slot_mut(lane).state;
        let lost = std::mem::replace(state, LaneState::Down(reopened));
        if let LaneState::Up(mut up) = lost {
            if up.health == Health::Suspect {
                let line = self
                    .transport
                    .metrics
                    .suspect_probe(lane, Probe::PongTimeout);
                eprintln!("{line}");
            }
            if let Some(write) = up.conn.abandon_write() {
                self.time(write);
            }
        }
        let line = self.transport.metrics.lane_reconnect(lane, why);
        eprintln!("{line}");
        self.orders.lose_lane(lane, self.now());
        self.report(Ok(()))
    }

    /// The connection meant to replace `lane` was lost before it did.
    fn lose_spare(&mut self, lanes: &mut Lanes, lane: TradeLane, why: &str) {
        eprintln!("{VENUE} {lane} rotation connection lost ({why}); retrying later");
        if let Some(up) = lanes.up_mut(lane) {
            let from = Instant::now() + self.timing.rotation_retry;
            up.spare = Spare::Renewing(Renewal::Waiting(from));
        }
    }

    /// How old each connection grows before it is replaced: the push one
    /// younger than the primary one, and the urgent one older, by
    /// [`ROTATION_STAGGER`] or, where they are replaced often, a tenth.
    fn rotate_after(&self, lane: Option<TradeLane>) -> Duration {
        let after = self.timing.rotate_after;
        let stagger = ROTATION_STAGGER.min(after / 10);
        match lane {
            None => after - stagger,
            Some(TradeLane::Primary) => after,
            Some(TradeLane::Urgent) => after + stagger,
        }
    }

    /// Open the replacement of each connection that is old enough. One not
    /// replaced for much longer is given up for lost.
    fn rotate(&mut self, lanes: &mut Lanes) -> Result<(), SessionEnd> {
        let now = Instant::now();
        let (write, handshake) = (self.timing.lanes.write, self.timing.handshake);
        let (age, after) = (now - lanes.push.conn.opened, self.rotate_after(None));
        if age >= after + MAX_ROTATION_DEFER {
            let why = format!("{VENUE} push rotation deferred past {age:?}");
            return Err(disconnected(why));
        }
        if let Renewal::Waiting(from) = lanes.push.renewal
            && age >= after
            && now >= from
        {
            let conn = open_push(self.config.clone(), write, handshake);
            lanes.push.renewal = Renewal::Opening(opening(conn));
        }
        for lane in TRADE_LANES {
            let after = self.rotate_after(Some(lane));
            let Some(up) = lanes.up_mut(lane) else {
                continue;
            };
            let age = now - up.conn.opened;
            if age >= after + MAX_ROTATION_DEFER {
                let why = format!("{VENUE} {lane} rotation deferred past {age:?}");
                self.lose_lane(lanes, lane, &why)?;
            } else if let Spare::Renewing(Renewal::Waiting(from)) = up.spare
                && age >= after
                && now >= from
            {
                let conn = open_trade(self.config.clone(), write, handshake);
                up.spare = Spare::Renewing(Renewal::Opening(opening(conn)));
            }
        }
        Ok(())
    }

    /// Take the new connection of `lane` into use if one is open and the old
    /// one has nothing left to say.
    fn take_spare(&self, lanes: &mut Lanes, lane: TradeLane) {
        let Some(up) = lanes.up_mut(lane) else {
            return;
        };
        let is_idle = || self.orders.in_flight_on(lane) == 0;
        if !matches!(up.spare, Spare::Ready(_))
            || up.health == Health::Suspect
            || up.conn.is_blocked()
            || !is_idle()
        {
            return;
        }
        let waiting = Spare::Renewing(Renewal::Waiting(Instant::now()));
        if let Spare::Ready(conn) = std::mem::replace(&mut up.spare, waiting) {
            std::mem::replace(&mut up.conn, conn).close_now();
            eprintln!("{VENUE} {lane} websocket rotated to a new connection");
        }
    }

    /// Write every ping due and every queued request the pacing allows, each
    /// on its connection, waiting for none. If one is lost meanwhile, what it
    /// should have carried goes out on the other at once.
    fn flush_lanes(&mut self, lanes: &mut Lanes) -> Result<(), SessionEnd> {
        let mut writes = Vec::new();
        let pushed = lanes.push.conn.write_now(&mut writes, || None);
        pushed.map_err(|why| disconnected(format!("{VENUE} send failed: {why}")))?;
        if let Some((conn, _)) = &mut lanes.push.draining
            && conn.write_now(&mut writes, || None).is_err()
        {
            lanes.push.draining = None;
        }
        for lane in TRADE_LANES {
            self.take_spare(lanes, lane);
            let spare = lanes.up_mut(lane).and_then(|up| up.spare.conn_mut());
            if let Some(Err(why)) = spare.map(|conn| conn.write_now(&mut writes, || None)) {
                self.lose_spare(lanes, lane, &why);
            }
        }
        while let Some((lane, why)) = self.write_requests(lanes)? {
            self.lose_lane(lanes, lane, &format!("{VENUE} send failed: {why}"))?;
        }
        Ok(())
    }

    /// Write each trading connection's requests, until one is lost over it:
    /// that one, and why.
    fn write_requests(
        &mut self,
        lanes: &mut Lanes,
    ) -> Result<Option<(TradeLane, String)>, SessionEnd> {
        let is_primary_healthy = lanes.is_healthy(TradeLane::Primary);
        if !is_primary_healthy {
            let why = "Bitget primary connection unavailable";
            self.orders.reject_queued_ordinary(why, self.now());
            self.report(Ok(()))?;
        }
        self.rank_cancels();
        let target = lanes.urgent_target();
        for lane in TRADE_LANES {
            let duty = Duty {
                urgent: target == Some(lane),
                ordinary: lane == TradeLane::Primary && is_primary_healthy,
            };
            if let Some(up) = lanes.up_mut(lane) {
                let mut writes = Vec::new();
                let next = || self.next_frame_on(lane, duty);
                let written = up.conn.write_now(&mut writes, next);
                writes.into_iter().for_each(|write| self.time(write));
                if let Err(why) = written {
                    return Ok(Some((lane, why)));
                }
            }
        }
        Ok(None)
    }

    /// Take the next queued request `lane` carries, if it may be written now.
    fn next_frame_on(&mut self, lane: TradeLane, duty: Duty) -> Option<Frame> {
        if self.orders.in_flight.len() >= MAX_IN_FLIGHT {
            return None;
        }
        let (clock, now) = (self.epoch.elapsed(), self.now());
        if duty.urgent {
            let ready = self.orders.ready_cancels();
            if ready > 0 {
                return match self.pacer.cancel(ready, clock) {
                    PacerDecision::Defer { .. } | PacerDecision::Drop { .. } => None,
                    PacerDecision::Allow { orders } => {
                        self.orders.build_cancel_on(lane, orders, now)
                    }
                };
            }
            if self.orders.has_queued_reduce_only() {
                return match self.pacer.place(true, clock) {
                    PacerDecision::Defer { .. } | PacerDecision::Drop { .. } => None,
                    PacerDecision::Allow { .. } => {
                        let route = SubmitRoute::ReduceOnly(lane);
                        self.orders.build_submit_on(route, now)
                    }
                };
            }
        }
        if !duty.ordinary {
            return None;
        }
        let reduces = self.ordinary_may_go()?;
        match self.pacer.place(reduces, clock) {
            PacerDecision::Defer { .. } | PacerDecision::Drop { .. } => None,
            PacerDecision::Allow { .. } => {
                let allow_opening = !reduces;
                let route = SubmitRoute::Ordinary { allow_opening };
                self.orders.build_submit_on(route, now)
            }
        }
    }

    /// Whether a placement that is not reduce-only could be written, pacing
    /// aside, and if so whether it brings the position to zero.
    fn ordinary_may_go(&self) -> Option<bool> {
        let reduces = self.orders.next_ordinary_reduces()?;
        let has_room = self.orders.primary_places_in_flight() < MAX_PRIMARY_PLACE_IN_FLIGHT;
        (has_room && (reduces || !self.openings_locked())).then_some(reduces)
    }

    /// How long until the pacing lets the next request go, or drops one, if
    /// that is all it waits for.
    fn pace(&mut self, lanes: &Lanes) -> Option<Duration> {
        if !self.orders.has_queued_work() {
            return None;
        }
        let clock = self.epoch.elapsed();
        let takes_more = |lane: TradeLane| {
            let up = lanes.slot(lane).up();
            up.is_some_and(|up| !up.conn.is_blocked())
        };
        let urgent = if self.orders.ready_cancels() > 0 {
            Some(RequestClass::EscapeCancel)
        } else {
            let reduces = self.orders.has_queued_reduce_only();
            reduces.then_some(RequestClass::Reduce)
        };
        let urgent = urgent.filter(|_| lanes.urgent_target().is_some_and(takes_more));
        let primary = lanes.is_healthy(TradeLane::Primary) && takes_more(TradeLane::Primary);
        let ordinary = primary.then(|| self.ordinary_may_go()).flatten();
        let ordinary = ordinary.map(RequestClass::of_placement);
        let waiting = [urgent, ordinary].into_iter().flatten();
        let at = waiting.filter_map(|class| self.pacer.next_at(class, clock));
        let goes = at.min().map(|at| at.saturating_sub(clock));
        goes.into_iter().chain(self.next_drop_in(clock)).min()
    }
}
