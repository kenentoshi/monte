//! Recovering a lost private websocket, and the sweeps that end a session.
//!
//! Recovery, bounded by [`RecoveryLimits`](crate::live_session::RecoveryLimits):
//! 1. Drop the rotation's second connection and any draining one, refuse
//!    every unwritten request as `NotSent`, and time them.
//! 2. Reconnect, log in, and subscribe, refusing strategy requests meanwhile.
//! 3. Cancel everything on the contract with `cancel-symbol-order` (each
//!    order's line read, rate limits backed off), then read `unfilled-orders`
//!    to the last page and cancel whatever is left over `cancel-batch` and
//!    `cancel-order` until Bitget lists none. Orders that cannot be cleared in
//!    time are fatal, and the dead-man switch stays armed.
//! 4. Settle every tracked order from `order-info` and its `fills`, including
//!    fills still waiting for their fee, cancelling again over REST any order
//!    Bitget still lists open (one that reached the book after the sweep),
//!    and confirm the position matches the fills.
//! 5. Arm the dead-man switch again, backing off its rate limit (one call a
//!    second) and transport failures until the settle deadline. While the
//!    engine's lease on the switch has expired it is left alone, and opening
//!    placements wait for it.
//!
//! What asked for this recovery is cleared when it starts; anything the new
//! connection reports while it runs asks for the next one.

use super::rest::{CancelLine, OpenOrder, Retry, with_backoff};
use super::{Conn, DEAD_MAN_SWITCH_SECS, Session, VENUE, lease_term, open_session};
use crate::bitget::BitgetDeadManSwitch;
use crate::bitget::dcp_lease::ArmedTerm;
use crate::bitget::orders::{RecoveryStep, RestOutcome};
use crate::live_session::{
    SessionEnd, disconnected, drain_commands_during_recovery, fatal as session_fatal,
    position_confirmed, read_frame, reject_command_during_recovery, retry_until_or_shutdown,
    send_text,
};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use monte_execution::{ExecutionError, FatalKind};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

/// How long a shutdown waits for its websocket cancels before sweeping.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(2);
const REST_CATEGORY: &str = "USDT-FUTURES";

/// Recovery ran out of time or tries on a connection that came back.
fn fatal_connected(message: String) -> SessionEnd {
    SessionEnd::Fatal {
        error: ExecutionError::fatal(FatalKind::Transport, message),
        connected: true,
    }
}

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        eprintln!("{VENUE} connection lost ({reason}); recovering");
        // This recovery settles whatever asked for it.
        let _ = self.orders.take_needs_recovery();
        // Nothing reads these during recovery; REST settles what they carried.
        self.pending_rotation = None;
        self.draining = None;
        self.rotation_connect = None;
        self.rotation_retry_at = None;
        self.queries = FuturesUnordered::new();
        if let Some(refresh) = self.dcp_refresh.take() {
            let _ = refresh.await;
        }
        let now = self.now();
        let events = self.orders.clear_on_disconnect(now);
        if !events.is_empty() {
            self.output.emit_all(events);
        }
        self.untimed.drain(&self.output);

        let deadline = Instant::now() + self.limits.reconnect;
        let url = self.ws_url.clone();
        let credentials = self.credentials.clone();
        let (socket, backlog) = retry_until_or_shutdown(
            deadline,
            "Bitget reconnect",
            &mut self.commands,
            &self.output,
            VENUE,
            async || open_session(&url, &credentials).await,
        )
        .await
        .ok_or(SessionEnd::Shutdown)?
        .map_err(|error| {
            session_fatal(ExecutionError::fatal(
                FatalKind::Transport,
                format!("{VENUE} reconnect failed: {error}"),
            ))
        })?;
        self.live = Conn::new(socket, Instant::now());
        self.take_backlog(backlog)?;
        self.reject_ready_commands()?;

        let settle_deadline = Instant::now() + self.limits.settle;
        self.sweep(settle_deadline).await.map_err(fatal_connected)?;
        self.settle_tracked(settle_deadline).await?;
        self.confirm_position(settle_deadline).await?;
        if self.dcp == BitgetDeadManSwitch::Required {
            let rest = self.rest.clone();
            let lease = self.lease.clone();
            let term = with_backoff(
                settle_deadline,
                "countdown-cancel-all",
                Retry::Transient,
                async || {
                    // Before every attempt: the engine can stall during one.
                    let Some(term) = lease_term(lease.as_deref()) else {
                        return Ok(None);
                    };
                    rest.countdown_cancel_all(DEAD_MAN_SWITCH_SECS).await?;
                    Ok(Some(term))
                },
            )
            .await
            .map_err(|error| {
                fatal_connected(format!(
                    "{VENUE} could not arm the dead-man switch again after recovery: {error}"
                ))
            })?;
            self.armed = ArmedTerm::confirmed_in(term);
        }
        self.reject_ready_commands()?;
        eprintln!("{VENUE} recovered");
        Ok(())
    }

    fn reject_ready_commands(&mut self) -> Result<(), SessionEnd> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, VENUE) {
            Err(SessionEnd::Shutdown)
        } else {
            Ok(())
        }
    }

    /// Wait between recovery reads while reading the websocket (pushes
    /// are applied; fills count once) and refusing strategy requests.
    async fn wait_poll(&mut self) -> Result<(), SessionEnd> {
        let wake = sleep(self.limits.poll);
        tokio::pin!(wake);
        loop {
            tokio::select! {
                biased;
                _ = &mut wake => return Ok(()),
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Err(SessionEnd::Shutdown);
                    };
                    reject_command_during_recovery(command, &self.output, VENUE);
                }
                frame = self.live.socket.next() => {
                    match read_frame(&mut self.live.socket, frame, VENUE).await {
                        Ok(Some(text)) => {
                            if !self.live.saw(Some(text.as_str())) {
                                self.on_text(&text)?;
                            }
                        }
                        Ok(None) => {
                            self.live.saw(None);
                        }
                        Err(reason) => return Err(disconnected(reason)),
                    }
                }
            }
        }
    }

    /// Cancel every order resting on the contract over REST and confirm
    /// Bitget lists none; `Err` if some remain at `deadline`.
    pub(super) async fn sweep(&mut self, deadline: Instant) -> Result<(), String> {
        let symbol = self.orders.units().symbol().to_owned();
        let rest = self.rest.clone();
        match with_backoff(
            deadline,
            "cancel-symbol-order",
            Retry::RateLimits,
            async || rest.cancel_symbol_order(&symbol).await,
        )
        .await
        {
            Ok(lines) => {
                for line in lines {
                    if let CancelLine::Refused {
                        order_id,
                        client_oid,
                        code,
                        msg,
                    } = line
                    {
                        eprintln!(
                            "{VENUE} cancel-symbol-order refused {order_id} ({client_oid}): {code} {msg}"
                        );
                    }
                }
            }
            Err(error) => eprintln!("{VENUE} cancel-symbol-order failed: {error}"),
        }
        loop {
            let open = with_backoff(deadline, "unfilled-orders", Retry::RateLimits, async || {
                rest.unfilled_orders(REST_CATEGORY, Some(&symbol)).await
            })
            .await;
            match open {
                Ok(open) if open.is_empty() => return Ok(()),
                Ok(open) => {
                    if Instant::now() >= deadline {
                        return Err(format!(
                            "{} orders still rest on {symbol}: {open:?}",
                            open.len()
                        ));
                    }
                    if let Err(error) = rest.cancel_orders(&symbol, &open, deadline).await {
                        eprintln!("{VENUE} sweep cancel failed: {error}");
                    }
                }
                Err(error) if Instant::now() >= deadline => {
                    return Err(format!("cannot read the open orders on {symbol}: {error}"));
                }
                Err(error) => eprintln!("{VENUE} open orders read failed: {error}"),
            }
            sleep(self.limits.poll).await;
        }
    }

    /// Cancel our own orders, by ID, and nothing else on the contract.
    pub(super) async fn cancel_own_orders(&mut self, deadline: Instant) {
        let symbol = self.orders.units().symbol().to_owned();
        let own: Vec<OpenOrder> = self
            .orders
            .open_orders()
            .filter(|order| order.sent_at_ms.is_some())
            .map(|order| OpenOrder {
                category: REST_CATEGORY.to_owned(),
                symbol: symbol.clone(),
                order_id: order.order_id.clone().unwrap_or_default(),
                client_oid: order.client_oid.clone(),
            })
            .collect();
        if own.is_empty() {
            return;
        }
        if let Err(error) = self.rest.cancel_orders(&symbol, &own, deadline).await {
            eprintln!("{VENUE}: WARNING: could not cancel our own orders: {error}");
        }
    }

    /// Settle every order the session still tracks from REST, cancelling
    /// again each round whatever Bitget still lists open.
    async fn settle_tracked(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        let symbol = self.orders.units().symbol().to_owned();
        loop {
            self.reject_ready_commands()?;
            let targets = self.orders.recovery_targets();
            if targets.is_empty() {
                return Ok(());
            }
            let mut settled = true;
            let mut still_open = Vec::new();
            for (client_oid, known_order_id) in targets {
                let info = self.rest.order_info(&client_oid).await;
                let order_id = match &info {
                    RestOutcome::Found(row) => {
                        row.order_id.as_str().map(str::to_owned).or(known_order_id)
                    }
                    _ => known_order_id,
                };
                let fills = match &order_id {
                    Some(order_id) => match self.rest.fills(order_id).await {
                        RestOutcome::Found(rows) => Some(rows),
                        RestOutcome::NotFound => Some(Vec::new()),
                        RestOutcome::Failed(error) => {
                            eprintln!(
                                "{VENUE} recovery fills read of {client_oid} failed: {error}"
                            );
                            settled = false;
                            continue;
                        }
                    },
                    None => None,
                };
                let mut events = Vec::new();
                let now = self.now();
                let result =
                    self.orders
                        .settle_in_recovery(&client_oid, info, fills, now, &mut events);
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
                match result {
                    Ok(RecoveryStep::Settled) => {}
                    Ok(RecoveryStep::Retry) => settled = false,
                    Ok(RecoveryStep::StillOpen) => {
                        settled = false;
                        still_open.push(OpenOrder {
                            category: REST_CATEGORY.to_owned(),
                            symbol: symbol.clone(),
                            order_id: order_id.unwrap_or_default(),
                            client_oid,
                        });
                    }
                    Err(error) => {
                        return Err(SessionEnd::Fatal {
                            error,
                            connected: true,
                        });
                    }
                }
            }
            if settled {
                return Ok(());
            }
            if !still_open.is_empty() {
                // On the book after the sweep (a placement written just
                // before the connection dropped): cancel it again.
                if let Err(error) = self
                    .rest
                    .cancel_orders(&symbol, &still_open, deadline)
                    .await
                {
                    eprintln!("{VENUE} recovery cancel failed: {error}");
                }
            }
            if Instant::now() >= deadline {
                return Err(fatal_connected(format!(
                    "{VENUE} recovery timed out settling {} orders",
                    self.orders.recovery_targets().len()
                )));
            }
            self.wait_poll().await?;
        }
    }

    async fn confirm_position(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        let expected = self.orders.position_steps();
        let units = self.orders.units().clone();
        loop {
            self.reject_ready_commands()?;
            let read = self.rest.position_steps(&units).await.map_err(String::from);
            let past_deadline = Instant::now() >= deadline;
            match position_confirmed(VENUE, read, expected, past_deadline, |steps| {
                units.signed_steps_to_base(steps).to_string()
            }) {
                Ok(true) => return Ok(()),
                Ok(false) => self.wait_poll().await?,
                Err(error) => {
                    return Err(SessionEnd::Fatal {
                        error,
                        connected: true,
                    });
                }
            }
        }
    }

    /// A shutdown's cancels: `batch-cancel` frames over the websocket, a
    /// short wait for them, then the REST sweep. `true` once Bitget lists no
    /// order on the contract.
    pub(super) async fn shutdown_cancels(&mut self) -> bool {
        if self.orders.has_open_orders() {
            let now = self.now();
            for frame in self.orders.cancel_all_frames(now) {
                if let Err(error) = send_text(&mut self.live.socket, frame.text).await {
                    eprintln!("{VENUE} shutdown cancel send failed: {error}");
                    break;
                }
            }
            let until = Instant::now() + SHUTDOWN_WAIT;
            while self.orders.has_open_orders() {
                let left = until.saturating_duration_since(Instant::now());
                let Ok(frame) = timeout(left, self.live.socket.next()).await else {
                    break;
                };
                match read_frame(&mut self.live.socket, frame, VENUE).await {
                    Ok(Some(text)) => {
                        if !self.live.saw(Some(text.as_str())) && self.on_text(&text).is_err() {
                            break;
                        }
                    }
                    Ok(None) => {}
                    Err(_) => break,
                }
            }
        }
        let deadline = Instant::now() + self.limits.settle;
        match self.sweep(deadline).await {
            Ok(()) => true,
            Err(error) => {
                eprintln!(
                    "{VENUE}: WARNING: shutdown could not confirm no orders rest ({error}); \
                     the dead-man switch stays armed"
                );
                false
            }
        }
    }
}
