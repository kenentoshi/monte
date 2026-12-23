//! Recovering a lost Binance WebSocket connection:
//!
//! 1. Reconnect the WebSocket API (and re-subscribe `userDataStream.subscribe.signature`
//!    on Spot, or create a new listenKey + User Data Stream socket on USD-M Perp).
//! 2. Cancel every open order on the symbol over REST.
//! 3. Settle every tracked open order from REST order queries and trade history
//!    since session start, deduplicating fills by trade ID.
//! 4. Confirm the account's position (Perp) or base balance (Spot) matches the
//!    expected value from startup + fills. Any unexplained discrepancy is fatal.
//!
//! A session whose dead-man switch ran out goes through the same steps, whether
//! or not a socket was lost: Binance may have cancelled its orders. Only once
//! they pass may the switch be armed again.

use super::{Session, gate_revoked, open_sockets};
use crate::live_session::{
    Interrupt, balance_confirmed, drain_commands_during_recovery, position_confirmed,
    retry_until_or_shutdown, wait_poll_commands,
};
use crate::worker::now_timestamp_ns;
use monte_execution::ExecutionError;
use tokio::time::Instant;

impl Session {
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), Interrupt> {
        eprintln!("Binance: connection lost ({reason}); recovering");
        self.orders.clear_inflight();
        self.untimed.drain(&self.output);
        self.reject_queued_commands()?;

        let reconnect_deadline = Instant::now() + self.limits.reconnect;
        let _ = self.rest.sync_server_time().await;
        let category = self.category;
        let ws_api_url = self.ws_api_url.clone();
        let usdm_user_stream_url = self.usdm_user_stream_url.clone();
        let rest = &self.rest;
        let signer = &self.orders.signer;
        let (ws_api, user_stream) = retry_until_or_shutdown(
            reconnect_deadline,
            "Binance reconnect",
            &mut self.commands,
            &self.output,
            "Binance",
            || async {
                open_sockets(
                    category,
                    &ws_api_url,
                    usdm_user_stream_url.as_deref(),
                    rest,
                    signer,
                )
                .await
            },
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!("Binance reconnect failed: {e}")))
        })?;

        self.ws_api = ws_api;
        self.user_stream = user_stream;
        let now = Instant::now();
        self.last_ws_api_frame = now;
        self.last_user_stream_frame = now;

        let settle_deadline = Instant::now() + self.limits.settle;

        // A switch that runs out only after this cancel-all is not settled by
        // it: the session comes back here for that.
        self.check_not_revoked()?;
        let ran_out = self.gate.as_ref().is_some_and(|gate| gate.expired());

        // Cancel all open orders on the symbol so nothing rests unmanaged.
        let rest = &self.rest;
        retry_until_or_shutdown(
            settle_deadline,
            "Binance recovery cancel-all",
            &mut self.commands,
            &self.output,
            "Binance",
            || async { rest.cancel_all_open_orders().await },
        )
        .await
        .ok_or(Interrupt::Shutdown)?
        .map_err(|e| {
            Interrupt::Failed(ExecutionError::new(format!(
                "Binance recovery cancel-all failed: {e}"
            )))
        })?;

        // Poll order statuses and trade history until every tracked order is
        // terminal and the account position/balance matches.
        loop {
            self.reject_queued_commands()?;
            self.check_not_revoked()?;
            let now_ns = now_timestamp_ns();

            let open = self.orders.open_order_client_ids();
            let mut queried = Vec::with_capacity(open.len());
            let mut all_queries_ok = true;
            for (internal_id, cloid, _) in &open {
                match self.rest.query_order(cloid).await {
                    Ok(status) => {
                        let settle_as = match &status {
                            Some(s) => {
                                let (settle_as, events) =
                                    self.orders.resolve_rest_status(internal_id, s, now_ns);
                                if !events.is_empty() {
                                    self.output.emit_all(events);
                                }
                                settle_as
                            }
                            None => internal_id.clone(),
                        };
                        queried.push((settle_as, status));
                    }
                    Err(error) => {
                        all_queries_ok = false;
                        if Instant::now() >= settle_deadline {
                            return Err(Interrupt::Failed(ExecutionError::new(format!(
                                "Binance recovery order query failed: {error}"
                            ))));
                        }
                    }
                }
            }

            // Settle trades only when every open order's `orderId` was
            // resolved, so a transient `query_order` failure never causes
            // `settle_trades` to treat one of our own fills as foreign.
            if all_queries_ok {
                let from_id = self
                    .orders
                    .last_trade_id()
                    .and_then(|id| id.checked_add(1));
                match self.rest.user_trades(self.session_start_ms, from_id).await {
                    Ok(trades) => {
                        let events = self
                            .orders
                            .settle_trades(&trades, now_ns)
                            .map_err(Interrupt::Failed)?;
                        if !events.is_empty() {
                            self.output.emit_all(events);
                        }
                    }
                    Err(error) => {
                        if Instant::now() >= settle_deadline {
                            return Err(Interrupt::Failed(ExecutionError::new(format!(
                                "Binance recovery trade history failed: {error}"
                            ))));
                        }
                    }
                }
            }

            for (internal_id, status) in &queried {
                let events = self
                    .orders
                    .settle_order(internal_id, status.as_ref(), now_ns);
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
            }

            let past_deadline = Instant::now() >= settle_deadline;
            if !self.orders.has_open_orders() {
                let confirmed = match self.category {
                    crate::binance::Category::Perp => {
                        let read = self.rest.read_perp_position(&self.orders.units).await;
                        let expected = self.orders.expected_perp_position_steps();
                        let units = &self.orders.units;
                        position_confirmed("Binance", read, expected, past_deadline, |steps| {
                            units.signed_qty_to_string(steps)
                        })
                        .map_err(Interrupt::Failed)?
                    }
                    crate::binance::Category::Spot => {
                        let expected = self.orders.expected_spot_base_balance();
                        let tolerance = self.orders.units.step_size() * 0.25;
                        let read = self.rest.read_spot_base_balance(&self.orders.base).await;
                        balance_confirmed(
                            "Binance spot",
                            &self.orders.base,
                            read,
                            expected,
                            tolerance,
                            past_deadline,
                        )
                        .map_err(Interrupt::Failed)?
                    }
                };
                if confirmed && (!ran_out || self.book_is_empty(past_deadline).await?) {
                    // Refuse anything queued during the final position/balance read
                    // so stale pre-recovery orders never enter `trade()`.
                    self.reject_queued_commands()?;
                    if ran_out && let Some(gate) = &self.gate {
                        gate.reconciled();
                    }
                    eprintln!("Binance: connection recovered");
                    return Ok(());
                }
            } else if past_deadline {
                return Err(Interrupt::Failed(ExecutionError::new(
                    "Binance recovery timed out with orders still open",
                )));
            }

            wait_poll_commands(self.limits.poll, &mut self.commands, &self.output, "Binance")
                .await?;
        }
    }

    /// Whether Binance lists no open order on the market. Fails if it still
    /// does, or does not say, past the deadline.
    async fn book_is_empty(&self, past_deadline: bool) -> Result<bool, Interrupt> {
        match self.rest.open_order_count().await {
            Ok(0) => Ok(true),
            open if past_deadline => Err(Interrupt::Failed(ExecutionError::new(format!(
                "Binance recovery found the book not known to be empty: {open:?}"
            )))),
            _ => Ok(false),
        }
    }

    /// Fail once another instance may own the market, whose orders a
    /// cancel-all would take down.
    fn check_not_revoked(&self) -> Result<(), Interrupt> {
        match self.gate.as_ref().and_then(|gate| gate.revoked()) {
            Some(because) => Err(Interrupt::Failed(gate_revoked(&because))),
            None => Ok(()),
        }
    }

    /// Reject and time any commands queued while disconnected so no action
    /// record is ever left untimed, and return `Interrupt::Shutdown` if the
    /// strategy has dropped the venue.
    fn reject_queued_commands(&mut self) -> Result<(), Interrupt> {
        if drain_commands_during_recovery(&mut self.commands, &self.output, "Binance") {
            Err(Interrupt::Shutdown)
        } else {
            Ok(())
        }
    }
}
