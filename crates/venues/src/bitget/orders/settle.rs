//! Settling orders from REST reads: the watchdog's `order-info` and `fills`
//! lookups while trading, and the reads recovery makes after a reconnect.
//!
//! `order-info` answers one of four ways:
//! 1. Active: the order is accepted, missing fills are read, and a cancel
//!    the order manager still waits on is sent again. An order that already
//!    ended is fatal unless the answer is older than its ending.
//! 2. Ended: the order ends once its fills add up (reading them if short).
//! 3. Not found: an ended order is gone as expected; otherwise it is not
//!    believed for [`NOT_FOUND_GRACE_MS`] after the placement was sent, and
//!    then recovery reconciles the account.
//! 4. A failed read backs off; three in a row, or [`ESCALATE_MS`]
//!    unresolved, go to recovery.
//!
//! An order is unresolved from the first read the watchdog wants for it
//! until nothing about it is pending any more (no placement unanswered, no
//! cancel the order manager waits on, no ending short of its fills); a
//! cancel acknowledged again and again while the order stays open does not
//! restart that clock.

pub(crate) use super::events::OrderRow;
use super::events::{FillRow, FillSource, Origin, StateOutcome};
use super::{
    BACKOFF_MS, BitgetOrders, CancelState, ESCALATE_MS, MAX_QUERY_FAILURES, NOT_FOUND_GRACE_MS,
    Now, PUSH_TIMEOUT_MS, SENT_TIMEOUT_MS, Unanswered, Watch,
};
use crate::worker::VenueEvent;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueryKind {
    Info,
    Fills,
}

/// A REST read the watchdog wants for one order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct QueryRequest {
    pub(crate) client_oid: String,
    pub(crate) order_id: Option<String>,
    pub(crate) kind: QueryKind,
}

/// What a REST read returned.
#[derive(Debug)]
pub(crate) enum RestOutcome<T> {
    Found(T),
    /// Bitget's "order does not exist" (`25204`).
    NotFound,
    Failed(String),
}

/// Where one round of recovery left a tracked order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoveryStep {
    /// Ended and answered to the order manager.
    Settled,
    /// Read it again next round.
    Retry,
    /// Bitget still lists it open: cancel it again, then read it again.
    StillOpen,
}

fn backoff(watch: &mut Watch, now: Now) -> u64 {
    let delay = BACKOFF_MS[watch.attempt.min(BACKOFF_MS.len() - 1)];
    watch.attempt += 1;
    now.mono_ms + delay
}

impl Watch {
    /// Nothing is due or in flight.
    pub(crate) fn is_idle(&self) -> bool {
        self.info_due_ms.is_none() && self.fills_due_ms.is_none() && !self.in_flight
    }
}

impl BitgetOrders {
    /// The watchdog, once a second: look up what has gone unanswered (and
    /// stop waiting for its reply), retry cancels, and send what stays
    /// unresolved to recovery.
    pub(crate) fn tick(&mut self, now: Now) {
        let t = now.mono_ms;
        let mut escalate: Option<String> = None;
        let mut recancel = Vec::new();
        let mut lost = Vec::new();
        let pending_orders: std::collections::HashSet<String> = self
            .pending_fee_fills
            .values()
            .map(|pending| pending.client_oid.clone())
            .collect();
        for pending in self.pending_fee_fills.values() {
            if pending.since_ms + ESCALATE_MS <= t {
                escalate.get_or_insert_with(|| {
                    format!("Bitget fee of a fill of {} unresolved", pending.client_oid)
                });
            }
        }
        let orders = &self.orders;
        self.active.retain(|cloid| {
            orders
                .get(cloid)
                .is_some_and(|order| !order.terminal || !order.watch.is_idle())
        });
        for cloid in &self.active {
            let Some(order) = self.orders.get_mut(cloid) else {
                continue;
            };
            if order.terminal {
                continue;
            }
            let mut want_info = false;
            let mut want_fills = pending_orders.contains(&order.client_oid);
            if order.placing
                && order.placing_acked_at_ms.is_none()
                && order
                    .sent_at_ms
                    .is_some_and(|sent| sent + SENT_TIMEOUT_MS <= t)
            {
                want_info = true;
                lost.push((cloid.clone(), Unanswered::Placement));
            }
            if !order.accepted
                && order
                    .placing_acked_at_ms
                    .is_some_and(|acked| acked + PUSH_TIMEOUT_MS <= t)
            {
                want_info = true;
            }
            match order.cancel {
                CancelState::Sent { at_ms } if at_ms + SENT_TIMEOUT_MS <= t => {
                    want_info = true;
                    lost.push((cloid.clone(), Unanswered::Cancels));
                }
                CancelState::Acked { at_ms } if at_ms + PUSH_TIMEOUT_MS <= t => want_info = true,
                _ => {}
            }
            if let Some(ending) = order.ending {
                if order.filled_steps < ending.venue_filled_steps
                    && ending.since_ms + PUSH_TIMEOUT_MS <= t
                {
                    want_fills = true;
                }
            }
            if order.om_pending_fill
                && order
                    .om_pending_fill_since_ms
                    .is_some_and(|since| since + ESCALATE_MS <= t)
            {
                escalate.get_or_insert_with(|| {
                    format!(
                        "Bitget order {} cancel unresolved {} s after it filled",
                        order.client_oid,
                        ESCALATE_MS / 1_000
                    )
                });
            }
            if order.cancel_retry_due_ms.is_some_and(|due| due <= t) {
                recancel.push(order.client_oid.clone());
            }
            let unresolved = order.placing
                || (!order.accepted && order.placing_acked_at_ms.is_some())
                || order.om_cancel_pending
                || order.ending.is_some();
            let watch = &mut order.watch;
            if want_info || want_fills {
                watch.since_ms.get_or_insert(t);
                if want_info && !watch.in_flight {
                    watch.info_due_ms.get_or_insert(t);
                }
                if want_fills && !watch.in_flight {
                    watch.fills_due_ms.get_or_insert(t);
                }
            } else if watch.is_idle() && !unresolved {
                watch.since_ms = None;
                watch.attempt = 0;
            }
            if watch.since_ms.is_some_and(|since| since + ESCALATE_MS <= t) {
                escalate.get_or_insert_with(|| {
                    format!(
                        "Bitget order {} unresolved {} s",
                        order.client_oid,
                        ESCALATE_MS / 1_000
                    )
                });
            }
        }
        for (cloid, which) in lost {
            self.forget_requests(&cloid, which);
        }
        for cloid in recancel {
            self.requeue_cancel(&cloid, true);
        }
        if let Some(reason) = escalate {
            self.recover(reason);
        }
        self.prune(now);
    }

    /// Up to `max` REST reads now due, marked in flight. Only
    /// [`Self::active`] can have one, so the ended orders kept are not read.
    pub(crate) fn take_due_queries(&mut self, now: Now, max: usize) -> Vec<QueryRequest> {
        let mut due = Vec::new();
        for cloid in &self.active {
            if due.len() >= max {
                break;
            }
            let Some(order) = self.orders.get_mut(cloid) else {
                continue;
            };
            let watch = &mut order.watch;
            if watch.in_flight {
                continue;
            }
            let info = watch.info_due_ms.is_some_and(|at| at <= now.mono_ms);
            let fills = watch.fills_due_ms.is_some_and(|at| at <= now.mono_ms);
            let kind = if info || (fills && order.order_id.is_none()) {
                watch.info_due_ms = None;
                QueryKind::Info
            } else if fills {
                watch.fills_due_ms = None;
                QueryKind::Fills
            } else {
                continue;
            };
            watch.in_flight = true;
            due.push(QueryRequest {
                client_oid: order.client_oid.clone(),
                order_id: order.order_id.clone(),
                kind,
            });
        }
        due
    }

    fn query_failed(&mut self, cloid: &str, kind: QueryKind, error: &str, now: Now) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let watch = &mut order.watch;
        watch.failures += 1;
        let since = *watch.since_ms.get_or_insert(now.mono_ms);
        if watch.failures >= MAX_QUERY_FAILURES || since + ESCALATE_MS <= now.mono_ms {
            let reason = format!("Bitget read of order {cloid} keeps failing: {error}");
            self.recover(reason);
            return;
        }
        let at = backoff(watch, now);
        match kind {
            QueryKind::Info => watch.info_due_ms = Some(at),
            QueryKind::Fills => watch.fills_due_ms = Some(at),
        }
    }

    /// The answer to an `order-info` read.
    pub(crate) fn on_order_info(
        &mut self,
        cloid: &str,
        outcome: RestOutcome<OrderRow<'_>>,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get_mut(cloid) else {
            return Ok(());
        };
        order.watch.in_flight = false;
        match outcome {
            RestOutcome::NotFound => {
                if order.terminal {
                    order.watch = Watch::default();
                    return Ok(());
                }
                let sent = order.sent_at_ms.unwrap_or(now.mono_ms);
                if now.mono_ms.saturating_sub(sent) < NOT_FOUND_GRACE_MS {
                    let at = backoff(&mut order.watch, now);
                    order.watch.info_due_ms = Some(at);
                } else {
                    let reason = format!(
                        "Bitget has no order {cloid} {NOT_FOUND_GRACE_MS} ms after it was sent"
                    );
                    self.recover(reason);
                }
                Ok(())
            }
            RestOutcome::Failed(error) => {
                self.query_failed(cloid, QueryKind::Info, &error, now);
                Ok(())
            }
            RestOutcome::Found(row) => {
                order.watch.failures = 0;
                if row.client_oid.as_str() != Some(cloid) {
                    return Err(super::fatal(format!(
                        "Bitget order-info for {cloid} answered another order {:?}",
                        row.client_oid.as_str()
                    )));
                }
                self.apply_order_state(&row, Origin::Query, now, events)?;
                Ok(())
            }
        }
    }

    /// The answer to a `fills` read of one order.
    pub(crate) fn on_order_fills(
        &mut self,
        cloid: &str,
        outcome: RestOutcome<Vec<FillRow<'_>>>,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(order) = self.orders.get_mut(cloid) else {
            return Ok(());
        };
        order.watch.in_flight = false;
        let mut rows = match outcome {
            RestOutcome::Found(rows) => rows,
            RestOutcome::NotFound => Vec::new(),
            RestOutcome::Failed(error) => {
                self.query_failed(cloid, QueryKind::Fills, &error, now);
                return Ok(());
            }
        };
        order.watch.failures = 0;
        rows.sort_by_key(|row| row.time_ms().unwrap_or(0));
        for row in &rows {
            self.on_fill(row, FillSource::Rest, now, events)?;
        }
        let pending = self.pending_fee_steps(cloid);
        if let Some(order) = self.orders.get_mut(cloid) {
            let short = order
                .ending
                .is_some_and(|ending| order.filled_steps + pending < ending.venue_filled_steps);
            if !order.terminal && (pending > 0 || short) {
                let at = backoff(&mut order.watch, now);
                order.watch.fills_due_ms = Some(at);
            }
        }
        self.try_finish(cloid, now, events)
    }

    /// Orders recovery must settle: `(clientOid, orderId)` of each not ended.
    pub(crate) fn recovery_targets(&self) -> Vec<(String, Option<String>)> {
        self.open_orders()
            .map(|order| (order.client_oid.clone(), order.order_id.clone()))
            .collect()
    }

    /// Settle one order after a reconnect, every resting order having been
    /// cancelled once. An order Bitget still lists open is cancelled again;
    /// one it has no record of is not believed for [`NOT_FOUND_GRACE_MS`]
    /// after its placement was sent, accepted or not, like the watchdog's
    /// reads. Past that, an accepted order is fatal and one never accepted
    /// was not sent.
    pub(crate) fn settle_in_recovery(
        &mut self,
        cloid: &str,
        info: RestOutcome<OrderRow<'_>>,
        fills: Option<Vec<FillRow<'_>>>,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<RecoveryStep, ExecutionError> {
        let Some(order) = self.orders.get(cloid) else {
            return Ok(RecoveryStep::Settled);
        };
        if order.terminal {
            return Ok(RecoveryStep::Settled);
        }
        match info {
            RestOutcome::Failed(_) => return Ok(RecoveryStep::Retry),
            RestOutcome::NotFound => {
                // Not believed yet, accepted or not: Bitget's reads can lag.
                let sent = order.sent_at_ms.unwrap_or(0);
                if now.mono_ms.saturating_sub(sent) < NOT_FOUND_GRACE_MS {
                    return Ok(RecoveryStep::Retry);
                }
                let pending = self.pending_fee_steps(cloid);
                if order.accepted || order.filled_steps > 0 || pending > 0 {
                    return Err(super::fatal(format!(
                        "Bitget acknowledged order {} ({cloid}) vanished during recovery \
                         ({NOT_FOUND_GRACE_MS} ms after it was sent)",
                        order.internal_order_id
                    )));
                }
                // It never reached the book.
                events.push(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now.wall,
                    internal_order_id: order.internal_order_id.clone(),
                    reason: RejectReason::NotSent(
                        "Bitget order not found after reconnect".to_owned(),
                    ),
                    transaction_hash: None,
                }));
                self.end_order(cloid, now, None);
                return Ok(RecoveryStep::Settled);
            }
            RestOutcome::Found(row) => {
                let outcome = self.apply_order_state(&row, Origin::Recovery, now, events)?;
                if outcome == StateOutcome::StillActive {
                    return Ok(RecoveryStep::StillOpen);
                }
            }
        }
        if let Some(mut fills) = fills {
            fills.sort_by_key(|row| row.time_ms().unwrap_or(0));
            for row in &fills {
                self.on_fill(row, FillSource::Rest, now, events)?;
            }
        }
        self.try_finish(cloid, now, events)?;
        Ok(
            if self.orders.get(cloid).is_none_or(|order| order.terminal) {
                RecoveryStep::Settled
            } else {
                RecoveryStep::Retry
            },
        )
    }
}
