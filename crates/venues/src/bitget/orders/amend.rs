//! A modify of a resting order, from the strategy's replace to the state row
//! that tells its outcome.
//!
//! Bitget changes the order in place: `clientOid` and `orderId` stay, and
//! `qty` counts what was filled before. The order manager holds two orders,
//! the parent and the child, so applying a modify makes the `clientOid` stand
//! for the child ([`BitgetOrders::switch`]), once.
//!
//! The answer to `modify-order` only says that the request was taken: one whose
//! price would cross is refused after it, and the order rests on unchanged. A
//! modify therefore applied when a state row shows its price and size, or a
//! fill the parent could not have had, and was refused when Bitget refuses the
//! request or two REST reads begun after the answer still show the order as it
//! was. `updatedTime` tells neither, since a partial fill moves it too. A modify
//! is never sent twice.
//!
//! A fill that comes once the child is there is the child's, though it may have
//! traded before: right because a modify only keeps the price or moves it
//! toward the other side, so what traded at the old price is within the new
//! one. One that moves it away is not sent: the order is cancelled instead.

use super::{
    BitgetOrders, Checked, Frame, InFlight, InFlightEntry, Now, Order, PUSH_TIMEOUT_MS,
    SENT_TIMEOUT_MS, Tif, TradeLane, cancel_accepted, rejected,
};
use crate::worker::Stamp;
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId};
use monte_execution::{
    ExecutionError, OrderEvent, RejectReason, ReplaceOrderRequest, Replacement, SubmitOrderRequest,
};
use std::fmt;

/// Reads that show the order as it was are this far apart at least, to count
/// as two.
const REFUSAL_READS_APART_MS: u64 = 500;
/// How much worse than its limit a fill may be, relatively. The order manager
/// allows a passive fill 1e-5; a little less here, so that rounding never makes
/// it refuse a fill this let pass.
const FILL_PRICE_TOLERANCE: f64 = 0.99e-5;

/// A modify taken from the strategy and not written yet.
pub(super) struct QueuedAmend {
    pub(super) child: InternalOrderId,
    target_total_steps: u64,
    target_px_ticks: u64,
    pub(super) queued_at_ms: u64,
}

/// One modify as it was written. Never changed after.
pub(super) struct AmendGroup {
    root: InternalOrderId,
    parent: InternalOrderId,
    child: InternalOrderId,
    client_oid: String,
    request_id: String,
    /// How often its connection had been lost by then.
    conn_epoch: u32,
    lane: TradeLane,
    cum_at_encode_steps: u64,
    orig_total_steps: u64,
    /// The `qty` asked for: what was filled then, and what is to rest.
    target_total_steps: u64,
    orig_px_ticks: u64,
    target_px_ticks: u64,
    reduce_only: bool,
}

impl AmendGroup {
    fn original(&self) -> Terms {
        (self.orig_px_ticks, self.orig_total_steps)
    }

    fn target(&self) -> Terms {
        (self.target_px_ticks, self.target_total_steps)
    }

    fn replacement(&self) -> Replacement {
        Replacement {
            parent: self.parent.clone(),
            child: self.child.clone(),
        }
    }
}

impl fmt::Display for AmendGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = if self.reduce_only { " reduce-only" } else { "" };
        write!(
            f,
            "modify {} of{kind} order {} ({}, first {}) to {} on {} connection {}, \
             {} ticks x {} steps to {} x {} with {} filled",
            self.request_id,
            self.parent,
            self.client_oid,
            self.root,
            self.child,
            self.lane,
            self.conn_epoch,
            self.orig_px_ticks,
            self.orig_total_steps,
            self.target_px_ticks,
            self.target_total_steps,
            self.cum_at_encode_steps,
        )
    }
}

/// Times are monotonic milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AmendPhase {
    Sent,
    /// Bitget took the request, which says nothing of its outcome.
    Acked {
        at: u64,
    },
    /// It applied, and no row has said when.
    Applied,
    /// It did not: the parent rests on.
    Rejected,
    /// Being read back, with this many reads showing the order as it was.
    Unknown {
        since: u64,
        reads: u32,
    },
    /// Nothing more to learn of it.
    Closed,
}

/// The last modify of an order. Whether the order is being cancelled is
/// [`Order::cancel`]'s to say.
pub(super) struct AmendInFlight {
    group: AmendGroup,
    phase: AmendPhase,
    sent_ms: u64,
    acked_ms: Option<u64>,
    /// When the first read that showed the order as it was began.
    first_original_read_ms: Option<u64>,
    /// The strategy cancelled the child.
    child_cancelled: bool,
}

impl AmendInFlight {
    fn is_open(&self) -> bool {
        matches!(
            self.phase,
            AmendPhase::Sent | AmendPhase::Acked { .. } | AmendPhase::Unknown { .. }
        )
    }
}

/// A price in ticks and a total size in steps.
type Terms = (u64, u64);

/// What a state row says of an order's modify.
#[derive(Clone, Copy)]
pub(super) struct AmendRow {
    /// `None` when the row lacks either.
    pub(super) terms: Option<Terms>,
    pub(super) updated_ms: Option<u64>,
    /// The order still rests.
    pub(super) active: bool,
    pub(super) filled_steps: u64,
    pub(super) from_rest: bool,
}

/// Why a replace is not queued.
enum Refusal {
    /// The parent rests on.
    Kept(RejectReason),
    /// The parent is gone, or going.
    ParentGone,
    /// Cancel the parent instead.
    CancelParent,
}

impl Order {
    fn open_amend(&self) -> Option<&AmendInFlight> {
        self.amend.as_ref().filter(|amend| amend.is_open())
    }

    /// A modify is written and its outcome not known.
    pub(super) fn is_amending(&self) -> bool {
        self.open_amend().is_some()
    }

    /// Since when its modify is being read back.
    pub(super) fn amend_doubted_ms(&self) -> Option<u64> {
        match self.amend.as_ref()?.phase {
            AmendPhase::Unknown { since, .. } => Some(since),
            _ => None,
        }
    }

    /// Its modify went without an answer, or without a push, for too long.
    pub(super) fn is_amend_overdue(&self, now: Now) -> bool {
        self.amend.as_ref().is_some_and(|amend| match amend.phase {
            AmendPhase::Sent => amend.sent_ms + SENT_TIMEOUT_MS <= now.mono_ms,
            AmendPhase::Acked { at } => at + PUSH_TIMEOUT_MS <= now.mono_ms,
            _ => false,
        })
    }

    /// The new order of a modify not settled yet.
    pub(super) fn pending_child(&self) -> Option<&InternalOrderId> {
        let queued = self.queued_amend.as_ref().map(|amend| &amend.child);
        let sent = self.open_amend().map(|amend| &amend.group.child);
        self.child_gone.as_ref().or(queued).or(sent)
    }

    /// The strategy cancels `id`, one of the orders this stands for.
    pub(super) fn note_cancel(&mut self, id: &InternalOrderId) {
        if *id == self.internal_order_id {
            self.cancel_named_parent = false;
        } else if self.pending_child() == Some(id) {
            self.note_cancel_of_all();
        }
    }

    /// Every order this stands for is being cancelled.
    pub(super) fn note_cancel_of_all(&mut self) {
        self.cancel_named_parent = false;
        if let Some(amend) = self.amend.as_mut().filter(|amend| amend.is_open()) {
            amend.child_cancelled = true;
        }
    }

    /// The most Bitget can fill of it: either size, while a modify is open.
    pub(super) fn fill_limit_steps(&self) -> u64 {
        let target = self
            .open_amend()
            .map_or(0, |amend| amend.group.target_total_steps);
        self.quantity_steps.max(target)
    }

    /// The fills known of it, booked or not.
    fn known_steps(&self) -> u64 {
        self.counted_steps().max(self.reported_steps)
    }
}

impl BitgetOrders {
    /// Take a strategy replace: queue it, or answer it at once.
    pub(crate) fn replace(&mut self, request: ReplaceOrderRequest, now: Now) {
        self.now = now;
        let at = Stamp::Local(now.wall);
        let replacement = request.replacement();
        let Err(refusal) = self.try_replace(&replacement, &request.submit) else {
            return;
        };
        if let Refusal::Kept(reason) = refusal {
            let events = replacement.rejected(at.timestamp(), reason, None);
            self.events.extend(events.map(|event| at.event(event)));
            return;
        }
        let gone = replacement.parent_gone(at.timestamp(), None);
        self.events.push(at.event(gone));
        let cloid = self.by_internal.get(&replacement.parent).cloned();
        if let Some(cloid) = cloid
            && let Some(order) = self.orders.get_mut(&cloid)
        {
            // The manager holds the parent cancelling.
            order.om_cancel_pending = true;
            order.cancel_named_parent = false;
            if matches!(refusal, Refusal::CancelParent) {
                self.requeue_cancel(&cloid, false);
            }
        }
    }

    fn try_replace(
        &mut self,
        replacement: &Replacement,
        submit: &SubmitOrderRequest,
    ) -> Result<(), Refusal> {
        let invalid = |text: &str| Err(Refusal::Kept(RejectReason::InvalidOrder(text.to_owned())));
        let not_live = |text: &str| Err(Refusal::Kept(RejectReason::OrderNotLive(text.to_owned())));
        let cloid = self.by_internal.get(&replacement.parent);
        let Some(cloid) = cloid.cloned() else {
            return not_live("Bitget order not found for modify");
        };
        let Some(order) = self.orders.get(&cloid) else {
            return not_live("Bitget order not found for modify");
        };
        let filled = order.known_steps() >= order.quantity_steps;
        if order.terminal || order.ending.is_some() || order.om_cancel_pending || filled {
            return Err(Refusal::ParentGone);
        }
        if submit.instrument != self.instrument || submit.side != order.side {
            return invalid("a modify keeps the contract and the side");
        }
        if self.by_internal.contains_key(&replacement.child) {
            return invalid("duplicate order id for the new order of a modify");
        }
        let limit =
            (submit.order_type, submit.time_in_force) == (OrderType::Limit, TimeInForce::Gtc);
        if !limit || order.tif == Tif::Ioc || submit.post_only != (order.tif == Tif::PostOnly) {
            return invalid("a modify keeps the order type, which cannot be IOC");
        }
        if order.reduce_only || submit.reduce_only {
            return invalid("a Bitget reduce-only order is not modified");
        }
        if !order.accepted || order.om_pending_fill_ms.is_some() {
            return not_live("the Bitget order to modify is not resting");
        }
        if order.queued_amend.is_some() || order.is_amending() {
            return not_live("the Bitget order has a modify in flight");
        }
        let checked = self.units.check_order(submit.price, submit.quantity);
        let (ticks, _, steps, _) = checked.map_err(Refusal::Kept)?;
        let away = match order.side {
            Side::Buy => ticks < order.price_ticks,
            Side::Sell => ticks > order.price_ticks,
        };
        if away {
            return Err(Refusal::CancelParent);
        }
        let target = (ticks, order.filled_steps + steps);
        if target == (order.price_ticks, order.quantity_steps) {
            return Err(Refusal::Kept(RejectReason::BatchRolledBack));
        }
        // A late row of the state before the last modify would pass for this
        // one's: wait until a row has dated that.
        let undated = order.amend.as_ref();
        let undated = undated.filter(|amend| amend.phase == AmendPhase::Applied);
        if undated.is_some_and(|amend| amend.group.original() == target) {
            return not_live("the Bitget order's last modify is not confirmed yet");
        }
        if self.is_side_doubted(submit.side) {
            let reason = "a Bitget modify on the same side is being read back".to_owned();
            return Err(Refusal::Kept(RejectReason::NotSent(reason)));
        }
        let Some(order) = self.orders.get_mut(&cloid) else {
            return Ok(());
        };
        order.queued_amend = Some(QueuedAmend {
            child: replacement.child.clone(),
            target_total_steps: target.1,
            target_px_ticks: target.0,
            queued_at_ms: self.now.mono_ms,
        });
        self.by_internal
            .insert(replacement.child.clone(), cloid.clone());
        self.queued_submits.push_back(cloid.clone());
        self.recheck_queued_amend(&cloid);
        Ok(())
    }

    /// Take the modify not written yet of `cloid` back, refusing its new order:
    /// for `kept`, the parent resting on, or because the parent goes.
    pub(super) fn drop_queued_amend(&mut self, cloid: &str, kept: Option<RejectReason>) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let Some(amend) = order.queued_amend.take() else {
            return;
        };
        let at = Stamp::Local(self.now.wall);
        let parent = order.internal_order_id.clone();
        self.queued_submits.retain(|queued| queued != cloid);
        self.by_internal.remove(&amend.child);
        let child = amend.child;
        let Some(reason) = kept else {
            let gone = rejected(at, &child, RejectReason::ReplacedOrderGone);
            self.events.push(gone);
            return;
        };
        let events = Replacement { parent, child }.rejected(at.timestamp(), reason, None);
        self.events.extend(events.map(|event| at.event(event)));
    }

    /// A modify that would leave nothing to fill is not sent: the order is
    /// cancelled, if it is not filled already.
    pub(super) fn recheck_queued_amend(&mut self, cloid: &str) {
        let Some(order) = self.orders.get(cloid) else {
            return;
        };
        let Some(amend) = &order.queued_amend else {
            return;
        };
        let known = order.known_steps();
        let is_full = known >= order.quantity_steps;
        if !is_full && known < amend.target_total_steps {
            return;
        }
        self.drop_queued_amend(cloid, None);
        if let Some(order) = self.orders.get_mut(cloid) {
            order.om_cancel_pending = true;
        }
        if !is_full {
            self.requeue_cancel(cloid, false);
        }
    }

    /// The queued modify of `cloid` as a `modify-order` frame. `autoCancel` is
    /// `no`: with `yes`, one whose price would cross also cancels the order.
    pub(super) fn build_amend(
        &mut self,
        cloid: String,
        lane: TradeLane,
        now: Now,
    ) -> Option<Frame> {
        let order = self.orders.get_mut(&cloid)?;
        let queued = order.queued_amend.take()?;
        let request_id = self.next_request.to_string();
        let args = format!(
            r#"{{"symbol":"{}","clientOid":"{cloid}","qty":"{}","price":"{}","autoCancel":"no"}}"#,
            self.units.symbol,
            self.units.qty_text(queued.target_total_steps),
            self.units.price_text(queued.target_px_ticks),
        );
        let ids = vec![queued.child.clone()];
        order.amend = Some(AmendInFlight {
            group: AmendGroup {
                root: order.root.clone(),
                parent: order.internal_order_id.clone(),
                child: queued.child,
                client_oid: cloid.clone(),
                request_id: request_id.clone(),
                conn_epoch: self.conn_epoch,
                lane,
                cum_at_encode_steps: order.filled_steps,
                orig_total_steps: order.quantity_steps,
                target_total_steps: queued.target_total_steps,
                orig_px_ticks: order.price_ticks,
                target_px_ticks: queued.target_px_ticks,
                reduce_only: order.reduce_only,
            },
            phase: AmendPhase::Sent,
            sent_ms: now.mono_ms,
            acked_ms: None,
            first_original_read_ms: None,
            child_cancelled: false,
        });
        let request = InFlightEntry {
            kind: InFlight::Modify {
                request_id,
                client_oid: cloid,
            },
            lane,
            is_primary_place: true,
            sent_mono_ms: now.mono_ms,
            probed: false,
        };
        Some(self.frame(request, &args, ids))
    }

    /// The answer to modify `request_id`: `refusal` with the reason when
    /// Bitget definitely refused it, `None` inside when it may have run.
    pub(super) fn on_amend_answer(
        &mut self,
        request_id: &str,
        cloid: &str,
        refusal: Option<Option<RejectReason>>,
        at: Stamp,
    ) {
        let now = self.now;
        let order = self.orders.get_mut(cloid);
        let Some(order) = order.filter(|order| !order.terminal) else {
            return;
        };
        let known = order.known_steps();
        let amend = order.amend.as_mut().filter(|amend| amend.is_open());
        let Some(amend) = amend.filter(|amend| amend.group.request_id == request_id) else {
            return;
        };
        match refusal {
            None => {
                amend.acked_ms = Some(now.mono_ms);
                amend.first_original_read_ms = None;
                amend.phase = match amend.phase {
                    AmendPhase::Unknown { since, .. } => AmendPhase::Unknown { since, reads: 0 },
                    _ => AmendPhase::Acked { at: now.mono_ms },
                };
            }
            // What the order had filled may be why: its state decides.
            Some(Some(reason)) if known < amend.group.target_total_steps => {
                self.refuse_amend(cloid, reason, at);
            }
            Some(_) => self.doubt_amend(cloid),
        }
    }

    /// Bitget did not apply the open modify of `cloid`: the parent rests on.
    fn refuse_amend(&mut self, cloid: &str, reason: RejectReason, at: Stamp) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let Some(amend) = order.amend.as_mut() else {
            return;
        };
        amend.phase = AmendPhase::Rejected;
        let replacement = amend.group.replacement();
        self.by_internal.remove(&replacement.child);
        let is_enough = order.filled_steps >= amend.group.target_total_steps;
        if is_enough && order.filled_steps < order.quantity_steps {
            // All the modify asked for is filled: the rest goes.
            order.om_cancel_pending = true;
            order.cancel_named_parent = false;
            let is_cancelling = order.cancelling();
            let gone = rejected(at, &replacement.child, RejectReason::ReplacedOrderGone);
            self.events.push(gone);
            if !is_cancelling {
                self.requeue_cancel(cloid, false);
            }
            return;
        }
        // A parent cancelled or filled since does not go back to resting.
        if order.om_cancel_pending || order.filled_steps >= order.quantity_steps {
            self.events.push(rejected(at, &replacement.child, reason));
        } else {
            let events = replacement.rejected(at.timestamp(), reason, None);
            self.events.extend(events.map(|event| at.event(event)));
        }
    }

    /// The outcome of `cloid`'s open modify is unknown: read the order back,
    /// and place nothing more on its side until that tells.
    pub(super) fn doubt_amend(&mut self, cloid: &str) {
        self.mark_doubted(cloid);
        if let Some(order) = self.orders.get_mut(cloid) {
            order.watch.look_up(self.now, true);
        }
    }

    fn mark_doubted(&mut self, cloid: &str) {
        let since = self.now.mono_ms;
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let amend = order.amend.as_mut().filter(|amend| amend.is_open());
        let Some(amend) = amend else { return };
        if matches!(amend.phase, AmendPhase::Unknown { .. }) {
            return;
        }
        amend.phase = AmendPhase::Unknown { since, reads: 0 };
        let side = order.side;
        let orders = &self.orders;
        self.doubted_amends
            .retain(|doubted| is_doubted(orders.get(doubted)) && doubted != cloid);
        self.doubted_amends.push(cloid.to_owned());
        let same_side = |queued: &&String| {
            let order = self.orders.get(*queued);
            order.is_some_and(|order| order.unsent() && order.side == side)
        };
        let queued: Vec<String> = self
            .queued_submits
            .iter()
            .filter(same_side)
            .cloned()
            .collect();
        for placement in queued {
            self.refuse_queued(&placement, "a Bitget modify on the same side is in doubt");
        }
    }

    /// Whether the outcome of a modify on `side` is unknown.
    pub(super) fn is_side_doubted(&self, side: Side) -> bool {
        self.doubted_amends.iter().any(|cloid| {
            let order = self.orders.get(cloid);
            is_doubted(order) && order.is_some_and(|order| order.side == side)
        })
    }

    /// The connection modifies go out on is gone: every one not seen to apply
    /// is in doubt.
    pub(super) fn doubt_lost_amends(&mut self) {
        self.conn_epoch += 1;
        let epoch = self.conn_epoch;
        let lost = |cloid: &&String| {
            let amend = self.orders.get(*cloid).and_then(Order::open_amend);
            amend.is_some_and(|amend| amend.group.conn_epoch < epoch)
        };
        let lost: Vec<String> = self.active.iter().filter(lost).cloned().collect();
        for cloid in lost {
            self.mark_doubted(&cloid);
        }
    }

    /// Forget requests of modifies resolved without their answer.
    pub(super) fn forget_settled_amends(&mut self) {
        let (orders, now) = (&self.orders, self.now.mono_ms);
        self.in_flight.retain(|id, request| {
            let InFlight::Modify {
                request_id,
                client_oid,
            } = &request.kind
            else {
                return true;
            };
            debug_assert_eq!(id, request_id);
            let open = orders.get(client_oid).and_then(Order::open_amend);
            open.is_some_and(|amend| amend.group.request_id == *request_id)
                || now < request.sent_mono_ms + SENT_TIMEOUT_MS
        });
    }

    /// What a state row of `cloid` says of its modify; `false` if the row is
    /// not to be applied, having ended the order without saying as which.
    pub(super) fn on_amend_row(&mut self, cloid: &str, row: AmendRow) -> bool {
        let at = Stamp::from_ms(row.updated_ms, self.now.wall);
        let Some(order) = self.orders.get_mut(cloid) else {
            return true;
        };
        let newest = order.row_updated_ms;
        order.row_updated_ms = row.updated_ms.max(newest);
        // An ending is the last state, whatever its time.
        let is_older = row
            .updated_ms
            .zip(newest)
            .is_some_and(|(at, last)| at < last);
        let is_stale = row.active && is_older;
        let current = (order.price_ticks, order.quantity_steps);
        let Some(amend) = order.amend.as_mut() else {
            return true;
        };
        let (original, target) = (amend.group.original(), amend.group.target());
        if !amend.is_open() {
            self.on_row_after_amend(cloid, row, (current, target), is_stale, at);
            return true;
        }
        match row.terms {
            _ if is_stale => {}
            Some(terms) if terms == target => {
                self.switch(cloid, at, row.filled_steps, row.updated_ms.is_some());
                if row.active {
                    self.cancel_if_settled(cloid);
                }
            }
            Some(terms) if terms == original && row.active => {
                if row.from_rest {
                    self.count_original_read(cloid, at);
                }
            }
            Some(terms) if terms == original => {
                // It ended before the modify could apply.
                amend.phase = AmendPhase::Closed;
                order.child_gone = Some(amend.group.child.clone());
                order.om_cancel_pending = true;
                order.cancel_named_parent = false;
            }
            None if row.active => {}
            Some(terms) if row.active && row.from_rest => {
                let reason = format!("Bitget has {cloid} at {terms:?}, not as before or after");
                let reason = format!("{reason} {}", amend.group);
                self.recover(reason);
            }
            Some(_) if row.active => order.watch.look_up(self.now, true),
            _ => {
                order.reported_steps = order.reported_steps.max(row.filled_steps);
                let was_doubted = matches!(amend.phase, AmendPhase::Unknown { .. });
                if was_doubted && row.from_rest {
                    order.watch.back_off(self.now);
                } else {
                    self.doubt_amend(cloid);
                }
                return false;
            }
        }
        true
    }

    /// A row that comes once the modify is resolved: the first with a time
    /// dates one that a fill told of; one that shows a refused one applied goes
    /// to recovery.
    fn on_row_after_amend(
        &mut self,
        cloid: &str,
        row: AmendRow,
        (current, target): (Terms, Terms),
        is_stale: bool,
        at: Stamp,
    ) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let Some(amend) = order.amend.as_mut().filter(|_| !is_stale) else {
            return;
        };
        match amend.phase {
            AmendPhase::Applied
                if row.active && row.updated_ms.is_some() && row.terms == Some(current) =>
            {
                amend.phase = AmendPhase::Closed;
                self.report_capacity(cloid, at);
            }
            AmendPhase::Rejected if row.terms == Some(target) => {
                amend.phase = AmendPhase::Closed;
                let reason = format!("Bitget applied one held refused: {}", amend.group);
                eprintln!("bitget: ALERT: {reason}");
                self.recover(reason);
            }
            _ => {}
        }
    }

    /// The new order of the modify `cloid` had can fill what is left of the
    /// total asked for, less every fill booked.
    fn report_capacity(&mut self, cloid: &str, at: Stamp) {
        let Some(order) = self.orders.get(cloid) else {
            return;
        };
        let steps = order.quantity_steps.saturating_sub(order.filled_steps);
        if steps == 0 {
            return;
        }
        self.events.push(at.event(OrderEvent::AmendCapacity {
            timestamp: at.timestamp(),
            internal_order_id: order.internal_order_id.clone(),
            remaining: self.units.steps_to_base(i128::from(steps)),
        }));
    }

    /// A REST read shows the order as it was. Two that began after the answer,
    /// or after the time for one, and apart, say it was refused.
    fn count_original_read(&mut self, cloid: &str, at: Stamp) {
        let now = self.now.mono_ms;
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let (started, tif) = (order.watch.started_ms, order.tif);
        let Some(amend) = order.amend.as_mut() else {
            return;
        };
        let (Some(started), AmendPhase::Unknown { since, reads }) = (started, amend.phase) else {
            return;
        };
        let first_valid = match amend.acked_ms {
            Some(acked) => acked + 1,
            None => amend.sent_ms + SENT_TIMEOUT_MS,
        };
        if started < first_valid {
            order.watch.due_ms = Some(first_valid.max(now + REFUSAL_READS_APART_MS));
            return;
        }
        let first = *amend.first_original_read_ms.get_or_insert(started);
        if reads > 0 && started >= first + REFUSAL_READS_APART_MS {
            let text = format!("Bitget did not apply {}", amend.group);
            let reason = match (amend.acked_ms, tif) {
                (None, _) => RejectReason::NotSent(text),
                (Some(_), Tif::PostOnly) => RejectReason::PostOnlyWouldCross(text),
                (Some(_), _) => RejectReason::VenueError(text),
            };
            self.refuse_amend(cloid, reason, at);
            return;
        }
        amend.phase = AmendPhase::Unknown { since, reads: 1 };
        order.watch.due_ms = Some(now.max(first + REFUSAL_READS_APART_MS));
    }

    /// The open modify of `cloid` applied, as told by a row (`is_dated` if it
    /// gave the time) or by a fill: its `clientOid` stands for the new order
    /// from here on. With nothing left for that to fill the parent ends and it
    /// is refused, never resting at zero.
    fn switch(&mut self, cloid: &str, at: Stamp, reported_steps: u64, is_dated: bool) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let Some(amend) = order.amend.as_mut() else {
            return;
        };
        let (_, target_total) = amend.group.target();
        let Replacement { parent, child } = amend.group.replacement();
        // A filled parent has ended by its fills.
        if order.filled_steps < order.quantity_steps {
            self.events.push(cancel_accepted(at, &parent));
        }
        if order.filled_steps >= target_total || reported_steps > target_total {
            amend.phase = AmendPhase::Closed;
            order.om_settled = true;
            order.om_cancel_pending = true;
            order.quantity_steps = target_total.max(order.filled_steps).max(reported_steps);
            self.by_internal.remove(&child);
            let gone = rejected(at, &child, RejectReason::ReplacedOrderGone);
            self.events.push(gone);
            return;
        }
        amend.phase = if is_dated {
            AmendPhase::Closed
        } else {
            AmendPhase::Applied
        };
        order.internal_order_id = child.clone();
        order.quantity_steps = target_total;
        order.price_ticks = amend.group.target_px_ticks;
        order.price = self.units.ticks_to_price(order.price_ticks);
        order.awaiting_end_ms = None;
        order.om_pending_fill_ms = None;
        order.cancel_named_parent = order.om_cancel_pending && !amend.child_cancelled;
        order.om_cancel_pending |= amend.child_cancelled;
        let venue_order_id = order.order_id.as_deref().unwrap_or(cloid);
        self.events.push(at.event(OrderEvent::Accepted {
            timestamp: at.timestamp(),
            internal_order_id: child,
            venue_order_id: VenueOrderId::from(venue_order_id),
            transaction_hash: None,
        }));
        self.by_internal.remove(&parent);
        self.report_capacity(cloid, at);
    }

    /// An order settled without its new one, and still on the book, goes.
    fn cancel_if_settled(&mut self, cloid: &str) {
        let order = self.orders.get(cloid);
        if order.is_some_and(|order| order.om_settled && !order.cancelling()) {
            self.requeue_cancel(cloid, false);
        }
    }

    /// Settle which order a fill of `cloid` is of, before it is booked: one the
    /// parent could not have had says that the open modify applied.
    pub(super) fn attribute_fill(
        &mut self,
        cloid: &str,
        exec_id: &str,
        steps: u64,
        price: f64,
    ) -> Checked {
        let Some(order) = self.orders.get(cloid) else {
            return Ok(());
        };
        let Some(amend) = &order.amend else {
            return Ok(());
        };
        let within = |ticks: u64| {
            let limit = self.units.ticks_to_price(ticks);
            match order.side {
                Side::Buy => price <= limit * (1.0 + FILL_PRICE_TOLERANCE),
                Side::Sell => price >= limit * (1.0 - FILL_PRICE_TOLERANCE),
            }
        };
        let filled = order.filled_steps + steps;
        if within(order.price_ticks) && filled <= order.quantity_steps {
            return Ok(());
        }
        let (target_px, target_total) = amend.group.target();
        if !amend.is_open() || !within(target_px) || filled > target_total {
            bail_account!(
                PositionMismatch,
                "Bitget fill {exec_id} of {steps} steps at {price} after {} fits neither order of {}",
                order.filled_steps,
                amend.group
            );
        }
        let at = Stamp::Local(self.now.wall);
        self.switch(cloid, at, 0, false);
        Ok(())
    }

    /// After a fill of `cloid`: a modify it left nothing to fill is read back,
    /// or not sent at all.
    pub(super) fn recheck_amend(&mut self, cloid: &str) {
        let now = self.now;
        if let Some(order) = self.orders.get_mut(cloid)
            && let Some(amend) = order.open_amend()
            && order.filled_steps >= amend.group.target_total_steps
        {
            order.watch.look_up(now, true);
        }
        self.recheck_queued_amend(cloid);
    }

    /// A cancel was refused while `cloid`'s modify is open. The manager holds
    /// the parent cancelling for the modify, so only a cancel of the child is
    /// answered.
    pub(super) fn refuse_cancel_of_child(&mut self, cloid: &str, reason: RejectReason, at: Stamp) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        order.om_cancel_pending = false;
        if let Some(amend) = order.amend.as_mut()
            && std::mem::take(&mut amend.child_cancelled)
        {
            let child = &amend.group.child;
            let event = super::cancel_rejected(at, child, reason);
            self.events.push(event);
        }
    }
}

fn is_doubted(order: Option<&Order>) -> bool {
    order.is_some_and(|order| !order.terminal && order.amend_doubted_ms().is_some())
}
