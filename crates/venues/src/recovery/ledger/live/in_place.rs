//! For an exchange that amends an order in place and answers only that it took
//! the request: which outcome it had is inferred later, from a state report or a
//! fill, and one record keeps standing for the exchange order throughout.
use super::{Execution, Id, LiveLedger, LiveOrder, OrderState};
use crate::worker::{Stamp, VenueEvent};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};

impl LiveOrder {
    /// When the exchange said it ended, its executions perhaps still missing.
    pub(crate) fn ended_at(&self) -> Option<Stamp> {
        self.ending
    }

    /// The manager was told of its end already, by [`LiveLedger::settle_amend`].
    pub(crate) fn settled(&self) -> bool {
        self.settled
    }

    /// [`Self::execute`] for a fill known to be of this order even while an
    /// amendment is open: one that fills it leaves the book only if the
    /// amendment asked for no more.
    pub(crate) fn execute_in_place(
        &mut self,
        client: &str,
        fill: Execution,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        self.execute_before_amend(client, fill, events)?;
        if self
            .amend_total
            .is_some_and(|total| self.executed() < total)
            && let Some(VenueEvent {
                event: OrderEvent::Filled { left_book, .. },
                ..
            }) = events.last_mut()
        {
            *left_book = false;
        }
        Ok(())
    }

    /// The order ended before its amendment could apply. The new order stays
    /// registered until [`LiveLedger::drop_amend`], once the ending is published.
    pub(crate) fn close_amend(&mut self) {
        self.amend_total = None;
    }

    // The manager was told that a filled parent ended, by its fill.
    fn end_parent(&self, at: Stamp, events: &mut Vec<VenueEvent>) {
        if self.executed() < self.quantity() {
            events.push(at.event(OrderEvent::CancelAccepted {
                timestamp: at.timestamp(),
                internal_order_id: self.id().clone(),
                transaction_hash: None,
            }));
        }
    }
}

impl LiveLedger {
    /// The amendment did not apply: nothing more is awaited of its new order.
    pub(crate) fn drop_amend(&mut self, order: &mut LiveOrder, child: &Id) {
        order.amend_total = None;
        self.sent.remove(child);
    }

    /// The amendment applied: the record stands for `child` from here on.
    pub(crate) fn apply_amend(
        &mut self,
        order: &mut LiveOrder,
        child: &Id,
        cancel_requested: bool,
        client: &str,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let total = order.amend_total.unwrap_or(0);
        if !order.accepted()
            || order.ending()
            || total <= order.executed()
            || total < order.reported()
        {
            return Err(ExecutionError::new(
                "amendment conflicts with order history",
            ));
        }
        order.end_parent(at, events);
        order.amend_total = None;
        self.sent.remove(order.id());
        order.order.id = child.clone();
        order.order.quantity = total;
        order.order.fills.reopen();
        order.order.cancel_pending = cancel_requested;
        order.order.state = OrderState::Uncertain;
        order.accept(client, at, events);
        Ok(())
    }

    /// The amendment applied and left `child` nothing to fill: the order ends
    /// for the manager and `child` is refused, though the exchange has yet to
    /// report the ending. `reported` is what it says was filled.
    pub(crate) fn settle_amend(
        &mut self,
        order: &mut LiveOrder,
        child: &Id,
        reported: u64,
        at: Stamp,
        events: &mut Vec<VenueEvent>,
    ) {
        order.end_parent(at, events);
        let total = order.amend_total.unwrap_or(0);
        self.drop_amend(order, child);
        events.push(at.event(OrderEvent::Rejected {
            timestamp: at.timestamp(),
            internal_order_id: child.clone(),
            reason: RejectReason::ReplacedOrderGone,
            transaction_hash: None,
        }));
        let known = order.executed().max(order.reported()).max(reported);
        order.order.quantity = total.max(known);
        order.order.fills.reopen();
        order.cancel();
        order.settled = true;
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Amend, Completion};
    use super::*;
    use monte_core::Side;
    use monte_execution::FillLiquidity;

    const AT: Stamp = Stamp::Local(1);

    fn resting(steps: u64) -> (LiveLedger, LiveOrder) {
        let mut ledger = LiveLedger::default();
        let id = Id::from("parent");
        let mut order = LiveOrder::new(id, Side::Buy, steps, false, Completion::TerminalReport);
        ledger.sent(&mut order);
        order
            .report("client", 0, None, Some(AT), &mut vec![])
            .unwrap();
        (ledger, order)
    }

    fn fill(steps: u64) -> Execution {
        Execution {
            id: format!("fill-{steps}"),
            steps,
            side: Side::Buy,
            price: 5.0,
            quantity: steps as f64,
            liquidity: FillLiquidity::Passive,
            fee_quote: 0.0,
            at: AT,
        }
    }

    fn names(events: &[VenueEvent]) -> Vec<String> {
        let name = |event: &VenueEvent| match &event.event {
            OrderEvent::Accepted {
                internal_order_id, ..
            } => format!("accepted {internal_order_id}"),
            OrderEvent::CancelAccepted {
                internal_order_id, ..
            } => format!("cancelled {internal_order_id}"),
            OrderEvent::Rejected {
                internal_order_id, ..
            } => format!("rejected {internal_order_id}"),
            OrderEvent::Filled {
                internal_order_id,
                left_book,
                ..
            } => format!("filled {internal_order_id} {left_book}"),
            other => format!("{other:?}"),
        };
        events.iter().map(name).collect()
    }

    #[test]
    fn a_filled_parent_may_still_be_raised_to_its_child() {
        let (mut ledger, mut order) = resting(10);
        let child = Id::from("child");
        ledger.sent_amend(&mut order, &Amend::new(child.clone()), 12);
        let mut events = vec![];
        order
            .execute_in_place("client", fill(10), &mut events)
            .unwrap();
        ledger
            .apply_amend(&mut order, &child, false, "client", AT, &mut events)
            .unwrap();
        order
            .execute_in_place("client", fill(2), &mut events)
            .unwrap();
        order
            .report("client", 12, Some(AT), None, &mut events)
            .unwrap();
        ledger.retire(&order);
        assert_eq!(
            names(&events),
            ["filled parent false", "accepted child", "filled child true"]
        );
        assert!(ledger.settled());
    }

    #[test]
    fn an_amend_that_leaves_nothing_ends_the_parent_once() {
        let (mut ledger, mut order) = resting(10);
        let child = Id::from("child");
        ledger.sent_amend(&mut order, &Amend::new(child.clone()), 4);
        let mut events = vec![];
        order
            .execute_in_place("client", fill(4), &mut events)
            .unwrap();
        ledger.settle_amend(&mut order, &child, 4, AT, &mut events);
        assert!(!ledger.settled());
        order
            .report("client", 4, Some(AT), None, &mut events)
            .unwrap();
        ledger.retire(&order);
        assert_eq!(
            names(&events),
            ["filled parent false", "cancelled parent", "rejected child"]
        );
        assert!(ledger.settled());
    }

    #[test]
    fn a_new_order_that_never_was_holds_recovery_until_dropped() {
        let (mut ledger, mut order) = resting(10);
        let child = Id::from("child");
        ledger.sent_amend(&mut order, &Amend::new(child.clone()), 12);
        order.close_amend();
        let mut events = vec![];
        order
            .report("client", 0, Some(AT), None, &mut events)
            .unwrap();
        ledger.retire(&order);
        assert!(!ledger.settled());
        ledger.drop_amend(&mut order, &child);
        assert!(ledger.settled());
    }
}
