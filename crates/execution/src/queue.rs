//! Queue tracking for the orders of an [`OrderManager`]: it owns a
//! [`QueueTracker`] per instrument, tells it what the order events say, and
//! puts its estimates on the orders actors see. Whoever applies market data
//! feeds the trackers book rows and trades.
//!
//! Only post-only good-til-cancelled orders are tracked. Any other order may
//! be reported accepted at the time of an acknowledgement, which does not
//! show it on the book, so it would never have an estimate.

use crate::manager::OrderManager;
use crate::{LiveOrder, OrderEvent, OrderStatus};
use monte_actors::RestingOrder;
use monte_core::queue_position::{QueueEstimate, QueueOnAmend, QueueTracker};
use monte_core::{InstrumentId, InternalOrderId, TimeInForce, Timestamp};

/// The ID an order keeps through modifies, which its tracker knows it by.
fn root(order: &LiveOrder) -> &InternalOrderId {
    order
        .modify_root
        .as_ref()
        .unwrap_or(&order.internal_order_id)
}

/// What the order certainly holds in the book once its venue has it: nothing
/// while a cancel or modify of it is unanswered.
fn floor(order: &LiveOrder) -> f64 {
    match order.status {
        OrderStatus::PendingSubmit | OrderStatus::Resting => order.remaining_quantity,
        _ => 0.0,
    }
}

impl OrderManager {
    /// Starts to track the queue position of orders submitted on `instrument`
    /// from now on. `step_size` is the venue's quantity step, or `0.0`.
    pub fn track_queue_on(&mut self, instrument: InstrumentId, step_size: f64) {
        self.queues
            .entry(instrument)
            .or_insert_with(|| QueueTracker::new(step_size));
    }

    pub fn tracks_queues(&self) -> bool {
        !self.queues.is_empty()
    }

    pub fn queue_tracker(&self, instrument: &InstrumentId) -> Option<&QueueTracker> {
        self.queues.get(instrument)
    }

    pub fn queue_tracker_mut(&mut self, instrument: &InstrumentId) -> Option<&mut QueueTracker> {
        self.queues.get_mut(instrument)
    }

    pub fn queue_trackers_mut(&mut self) -> impl Iterator<Item = &mut QueueTracker> {
        self.queues.values_mut()
    }

    /// Refreshes the estimates on orders of `instrument` already projected
    /// for an actor.
    pub fn refresh_queue_estimates(&self, instrument: &InstrumentId, orders: &mut [RestingOrder]) {
        let Some(queue) = self.queues.get(instrument) else {
            return;
        };
        for resting in orders {
            resting.queue = self
                .orders
                .get(&resting.internal_order_id)
                .and_then(|order| estimate(queue, order));
        }
    }

    pub(super) fn queue_estimate(&self, order: &LiveOrder) -> Option<QueueEstimate> {
        estimate(self.queues.get(&order.instrument)?, order)
    }

    pub(super) fn queue_on_submit(&mut self, order: &LiveOrder) {
        if order.time_in_force != TimeInForce::Gtc || !order.post_only {
            return;
        }
        let Some(queue) = self.queues.get_mut(&order.instrument) else {
            return;
        };
        match (&order.modify_root, &order.parent_internal_order_id) {
            // No venue's effect on the queue is established yet.
            (Some(root), _) => queue.on_amended(
                root,
                order.price,
                order.remaining_quantity,
                QueueOnAmend::Unknown,
            ),
            // The new order of a modify that is not shared has no known entry
            // time either, and its parent keeps its own slot until it ends.
            (None, Some(_)) => {}
            (None, None) => queue.on_submit(
                order.internal_order_id.clone(),
                order.side,
                order.price,
                order.remaining_quantity,
                order.created_timestamp,
            ),
        }
    }

    /// `order` was never sent and has been removed.
    pub(super) fn queue_on_unsent(&mut self, order: &LiveOrder) {
        if let Some(queue) = self.queues.get_mut(&order.instrument) {
            match &order.modify_root {
                Some(root) => queue.on_amend_rejected(root),
                None => queue.on_removed(&order.internal_order_id),
            }
        }
    }

    /// Tells the tracker how much of the order is left and in the book, after
    /// anything that changes either. An order a modify has replaced says
    /// nothing about where the modified order now is.
    pub(super) fn queue_sync(&mut self, internal_order_id: &InternalOrderId) {
        if self.queues.is_empty() {
            return;
        }
        let Some(order) = self.orders.get(internal_order_id) else {
            return;
        };
        if !order.is_open() || self.is_superseded(order) {
            return;
        }
        if let Some(queue) = self.queues.get_mut(&order.instrument) {
            queue.on_own_qty_changed(root(order), order.remaining_quantity, floor(order));
        }
    }

    /// `event` has changed its order. `venue_ts` is when the venue says it
    /// happened, if it did.
    pub(super) fn queue_on_event(&mut self, event: &OrderEvent, venue_ts: Option<Timestamp>) {
        if self.queues.is_empty() {
            return;
        }
        let Some(order) = self.orders.get(event.internal_order_id()) else {
            return;
        };
        let superseded = self.is_superseded(order);
        let sibling = self.open_sibling(order).cloned();
        let Some(queue) = self.queues.get_mut(&order.instrument) else {
            return;
        };
        let venue_ms = venue_ts.and_then(|ts| i64::try_from(ts / 1_000_000).ok());
        let root = root(order);
        match event {
            OrderEvent::Accepted { .. } if order.parent_internal_order_id.is_none() => {
                if let Some(venue_ms) = venue_ms {
                    queue.on_accepted(root, venue_ms);
                }
            }
            OrderEvent::Filled { quantity, .. } => {
                // The fill belongs to the shared order, whose latest version
                // says what is left.
                let current = match &sibling {
                    Some(id) if superseded || !order.is_open() => &self.orders[id],
                    _ => order,
                };
                queue.on_own_fill(
                    root,
                    *quantity,
                    venue_ms,
                    current.remaining_quantity,
                    floor(current),
                );
            }
            OrderEvent::Rejected { .. } if order.modify_root.is_some() && !superseded => {
                queue.on_amend_rejected(root);
            }
            OrderEvent::AmendCapacity { .. } if !superseded => {
                if let Some(venue_ms) = venue_ms {
                    queue.on_amend_effective(root, venue_ms);
                }
            }
            _ => {}
        }
        if order.is_open() {
            let id = order.internal_order_id.clone();
            self.queue_sync(&id);
        } else if let Some(id) = sibling {
            self.queue_sync(&id);
        } else {
            queue.on_removed(root);
        }
    }

    /// Whether a modify of the order is open.
    fn is_superseded(&self, order: &LiveOrder) -> bool {
        order
            .replaced_by
            .as_ref()
            .and_then(|id| self.orders.get(id))
            .is_some_and(LiveOrder::is_open)
    }

    /// The latest other open version of a shared order.
    fn open_sibling(&self, order: &LiveOrder) -> Option<&InternalOrderId> {
        order.modify_root.as_ref().or(order.replaced_by.as_ref())?;
        self.resting_order_ids(&order.actor_id, &order.instrument)
            .filter_map(|id| self.orders.get(id))
            .filter(|other| {
                other.internal_order_id != order.internal_order_id
                    && other.is_open()
                    && root(other) == root(order)
            })
            .max_by_key(|other| (!self.is_superseded(other), other.created_timestamp))
            .map(|other| &other.internal_order_id)
    }
}

/// The tracker follows the latest version of a modified order, so an earlier
/// one has no estimate.
fn estimate(queue: &QueueTracker, order: &LiveOrder) -> Option<QueueEstimate> {
    if order.replaced_by.is_some() {
        return None;
    }
    queue.get(root(order))
}

#[cfg(test)]
mod tests;
