//! Reconnect settlement: applying REST trade history and order status reads to
//! reconcile any fills or cancellations missed while disconnected.

use super::{BinanceOrders, EndKind, EventResult, FillInput};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};

#[derive(Clone, Debug)]
pub(crate) struct RestTrade {
    pub(crate) trade_id: u64,
    pub(crate) order_id: u64,
    pub(crate) price: f64,
    pub(crate) qty_str: String,
    pub(crate) commission: f64,
    pub(crate) commission_asset: Option<String>,
    pub(crate) is_maker: bool,
    pub(crate) time_ms: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct RestOrderStatus {
    pub(crate) order_id: u64,
    pub(crate) status: String,
    pub(crate) update_time_ms: Option<u64>,
    /// The order's total quantity (`origQty`) as Binance has it now.
    pub(crate) orig_qty: Option<String>,
}

impl BinanceOrders {
    /// Apply trades fetched from `/api/v3/myTrades` or `/fapi/v1/userTrades`
    /// during reconnect recovery, deduplicating by trade ID.
    pub(crate) fn settle_trades(
        &mut self,
        trades: &[RestTrade],
        now_ns: Timestamp,
    ) -> EventResult {
        let mut events = Vec::new();
        for trade in trades {
            if self.seen_trades.contains(&trade.trade_id) {
                continue;
            }
            let Some(internal_order_id) = self.by_oid.get(&trade.order_id).cloned() else {
                // Only treat trades placed after this session started as
                // foreign if we have no order for them; caller filters by
                // `startTime` = session start.
                return Err(ExecutionError::new(format!(
                    "Binance recovery found a fill (tradeId={}, orderId={}) for an order this \
                     strategy did not place",
                    trade.trade_id, trade.order_id
                )));
            };
            let stamp = Stamp::from_ms(Some(trade.time_ms), now_ns);
            events.extend(self.apply_fill(FillInput {
                internal_order_id: &internal_order_id,
                order_id: trade.order_id,
                trade_id: trade.trade_id,
                price: trade.price,
                qty_str: &trade.qty_str,
                commission: trade.commission,
                commission_asset: trade.commission_asset.as_deref(),
                is_maker: trade.is_maker,
                reported_filled: false,
                stamp,
            })?);
        }
        Ok(events)
    }

    /// Record the exchange `orderId` learned from REST order query so
    /// [`Self::settle_trades`] can match fills to it.
    pub(crate) fn record_rest_order_id(
        &mut self,
        internal_order_id: &InternalOrderId,
        order_id: u64,
    ) {
        self.by_oid.insert(order_id, internal_order_id.clone());
        if let Some(order) = self.orders.get_mut(internal_order_id) {
            order.order_id = Some(order_id);
        }
    }

    /// Record what recovery's order query showed for `internal_order_id`,
    /// and return the order to settle it as. A USD-M parent whose in-place
    /// modify was in flight is the child's once the query shows Binance
    /// applied it: a total above the parent's could only come from the modify,
    /// and its fills, possibly past the parent's size, then go to the child.
    pub(crate) fn resolve_rest_status(
        &mut self,
        internal_order_id: &InternalOrderId,
        status: &RestOrderStatus,
        now_ns: Timestamp,
    ) -> (InternalOrderId, Vec<VenueEvent>) {
        self.record_rest_order_id(internal_order_id, status.order_id);
        let orig_qty = status
            .orig_qty
            .as_deref()
            .and_then(|q| self.units.qty_from_str(q).ok());
        let applied = orig_qty.is_some_and(|total| {
            self.orders
                .get(internal_order_id)
                .is_some_and(|parent| total > parent.quantity_steps)
        });
        match self.in_flight_modify_child(internal_order_id) {
            Some(child_id) if applied => {
                let stamp = Stamp::from_ms(status.update_time_ms, now_ns);
                let events = self.transfer_modified_order(
                    internal_order_id,
                    &child_id,
                    Some(status.order_id),
                    orig_qty,
                    stamp,
                );
                (child_id, events)
            }
            _ => (internal_order_id.clone(), Vec::new()),
        }
    }

    /// Close one open order based on its REST status after cancel-all and trade
    /// settlement. `None` means Binance reported `-2013 Order does not exist`
    /// (never reached the matching engine).
    pub(crate) fn settle_order(
        &mut self,
        internal_order_id: &InternalOrderId,
        rest_status: Option<&RestOrderStatus>,
        now_ns: Timestamp,
    ) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        let (parent_cloid, already_terminal, pending_child) = {
            let Some(order) = self.orders.get(internal_order_id) else {
                return events;
            };
            (
                order.client_order_id.clone(),
                order.terminal,
                order.pending_replace.clone(),
            )
        };

        let mut child_reject_reason = None;
        if already_terminal {
            // `settle_trades` may have just filled the parent before we got
            // here; still reject any unaccepted in-place USD-M child.
            if pending_child.is_some() {
                child_reject_reason = Some(RejectReason::ReplacedOrderGone);
            }
        } else {
            let order = self.orders.get_mut(internal_order_id).expect("checked above");
            match rest_status {
                None => {
                    // Never reached Binance.
                    order.terminal = true;
                    order.rejected = true;
                    order.pending_replace = None;
                    events.push(VenueEvent::local(OrderEvent::Rejected {
                        timestamp: now_ns,
                        internal_order_id: internal_order_id.clone(),
                        reason: RejectReason::NotSent("order not found after reconnect".to_owned()),
                        transaction_hash: None,
                    }));
                    child_reject_reason = Some(RejectReason::ReplacedOrderGone);
                }
                Some(info) => {
                    let stamp = Stamp::from_ms(info.update_time_ms, now_ns);
                    match info.status.as_str() {
                        "FILLED" => {
                            // Trade settlement ran first, so a fill that
                            // completed the order already ended it. Reaching
                            // here, no fill said so (a modify the reconnect
                            // hid shrank the order), and nothing else will:
                            // end it now.
                            order.terminal = true;
                            order.ending = None;
                            let had_cancel = order.end_kind() == EndKind::Cancelled;
                            order.pending_replace = None;
                            let event = if had_cancel {
                                OrderEvent::CancelAccepted {
                                    timestamp: stamp.timestamp(),
                                    internal_order_id: internal_order_id.clone(),
                                    transaction_hash: None,
                                }
                            } else {
                                OrderEvent::Expired {
                                    timestamp: stamp.timestamp(),
                                    internal_order_id: internal_order_id.clone(),
                                    transaction_hash: None,
                                }
                            };
                            events.push(stamp.event(event));
                            child_reject_reason = Some(RejectReason::NotSent(
                                "modify interrupted by reconnect".to_owned(),
                            ));
                        }
                        "CANCELED" => {
                            order.terminal = true;
                            let had_cancel = order.end_kind() == EndKind::Cancelled;
                            order.pending_replace = None;
                            let event = if had_cancel {
                                OrderEvent::CancelAccepted {
                                    timestamp: stamp.timestamp(),
                                    internal_order_id: internal_order_id.clone(),
                                    transaction_hash: None,
                                }
                            } else {
                                OrderEvent::Expired {
                                    timestamp: stamp.timestamp(),
                                    internal_order_id: internal_order_id.clone(),
                                    transaction_hash: None,
                                }
                            };
                            events.push(stamp.event(event));
                            child_reject_reason = Some(RejectReason::NotSent(
                                "modify interrupted by reconnect".to_owned(),
                            ));
                        }
                        "EXPIRED" | "EXPIRED_IN_MATCH" => {
                            order.terminal = true;
                            order.pending_replace = None;
                            events.push(stamp.event(OrderEvent::Expired {
                                timestamp: stamp.timestamp(),
                                internal_order_id: internal_order_id.clone(),
                                transaction_hash: None,
                            }));
                            child_reject_reason = Some(RejectReason::NotSent(
                                "modify interrupted by reconnect".to_owned(),
                            ));
                        }
                        "REJECTED" => {
                            order.terminal = true;
                            order.rejected = true;
                            order.pending_replace = None;
                            events.push(stamp.event(OrderEvent::Rejected {
                                timestamp: stamp.timestamp(),
                                internal_order_id: internal_order_id.clone(),
                                reason: RejectReason::VenueError(
                                    "order rejected by Binance".to_owned(),
                                ),
                                transaction_hash: None,
                            }));
                            child_reject_reason = Some(RejectReason::ReplacedOrderGone);
                        }
                        // Still open (NEW / PARTIALLY_FILLED) — caller will keep polling.
                        _ => {}
                    }
                }
            }
        }

        if let (Some(child_id), Some(reason)) = (pending_child, child_reject_reason) {
            if let Some(parent) = self.orders.get_mut(internal_order_id) {
                parent.pending_replace = None;
            }
            if let Some(child) = self.orders.get_mut(&child_id)
                && !child.terminal
                && !child.accepted
                && child.client_order_id == parent_cloid
            {
                child.terminal = true;
                child.rejected = true;
                events.push(VenueEvent::local(OrderEvent::Rejected {
                    timestamp: now_ns,
                    internal_order_id: child_id,
                    reason,
                    transaction_hash: None,
                }));
            }
        }
        events
    }
}
