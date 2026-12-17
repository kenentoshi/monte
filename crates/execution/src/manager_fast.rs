//! Fast cancelable-order index helpers for [`OrderManager`], kept beside
//! `manager.rs` so merges into it stay small.
use crate::manager::{OrderManager, OrderUndo, RestingOrderIndexKey};
use crate::{LiveOrder, OrderManagerError, OrderRequest};
use monte_core::{ActorId, InstrumentId, InternalOrderId, Timestamp};

impl OrderManager {
    /// The index holds every resting order the venue could cancel on its own
    /// state (`LiveOrder::is_cancelable_with`). Upstream's `is_cancelable` also
    /// leaves out a doomed pipelined modify (#854), which turns on its
    /// ancestors' status, not its own: callers filter that at use.
    #[inline]
    pub(super) fn sync_cancelable_for_order(&mut self, order: &LiveOrder) {
        let cancelable = order.is_cancelable_with(self.cancel_identifier_for(&order.instrument));
        let key = RestingOrderIndexKey::from_order(order);
        if cancelable {
            self.cancelable_order_ids_by_actor_instrument
                .entry(key)
                .or_default()
                .insert(order.internal_order_id.clone());
        } else {
            self.remove_cancelable_order_id(&key, &order.internal_order_id);
        }
    }

    #[inline]
    pub(super) fn remove_cancelable_order_id(
        &mut self,
        key: &RestingOrderIndexKey,
        internal_order_id: &InternalOrderId,
    ) {
        if let Some(ids) = self.cancelable_order_ids_by_actor_instrument.get_mut(key) {
            ids.remove(internal_order_id);
            if ids.is_empty() {
                self.cancelable_order_ids_by_actor_instrument.remove(key);
            }
        }
    }

    pub(super) fn rebuild_cancelable_index(&mut self) {
        self.cancelable_order_ids_by_actor_instrument.clear();
        if self.resting_order_ids_by_actor_instrument.is_empty() {
            return;
        }
        for (key, ids) in &self.resting_order_ids_by_actor_instrument {
            let cancel_id = self
                .cancel_identifiers_by_instrument
                .get(&key.instrument)
                .copied()
                .unwrap_or(self.default_cancel_identifier);
            for id in ids {
                if self
                    .orders
                    .get(id)
                    .is_some_and(|o| o.is_cancelable_with(cancel_id))
                {
                    self.cancelable_order_ids_by_actor_instrument
                        .entry(key.clone())
                        .or_default()
                        .insert(id.clone());
                }
            }
        }
    }

    /// O(1) when zero cancelable orders exist for `(actor_id, instrument)`;
    /// otherwise walks only that pair's indexed order IDs in deterministic
    /// `BTreeSet` order, choosing them all with upstream's `is_cancelable`
    /// before cancelling any, as upstream does: cancelling a pending parent
    /// can doom a modify chained on it (#854).
    pub(super) fn cancel_all_for_actor_fast(
        &mut self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        timestamp: Timestamp,
        undo_log: &mut Vec<OrderUndo>,
    ) -> Result<Vec<OrderRequest>, OrderManagerError> {
        if self.cancelable_order_ids_by_actor_instrument.is_empty() {
            return Ok(Vec::new());
        }
        let internal_order_ids = self
            .cancelable_order_ids(actor_id, instrument)
            .filter(|internal_order_id| {
                self.orders
                    .get(*internal_order_id)
                    .is_some_and(|order| self.is_cancelable(order))
            })
            .cloned()
            .collect::<Vec<_>>();
        internal_order_ids
            .iter()
            .map(|internal_order_id| self.cancel_by_id(internal_order_id, timestamp, undo_log))
            .collect()
    }

    /// Iterates only cancelable orders for `(actor_id, instrument)` in deterministic order.
    pub(super) fn cancelable_order_ids(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
    ) -> impl Iterator<Item = &InternalOrderId> {
        let key = RestingOrderIndexKey {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
        };
        self.cancelable_order_ids_by_actor_instrument
            .get(&key)
            .into_iter()
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    //! The cancelable index against upstream's own scan (#854/#856): every
    //! resting order of the actor and instrument its `is_cancelable` takes,
    //! in id order. A pipelined modify whose chain reaches a filled order is
    //! doomed; the index still holds it, since its own state is cancelable,
    //! and no cancel may go to it.
    use crate::{FillLiquidity, OrderEvent, OrderManager, OrderRequest, OrderStatus};
    use monte_actors::OrderIntent;
    use monte_core::{ActorId, InstrumentId, InternalOrderId, Side, VenueOrderId};

    const INSTRUMENT: &str = "HYPERLIQUID.MONUSDCP";
    const ACTOR: &str = "Quoter:q1";

    fn id(n: u32) -> InternalOrderId {
        InternalOrderId::from(format!("Strategy:test|{ACTOR}|buy|{n}"))
    }

    fn modify(price: f64) -> OrderIntent {
        OrderIntent::ModifyLimit {
            actor_id: ActorId::from(ACTOR),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
            price,
            quantity: 10.0,
        }
    }

    /// Bid 1 rests, then two pipelined modifies: 2 of 1, 3 of 2, both
    /// unanswered (2 is `PendingSubmitAndCancel` once 3 modifies it). With
    /// `fill`, bid 1 then fills, which dooms 3.
    fn chain(fill: bool) -> OrderManager {
        let mut manager = OrderManager::new("Strategy:test");
        let submit = OrderIntent::SubmitLimit {
            actor_id: ActorId::from(ACTOR),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
            price: 99.5,
            quantity: 10.0,
            post_only: true,
        };
        manager.apply_intents([submit], 100).unwrap();
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 110,
                internal_order_id: id(1),
                venue_order_id: VenueOrderId::from("venue-1"),
                transaction_hash: None,
            })
            .unwrap();
        manager.apply_intents([modify(99.4)], 120).unwrap();
        manager.apply_intents([modify(99.3)], 121).unwrap();
        if fill {
            manager
                .apply_order_event(OrderEvent::Filled {
                    timestamp: 125,
                    internal_order_id: id(1),
                    fill_id: "fill-1".into(),
                    liquidity: FillLiquidity::Passive,
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 10.0,
                    fee_quote: 0.0,
                    transaction_hash: None,
                    left_book: false,
                })
                .unwrap();
        }
        let status = |n| manager.live_order(&id(n)).unwrap().status;
        let parent = if fill {
            OrderStatus::Filled
        } else {
            OrderStatus::PendingCancel
        };
        assert_eq!(
            [status(1), status(2), status(3)],
            [
                parent,
                OrderStatus::PendingSubmitAndCancel,
                OrderStatus::PendingSubmit
            ]
        );
        manager
    }

    /// Upstream's scan: `resting_order_ids` filtered by `is_cancelable`.
    fn upstream_picks(manager: &OrderManager) -> Vec<InternalOrderId> {
        manager
            .orders()
            .values()
            .filter(|order| {
                order.actor_id.as_str() == ACTOR
                    && order.instrument.as_str() == INSTRUMENT
                    && order.is_resting()
                    && manager.is_cancelable(order)
            })
            .map(|order| order.internal_order_id.clone())
            .collect()
    }

    fn cancelled(requests: &[OrderRequest]) -> Vec<InternalOrderId> {
        requests
            .iter()
            .map(|request| match request {
                OrderRequest::Cancel(cancel) => cancel.internal_order_id.clone(),
                other => panic!("not a cancel: {other:?}"),
            })
            .collect()
    }

    #[test]
    fn cancel_all_and_cancel_one_pick_what_upstream_picks_doomed_or_not() {
        let cancel_all = OrderIntent::CancelAllForActor {
            actor_id: ActorId::from(ACTOR),
            instrument: InstrumentId::from(INSTRUMENT),
        };
        let cancel_one = OrderIntent::Cancel {
            actor_id: ActorId::from(ACTOR),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
        };
        for (fill, picks) in [(false, vec![id(3)]), (true, vec![])] {
            for intent in [&cancel_all, &cancel_one] {
                let mut manager = chain(fill);
                // The index holds 3 either way: its own state is cancelable.
                assert_eq!(
                    manager
                        .cancelable_order_ids(
                            &ActorId::from(ACTOR),
                            &InstrumentId::from(INSTRUMENT)
                        )
                        .cloned()
                        .collect::<Vec<_>>(),
                    vec![id(3)],
                    "fill {fill}"
                );
                assert_eq!(upstream_picks(&manager), picks, "fill {fill}");
                let requests = manager.apply_intents([intent.clone()], 126).unwrap();
                assert_eq!(cancelled(&requests), picks, "fill {fill}, {intent:?}");
                let expected = if picks.is_empty() {
                    OrderStatus::PendingSubmit
                } else {
                    OrderStatus::PendingSubmitAndCancel
                };
                assert_eq!(
                    manager.live_order(&id(3)).unwrap().status,
                    expected,
                    "fill {fill}, {intent:?}"
                );
            }
        }
    }

    /// Through random histories, refused transitions and unsent requests
    /// included, the index holds exactly the resting orders whose own state
    /// can be cancelled: one left behind would be walked by every later
    /// cancel.
    #[test]
    fn the_index_holds_exactly_the_cancelable_orders() {
        let mut random = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |below: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % below
        };
        let mut indexed = 0;
        for history in 0..200 {
            let mut manager = OrderManager::new("Strategy:test");
            let mut ids: Vec<InternalOrderId> = Vec::new();
            for step in 1..60_u64 {
                let side = if next(2) == 0 { Side::Buy } else { Side::Sell };
                let (actor_id, instrument) = (ActorId::from(ACTOR), InstrumentId::from(INSTRUMENT));
                let price = 99.0 + next(20) as f64 / 10.0;
                let intent = match next(5) {
                    0 | 1 => Some(OrderIntent::SubmitLimit {
                        actor_id,
                        instrument,
                        side,
                        price,
                        quantity: 10.0,
                        post_only: true,
                    }),
                    2 => Some(OrderIntent::ModifyLimit {
                        actor_id,
                        instrument,
                        side,
                        price,
                        quantity: 10.0,
                    }),
                    3 => Some(OrderIntent::Cancel {
                        actor_id,
                        instrument,
                        side,
                    }),
                    _ => None,
                };
                if let Some(intent) = intent {
                    let requests = manager.apply_intents([intent], step).unwrap_or_default();
                    ids.extend(requests.iter().map(|r| r.internal_order_id().clone()));
                    if next(6) == 0 {
                        manager.revert_unsent_requests(&requests);
                    }
                }
                if let Some(id) = ids.get(next(ids.len().max(1) as u64) as usize).cloned() {
                    let order = manager.live_order(&id).cloned();
                    let event = match (next(6), order) {
                        (0 | 1, _) => OrderEvent::Accepted {
                            timestamp: step,
                            venue_order_id: VenueOrderId::from(format!("v-{id}")),
                            internal_order_id: id,
                            transaction_hash: None,
                        },
                        (2, Some(order)) => OrderEvent::Filled {
                            timestamp: step,
                            internal_order_id: id,
                            fill_id: format!("f-{step}"),
                            liquidity: FillLiquidity::Passive,
                            side: order.side,
                            price: order.price,
                            quantity: if next(2) == 0 { 4.0 } else { 10.0 },
                            fee_quote: 0.0,
                            transaction_hash: None,
                            left_book: false,
                        },
                        (3, _) => OrderEvent::CancelAccepted {
                            timestamp: step,
                            internal_order_id: id,
                            transaction_hash: None,
                        },
                        (4, _) => OrderEvent::CancelRejected {
                            timestamp: step,
                            internal_order_id: id,
                            reason: crate::RejectReason::VenueError("refused".to_owned()),
                            transaction_hash: None,
                        },
                        _ => OrderEvent::Expired {
                            timestamp: step,
                            internal_order_id: id,
                            transaction_hash: None,
                        },
                    };
                    // Many are refused as invalid transitions, which must
                    // leave the index as right as the others do.
                    let _ = manager.apply_order_event(event);
                }
                let kept = manager.cancelable_order_ids_by_actor_instrument.clone();
                manager.rebuild_cancelable_index();
                assert_eq!(
                    kept, manager.cancelable_order_ids_by_actor_instrument,
                    "history {history}, step {step}"
                );
                indexed += kept.values().map(|ids| ids.len()).sum::<usize>();
            }
        }
        assert!(indexed > 1_000, "{indexed}");
    }
}
