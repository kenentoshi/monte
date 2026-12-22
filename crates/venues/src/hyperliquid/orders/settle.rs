//! Settling open orders after a lost connection, when their replies, updates,
//! and fills may never arrive: the order state's side of recovery.

use super::{CancelState, Cloid, HyperliquidOrders, fatal};
use crate::worker::VenueEvent;
use monte_core::Timestamp;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde_json::Value;

impl HyperliquidOrders {
    /// The connection is gone: what was queued never went out, and no reply
    /// to a post sent on it will come. Placements still queued, including the
    /// new orders of queued modifies, are rejected;
    /// queued cancels are left to recovery's cancel-all, which ends their
    /// orders as cancelled. Orders whose placement was sent stay open until
    /// the venue says what became of them.
    pub(crate) fn lose_connection(&mut self, now: Timestamp) -> Vec<OrderEvent> {
        self.in_flight.clear();
        for order in self.orders.values_mut() {
            // Recovery cancels the whole group. Never restore a survivor.
            order.replacing = false;
        }
        for target in std::mem::take(&mut self.queued_cancels) {
            if let Some(order) = self.orders.get_mut(&target.key) {
                order.cancel = CancelState::Sent;
            }
        }
        self.reject_unsent(now)
    }

    /// Include posts removed from the queues for signing but never written.
    /// For a modify only its child is unsent. The parent still needs a cancel.
    pub(crate) fn reject_unsent(&mut self, now: Timestamp) -> Vec<OrderEvent> {
        self.queued_places.clear();
        self.queued_modifies.clear();
        let mut unsent: Vec<_> = self
            .orders
            .iter()
            .filter_map(|(&key, order)| (!order.placement_sent).then_some(key))
            .collect();
        unsent.sort_unstable();
        unsent
            .into_iter()
            .map(|key| OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: self.remove(key).internal_order_id,
                reason: RejectReason::NotSent(
                    "Hyperliquid session ended before the order was sent".to_owned(),
                ),
                transaction_hash: None,
            })
            .collect()
    }

    /// Websocket posts cancelling every open order by cloid, chunked to at most
    /// [`super::MAX_BATCH_SIZE`] cancels per signed action, with each post's
    /// ID and cancel count. Empty when nothing is open. Its caller reads each reply. Each order
    /// still ends by its own update: cancelled as requested if the strategy
    /// asked, expired if not.
    pub(crate) fn cancel_all_posts(
        &mut self,
        now: Timestamp,
    ) -> Result<Vec<(u64, String, usize)>, String> {
        let mut seen = std::collections::HashSet::new();
        let mut cloids = self.open_orders();
        cloids.retain(|key| seen.insert(self.orders[key].wire_cloid));
        let mut posts = Vec::new();
        for chunk in cloids.chunks(super::MAX_BATCH_SIZE) {
            let action = self.cancel_action(chunk.iter().map(|key| self.orders[key].wire_cloid));
            let id = self.next_post_id;
            posts.push((id, self.post(action, None, now)?.text, chunk.len()));
        }
        Ok(posts)
    }

    /// Every open order, oldest first.
    pub(crate) fn open_orders(&self) -> Vec<Cloid> {
        let mut cloids: Vec<Cloid> = self.orders.keys().copied().collect();
        cloids.sort_unstable();
        cloids
    }

    /// A cloid lookup only returns one order. Query known incarnations by
    /// oid, and recover modifies whose post replies were lost from history.
    pub(crate) fn status_queries(&self) -> (Vec<Value>, bool) {
        let mut history = false;
        let mut queries = Vec::new();
        for key in self.open_orders() {
            let order = &self.orders[&key];
            if !self.groups.contains_key(&order.wire_cloid) {
                queries.push(Value::String(super::cloid_text(order.wire_cloid)));
            } else if let Some(oid) = order.oid {
                queries.push(Value::from(oid));
            } else {
                history = true;
            }
        }
        queries.extend(self.unexpected_oids.iter().copied().map(Value::from));
        (queries, history)
    }

    pub(crate) fn settle_history(
        &mut self,
        history: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        // History can contain both an open and a terminal row for one oid.
        // Prefer its terminal row regardless of the response order.
        let mut rows = std::collections::BTreeMap::new();
        let mut opens = std::collections::HashMap::new();
        for update in history
            .as_array()
            .ok_or_else(|| fatal("invalid Hyperliquid order history".to_owned()))?
        {
            let row = &update["order"];
            let Some(wire) = row["cloid"].as_str().and_then(super::parse_cloid) else {
                continue;
            };
            if !self.groups.contains_key(&wire) {
                continue;
            }
            let Some(oid) = row["oid"].as_u64() else {
                continue;
            };
            if self.oids.contains_key(&oid) || self.retired.contains(oid, Some(wire)) {
                continue;
            }
            if update["status"] == "open" {
                opens.insert(oid, update);
                rows.entry(oid).or_insert((wire, update));
            } else {
                rows.insert(oid, (wire, update));
            }
        }
        // Validate the entire mapping before emitting accepts or applying
        // parked fills. History order cannot identify which request ran first.
        let mut matches = Vec::new();
        let mut claimed = std::collections::HashSet::new();
        for (oid, (wire, update)) in rows {
            let group = &self.groups[&wire];
            let row = &update["order"];
            let price = row["limitPx"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .and_then(|p| self.units.price(p).ok());
            let size = row["origSz"]
                .as_str()
                .and_then(|s| self.units.reported_quantity(s).ok());
            let (Some(price), Some(size)) = (price, size) else {
                continue;
            };
            let status = update["status"].as_str().unwrap_or_default();
            // A refusal already handled by its post must not claim an
            // identical unanswered request. At the tracking limit we can
            // still recover successful orders, but cannot trust refusals.
            if (status == "rejected" || status.ends_with("Rejected"))
                && (group.rejected_without_oid.len() >= super::HISTORY_LIMIT
                    || group.rejected_without_oid.contains(&(price.clone(), size)))
            {
                continue;
            }
            let mut candidates = group.members.iter().copied().filter(|key| {
                let order = &self.orders[key];
                order.placing && order.price == price && order.quantity == size
            });
            let Some(key) = candidates.next() else {
                continue;
            };
            if candidates.next().is_some() || !claimed.insert(key) {
                return Err(fatal(format!(
                    "ambiguous Hyperliquid modify history for oid {oid}: cannot identify the internal order"
                )));
            }
            matches.push((wire, oid, key, update));
        }
        let mut events = vec![];
        for (wire, oid, key, update) in matches {
            self.oids.insert(oid, key);
            self.orders.get_mut(&key).unwrap().oid = Some(oid);
            self.changed_groups.insert(wire);
            // A terminal row settles the order, but only the open row
            // times acceptance. Preserve it before releasing parked fills.
            if update["status"] != "open"
                && let Some(open) = opens.remove(&oid)
            {
                self.groups
                    .get_mut(&wire)
                    .unwrap()
                    .waiting
                    .push(open.clone());
            }
            self.on_order_update(update, now, &mut events)?;
        }
        // History can still show an order open after the socket reported
        // its cancellation. Replay buffered updates now that the oids bind.
        self.reconcile_modifies(now, &mut events)?;
        Ok(events)
    }

    /// When the oldest open order was submitted: no fill for an open order
    /// can be older.
    pub(crate) fn oldest_open_ms(&self) -> Option<u64> {
        self.orders.values().map(|order| order.submitted_ms).min()
    }

    /// Count fills from the fill history. Ones already counted are skipped.
    pub(crate) fn apply_fills(
        &mut self,
        fills: &[Value],
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        for fill in fills {
            self.apply_fill(fill, now, &mut events)?;
        }
        Ok(events)
    }

    /// Apply an `orderStatus` reply for an open order: it accepts or ends the
    /// order as an update would. `unknownOid` says nothing yet.
    pub(crate) fn settle(
        &mut self,
        reply: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let mut events = Vec::new();
        match reply["status"].as_str() {
            Some("order") => self.on_order_update(&reply["order"], now, &mut events)?,
            Some("unknownOid") => {}
            _ => {
                return Err(fatal(format!(
                    "Hyperliquid orderStatus reply not understood: {reply}"
                )));
            }
        }
        Ok(events)
    }

    /// A sent placement or modify can still arrive. A terminal update
    /// waiting for its last fill also needs reconciliation before restart.
    pub(crate) fn has_unresolved_transmission(&self) -> bool {
        self.orders
            .values()
            .any(|order| order.placement_sent && (!order.accepted || order.ending.is_some()))
    }

    /// A shared wire cloid can represent several unanswered modifies.
    /// Keep every internal ID and any known venue ID for reconciliation.
    pub(crate) fn unsettled_orders(&self) -> String {
        self.open_orders()
            .into_iter()
            .filter(|key| self.orders[key].placement_sent)
            .map(|key| {
                let order = &self.orders[&key];
                format!(
                    "{} (cloid {}, oid {}, {} {:?} {} at {}, submitted {} ms)",
                    order.internal_order_id,
                    super::cloid_text(order.wire_cloid),
                    order
                        .oid
                        .map_or_else(|| "unknown".to_owned(), |oid| oid.to_string()),
                    self.units.coin,
                    order.side,
                    self.units.quantity_text(order.quantity),
                    order.price,
                    order.submitted_ms
                )
            })
            .chain(
                self.unexpected_oids
                    .iter()
                    .map(|oid| format!("untracked oid {oid}")),
            )
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Fills that waited for an `oid` the venue never named are fills this
    /// strategy did not place.
    pub(crate) fn check_settled_fills(&self) -> Result<(), ExecutionError> {
        self.check_parked_fills()
    }

    /// This coin's position in a `clearinghouseState` reply, in lots. No
    /// entry means no position.
    pub(crate) fn state_position(&self, state: &Value) -> Result<i128, String> {
        let positions = state["assetPositions"]
            .as_array()
            .ok_or_else(|| format!("Hyperliquid account state without assetPositions: {state}"))?;
        let mut total = 0;
        for entry in positions {
            let position = &entry["position"];
            if position["coin"].as_str() != Some(self.units.coin.as_str()) {
                continue;
            }
            let size = position["szi"]
                .as_str()
                .ok_or_else(|| format!("Hyperliquid position without szi: {entry}"))?;
            total += self.units.reported_signed_quantity(size)?;
        }
        Ok(total)
    }

    /// This HIP-4 outcome side's share balance (`+<encoding>`) in a
    /// `spotClearinghouseState` reply, in lots (whole shares). Missing entry
    /// means zero shares held.
    pub(crate) fn spot_balance_position(
        &self,
        state: &Value,
        balance_coin: &str,
    ) -> Result<i128, String> {
        let balances = state["balances"]
            .as_array()
            .ok_or_else(|| format!("Hyperliquid spot state without balances: {state}"))?;
        let mut total = 0i128;
        for entry in balances {
            if entry["coin"].as_str() != Some(balance_coin) {
                continue;
            }
            let size = entry["total"]
                .as_str()
                .ok_or_else(|| format!("Hyperliquid spot balance without total: {entry}"))?;
            total += i128::from(self.units.reported_quantity(size)?);
        }
        Ok(total)
    }

    pub(crate) fn position_text(&self, position: i128) -> String {
        self.units.signed_quantity_text(position)
    }
}
