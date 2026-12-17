//! The `order` and `fill` topics of the private websocket, and the same rows
//! read back over REST (`order-info`, `fills`).
//!
//! An order's state and its fills arrive separately: an order ends once its
//! state is `filled` or `cancelled` and the fills counted add up to its
//! `cumExecQty`. Fills are counted once by `execId`, whichever connection or
//! REST read brought them. A fill whose `feeDetail` is missing is not booked
//! at a fee of zero: it waits, holding its order open, until a push or a REST
//! read carries the fee.

use super::replies::Loose;
use super::{
    BitgetOrders, EndKind, Ending, Now, PendingFeeFill, Tif, WS_CATEGORY, account_fatal, fatal,
};
use crate::worker::{Stamp, VenueEvent};
use monte_core::{Side, VenueOrderId};
use monte_execution::{ExecutionError, FatalKind, FillLiquidity, OrderEvent, RejectReason};
use serde::Deserialize;

/// One order's state, as the `order` topic pushes it and `order-info` and
/// `unfilled-orders` return it.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderRow<'a> {
    #[serde(borrow, default)]
    pub(crate) category: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) symbol: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) order_id: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) client_oid: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) order_status: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) cum_exec_qty: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) cancel_reason: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) delegate_type: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) created_time: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) updated_time: Loose<'a>,
}

impl OrderRow<'_> {
    pub(crate) fn into_owned(self) -> OrderRow<'static> {
        OrderRow {
            category: self.category.into_owned(),
            symbol: self.symbol.into_owned(),
            order_id: self.order_id.into_owned(),
            client_oid: self.client_oid.into_owned(),
            order_status: self.order_status.into_owned(),
            cum_exec_qty: self.cum_exec_qty.into_owned(),
            cancel_reason: self.cancel_reason.into_owned(),
            delegate_type: self.delegate_type.into_owned(),
            created_time: self.created_time.into_owned(),
            updated_time: self.updated_time.into_owned(),
        }
    }
}

/// One fill, as the `fill` topic pushes it and `fills` returns it.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FillRow<'a> {
    #[serde(borrow, default)]
    pub(crate) category: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) symbol: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) exec_id: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) order_id: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) client_oid: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) side: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) exec_price: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) exec_qty: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) trade_scope: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) trade_side: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) fee_detail: Option<Vec<FeeDetail<'a>>>,
    #[serde(borrow, default)]
    pub(crate) exec_time: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) created_time: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) updated_time: Loose<'a>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FeeDetail<'a> {
    #[serde(borrow, default)]
    pub(crate) fee_coin: Loose<'a>,
    #[serde(borrow, default)]
    pub(crate) fee: Loose<'a>,
}

impl FillRow<'_> {
    pub(crate) fn into_owned(self) -> FillRow<'static> {
        FillRow {
            category: self.category.into_owned(),
            symbol: self.symbol.into_owned(),
            exec_id: self.exec_id.into_owned(),
            order_id: self.order_id.into_owned(),
            client_oid: self.client_oid.into_owned(),
            side: self.side.into_owned(),
            exec_price: self.exec_price.into_owned(),
            exec_qty: self.exec_qty.into_owned(),
            trade_scope: self.trade_scope.into_owned(),
            trade_side: self.trade_side.into_owned(),
            fee_detail: self.fee_detail.map(|rows| {
                rows.into_iter()
                    .map(|row| FeeDetail {
                        fee_coin: row.fee_coin.into_owned(),
                        fee: row.fee.into_owned(),
                    })
                    .collect()
            }),
            exec_time: self.exec_time.into_owned(),
            created_time: self.created_time.into_owned(),
            updated_time: self.updated_time.into_owned(),
        }
    }

    /// Bitget's time for the fill.
    pub(crate) fn time_ms(&self) -> Option<u64> {
        self.exec_time
            .ms()
            .or_else(|| self.updated_time.ms())
            .or_else(|| self.created_time.ms())
    }
}

/// Where a state row came from: a push is checked against REST before
/// anything drastic; a REST read is itself the check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    Push,
    Query,
    Recovery,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FillSource {
    Push,
    Rest,
}

/// What a state row did to its order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StateOutcome {
    Ignored,
    StillActive,
    Ending,
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Status {
    Active,
    Filled,
    Cancelled,
    Unknown,
}

pub(crate) fn parse_status(text: &str) -> Status {
    match text {
        "new" | "live" | "partially_filled" => Status::Active,
        "filled" => Status::Filled,
        "cancelled" | "canceled" => Status::Cancelled,
        _ => Status::Unknown,
    }
}

/// What a fill's `feeDetail` says.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Fee {
    /// In quote: positive paid, negative a rebate earned.
    Quote(f64),
    Missing,
    Foreign(String),
    Invalid(String),
}

pub(crate) fn parse_fee(detail: Option<&[FeeDetail<'_>]>, quote: &str) -> Fee {
    let Some(rows) = detail.filter(|rows| !rows.is_empty()) else {
        return Fee::Missing;
    };
    let mut total = 0.0;
    for row in rows {
        let (Some(coin), Some(fee)) = (row.fee_coin.as_str(), row.fee.as_str()) else {
            return Fee::Missing;
        };
        if !coin.eq_ignore_ascii_case(quote) {
            return Fee::Foreign(coin.to_owned());
        }
        match fee.trim().parse::<f64>() {
            // Bitget's sign is kept: positive is a cost, negative a rebate.
            Ok(value) if value.is_finite() => total += value,
            _ => return Fee::Invalid(fee.to_owned()),
        }
    }
    Fee::Quote(total)
}

fn is_post_only_cross(reason: Option<&str>) -> bool {
    reason.is_some_and(|reason| reason.to_ascii_lowercase().contains("post_only"))
}

/// A newer-or-unknown `updated` than `reference` is not stale.
fn is_stale(updated: Option<u64>, reference: Option<u64>) -> bool {
    matches!((updated, reference), (Some(updated), Some(reference)) if updated <= reference)
}

impl BitgetOrders {
    fn check_market(
        &self,
        category: &Loose<'_>,
        symbol: &Loose<'_>,
        what: &str,
    ) -> Result<(), ExecutionError> {
        let category = category.as_str().unwrap_or("");
        let symbol = symbol.as_str().unwrap_or("");
        if !category.eq_ignore_ascii_case(WS_CATEGORY) || symbol != self.units.symbol() {
            return Err(account_fatal(
                FatalKind::ForeignOrder,
                format!(
                    "Bitget reported {what} on another market ({category} {symbol}); \
                     this account trades only {} {}",
                    WS_CATEGORY,
                    self.units.symbol()
                ),
            ));
        }
        Ok(())
    }

    fn accept(&mut self, cloid: &str, stamp: Stamp, events: &mut Vec<VenueEvent>) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        order.placing = false;
        if !order.accepted {
            order.accepted = true;
            events.push(stamp.event(OrderEvent::Accepted {
                timestamp: stamp.timestamp(),
                internal_order_id: order.internal_order_id.clone(),
                venue_order_id: VenueOrderId::from(
                    order.order_id.clone().unwrap_or_else(|| cloid.to_owned()),
                ),
                transaction_hash: None,
            }));
        }
        self.retry_deferred_cancel(cloid);
    }

    /// Apply one order state row from a push or a REST read.
    pub(crate) fn apply_order_state(
        &mut self,
        row: &OrderRow<'_>,
        origin: Origin,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<StateOutcome, ExecutionError> {
        self.check_market(&row.category, &row.symbol, "an order")?;
        if let Some(kind) = row.delegate_type.as_str() {
            if !kind.eq_ignore_ascii_case("normal") {
                return Err(account_fatal(
                    FatalKind::Liquidation,
                    format!("Bitget reported a {kind} order on the account (liquidation or ADL)"),
                ));
            }
        }
        let cloid = row.client_oid.as_str().unwrap_or("");
        let status_text = row.order_status.as_str().unwrap_or("");
        let status = parse_status(status_text);
        let updated = row.updated_time.ms();
        let Some(order) = self.orders.get_mut(cloid) else {
            return Err(account_fatal(
                FatalKind::ForeignOrder,
                format!(
                    "Bitget reported an order this strategy did not place \
                     (clientOid {cloid:?}, status {status_text:?})"
                ),
            ));
        };
        if status == Status::Unknown {
            let reason = format!("Bitget order {cloid} has an unknown status {status_text:?}");
            self.recover(reason);
            return Ok(StateOutcome::Ignored);
        }
        // An ended order, or one ending, that is reported active again: an
        // older state from another connection or read is ignored; a newer
        // one is checked over REST, and a REST read confirming it is fatal.
        let reference = if order.terminal {
            Some(order.terminal_updated_ms)
        } else {
            order.ending.map(|ending| ending.updated_ms)
        };
        if let Some(reference) = reference {
            if status != Status::Active || is_stale(updated, reference) {
                return Ok(StateOutcome::Ignored);
            }
            if origin == Origin::Push {
                order.watch.info_due_ms = Some(now.mono_ms);
                order.watch.since_ms.get_or_insert(now.mono_ms);
                // An ended order may have left the scanned set.
                if !self.active.iter().any(|active| active == cloid) {
                    self.active.push(cloid.to_owned());
                }
                return Ok(StateOutcome::Ignored);
            }
            return Err(fatal(format!(
                "Bitget order {} ({cloid}) is {status_text:?} after it ended",
                order.internal_order_id
            )));
        }
        if let Some(order_id) = row.order_id.as_str() {
            order.order_id = Some(order_id.to_owned());
        }
        let cum = match row.cum_exec_qty.as_str() {
            Some(text) => self
                .units
                .parse_steps(text)
                .map_err(|error| fatal(format!("Bitget order {cloid} cumExecQty: {error}")))?,
            None => 0,
        };
        let created = Stamp::from_ms(row.created_time.ms().or(updated), now.wall);
        let pending = self.pending_fee_steps(cloid);
        let Some(order) = self.orders.get_mut(cloid) else {
            return Ok(StateOutcome::Ignored);
        };
        let kind = match status {
            Status::Active => {
                let missing_fills = cum > order.filled_steps + pending;
                let recancel = origin == Origin::Query && order.om_cancel_pending;
                if missing_fills {
                    order.watch.fills_due_ms.get_or_insert(now.mono_ms);
                }
                self.accept(cloid, created, events);
                if recancel {
                    self.requeue_cancel(cloid, false);
                }
                return Ok(StateOutcome::StillActive);
            }
            Status::Filled => EndKind::Filled,
            Status::Cancelled => EndKind::Cancelled,
            Status::Unknown => return Ok(StateOutcome::Ignored),
        };
        let at = Stamp::from_ms(updated, now.wall);
        if kind == EndKind::Cancelled
            && cum == 0
            && !order.accepted
            && order.tif == Tif::PostOnly
            && is_post_only_cross(row.cancel_reason.as_str())
        {
            let internal_order_id = order.internal_order_id.clone();
            self.end_order(cloid, now, updated);
            events.push(at.event(OrderEvent::Rejected {
                timestamp: at.timestamp(),
                internal_order_id,
                reason: RejectReason::PostOnlyWouldCross(format!(
                    "Bitget cancelled post-only order: {}",
                    row.cancel_reason.as_str().unwrap_or("")
                )),
                transaction_hash: None,
            }));
            return Ok(StateOutcome::Ended);
        }
        order.ending = Some(Ending {
            venue_filled_steps: cum,
            at,
            since_ms: now.mono_ms,
            updated_ms: updated,
        });
        if cum > order.filled_steps + pending && origin != Origin::Push {
            order.watch.fills_due_ms.get_or_insert(now.mono_ms);
        }
        self.accept(cloid, created, events);
        self.try_finish(cloid, now, events)?;
        let ended = self.orders.get(cloid).is_none_or(|order| order.terminal);
        Ok(if ended {
            StateOutcome::Ended
        } else {
            StateOutcome::Ending
        })
    }

    /// Count one fill from a push or a REST read, once.
    pub(crate) fn on_fill(
        &mut self,
        row: &FillRow<'_>,
        source: FillSource,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        self.check_market(&row.category, &row.symbol, "a fill")?;
        if let Some(trade_side) = row.trade_side.as_str() {
            let lower = trade_side.to_ascii_lowercase();
            if ["liquid", "burst", "adl", "delivery", "force"]
                .iter()
                .any(|marker| lower.contains(marker))
            {
                return Err(account_fatal(
                    FatalKind::Liquidation,
                    format!(
                        "Bitget reported a {trade_side} fill on the account (liquidation or ADL)"
                    ),
                ));
            }
        }
        let Some(exec_id) = row.exec_id.as_str() else {
            return Err(fatal("Bitget reported a fill without an execId".to_owned()));
        };
        if self.seen_exec_ids.contains(exec_id) {
            return Ok(());
        }
        let cloid = row.client_oid.as_str().unwrap_or("");
        let Some(order) = self.orders.get(cloid) else {
            return Err(account_fatal(
                FatalKind::ForeignOrder,
                format!(
                    "Bitget reported fill {exec_id} of an order this strategy did not place \
                     (clientOid {cloid:?})"
                ),
            ));
        };
        if order.terminal {
            return Err(fatal(format!(
                "Bitget reported fill {exec_id} of order {} ({cloid}) after it ended",
                order.internal_order_id
            )));
        }
        let fee = parse_fee(row.fee_detail.as_deref(), self.units.quote());
        let fee = match fee {
            Fee::Quote(fee) => fee,
            Fee::Foreign(coin) => {
                return Err(fatal(format!(
                    "Bitget fill {exec_id} charged its fee in {coin}, not {}",
                    self.units.quote()
                )));
            }
            Fee::Invalid(text) => {
                return Err(fatal(format!(
                    "Bitget fill {exec_id} has an invalid fee {text:?}"
                )));
            }
            Fee::Missing if source == FillSource::Rest => {
                return Err(fatal(format!(
                    "Bitget returned fill {exec_id} without its feeDetail"
                )));
            }
            Fee::Missing => {
                if self.pending_fee_fills.contains_key(exec_id) {
                    return Ok(());
                }
                let steps = self.fill_steps(row, exec_id)?;
                self.note_order_id(cloid, row);
                let stamp = Stamp::from_ms(row.time_ms(), now.wall);
                self.accept(cloid, stamp, events);
                self.pending_fee_fills.insert(
                    exec_id.to_owned(),
                    PendingFeeFill {
                        client_oid: cloid.to_owned(),
                        steps,
                        since_ms: now.mono_ms,
                    },
                );
                if let Some(order) = self.orders.get_mut(cloid) {
                    order.watch.fills_due_ms.get_or_insert(now.mono_ms);
                    order.watch.since_ms.get_or_insert(now.mono_ms);
                }
                return self.try_finish(cloid, now, events);
            }
        };
        self.pending_fee_fills.remove(exec_id);
        self.book_fill(row, exec_id, cloid, fee, now, events)
    }

    fn fill_steps(&self, row: &FillRow<'_>, exec_id: &str) -> Result<u64, ExecutionError> {
        let steps = self
            .units
            .parse_steps(row.exec_qty.as_str().unwrap_or(""))
            .map_err(|error| fatal(format!("Bitget fill {exec_id} execQty: {error}")))?;
        if steps == 0 {
            return Err(fatal(format!("Bitget fill {exec_id} has no quantity")));
        }
        Ok(steps)
    }

    fn note_order_id(&mut self, cloid: &str, row: &FillRow<'_>) {
        if let (Some(order), Some(order_id)) = (self.orders.get_mut(cloid), row.order_id.as_str()) {
            order.order_id.get_or_insert_with(|| order_id.to_owned());
        }
    }

    fn book_fill(
        &mut self,
        row: &FillRow<'_>,
        exec_id: &str,
        cloid: &str,
        fee: f64,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let steps = self.fill_steps(row, exec_id)?;
        let price = row
            .exec_price
            .as_str()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .filter(|price| price.is_finite() && *price > 0.0)
            .ok_or_else(|| fatal(format!("Bitget fill {exec_id} has an invalid execPrice")))?;
        let side = match row.side.as_str() {
            Some("buy") => Side::Buy,
            Some("sell") => Side::Sell,
            other => {
                return Err(fatal(format!("Bitget fill {exec_id} has side {other:?}")));
            }
        };
        let stamp = Stamp::from_ms(row.time_ms(), now.wall);
        self.note_order_id(cloid, row);
        self.accept(cloid, stamp, events);
        let quantity = self.units.steps_to_base(steps);
        let Some(order) = self.orders.get_mut(cloid) else {
            return Ok(());
        };
        if side != order.side {
            return Err(fatal(format!(
                "Bitget fill {exec_id} side {side:?} does not match order {} ({:?})",
                order.internal_order_id, order.side
            )));
        }
        order.filled_steps += steps;
        if order.filled_steps > order.quantity_steps {
            return Err(fatal(format!(
                "Bitget filled order {} past its size ({} > {} steps)",
                order.internal_order_id, order.filled_steps, order.quantity_steps
            )));
        }
        order.exec_ids.push(exec_id.to_owned());
        let left_book = order.filled_steps == order.quantity_steps;
        let internal_order_id = order.internal_order_id.clone();
        self.seen_exec_ids.insert(exec_id.to_owned());
        self.position_steps += match side {
            Side::Buy => i128::from(steps),
            Side::Sell => -i128::from(steps),
        };
        let liquidity = match row.trade_scope.as_str() {
            Some(scope) if scope.eq_ignore_ascii_case("maker") => FillLiquidity::Passive,
            Some(scope) if scope.eq_ignore_ascii_case("taker") => FillLiquidity::Aggressive,
            _ => FillLiquidity::Unknown,
        };
        events.push(stamp.event(OrderEvent::Filled {
            timestamp: stamp.timestamp(),
            internal_order_id,
            fill_id: exec_id.to_owned(),
            liquidity,
            side,
            price,
            quantity,
            fee_quote: fee,
            transaction_hash: None,
            left_book,
        }));
        self.try_finish(cloid, now, events)
    }
}
