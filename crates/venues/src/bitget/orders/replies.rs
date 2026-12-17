//! Inbound private websocket frames: routing, and the answers to the
//! `place-order`, `cancel-order`, and `batch-cancel` requests the adapter
//! sends.
//!
//! A successful trade answer is `{"event":"trade","code":"0","id":...,
//! "args":[...]}` and carries no filled quantity; a refused one is
//! `{"event":"error","code":"25204","msg":...,"id":...}`. A `batch-cancel`
//! answers order by order in `args[]`; an order missing from them stays
//! unanswered for the watchdog to look up.

use super::events::{OrderRow, Origin};
use super::{BitgetOrders, CancelState, InFlight, Now, Tif, fatal};
use crate::worker::{Stamp, VenueEvent};
use monte_core::VenueOrderId;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

/// A JSON scalar read as text whatever its type (`"0"` and `0` alike), or
/// nothing for `null` and a missing field.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Loose<'a>(pub(crate) Option<Cow<'a, str>>);

impl<'a> Loose<'a> {
    pub(crate) fn as_str(&self) -> Option<&str> {
        self.0.as_deref().filter(|text| !text.is_empty())
    }

    pub(crate) fn ms(&self) -> Option<u64> {
        self.as_str()?
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|&ms| ms > 0)
    }

    pub(crate) fn into_owned(self) -> Loose<'static> {
        Loose(self.0.map(|text| Cow::Owned(text.into_owned())))
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for Loose<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LooseVisitor<'a>(PhantomData<&'a ()>);

        impl<'de: 'a, 'a> Visitor<'de> for LooseVisitor<'a> {
            type Value = Loose<'a>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, number, boolean, or null")
            }

            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Borrowed(v))))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Owned(v.to_owned()))))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Owned(v))))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Owned(v.to_string()))))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Owned(v.to_string()))))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Owned(v.to_string()))))
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(Loose(Some(Cow::Owned(v.to_string()))))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(Loose(None))
            }

            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(Loose(None))
            }

            fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
                d.deserialize_any(self)
            }
        }

        deserializer.deserialize_any(LooseVisitor(PhantomData))
    }
}

/// One private websocket text frame: a login, subscribe, trade answer,
/// error, or push.
#[derive(Deserialize)]
struct WsFrame<'a> {
    #[serde(borrow, default)]
    event: Loose<'a>,
    #[serde(borrow, default)]
    code: Loose<'a>,
    #[serde(borrow, default)]
    msg: Loose<'a>,
    #[serde(borrow, default)]
    id: Loose<'a>,
    #[serde(borrow, default)]
    ts: Loose<'a>,
    #[serde(borrow, default)]
    arg: Option<PushArg<'a>>,
    #[serde(borrow, default)]
    args: Option<Vec<ReplyArg<'a>>>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct PushArg<'a> {
    #[serde(borrow, default)]
    topic: Loose<'a>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplyArg<'a> {
    #[serde(borrow, default)]
    client_oid: Loose<'a>,
    #[serde(borrow, default)]
    order_id: Loose<'a>,
    #[serde(borrow, default)]
    code: Loose<'a>,
    #[serde(borrow, default)]
    msg: Loose<'a>,
    #[serde(borrow, default)]
    c_time: Loose<'a>,
}

/// How a Bitget error code is handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodeKind {
    /// The order does not exist (`25204` and its siblings).
    NotFound,
    /// The request may or may not have run: read the order back.
    Unknown,
    RateLimited,
    /// A refusal: the request did nothing.
    Refused,
}

pub(crate) fn code_kind(code: &str) -> CodeKind {
    match code {
        "25204" | "22001" | "43001" | "24056" => CodeKind::NotFound,
        // Bitget asks to look the order up by `clientOid` after these; a
        // duplicate `clientOid` also means an order with it exists.
        "40010" | "40725" | "45001" | "25000" | "25001" | "40910" | "40015" | "25212" | "50060" => {
            CodeKind::Unknown
        }
        "429" | "25004" | "40500" | "30006" | "30007" => CodeKind::RateLimited,
        _ => CodeKind::Refused,
    }
}

/// The reject reason for a Bitget error code (Bitget UTA v3 error code
/// pages): a refusal names the rule it broke where the code says one.
pub(crate) fn classify(code: &str, msg: &str) -> RejectReason {
    let text = if msg.is_empty() {
        format!("Bitget error {code}")
    } else {
        format!("Bitget {code}: {msg}")
    };
    match code {
        "25204" | "22001" | "43001" | "24056" => RejectReason::OrderNotLive(text),
        "429" | "25004" | "40500" | "30006" | "30007" => RejectReason::RateLimited(text),
        // Size under the minimum or off its precision.
        "25207" | "25610" | "25611" => RejectReason::InvalidSize(text),
        // Price not a multiple of the tick.
        "25244" => RejectReason::InvalidPrice(text),
        // Order value under the minimum.
        "43027" | "45110" => RejectReason::BelowMinimumValue(text),
        // Parameter validation failures.
        "40017" | "40034" | "25200" | "41101" => RejectReason::InvalidOrder(text),
        // Unknown outcome: not known to have run.
        "40010" | "40725" | "45001" | "25000" | "25001" | "40910" | "40015" => {
            RejectReason::NotSent(text)
        }
        // Insufficient margin, price bands, position limits, account state,
        // and anything else Bitget refuses.
        _ => RejectReason::VenueError(text),
    }
}

impl BitgetOrders {
    /// Process one text frame from a private websocket.
    pub(crate) fn on_text(
        &mut self,
        text: &str,
        now: Now,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let frame: WsFrame<'_> = serde_json::from_str(text)
            .map_err(|error| fatal(format!("Bitget sent an unreadable frame ({error}): {text}")))?;
        let mut events = Vec::new();
        match frame.event.as_str() {
            Some("trade") => self.on_trade_reply(&frame, now, &mut events)?,
            Some("error") => self.on_error_frame(&frame, now, &mut events)?,
            Some(_) => {}
            None => {
                let topic = frame.arg.as_ref().and_then(|arg| arg.topic.as_str());
                if let (Some(topic), Some(data)) = (topic, frame.data) {
                    match topic {
                        "order" => {
                            let rows: Vec<OrderRow<'_>> = serde_json::from_str(data.get())
                                .map_err(|error| {
                                    fatal(format!(
                                        "Bitget sent an unreadable order push ({error}): {text}"
                                    ))
                                })?;
                            for row in &rows {
                                self.apply_order_state(row, Origin::Push, now, &mut events)?;
                            }
                        }
                        "fill" => {
                            let rows: Vec<super::FillRow<'_>> = serde_json::from_str(data.get())
                                .map_err(|error| {
                                    fatal(format!(
                                        "Bitget sent an unreadable fill push ({error}): {text}"
                                    ))
                                })?;
                            for row in &rows {
                                self.on_fill(
                                    row,
                                    super::events::FillSource::Push,
                                    now,
                                    &mut events,
                                )?;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(events)
    }

    fn on_trade_reply(
        &mut self,
        frame: &WsFrame<'_>,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let Some(request) = frame.id.as_str().and_then(|id| self.in_flight.remove(id)) else {
            return Ok(());
        };
        let code = frame.code.as_str().unwrap_or("0");
        let msg = frame.msg.as_str().unwrap_or("");
        let at = Stamp::from_ms(frame.ts.ms(), now.wall);
        let args = frame.args.as_deref().unwrap_or(&[]);
        match request {
            InFlight::Place(cloid) => {
                if is_success(code) {
                    let arg = args
                        .iter()
                        .find(|arg| arg.client_oid.as_str() == Some(cloid.as_str()))
                        .or(args.first());
                    self.on_place_ack(&cloid, arg, at, now, events);
                } else {
                    self.on_place_error(&cloid, code, msg, at, now, events);
                }
            }
            InFlight::Cancel(cloid) => {
                if is_success(code) {
                    self.on_cancel_ack(&cloid, now);
                } else {
                    self.on_cancel_error(&cloid, code, msg, at, now, events);
                }
            }
            InFlight::BatchCancel(cloids) => {
                if !is_success(code) && args.is_empty() {
                    self.batch_failed(&cloids);
                    return Ok(());
                }
                for cloid in &cloids {
                    let Some(arg) = args
                        .iter()
                        .find(|arg| arg.client_oid.as_str() == Some(cloid.as_str()))
                    else {
                        // Unanswered: stays `Sent` for the watchdog.
                        continue;
                    };
                    let item_code = arg.code.as_str().unwrap_or("0");
                    if is_success(item_code) {
                        self.on_cancel_ack(cloid, now);
                    } else {
                        let item_msg = arg.msg.as_str().unwrap_or("");
                        self.on_cancel_error(cloid, item_code, item_msg, at, now, events);
                    }
                }
            }
        }
        Ok(())
    }

    fn on_error_frame(
        &mut self,
        frame: &WsFrame<'_>,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let code = frame.code.as_str().unwrap_or("");
        let msg = frame.msg.as_str().unwrap_or("");
        let Some(id) = frame.id.as_str() else {
            // An error of the connection itself: reconnect and reconcile.
            self.recover(format!("Bitget websocket error {code}: {msg}"));
            return Ok(());
        };
        let Some(request) = self.in_flight.remove(id) else {
            return Ok(());
        };
        let at = Stamp::from_ms(frame.ts.ms(), now.wall);
        match request {
            InFlight::Place(cloid) => self.on_place_error(&cloid, code, msg, at, now, events),
            InFlight::Cancel(cloid) => self.on_cancel_error(&cloid, code, msg, at, now, events),
            InFlight::BatchCancel(cloids) => self.batch_failed(&cloids),
        }
        Ok(())
    }

    /// A `batch-cancel` refused as a whole: cancel each order on its own.
    fn batch_failed(&mut self, cloids: &[String]) {
        for cloid in cloids {
            if let Some(order) = self.orders.get_mut(cloid) {
                if matches!(order.cancel, CancelState::Sent { .. }) {
                    order.cancel = CancelState::None;
                }
            }
            self.requeue_cancel(cloid, true);
        }
    }

    fn on_place_ack(
        &mut self,
        cloid: &str,
        arg: Option<&ReplyArg<'_>>,
        at: Stamp,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.terminal {
            return;
        }
        if let Some(order_id) = arg.and_then(|arg| arg.order_id.as_str()) {
            order.order_id = Some(order_id.to_owned());
        }
        order.placing = false;
        order.placing_acked_at_ms = Some(now.mono_ms);
        // A `post_only` or `ioc` acknowledgment precedes matching: wait for
        // the push to accept or refuse it.
        if order.tif == Tif::Gtc && !order.accepted {
            order.accepted = true;
            let stamp = arg
                .and_then(|arg| arg.c_time.ms())
                .map_or(at, |ms| Stamp::from_ms(Some(ms), now.wall));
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

    fn on_place_error(
        &mut self,
        cloid: &str,
        code: &str,
        msg: &str,
        at: Stamp,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.terminal {
            return;
        }
        let contradicted = order.accepted || order.filled_steps > 0 || order.ending.is_some();
        if contradicted || code_kind(code) == CodeKind::Unknown {
            // Whatever became of it, Bitget's order state says.
            order.placing = false;
            order.watch.info_due_ms.get_or_insert(now.mono_ms);
            order.watch.since_ms.get_or_insert(now.mono_ms);
            return;
        }
        order.placing = false;
        order.terminal = true;
        order.ended_at_ms = Some(now.mono_ms);
        let internal_order_id = order.internal_order_id.clone();
        self.queued_cancels.retain(|queued| queued != cloid);
        self.ended_push(now, cloid);
        events.push(at.event(OrderEvent::Rejected {
            timestamp: at.timestamp(),
            internal_order_id,
            reason: classify(code, msg),
            transaction_hash: None,
        }));
    }

    fn on_cancel_ack(&mut self, cloid: &str, now: Now) {
        if let Some(order) = self.orders.get_mut(cloid) {
            if !order.terminal && order.ending.is_none() {
                order.cancel = CancelState::Acked { at_ms: now.mono_ms };
                order.cancel_retry_attempt = 0;
            }
        }
    }

    /// A refused cancel, by what Bitget's code means and the order manager's
    /// state (see the module docs of [`super`]).
    pub(crate) fn on_cancel_error(
        &mut self,
        cloid: &str,
        code: &str,
        msg: &str,
        at: Stamp,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.terminal || order.ending.is_some() {
            // Its ending answers the manager.
            order.cancel = CancelState::None;
            return;
        }
        match code_kind(code) {
            CodeKind::NotFound => {
                if order.cancel_early && !order.cancel_early_retried {
                    order.cancel_early = false;
                    if order.placing {
                        order.cancel = CancelState::Deferred;
                    } else {
                        order.cancel_early_retried = true;
                        order.cancel = CancelState::None;
                        self.requeue_cancel(cloid, false);
                    }
                    return;
                }
                order.cancel_early = false;
                if order.accepted {
                    if !order.om_pending_fill {
                        order.om_pending_fill = true;
                        order.om_pending_fill_since_ms.get_or_insert(now.mono_ms);
                        events.push(at.event(OrderEvent::CancelRejected {
                            timestamp: at.timestamp(),
                            internal_order_id: order.internal_order_id.clone(),
                            reason: RejectReason::OrderAlreadyFilled,
                            transaction_hash: None,
                        }));
                    }
                    order.cancel = CancelState::None;
                } else {
                    // `CancelRejected` would return the manager's
                    // `PendingSubmitAndCancel` to `PendingSubmit`: keep it
                    // cancelling and let the order's state decide.
                    order.cancel = CancelState::Acked { at_ms: now.mono_ms };
                }
                order.watch.info_due_ms = Some(now.mono_ms);
                order.watch.since_ms.get_or_insert(now.mono_ms);
            }
            CodeKind::Unknown => {
                order.cancel = CancelState::Acked { at_ms: now.mono_ms };
                order.watch.info_due_ms = Some(now.mono_ms);
                order.watch.since_ms.get_or_insert(now.mono_ms);
            }
            CodeKind::RateLimited | CodeKind::Refused => {
                order.cancel_early = false;
                if order.om_pending_fill {
                    // The manager waits in `PendingFill` and cannot cancel
                    // again: retry it here, with backoff.
                    let attempt = order.cancel_retry_attempt.min(super::BACKOFF_MS.len() - 1);
                    order.cancel = CancelState::None;
                    order.cancel_retry_due_ms = Some(now.mono_ms + super::BACKOFF_MS[attempt]);
                    order.cancel_retry_attempt += 1;
                    return;
                }
                order.cancel = CancelState::None;
                order.om_cancel_pending = false;
                events.push(at.event(OrderEvent::CancelRejected {
                    timestamp: at.timestamp(),
                    internal_order_id: order.internal_order_id.clone(),
                    reason: classify(code, msg),
                    transaction_hash: None,
                }));
            }
        }
    }

    pub(crate) fn ended_push(&mut self, now: Now, cloid: &str) {
        self.ended.push_back((now.mono_ms, cloid.to_owned()));
    }
}

fn is_success(code: &str) -> bool {
    matches!(code, "0" | "00000")
}
