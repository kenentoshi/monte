//! Tests for Bitget order entry: the order state driven into a real
//! `monte_execution::OrderManager` (every event it emits must be a valid
//! transition), and the live session against a fake Bitget websocket and
//! REST venue.

use super::live::{BitgetLiveConfig, RecoveryLimits, Timing, spawn_live_venue_with};
use super::orders::{
    BitgetOrders, CancelOutcome, FillRow, MAX_BATCH_CANCEL, Now, OrderRow, QueryKind, RestOutcome,
};
use super::units::OrderUnits;
use super::{
    BitgetCredentials, BitgetDeadManSwitch, BitgetNetwork, Category, DEFINITION_SCHEMA_VERSION,
    MarketDefinition,
};
use crate::worker::VenueEvent;
use futures_util::{SinkExt, StreamExt};
use monte_actors::OrderIntent;
use monte_core::{ActorId, InstrumentId, InternalOrderId, Side};
use monte_execution::{
    ExecutionError, ExecutionVenue, FillLiquidity, OrderEvent, OrderManager, OrderRequest,
    OrderStatus, RejectReason,
};
use proptest::prelude::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc as tokio_mpsc;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const INSTRUMENT: &str = "BITGET.ETHUSDTP";
const SYMBOL: &str = "ETHUSDT";

fn definition() -> MarketDefinition {
    MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: INSTRUMENT.to_owned(),
        category: Category::Perp,
        symbol: SYMBOL.to_owned(),
        base: "ETH".to_owned(),
        quote: "USDT".to_owned(),
        tick_size: "0.01".to_owned(),
        qty_step: "0.01".to_owned(),
        min_size: Some("0.01".to_owned()),
        min_notional: Some("5".to_owned()),
    }
}

fn units() -> OrderUnits {
    OrderUnits::from_definition(&definition()).unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Gtc,
    PostOnly,
    Ioc,
}

/// The order state and a real order manager, stepped by hand.
struct Harness {
    orders: BitgetOrders,
    manager: OrderManager,
    mono_ms: u64,
    events: Vec<OrderEvent>,
}

fn is_terminal_event(event: &OrderEvent) -> bool {
    matches!(
        event,
        OrderEvent::CancelAccepted { .. }
            | OrderEvent::Expired { .. }
            | OrderEvent::Rejected { .. }
    ) || matches!(
        event,
        OrderEvent::Filled {
            left_book: true,
            ..
        }
    )
}

impl Harness {
    fn new() -> Self {
        Self {
            orders: BitgetOrders::new(InstrumentId::from(INSTRUMENT), units(), 0xabc),
            manager: OrderManager::new("Strategy:test"),
            mono_ms: 1_000,
            events: Vec::new(),
        }
    }

    fn now(&self) -> Now {
        Now {
            wall: 1_797_000_000_000_000_000 + self.mono_ms * 1_000_000,
            mono_ms: self.mono_ms,
        }
    }

    fn advance(&mut self, ms: u64) {
        self.mono_ms += ms;
    }

    fn apply(&mut self, events: Vec<VenueEvent>) {
        for event in events {
            let event = event.event;
            if let Err(error) = self.manager.apply_order_event(event.clone()) {
                panic!("order manager refused {event:?}: {error:?}");
            }
            self.events.push(event);
        }
    }

    fn submit(&mut self, kind: Kind, side: Side, price: f64, quantity: f64) -> InternalOrderId {
        let actor_id = ActorId::from("Quoter:q");
        let instrument = InstrumentId::from(INSTRUMENT);
        let intent = match kind {
            Kind::Ioc => OrderIntent::SubmitIoc {
                actor_id,
                instrument,
                side,
                limit_price: price,
                quantity,
            },
            Kind::Gtc | Kind::PostOnly => OrderIntent::SubmitLimit {
                actor_id,
                instrument,
                side,
                price,
                quantity,
                post_only: kind == Kind::PostOnly,
            },
        };
        let mut requests = self
            .manager
            .apply_intents([intent], self.now().wall)
            .unwrap();
        let OrderRequest::Submit(submit) = requests.remove(0) else {
            panic!("expected a submit");
        };
        let id = submit.internal_order_id.clone();
        self.orders.prepare_submit(submit).unwrap();
        id
    }

    fn cancel(&mut self, id: &InternalOrderId) {
        let intent = OrderIntent::CancelOrder {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            internal_order_id: id.clone(),
        };
        let Ok(requests) = self.manager.apply_intents([intent], self.now().wall) else {
            return;
        };
        for request in requests {
            let OrderRequest::Cancel(cancel) = request else {
                panic!("expected a cancel");
            };
            let now = self.now();
            match self.orders.prepare_cancel(&cancel, now) {
                CancelOutcome::AbortedBeforeSend(event) => self.apply(vec![event]),
                CancelOutcome::Refused(reason) => {
                    self.apply(vec![VenueEvent::local(OrderEvent::CancelRejected {
                        timestamp: now.wall,
                        internal_order_id: cancel.internal_order_id.clone(),
                        reason,
                        transaction_hash: None,
                    })])
                }
                CancelOutcome::Queued | CancelOutcome::Covered => {}
            }
        }
    }

    /// Every frame the order state would write now, cancels batched when
    /// `batch` and two or more are ready.
    fn flush(&mut self, batch: bool) -> Vec<Value> {
        let mut frames = Vec::new();
        loop {
            let now = self.now();
            let ready = self.orders.ready_cancels();
            let frame = if ready > 0 {
                if batch && ready >= 2 && !self.orders.next_cancel_is_single() {
                    self.orders.build_batch_cancel(MAX_BATCH_CANCEL, now)
                } else {
                    self.orders.build_single_cancel(now)
                }
            } else {
                self.orders.build_submit(true, now)
            };
            let Some(frame) = frame else {
                break;
            };
            frames.push(serde_json::from_str(&frame.text).unwrap());
        }
        frames
    }

    fn recv(&mut self, frame: Value) {
        let now = self.now();
        match self.orders.on_text(&frame.to_string(), now) {
            Ok(events) => self.apply(events),
            Err(error) => panic!("unexpected fatal {error} on {frame}"),
        }
    }

    fn recv_fatal(&mut self, frame: Value) -> ExecutionError {
        let now = self.now();
        match self.orders.on_text(&frame.to_string(), now) {
            Ok(events) => panic!("expected a fatal on {frame}, got {events:?}"),
            Err(error) => error,
        }
    }

    fn info(
        &mut self,
        cloid: &str,
        outcome: RestOutcome<OrderRow<'static>>,
    ) -> Result<(), ExecutionError> {
        let now = self.now();
        let mut events = Vec::new();
        let result = self.orders.on_order_info(cloid, outcome, now, &mut events);
        self.apply(events);
        result
    }

    fn fills(
        &mut self,
        cloid: &str,
        outcome: RestOutcome<Vec<FillRow<'static>>>,
    ) -> Result<(), ExecutionError> {
        let now = self.now();
        let mut events = Vec::new();
        let result = self.orders.on_order_fills(cloid, outcome, now, &mut events);
        self.apply(events);
        result
    }

    fn tick(&mut self) {
        let now = self.now();
        self.orders.tick(now);
    }

    fn due(&mut self) -> Vec<(String, QueryKind)> {
        let now = self.now();
        self.orders
            .take_due_queries(now, 4)
            .into_iter()
            .map(|query| (query.client_oid, query.kind))
            .collect()
    }

    fn cloid(&self, id: &InternalOrderId) -> String {
        self.orders.by_internal[id].clone()
    }

    fn status(&self, id: &InternalOrderId) -> OrderStatus {
        self.manager.live_order(id).unwrap().status
    }

    fn terminal_events(&self, id: &InternalOrderId) -> usize {
        self.events
            .iter()
            .filter(|event| event.internal_order_id() == id && is_terminal_event(event))
            .count()
    }
}

fn ack(request: &Value, order_id: &str) -> Value {
    json!({
        "event": "trade", "code": "0", "msg": "Success", "id": request["id"],
        "topic": request["topic"], "ts": "1797000000100",
        "args": [{"clientOid": request["args"][0]["clientOid"], "orderId": order_id,
                  "symbol": SYMBOL, "cTime": "1797000000099"}]
    })
}

fn error_reply(request: &Value, code: &str, msg: &str) -> Value {
    json!({"event": "error", "code": code, "msg": msg, "id": request["id"]})
}

fn order_push(cloid: &str, status: &str, cum: &str, updated: u64, reason: &str) -> Value {
    json!({
        "action": "snapshot", "arg": {"instType": "UTA", "topic": "order"},
        "data": [order_json(cloid, status, cum, updated, reason)], "ts": updated
    })
}

fn order_json(cloid: &str, status: &str, cum: &str, updated: u64, reason: &str) -> Value {
    json!({
        "category": "usdt-futures", "symbol": SYMBOL, "orderId": format!("oid-{cloid}"),
        "clientOid": cloid, "orderStatus": status, "price": "1000", "qty": "0.02",
        "cumExecQty": cum, "avgPrice": "0", "cancelReason": reason, "timeInForce": "gtc",
        "side": "buy", "delegateType": "normal", "feeDetail": [],
        "createdTime": "1797000000000", "updatedTime": updated.to_string()
    })
}

fn order_row(cloid: &str, status: &str, cum: &str, updated: u64) -> OrderRow<'static> {
    let mut value = order_json(cloid, status, cum, updated, "");
    // REST spells the category in upper case.
    value["category"] = json!("USDT-FUTURES");
    let text = value.to_string();
    serde_json::from_str::<OrderRow<'_>>(&text)
        .unwrap()
        .into_owned()
}

fn fill_json(cloid: &str, exec_id: &str, qty: &str, fee: Option<Value>) -> Value {
    let mut fill = json!({
        "category": "usdt-futures", "symbol": SYMBOL, "orderId": format!("oid-{cloid}"),
        "clientOid": cloid, "execId": exec_id, "side": "buy", "orderType": "limit",
        "execPrice": "1000", "execQty": qty, "execValue": "10", "tradeScope": "maker",
        "tradeSide": "open", "execTime": "1797000000200", "updatedTime": "1797000000200"
    });
    if let Some(fee) = fee {
        fill["feeDetail"] = fee;
    }
    fill
}

fn fee(amount: &str) -> Option<Value> {
    Some(json!([{"feeCoin": "USDT", "fee": amount}]))
}

fn fill_push(cloid: &str, exec_id: &str, qty: &str, fee: Option<Value>) -> Value {
    json!({
        "action": "snapshot", "arg": {"instType": "UTA", "topic": "fill"},
        "data": [fill_json(cloid, exec_id, qty, fee)], "ts": 1797000000200u64
    })
}

fn fill_row(cloid: &str, exec_id: &str, qty: &str, fee: Option<Value>) -> FillRow<'static> {
    let mut value = fill_json(cloid, exec_id, qty, fee);
    value["category"] = json!("USDT-FUTURES");
    let text = value.to_string();
    serde_json::from_str::<FillRow<'_>>(&text)
        .unwrap()
        .into_owned()
}

#[test]
fn gtc_lifecycle_places_fills_with_rebate_and_cancels() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let frames = h.flush(true);
    assert_eq!(frames.len(), 1);
    let place = &frames[0];
    assert_eq!(place["op"], "trade");
    assert_eq!(place["topic"], "place-order");
    assert_eq!(place["category"], "usdt-futures");
    let args = &place["args"][0];
    assert_eq!(args["symbol"], SYMBOL);
    assert_eq!(args["side"], "buy");
    assert_eq!(args["orderType"], "limit");
    assert_eq!(args["qty"], "0.02");
    assert_eq!(args["price"], "1000");
    assert_eq!(args["timeInForce"], "gtc");
    assert_eq!(args["reduceOnly"], "no");
    let cloid = args["clientOid"].as_str().unwrap().to_owned();
    assert!(
        cloid.starts_with("bg_") && cloid.len() <= 29 && cloid.is_ascii(),
        "{cloid}"
    );

    h.recv(ack(place, "oid-1"));
    assert_eq!(h.status(&id), OrderStatus::Resting);
    // A maker rebate is negative in `feeDetail` and stays negative.
    h.recv(fill_push(&cloid, "e1", "0.01", fee("-0.002")));
    match h.events.last().unwrap() {
        OrderEvent::Filled {
            fee_quote,
            liquidity,
            quantity,
            left_book,
            ..
        } => {
            assert!((fee_quote + 0.002).abs() < 1e-12);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!((quantity - 0.01).abs() < 1e-12);
            assert!(!left_book);
        }
        other => panic!("expected a fill, got {other:?}"),
    }
    assert_eq!(h.orders.position_steps(), 1);

    h.cancel(&id);
    let frames = h.flush(true);
    assert_eq!(frames[0]["topic"], "cancel-order");
    assert_eq!(frames[0]["args"][0]["clientOid"], cloid.as_str());
    h.recv(ack(&frames[0], "oid-1"));
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0.01",
        1797000000300,
        "normal_cancel",
    ));
    assert_eq!(h.status(&id), OrderStatus::Canceled);
    assert_eq!(h.terminal_events(&id), 1);
    assert!(!h.orders.has_open_orders());
}

#[test]
fn post_only_cross_pushed_before_its_ack_is_rejected_once() {
    let mut h = Harness::new();
    let id = h.submit(Kind::PostOnly, Side::Buy, 1000.0, 0.02);
    let place = h.flush(true).remove(0);
    assert_eq!(place["args"][0]["timeInForce"], "post_only");
    let cloid = h.cloid(&id);
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0",
        1797000000100,
        "post_only_fill_cancel",
    ));
    assert!(matches!(
        h.events.last(),
        Some(OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        })
    ));
    h.recv(ack(&place, "oid-1"));
    assert_eq!(h.status(&id), OrderStatus::Rejected);
    assert_eq!(h.terminal_events(&id), 1);
}

#[test]
fn unmatched_ioc_is_accepted_then_expires_and_a_partial_ioc_waits_for_its_fill() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Ioc, Side::Buy, 1000.0, 0.02);
    let place = h.flush(true).remove(0);
    assert_eq!(place["args"][0]["timeInForce"], "ioc");
    let cloid = h.cloid(&id);
    h.recv(ack(&place, "oid-1"));
    assert!(
        h.events.is_empty(),
        "an ioc acknowledgment precedes matching"
    );
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0",
        1797000000100,
        "ioc_cancel",
    ));
    assert!(matches!(h.events[0], OrderEvent::Accepted { .. }));
    assert!(matches!(h.events[1], OrderEvent::Expired { .. }));
    assert_eq!(h.status(&id), OrderStatus::Expired);

    let id = h.submit(Kind::Ioc, Side::Buy, 1000.0, 0.02);
    let place = h.flush(true).remove(0);
    let cloid = h.cloid(&id);
    h.recv(ack(&place, "oid-2"));
    // The order ends before its fill is pushed: it waits for it.
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0.01",
        1797000000100,
        "ioc_cancel",
    ));
    assert_eq!(h.terminal_events(&id), 0);
    h.recv(fill_push(&cloid, "e9", "0.01", fee("0.006")));
    assert_eq!(h.status(&id), OrderStatus::Expired);
    assert_eq!(h.terminal_events(&id), 1);
}

#[test]
fn cancel_of_an_unwritten_placement_answers_both_locally() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    assert!(h.orders.is_queued(&id));
    h.cancel(&id);
    assert!(matches!(
        h.events.last(),
        Some(OrderEvent::CancelAccepted { .. })
    ));
    assert_eq!(h.status(&id), OrderStatus::Canceled);
    assert!(!h.orders.is_queued(&id));
    assert!(h.flush(true).is_empty(), "nothing reaches the wire");
}

#[test]
fn replace_is_refused_and_the_parent_keeps_resting() {
    let mut h = Harness::new();
    let id = h.submit(Kind::PostOnly, Side::Buy, 1000.0, 0.02);
    let place = h.flush(true).remove(0);
    let cloid = h.cloid(&id);
    h.recv(ack(&place, "oid-1"));
    h.recv(order_push(&cloid, "live", "0", 1797000000100, ""));
    let mut requests = h
        .manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from(INSTRUMENT),
                side: Side::Buy,
                price: 999.0,
                quantity: 0.02,
            }],
            h.now().wall,
        )
        .unwrap();
    // `ModifySupport::Unsupported`: the manager cancels and submits instead
    // of sending a replace; a replace that does arrive is refused.
    if let Some(OrderRequest::Replace(replace)) = requests.pop() {
        let events = h.orders.prepare_replace(&replace, h.now());
        h.apply(events);
        assert_eq!(h.status(&id), OrderStatus::Resting);
    }
}

#[derive(Clone, Copy, Debug)]
enum Truth {
    NoFill,
    Partial,
    Full,
    Resting,
}

#[derive(Clone, Copy, Debug)]
enum CancelPath {
    NotFoundTwice,
    NotFoundThenOk,
    OtherError,
}

/// One cell of the early-cancel matrix: a cancel sent before the placement's
/// acknowledgment is refused `25204`, sent again at the acknowledgment, and
/// answered per `path`, while the order's real fate is `truth`.
fn run_matrix_case(kind: Kind, truth: Truth, path: CancelPath) {
    let label = format!("{kind:?} {truth:?} {path:?}");
    let mut h = Harness::new();
    let id = h.submit(kind, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.cancel(&id);
    let mut early = h.flush(true);
    if kind == Kind::Ioc {
        // The order manager never cancels an IOC: Bitget ends it.
        assert!(early.is_empty(), "{label}: an IOC got a cancel");
        h.recv(ack(&place, &format!("oid-{cloid}")));
        match truth {
            Truth::NoFill | Truth::Resting => {
                h.recv(order_push(
                    &cloid,
                    "cancelled",
                    "0",
                    1797000000600,
                    "ioc_cancel",
                ));
            }
            Truth::Partial => {
                h.recv(fill_push(&cloid, "p1", "0.01", fee("0.01")));
                h.recv(order_push(
                    &cloid,
                    "cancelled",
                    "0.01",
                    1797000000600,
                    "ioc_cancel",
                ));
            }
            Truth::Full => {
                h.recv(fill_push(&cloid, "f1", "0.02", fee("0.02")));
                h.recv(order_push(&cloid, "filled", "0.02", 1797000000600, ""));
            }
        }
        assert!(!h.orders.has_open_orders(), "{label}");
        assert_eq!(h.terminal_events(&id), 1, "{label}: {:?}", h.events);
        return;
    }
    let early = early.remove(0);
    assert_eq!(early["topic"], "cancel-order", "{label}");
    // The cancel overtook the placement.
    h.recv(error_reply(&early, "25204", "Order does not exist"));
    h.recv(ack(&place, &format!("oid-{cloid}")));
    let again = h.flush(true);
    assert_eq!(
        again.len(),
        1,
        "{label}: deferred cancel goes again at the ack"
    );
    let second = again[0].clone();
    let mut updated = 1797000000500;
    let deliver_truth = |h: &mut Harness, updated: &mut u64| {
        *updated += 10;
        match truth {
            Truth::NoFill => h.recv(order_push(
                &cloid,
                "cancelled",
                "0",
                *updated,
                "normal_cancel",
            )),
            Truth::Partial => {
                h.recv(fill_push(&cloid, "p1", "0.01", fee("0.01")));
                h.recv(order_push(
                    &cloid,
                    "cancelled",
                    "0.01",
                    *updated,
                    "normal_cancel",
                ));
            }
            Truth::Full => {
                h.recv(fill_push(&cloid, "f1", "0.02", fee("0.02")));
                h.recv(order_push(&cloid, "filled", "0.02", *updated, ""));
            }
            Truth::Resting => {}
        }
    };
    // Cancels the venue answers after the scripted reply: taken, then ended.
    let settle_cancels = |h: &mut Harness, updated: &mut u64| {
        for _ in 0..5 {
            for frame in h.flush(true) {
                if frame["topic"] == "cancel-order" {
                    h.recv(ack(&frame, "x"));
                    *updated += 10;
                    h.recv(order_push(
                        &cloid,
                        "cancelled",
                        "0",
                        *updated,
                        "normal_cancel",
                    ));
                }
            }
        }
    };
    match path {
        CancelPath::NotFoundTwice => {
            h.recv(error_reply(&second, "25204", "Order does not exist"));
            // Bitget's order state decides.
            let due = h.due();
            assert_eq!(due, vec![(cloid.clone(), QueryKind::Info)], "{label}");
            match truth {
                Truth::Resting => {
                    h.info(
                        &cloid,
                        RestOutcome::Found(order_row(&cloid, "live", "0", updated)),
                    )
                    .unwrap();
                    settle_cancels(&mut h, &mut updated);
                }
                _ => {
                    deliver_truth(&mut h, &mut updated);
                    let status = if matches!(truth, Truth::Full) {
                        "filled"
                    } else {
                        "cancelled"
                    };
                    let cum = match truth {
                        Truth::Partial => "0.01",
                        Truth::Full => "0.02",
                        _ => "0",
                    };
                    h.info(
                        &cloid,
                        RestOutcome::Found(order_row(&cloid, status, cum, updated)),
                    )
                    .unwrap();
                }
            }
        }
        CancelPath::NotFoundThenOk => {
            h.recv(ack(&second, "x"));
            match truth {
                Truth::Resting => {
                    h.advance(2_100);
                    h.tick();
                    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Info)], "{label}");
                    h.info(
                        &cloid,
                        RestOutcome::Found(order_row(&cloid, "new", "0", updated)),
                    )
                    .unwrap();
                    settle_cancels(&mut h, &mut updated);
                }
                _ => deliver_truth(&mut h, &mut updated),
            }
        }
        CancelPath::OtherError => {
            h.recv(error_reply(
                &second,
                "40017",
                "Parameter verification failed",
            ));
            assert!(
                matches!(
                    h.events.last(),
                    Some(OrderEvent::CancelRejected {
                        reason: RejectReason::InvalidOrder(_),
                        ..
                    })
                ),
                "{label}"
            );
            if !matches!(truth, Truth::Full) {
                h.recv(order_push(&cloid, "live", "0", updated, ""));
            }
            match truth {
                Truth::Full => deliver_truth(&mut h, &mut updated),
                Truth::Partial => {
                    h.recv(fill_push(&cloid, "p1", "0.01", fee("0.01")));
                    h.cancel(&id);
                    let frame = h.flush(true).remove(0);
                    h.recv(ack(&frame, "x"));
                    updated += 10;
                    h.recv(order_push(
                        &cloid,
                        "cancelled",
                        "0.01",
                        updated,
                        "normal_cancel",
                    ));
                }
                Truth::NoFill | Truth::Resting => {
                    h.cancel(&id);
                    settle_cancels(&mut h, &mut updated);
                }
            }
        }
    }
    assert!(h.orders.take_needs_recovery().is_none(), "{label}");
    assert!(!h.orders.has_open_orders(), "{label}: still open");
    let status = h.status(&id);
    assert!(
        matches!(
            status,
            OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::Expired
        ),
        "{label}: {status:?}"
    );
    assert_eq!(h.terminal_events(&id), 1, "{label}: {:?}", h.events);
    let expected = match truth {
        Truth::Partial => 1,
        Truth::Full => 2,
        _ => 0,
    };
    assert_eq!(h.orders.position_steps(), expected, "{label}");
}

#[test]
fn early_cancel_matrix_never_makes_an_invalid_transition() {
    for kind in [Kind::Gtc, Kind::PostOnly, Kind::Ioc] {
        for truth in [Truth::NoFill, Truth::Partial, Truth::Full, Truth::Resting] {
            for path in [
                CancelPath::NotFoundTwice,
                CancelPath::NotFoundThenOk,
                CancelPath::OtherError,
            ] {
                run_matrix_case(kind, truth, path);
            }
        }
    }
}

/// An accepted order is refused `25204`; `order-info` says it rests, so the
/// cancel goes again, and the order manager sees one `CancelAccepted`.
#[test]
fn already_filled_cancel_of_a_resting_order_is_sent_again_and_retried_on_rate_limit() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.cancel(&id);
    let cancel = h.flush(true).remove(0);
    h.recv(error_reply(&cancel, "25204", "Order does not exist"));
    assert!(matches!(
        h.events.last(),
        Some(OrderEvent::CancelRejected {
            reason: RejectReason::OrderAlreadyFilled,
            ..
        })
    ));
    assert_eq!(h.status(&id), OrderStatus::PendingFill);
    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Info)]);
    h.info(
        &cloid,
        RestOutcome::Found(order_row(&cloid, "new", "0", 1797000000400)),
    )
    .unwrap();
    // The cancel sent again is rate-limited: no second `CancelRejected`,
    // a retry after a backoff.
    let again = h.flush(true).remove(0);
    let rejects = h.events.len();
    h.recv(error_reply(&again, "429", "Too Many Requests"));
    assert_eq!(
        h.events.len(),
        rejects,
        "no event while the manager waits in PendingFill"
    );
    assert!(h.flush(true).is_empty());
    h.advance(300);
    h.tick();
    let retry = h.flush(true).remove(0);
    assert_eq!(retry["topic"], "cancel-order");
    h.recv(ack(&retry, "oid-1"));
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0",
        1797000000500,
        "normal_cancel",
    ));
    assert_eq!(h.status(&id), OrderStatus::Canceled);
    assert_eq!(h.terminal_events(&id), 1);
    assert!(h.orders.take_needs_recovery().is_none());

    // Still unresolved 15 s after `OrderAlreadyFilled`: recovery.
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-2"));
    h.cancel(&id);
    let cancel = h.flush(true).remove(0);
    h.recv(error_reply(&cancel, "25204", "Order does not exist"));
    for _ in 0..20 {
        h.advance(1_000);
        h.tick();
        for (cloid, _) in h.due() {
            h.info(
                &cloid,
                RestOutcome::Found(order_row(&cloid, "live", "0", 1797000000600)),
            )
            .unwrap();
        }
        for frame in h.flush(true) {
            h.recv(error_reply(&frame, "429", "Too Many Requests"));
        }
    }
    let reason = h.orders.take_needs_recovery().expect("escalated");
    assert!(reason.contains(&cloid), "{reason}");
}

/// `order-info` says partially filled: the missing fill is read and the
/// rest cancelled.
#[test]
fn partially_filled_order_info_reads_the_missing_fill_and_cancels_the_rest() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.cancel(&id);
    let cancel = h.flush(true).remove(0);
    h.recv(error_reply(&cancel, "25204", "Order does not exist"));
    h.due();
    h.info(
        &cloid,
        RestOutcome::Found(order_row(&cloid, "partially_filled", "0.01", 1797000000400)),
    )
    .unwrap();
    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Fills)]);
    h.fills(
        &cloid,
        RestOutcome::Found(vec![fill_row(&cloid, "pf1", "0.01", fee("0.004"))]),
    )
    .unwrap();
    assert_eq!(h.orders.position_steps(), 1);
    let again = h.flush(true).remove(0);
    h.recv(ack(&again, "oid-1"));
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0.01",
        1797000000500,
        "normal_cancel",
    ));
    assert_eq!(h.status(&id), OrderStatus::Canceled);
    assert_eq!(h.terminal_events(&id), 1);
}

/// A `batch-cancel` answered order by order.
#[test]
fn batch_cancel_answers_each_order_and_leaves_the_unanswered_to_the_watchdog() {
    let mut h = Harness::new();
    let mut ids = Vec::new();
    for _ in 0..4 {
        let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
        let place = h.flush(true).remove(0);
        h.recv(ack(&place, &format!("oid-{}", h.cloid(&id))));
        ids.push(id);
    }
    for id in &ids {
        h.cancel(id);
    }
    let frames = h.flush(true);
    assert_eq!(frames.len(), 1);
    let batch = &frames[0];
    assert_eq!(batch["topic"], "batch-cancel");
    assert_eq!(batch["args"].as_array().unwrap().len(), 4);
    let cloids: Vec<String> = ids.iter().map(|id| h.cloid(id)).collect();
    h.recv(json!({
        "event": "trade", "code": "0", "msg": "Success", "id": batch["id"], "topic": "batch-cancel",
        "args": [
            {"clientOid": cloids[0], "orderId": "a", "code": "0"},
            {"clientOid": cloids[1], "orderId": "b", "code": "25204", "msg": "Order does not exist"},
            {"clientOid": cloids[2], "orderId": "c", "code": "429", "msg": "Too Many Requests"}
        ]
    }));
    assert_eq!(h.status(&ids[0]), OrderStatus::PendingCancel);
    assert_eq!(h.status(&ids[1]), OrderStatus::PendingFill);
    assert_eq!(h.status(&ids[2]), OrderStatus::Resting);
    assert!(matches!(
        h.events
            .iter()
            .rev()
            .find(|e| e.internal_order_id() == &ids[2]),
        Some(OrderEvent::CancelRejected {
            reason: RejectReason::RateLimited(_),
            ..
        })
    ));
    // The missing one stays sent until the 5 s watchdog reads it.
    assert_eq!(h.status(&ids[3]), OrderStatus::PendingCancel);
    h.advance(4_000);
    h.tick();
    assert!(!h.due().iter().any(|(cloid, _)| cloid == &cloids[3]));
    h.advance(1_100);
    h.tick();
    assert!(h.due().contains(&(cloids[3].clone(), QueryKind::Info)));

    // A batch refused whole is sent again one by one.
    let mut h = Harness::new();
    let a = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let b = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    for frame in h.flush(true) {
        h.recv(ack(&frame, "o"));
    }
    h.cancel(&a);
    h.cancel(&b);
    let batch = h.flush(true).remove(0);
    assert_eq!(batch["topic"], "batch-cancel");
    h.recv(error_reply(
        &batch,
        "40017",
        "Parameter verification failed",
    ));
    assert!(h.orders.next_cancel_is_single());
    let singles = h.flush(true);
    assert_eq!(singles.len(), 2);
    assert!(singles.iter().all(|frame| frame["topic"] == "cancel-order"));
}

/// Fills beyond what Bitget reports, and fills of an ended order, are
/// fatal; duplicates are not.
#[test]
fn overfill_and_unseen_fills_of_ended_orders_are_fatal_and_duplicates_are_ignored() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "e1", "0.01", fee("0.01")));
    h.recv(fill_push(&cloid, "e2", "0.01", fee("0.01")));
    let error = h.recv_fatal(order_push(
        &cloid,
        "cancelled",
        "0.01",
        1797000000300,
        "normal_cancel",
    ));
    assert!(error.message().contains("more than"), "{error}");

    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "e1", "0.02", fee("0.01")));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000300, ""));
    assert_eq!(h.status(&id), OrderStatus::Filled);
    // Duplicates within retention: the same fill and the same ending.
    h.recv(fill_push(&cloid, "e1", "0.02", fee("0.01")));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000300, ""));
    h.recv(order_push(&cloid, "new", "0", 1797000000100, ""));
    assert_eq!(h.terminal_events(&id), 1);
    assert_eq!(h.orders.position_steps(), 2);
    let error = h.recv_fatal(fill_push(&cloid, "e-unseen", "0.01", fee("0.01")));
    assert!(error.message().contains("after it ended"), "{error}");
}

/// The overlap of two connections, at the order state.
#[test]
fn stale_active_pushes_from_another_connection_are_ignored_and_newer_ones_checked() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    // New + filled on the new connection, then the same on the old one.
    h.recv(order_push(&cloid, "new", "0", 1797000000100, ""));
    h.recv(fill_push(&cloid, "e1", "0.02", fee("0.01")));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000200, ""));
    h.recv(order_push(&cloid, "new", "0", 1797000000100, ""));
    h.recv(fill_push(&cloid, "e1", "0.02", fee("0.01")));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000200, ""));
    assert_eq!(h.terminal_events(&id), 1);
    assert_eq!(h.orders.position_steps(), 2);
    assert!(h.due().is_empty());
    // A newer active state is checked; order-info confirming it is fatal.
    h.recv(order_push(&cloid, "live", "0", 1797000000900, ""));
    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Info)]);
    let error = h
        .info(
            &cloid,
            RestOutcome::Found(order_row(&cloid, "live", "0", 1797000000900)),
        )
        .unwrap_err();
    assert!(error.message().contains("after it ended"), "{error}");

    // An ended order that `order-info` no longer knows is gone as
    // expected, not a reason to recover.
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "e1", "0.02", fee("0.01")));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000200, ""));
    h.recv(order_push(&cloid, "live", "0", 1797000000900, ""));
    h.due();
    h.info(&cloid, RestOutcome::NotFound).unwrap();
    assert!(h.orders.take_needs_recovery().is_none());

    // While ending, an older active push changes nothing.
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.cancel(&id);
    let cancel = h.flush(true).remove(0);
    h.recv(ack(&cancel, "oid-1"));
    h.recv(order_push(
        &cloid,
        "cancelled",
        "0.01",
        1797000000300,
        "normal_cancel",
    ));
    h.recv(order_push(&cloid, "live", "0", 1797000000250, ""));
    assert!(h.orders.orders[&cloid].ending.is_some(), "ending kept");
    assert!(h.flush(true).is_empty(), "no cancel sent again");
    assert!(h.due().is_empty());
    h.recv(fill_push(&cloid, "e1", "0.01", fee("0.01")));
    assert_eq!(h.status(&id), OrderStatus::Canceled);
    assert_eq!(h.terminal_events(&id), 1);
}

/// An acknowledged post-only order without a push is looked up at
/// 2 s; "does not exist" is not believed before 5 s, then goes to recovery
/// without a spurious `Rejected`.
#[test]
fn acked_post_only_without_a_push_is_not_rejected_before_the_grace() {
    let mut h = Harness::new();
    let id = h.submit(Kind::PostOnly, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.advance(1_500);
    h.tick();
    assert!(h.due().is_empty());
    h.advance(600);
    h.tick();
    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Info)]);
    h.info(&cloid, RestOutcome::NotFound).unwrap();
    assert!(h.orders.take_needs_recovery().is_none());
    h.advance(1_000);
    h.tick();
    h.due();
    h.info(&cloid, RestOutcome::NotFound).unwrap();
    assert!(h.orders.take_needs_recovery().is_none());
    h.advance(2_500);
    h.tick();
    h.due();
    h.info(&cloid, RestOutcome::NotFound).unwrap();
    assert!(
        h.orders.take_needs_recovery().is_some(),
        "5 s after sending: recover"
    );
    assert!(
        !h.events
            .iter()
            .any(|e| matches!(e, OrderEvent::Rejected { .. }))
    );
    assert_eq!(h.status(&id), OrderStatus::PendingSubmit);
}

/// A fill pushed without its fee waits for one; a REST
/// read that finally carries it books the fill exactly once.
#[test]
fn fill_without_a_fee_is_booked_once_when_rest_carries_it() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "nf1", "0.02", None));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000300, ""));
    assert!(
        !h.events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "never at a fee of 0"
    );
    assert!(h.orders.has_open_orders(), "held open by the pending fee");
    // A duplicate push still without the fee changes nothing.
    h.recv(fill_push(&cloid, "nf1", "0.02", Some(json!([]))));
    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Fills)]);
    // First read: not indexed yet.
    h.fills(&cloid, RestOutcome::Found(Vec::new())).unwrap();
    h.advance(300);
    h.tick();
    assert_eq!(h.due(), vec![(cloid.clone(), QueryKind::Fills)]);
    // Second read: the whole record.
    h.fills(
        &cloid,
        RestOutcome::Found(vec![fill_row(&cloid, "nf1", "0.02", fee("0.0123"))]),
    )
    .unwrap();
    let fills: Vec<_> = h
        .events
        .iter()
        .filter(|e| matches!(e, OrderEvent::Filled { .. }))
        .collect();
    assert_eq!(fills.len(), 1);
    assert!(
        matches!(fills[0], OrderEvent::Filled { fee_quote, .. } if (fee_quote - 0.0123).abs() < 1e-12)
    );
    assert_eq!(h.status(&id), OrderStatus::Filled);
    assert!(!h.orders.has_open_orders());
    // A later push with the fee is a duplicate.
    h.recv(fill_push(&cloid, "nf1", "0.02", fee("0.0123")));
    assert_eq!(h.orders.position_steps(), 2);
}

#[test]
fn fee_still_missing_on_rest_or_in_a_foreign_coin_is_fatal_and_unresolved_fees_escalate() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "nf1", "0.01", None));
    h.due();
    let error = h
        .fills(
            &cloid,
            RestOutcome::Found(vec![fill_row(&cloid, "nf1", "0.01", Some(json!([])))]),
        )
        .unwrap_err();
    assert!(error.message().contains("without its feeDetail"), "{error}");

    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    let error = h.recv_fatal(fill_push(
        &cloid,
        "bgb",
        "0.01",
        Some(json!([{"feeCoin": "BGB", "fee": "0.1"}])),
    ));
    assert!(error.message().contains("BGB"), "{error}");

    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "nf2", "0.01", None));
    for _ in 0..16 {
        h.advance(1_000);
        h.tick();
        for (cloid, _) in h.due() {
            h.fills(&cloid, RestOutcome::Failed("timeout".to_owned()))
                .ok();
        }
    }
    assert!(h.orders.take_needs_recovery().is_some());
}

#[test]
fn liquidation_foreign_markets_and_unknown_orders_are_fatal_and_unknown_status_recovers() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let mut push = order_push(&cloid, "filled", "0.02", 1, "");
    push["data"][0]["delegateType"] = json!("liquidation");
    assert!(h.recv_fatal(push).message().contains("liquidation"));
    let mut other = order_push(&cloid, "live", "0", 1, "");
    other["data"][0]["symbol"] = json!("BTCUSDT");
    assert!(h.recv_fatal(other).message().contains("another market"));
    let mut spot = fill_push(&cloid, "s1", "0.01", fee("0.01"));
    spot["data"][0]["category"] = json!("spot");
    assert!(h.recv_fatal(spot).message().contains("another market"));
    assert!(
        h.recv_fatal(order_push("someone-else", "live", "0", 1, ""))
            .message()
            .contains("did not place")
    );
    let mut adl = fill_push(&cloid, "a1", "0.01", fee("0.01"));
    adl["data"][0]["tradeSide"] = json!("adl_close");
    assert!(h.recv_fatal(adl).message().contains("ADL"));
    // Upper-case category (as REST writes it) is the same market.
    let mut upper = order_push(&cloid, "live", "0", 1, "");
    upper["data"][0]["category"] = json!("USDT-FUTURES");
    h.recv(upper);
    assert_eq!(h.status(&id), OrderStatus::Resting);
    h.recv(order_push(&cloid, "triggered", "0", 2, ""));
    assert!(
        h.orders.take_needs_recovery().is_some(),
        "an unknown status is never an ending"
    );
    assert!(h.orders.has_open_orders());
}

#[test]
fn ended_orders_are_kept_for_ten_minutes_then_pruned() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    h.recv(ack(&place, "oid-1"));
    h.recv(fill_push(&cloid, "e1", "0.02", fee("0.01")));
    h.recv(order_push(&cloid, "filled", "0.02", 1797000000200, ""));
    h.advance(599_000);
    h.tick();
    assert!(h.orders.orders.contains_key(&cloid));
    assert!(h.orders.seen_exec_ids.contains("e1"));
    h.advance(2_000);
    h.tick();
    assert!(!h.orders.orders.contains_key(&cloid));
    assert!(!h.orders.seen_exec_ids.contains("e1"));
}

#[test]
fn position_reducing_placements_leave_before_opening_ones() {
    let mut h = Harness::new();
    h.orders.set_position_steps(-3);
    let open = h.submit(Kind::Gtc, Side::Sell, 1000.0, 0.02);
    let reduce = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let now = h.now();
    let first = h.orders.build_submit(false, now).unwrap();
    assert_eq!(first.requests, vec![reduce.clone()]);
    assert!(
        h.orders.build_submit(false, now).is_none(),
        "opening held by the reserve"
    );
    let second = h.orders.build_submit(true, now).unwrap();
    assert_eq!(second.requests, vec![open]);
}

/// Random interleavings of acknowledgments, pushes, fills, duplicates, a
/// strategy cancel, and REST reads: every event the order manager sees is a
/// valid transition, the order ends exactly once, and the position adds up.
fn interleave(
    kind: Kind,
    fills: usize,
    cancelled: bool,
    strategy_cancel: Option<usize>,
    order: &[usize],
    dups: &[usize],
) {
    let mut h = Harness::new();
    let id = h.submit(kind, Side::Buy, 1000.0, 0.03);
    let cloid = h.cloid(&id);
    let place = h.flush(true).remove(0);
    let total = format!("0.0{fills}");
    let mut messages: Vec<Value> = vec![
        ack(&place, "oid-1"),
        order_push(&cloid, "live", "0", 1797000000100, ""),
    ];
    for fill in 0..fills {
        messages.push(fill_push(&cloid, &format!("x{fill}"), "0.01", fee("0.001")));
    }
    let ended_status = if cancelled || fills < 3 {
        "cancelled"
    } else {
        "filled"
    };
    messages.push(order_push(
        &cloid,
        ended_status,
        &total,
        1797000000900,
        "normal_cancel",
    ));
    let mut delivered = vec![false; messages.len()];
    let mut queue: Vec<usize> = order.iter().map(|i| i % messages.len()).collect();
    queue.extend(0..messages.len());
    queue.extend(dups.iter().map(|i| i % messages.len()));
    let ended_index = messages.len() - 1;
    let mut step = 0;
    for index in queue {
        if delivered[index] && !dups.contains(&index) {
            continue;
        }
        if Some(step) == strategy_cancel {
            h.cancel(&id);
        }
        step += 1;
        delivered[index] = true;
        h.recv(messages[index].clone());
        for frame in h.flush(true) {
            if delivered[ended_index] {
                h.recv(error_reply(&frame, "25204", "Order does not exist"));
            } else {
                h.recv(ack(&frame, "oid-1"));
            }
        }
    }
    for _ in 0..40 {
        if !h.orders.has_open_orders() {
            break;
        }
        h.advance(1_000);
        h.tick();
        for (q, kind) in h.due() {
            match kind {
                QueryKind::Info => h
                    .info(
                        &q,
                        RestOutcome::Found(order_row(&q, ended_status, &total, 1797000000900)),
                    )
                    .unwrap(),
                QueryKind::Fills => {
                    let rows = (0..fills)
                        .map(|f| fill_row(&q, &format!("x{f}"), "0.01", fee("0.001")))
                        .collect();
                    h.fills(&q, RestOutcome::Found(rows)).unwrap();
                }
            }
        }
        for frame in h.flush(true) {
            h.recv(error_reply(&frame, "25204", "Order does not exist"));
        }
    }
    assert!(!h.orders.has_open_orders(), "{:?}", h.orders.orders);
    assert_eq!(h.terminal_events(&id), 1, "{:?}", h.events);
    assert_eq!(h.orders.position_steps(), fills as i128);
    let status = h.status(&id);
    assert!(
        matches!(
            status,
            OrderStatus::Canceled | OrderStatus::Filled | OrderStatus::Expired
        ),
        "{status:?}"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn random_interleavings_never_make_an_invalid_transition(
        kind in prop_oneof![Just(Kind::Gtc), Just(Kind::PostOnly), Just(Kind::Ioc)],
        fills in 0usize..=3,
        cancelled in any::<bool>(),
        strategy_cancel in proptest::option::of(0usize..8),
        order in proptest::collection::vec(0usize..16, 0..8),
        dups in proptest::collection::vec(0usize..16, 0..3),
    ) {
        interleave(kind, fills, cancelled, strategy_cancel, &order, &dups);
    }
}

// ---------------------------------------------------------------------------
// The live session against a fake Bitget websocket and REST venue.
// ---------------------------------------------------------------------------

/// What the fake venue holds and records.
struct FakeState {
    account_mode: String,
    hold_mode: String,
    leverage: String,
    /// Open orders placed elsewhere: `(category, symbol, orderId, clientOid)`.
    resting: Vec<(String, String, String, String)>,
    /// Orders placed over the websocket and still live: clientOid -> orderId.
    book: BTreeMap<String, String>,
    /// Orders that left the book: clientOid -> (orderId, status).
    ended: BTreeMap<String, (String, String)>,
    next_oid: u64,
    set_leverage_calls: usize,
    rest_cancels: Vec<String>,
    cancel_symbol_calls: usize,
    cancel_symbol_429: usize,
    countdowns: Vec<String>,
    connections: usize,
    conn_tx: Vec<tokio_mpsc::UnboundedSender<Option<String>>>,
    stall_login: Vec<usize>,
    mute_pong: Vec<usize>,
    silent_place: bool,
    ws_frames: Vec<(usize, Value)>,
    pings: Vec<usize>,
    countdown_fail: bool,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            account_mode: "unified".to_owned(),
            hold_mode: "one_way_mode".to_owned(),
            leverage: "5".to_owned(),
            resting: Vec::new(),
            book: BTreeMap::new(),
            ended: BTreeMap::new(),
            next_oid: 1,
            set_leverage_calls: 0,
            rest_cancels: Vec::new(),
            cancel_symbol_calls: 0,
            cancel_symbol_429: 0,
            countdowns: Vec::new(),
            connections: 0,
            conn_tx: Vec::new(),
            stall_login: Vec::new(),
            mute_pong: Vec::new(),
            silent_place: false,
            ws_frames: Vec::new(),
            pings: Vec::new(),
            countdown_fail: false,
        }
    }
}

struct FakeBitget {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
}

impl FakeBitget {
    fn start(initial: FakeState) -> Self {
        let state = Arc::new(Mutex::new(initial));
        let (tx, rx) = std::sync::mpsc::channel();
        let shared = Arc::clone(&state);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send((
                    format!("http://{}", http.local_addr().unwrap()),
                    format!("ws://{}/v3/ws/private", ws.local_addr().unwrap()),
                ))
                .unwrap();
                let http_state = Arc::clone(&shared);
                let http_task = tokio::spawn(async move {
                    while let Ok((mut stream, _)) = http.accept().await {
                        let state = Arc::clone(&http_state);
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 65536];
                            let mut read = 0;
                            loop {
                                let n = stream.read(&mut buf[read..]).await.unwrap_or(0);
                                if n == 0 {
                                    break;
                                }
                                read += n;
                                let text = String::from_utf8_lossy(&buf[..read]).to_string();
                                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                                    let length = head
                                        .lines()
                                        .find_map(|line| {
                                            let lower = line.to_ascii_lowercase();
                                            lower.strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                        })
                                        .unwrap_or(0);
                                    if body.len() >= length {
                                        break;
                                    }
                                }
                            }
                            let request = String::from_utf8_lossy(&buf[..read]).to_string();
                            let mut parts = request.lines().next().unwrap_or("").split_whitespace();
                            let method = parts.next().unwrap_or("GET").to_owned();
                            let path = parts.next().unwrap_or("/").to_owned();
                            let body = request.split_once("\r\n\r\n").map(|(_, b)| b.to_owned()).unwrap_or_default();
                            let (status, reply) = fake_http(&method, &path, &body, &state);
                            let response = format!(
                                "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                                reply.len()
                            );
                            let _ = stream.write_all(response.as_bytes()).await;
                        });
                    }
                });
                let ws_state = Arc::clone(&shared);
                let ws_task = tokio::spawn(async move {
                    while let Ok((stream, _)) = ws.accept().await {
                        tokio::spawn(fake_ws(stream, Arc::clone(&ws_state)));
                    }
                });
                let _ = tokio::join!(http_task, ws_task);
            });
        });
        let (rest_url, ws_url) = rx.recv().unwrap();
        Self {
            rest_url,
            ws_url,
            state,
        }
    }

    fn push(&self, conn: usize, frame: Value) {
        let state = self.state.lock().unwrap();
        let _ = state.conn_tx[conn - 1].send(Some(frame.to_string()));
    }

    fn close(&self, conn: usize) {
        let state = self.state.lock().unwrap();
        let _ = state.conn_tx[conn - 1].send(None);
    }

    fn topics_on(&self, conn: usize) -> Vec<String> {
        let state = self.state.lock().unwrap();
        state
            .ws_frames
            .iter()
            .filter(|(c, _)| *c == conn)
            .map(|(_, frame)| frame["topic"].as_str().unwrap_or("").to_owned())
            .collect()
    }
}

fn ok(data: Value) -> (u16, String) {
    (
        200,
        json!({"code": "00000", "msg": "success", "requestTime": 1797000000000u64, "data": data})
            .to_string(),
    )
}

fn query_param<'a>(path: &'a str, name: &str) -> Option<&'a str> {
    let query = path.split_once('?')?.1;
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
}

fn fake_http(method: &str, path: &str, body: &str, state: &Arc<Mutex<FakeState>>) -> (u16, String) {
    let mut s = state.lock().unwrap();
    let route = path.split('?').next().unwrap_or("");
    match (method, route) {
        ("GET", "/api/v3/account/settings") => ok(json!({
            "uid": "uid-test-1", "accountMode": s.account_mode, "holdMode": s.hold_mode,
            "symbolConfigList": [{"category": "USDT-FUTURES", "symbol": SYMBOL,
                                  "marginMode": "crossed", "leverage": s.leverage}]
        })),
        ("GET", "/api/v3/market/instruments") => ok(json!([{
            "symbol": SYMBOL, "category": "USDT-FUTURES", "baseCoin": "ETH", "quoteCoin": "USDT",
            "pricePrecision": "2", "quantityPrecision": "2", "priceMultiplier": "0.01",
            "quantityMultiplier": "0.01", "minOrderQty": "0.01", "minOrderAmount": "5",
            "type": "perpetual", "status": "online"
        }])),
        ("GET", "/api/v3/trade/unfilled-orders") => {
            let category = query_param(path, "category").unwrap_or("");
            let symbol = query_param(path, "symbol");
            let offset: usize = query_param(path, "cursor")
                .and_then(|c| c.parse().ok())
                .unwrap_or(0);
            let mut rows: Vec<Value> = s
                .resting
                .iter()
                .filter(|(c, sym, _, _)| c == category && symbol.is_none_or(|want| want == sym))
                .map(|(c, sym, oid, cloid)| json!({"category": c, "symbol": sym, "orderId": oid, "clientOid": cloid, "orderStatus": "live"}))
                .collect();
            if category == "USDT-FUTURES" && symbol.is_none_or(|want| want == SYMBOL) {
                rows.extend(s.book.iter().map(|(cloid, oid)| {
                    json!({"category": "USDT-FUTURES", "symbol": SYMBOL, "orderId": oid, "clientOid": cloid, "orderStatus": "live"})
                }));
            }
            let page: Vec<Value> = rows.iter().skip(offset).take(100).cloned().collect();
            let next = offset + page.len();
            let cursor = if next < rows.len() {
                json!(next.to_string())
            } else {
                Value::Null
            };
            ok(json!({"list": page, "cursor": cursor}))
        }
        ("POST", "/api/v3/account/set-leverage") => {
            s.set_leverage_calls += 1;
            let v: Value = serde_json::from_str(body).unwrap_or_default();
            s.leverage = v["leverage"].as_str().unwrap_or("").to_owned();
            ok(json!("success"))
        }
        ("POST", "/api/v3/trade/cancel-batch" | "/api/v3/trade/cancel-order") => {
            let v: Value = serde_json::from_str(body).unwrap_or_default();
            let items = match v {
                Value::Array(items) => items,
                single => vec![single],
            };
            let mut lines = Vec::new();
            for item in items {
                let id = item["orderId"]
                    .as_str()
                    .or(item["clientOid"].as_str())
                    .unwrap_or("")
                    .to_owned();
                s.rest_cancels.push(id.clone());
                s.resting
                    .retain(|(_, _, oid, cloid)| oid != &id && cloid != &id);
                lines.push(json!({"orderId": id, "clientOid": item["clientOid"]}));
            }
            if route.ends_with("cancel-order") {
                ok(lines[0].clone())
            } else {
                ok(Value::Array(lines))
            }
        }
        ("POST", "/api/v3/trade/cancel-symbol-order") => {
            s.cancel_symbol_calls += 1;
            if s.cancel_symbol_429 > 0 {
                s.cancel_symbol_429 -= 1;
                return (
                    429,
                    json!({"code": "429", "msg": "Too Many Requests"}).to_string(),
                );
            }
            let book = std::mem::take(&mut s.book);
            let lines: Vec<Value> = book
                .iter()
                .map(|(cloid, oid)| json!({"orderId": oid, "clientOid": cloid}))
                .collect();
            for (cloid, oid) in book {
                s.ended.insert(cloid, (oid, "cancelled".to_owned()));
            }
            s.resting.retain(|(_, sym, _, _)| sym != SYMBOL);
            ok(json!({"list": lines}))
        }
        ("GET", "/api/v3/trade/order-info") => {
            let cloid = query_param(path, "clientOid").unwrap_or("");
            let (oid, status) = if let Some(oid) = s.book.get(cloid) {
                (oid.clone(), "live".to_owned())
            } else if let Some((oid, status)) = s.ended.get(cloid) {
                (oid.clone(), status.clone())
            } else {
                return ok_err("25204", "Order does not exist");
            };
            ok(
                json!({"orderId": oid, "clientOid": cloid, "category": "USDT-FUTURES", "symbol": SYMBOL,
                      "orderStatus": status, "cumExecQty": "0", "cancelReason": "normal_cancel",
                      "createdTime": "1797000000000", "updatedTime": "1797000009000"}),
            )
        }
        ("GET", "/api/v3/trade/fills") => ok(json!({"list": [], "cursor": null})),
        ("GET", "/api/v3/position/current-position") => ok(json!({"list": null})),
        ("POST", "/api/v3/trade/countdown-cancel-all") => {
            let v: Value = serde_json::from_str(body).unwrap_or_default();
            s.countdowns
                .push(v["countdown"].as_str().unwrap_or("").to_owned());
            if s.countdown_fail {
                return ok_err("40054", "The function is not enabled for this account");
            }
            ok(Value::Null)
        }
        _ => (
            404,
            json!({"code": "40404", "msg": "Request URL NOT FOUND"}).to_string(),
        ),
    }
}

fn ok_err(code: &str, msg: &str) -> (u16, String) {
    (
        400,
        json!({"code": code, "msg": msg, "requestTime": 1797000000000u64, "data": null})
            .to_string(),
    )
}

fn ws_order_push(cloid: &str, oid: &str, status: &str) -> String {
    json!({"action": "snapshot", "arg": {"instType": "UTA", "topic": "order"}, "data": [{
        "category": "usdt-futures", "symbol": SYMBOL, "orderId": oid, "clientOid": cloid,
        "orderStatus": status, "cumExecQty": "0", "cancelReason": if status == "cancelled" { "normal_cancel" } else { "" },
        "delegateType": "normal", "createdTime": "1797000000000", "updatedTime": "1797000000500"
    }]})
    .to_string()
}

fn fake_ws_text(conn: usize, text: &str, state: &Arc<Mutex<FakeState>>) -> Vec<String> {
    let mut s = state.lock().unwrap();
    if text == "ping" {
        s.pings.push(conn);
        return if s.mute_pong.contains(&conn) {
            Vec::new()
        } else {
            vec!["pong".to_owned()]
        };
    }
    let v: Value = serde_json::from_str(text).unwrap_or_default();
    match v["op"].as_str() {
        Some("login") if s.stall_login.contains(&conn) => Vec::new(),
        Some("login") => vec![json!({"event": "login", "code": 0}).to_string()],
        Some("subscribe") => ["order", "fill"]
            .iter()
            .map(|topic| {
                json!({"event": "subscribe", "arg": {"instType": "UTA", "topic": topic}})
                    .to_string()
            })
            .collect(),
        Some("trade") => {
            s.ws_frames.push((conn, v.clone()));
            let id = v["id"].clone();
            let topic = v["topic"].as_str().unwrap_or("").to_owned();
            match topic.as_str() {
                "place-order" => {
                    if s.silent_place {
                        return Vec::new();
                    }
                    let cloid = v["args"][0]["clientOid"].as_str().unwrap_or("").to_owned();
                    let oid = format!("oid-{}", s.next_oid);
                    s.next_oid += 1;
                    s.book.insert(cloid.clone(), oid.clone());
                    vec![
                        json!({"event": "trade", "code": "0", "msg": "Success", "id": id, "topic": topic,
                               "args": [{"clientOid": cloid, "orderId": oid, "symbol": SYMBOL, "cTime": "1797000000001"}]})
                        .to_string(),
                        ws_order_push(&cloid, &oid, "live"),
                    ]
                }
                "cancel-order" | "batch-cancel" => {
                    let mut args = Vec::new();
                    let mut pushes = Vec::new();
                    for arg in v["args"].as_array().cloned().unwrap_or_default() {
                        let cloid = arg["clientOid"].as_str().unwrap_or("").to_owned();
                        match s.book.remove(&cloid) {
                            Some(oid) => {
                                args.push(json!({"clientOid": cloid, "orderId": oid, "code": "0"}));
                                pushes.push(ws_order_push(&cloid, &oid, "cancelled"));
                                s.ended.insert(cloid, (oid, "cancelled".to_owned()));
                            }
                            None => args.push(json!({"clientOid": cloid, "code": "25204", "msg": "Order does not exist"})),
                        }
                    }
                    let mut replies = if topic == "cancel-order" && args[0]["code"] != "0" {
                        vec![json!({"event": "error", "code": "25204", "msg": "Order does not exist", "id": id}).to_string()]
                    } else {
                        vec![json!({"event": "trade", "code": "0", "msg": "Success", "id": id, "topic": topic, "args": args}).to_string()]
                    };
                    replies.extend(pushes);
                    replies
                }
                _ => Vec::new(),
            }
        }
        _ => Vec::new(),
    }
}

async fn fake_ws(stream: tokio::net::TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(socket) = accept_async(stream).await else {
        return;
    };
    let (mut sink, mut source) = socket.split();
    let (tx, mut rx) = tokio_mpsc::unbounded_channel::<Option<String>>();
    let conn = {
        let mut s = state.lock().unwrap();
        s.connections += 1;
        s.conn_tx.push(tx);
        s.connections
    };
    loop {
        tokio::select! {
            out = rx.recv() => match out {
                Some(Some(text)) => {
                    if sink.send(Message::Text(text.into())).await.is_err() {
                        return;
                    }
                }
                _ => {
                    let _ = sink.send(Message::Close(None)).await;
                    return;
                }
            },
            incoming = source.next() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    for reply in fake_ws_text(conn, text.as_str(), &state) {
                        if sink.send(Message::Text(reply.into())).await.is_err() {
                            return;
                        }
                    }
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

fn live_config(server: &FakeBitget) -> BitgetLiveConfig {
    BitgetLiveConfig {
        instrument: InstrumentId::from(INSTRUMENT),
        category: Category::Perp,
        symbol: SYMBOL.to_owned(),
        tick_size: 0.01,
        network: BitgetNetwork::local(&server.rest_url, &server.ws_url),
        credentials: BitgetCredentials {
            api_key: "test-key".to_owned(),
            secret_key: "test-secret".to_owned(),
            passphrase: "test-pass".to_owned(),
        },
        leverage: 5,
        set_leverage_at_startup: false,
        dead_man_switch: BitgetDeadManSwitch::Required,
        batch_cancel_per_sec: 5,
        orders_per_second: None,
    }
}

fn fast_timing() -> Timing {
    Timing {
        ping: Duration::from_millis(150),
        pong_timeout: Duration::from_millis(400),
        silence: Duration::from_secs(10),
        dcp_refresh: Duration::from_millis(300),
        dcp_refresh_timeout: Duration::from_secs(1),
        watchdog: Duration::from_millis(50),
        rotate_after: Duration::from_secs(3600),
        rotation_connect: Duration::from_millis(600),
        rotation_retry: Duration::from_millis(300),
        max_rotation_defer: Duration::from_secs(3600),
        drain_limit: Duration::from_millis(300),
    }
}

fn limits() -> RecoveryLimits {
    RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(50),
    }
}

fn submit_req(id: &str, price: f64, quantity: f64) -> monte_execution::SubmitOrderRequest {
    monte_execution::SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(INSTRUMENT),
        side: Side::Buy,
        order_type: monte_core::OrderType::Limit,
        price,
        quantity,
        time_in_force: monte_core::TimeInForce::Gtc,
        post_only: true,
        reference_price: None,
    }
}

fn cancel_req(id: &str) -> monte_execution::CancelOrderRequest {
    monte_execution::CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(INSTRUMENT),
        side: Side::Buy,
    }
}

fn poll_until(
    venue: &mut impl ExecutionVenue,
    timeout: Duration,
    mut pred: impl FnMut(&OrderEvent) -> bool,
) -> Vec<OrderEvent> {
    let deadline = Instant::now() + timeout;
    let mut collected = Vec::new();
    while Instant::now() < deadline {
        for event in venue.poll() {
            let hit = pred(&event);
            collected.push(event);
            if hit {
                return collected;
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    collected
}

fn wait_for(timeout: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    done()
}

fn accepted(id: &'static str) -> impl FnMut(&OrderEvent) -> bool {
    move |event| matches!(event, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == id)
}

fn cancelled(id: &'static str) -> impl FnMut(&OrderEvent) -> bool {
    move |event| matches!(event, OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == id)
}

/// Ended without the strategy asking: recovery's sweep cancelled it.
fn expired(id: &'static str) -> impl FnMut(&OrderEvent) -> bool {
    move |event| matches!(event, OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == id)
}

/// An order on another market, even the 101st (page two),
/// refuses startup before any leverage change or cancel.
#[test]
fn startup_refuses_a_foreign_order_on_page_two_before_changing_anything() {
    let mut state = FakeState::default();
    for n in 0..100 {
        state.resting.push((
            "USDT-FUTURES".into(),
            SYMBOL.into(),
            format!("own-{n}"),
            format!("c{n}"),
        ));
    }
    state.resting.push((
        "USDT-FUTURES".into(),
        "BTCUSDT".into(),
        "foreign-101".into(),
        "x".into(),
    ));
    state.leverage = "10".to_owned();
    let server = FakeBitget::start(state);
    let mut config = live_config(&server);
    config.set_leverage_at_startup = true;
    let error = spawn_live_venue_with(config, limits(), fast_timing())
        .err()
        .expect("refused");
    assert!(error.message().contains("BTCUSDT"), "{error}");
    let s = server.state.lock().unwrap();
    assert_eq!(s.set_leverage_calls, 0);
    assert!(s.rest_cancels.is_empty());
    assert!(s.countdowns.is_empty());
    assert_eq!(s.connections, 0);
    drop(s);

    let mut state = FakeState::default();
    state
        .resting
        .push(("SPOT".into(), "BTCUSDT".into(), "spot-1".into(), "y".into()));
    let server = FakeBitget::start(state);
    let error = spawn_live_venue_with(live_config(&server), limits(), fast_timing())
        .err()
        .expect("refused");
    assert!(error.message().contains("SPOT"), "{error}");
    assert!(server.state.lock().unwrap().rest_cancels.is_empty());
}

#[test]
fn startup_checks_account_mode_and_leverage_read_only() {
    let server = FakeBitget::start(FakeState {
        hold_mode: "hedge_mode".into(),
        ..FakeState::default()
    });
    let error = spawn_live_venue_with(live_config(&server), limits(), fast_timing())
        .err()
        .unwrap();
    assert!(error.message().contains("one_way_mode"), "{error}");

    let server = FakeBitget::start(FakeState {
        leverage: "10".into(),
        ..FakeState::default()
    });
    let error = spawn_live_venue_with(live_config(&server), limits(), fast_timing())
        .err()
        .unwrap();
    assert!(error.message().contains("leverage"), "{error}");
    assert_eq!(server.state.lock().unwrap().set_leverage_calls, 0);

    let server = FakeBitget::start(FakeState {
        leverage: "10".into(),
        ..FakeState::default()
    });
    let mut config = live_config(&server);
    config.set_leverage_at_startup = true;
    let (venue, _) = spawn_live_venue_with(config, limits(), fast_timing()).unwrap();
    assert_eq!(server.state.lock().unwrap().set_leverage_calls, 1);
    drop(venue);

    let mut config = live_config(&server);
    config.category = Category::Spot;
    assert!(spawn_live_venue_with(config, limits(), fast_timing()).is_err());
}

#[test]
fn startup_cancels_own_resting_orders_over_rest_and_shutdown_disarms_the_dead_man_switch() {
    let mut state = FakeState::default();
    for n in 0..3 {
        state.resting.push((
            "USDT-FUTURES".into(),
            SYMBOL.into(),
            format!("stale-{n}"),
            String::new(),
        ));
    }
    let server = FakeBitget::start(state);
    let (mut venue, info) =
        spawn_live_venue_with(live_config(&server), limits(), fast_timing()).unwrap();
    assert_eq!(info.account_uid, "uid-test-1");
    assert_eq!(info.definition.instrument, INSTRUMENT);
    assert!((info.min_base_quantity - 0.01).abs() < 1e-12);
    assert_eq!(info.min_notional, Some(5.0));
    {
        let s = server.state.lock().unwrap();
        assert_eq!(s.rest_cancels, vec!["stale-0", "stale-1", "stale-2"]);
        assert_eq!(s.countdowns, vec!["30"]);
    }
    venue.submit(submit_req("a", 1000.0, 0.02)).unwrap();
    venue.submit(submit_req("b", 1000.01, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("b"));
    assert!(
        wait_for(Duration::from_secs(2), || server
            .state
            .lock()
            .unwrap()
            .countdowns
            .len()
            >= 2),
        "refreshed"
    );
    drop(venue);
    let s = server.state.lock().unwrap();
    assert!(s.book.is_empty(), "shutdown cancelled both");
    assert!(
        s.ws_frames
            .iter()
            .any(|(_, f)| f["topic"] == "batch-cancel")
    );
    assert_eq!(
        s.countdowns.last().map(String::as_str),
        Some("0"),
        "disarmed after a clean sweep"
    );
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let server = FakeBitget::start(FakeState::default());
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), fast_timing()).unwrap();
    venue.submit(submit_req("bad", 1000.005, 0.02)).unwrap();
    venue.submit(submit_req("ok", 1000.0, 0.02)).unwrap();
    let events = poll_until(&mut venue, Duration::from_secs(3), accepted("ok"));
    assert!(events.iter().any(|e| matches!(e, OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidPrice(_), .. } if internal_order_id.as_str() == "bad")));
    venue
        .replace(monte_execution::ReplaceOrderRequest {
            cancel: cancel_req("ok"),
            submit: submit_req("child", 999.0, 0.02),
        })
        .unwrap();
    venue.cancel(cancel_req("ok")).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), cancelled("ok"));
    let timings = crate::worker::wait_for_timings(&mut venue, 4);
    let sent = |id: &str| -> Vec<bool> {
        timings
            .iter()
            .filter(|(t, _)| t == id)
            .map(|(_, s)| *s)
            .collect()
    };
    assert_eq!(sent("bad"), vec![false]);
    assert_eq!(sent("ok"), vec![true, true]);
    assert_eq!(sent("child"), vec![false]);
}

#[test]
fn a_missed_pong_reconnects_cancels_and_arms_the_switch_again() {
    let server = FakeBitget::start(FakeState {
        mute_pong: vec![1],
        ..FakeState::default()
    });
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), fast_timing()).unwrap();
    venue.submit(submit_req("r1", 1000.0, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("r1"));
    // No pong within 400 ms: recovery reconnects and sweeps the book; the
    // strategy never asked to cancel, so the order expires.
    let events = poll_until(&mut venue, Duration::from_secs(5), expired("r1"));
    assert!(events.iter().any(expired("r1")), "{events:?}");
    let s = server.state.lock().unwrap();
    assert!(s.connections >= 2);
    assert!(s.cancel_symbol_calls >= 1);
    assert!(
        s.countdowns.iter().filter(|c| *c == "30").count() >= 2,
        "{:?}",
        s.countdowns
    );
    drop(s);
    assert!(venue.check_health().is_ok());
}

/// A rate-limited REST sweep backs off instead of failing.
#[test]
fn recovery_backs_off_a_rate_limited_cancel_symbol_order() {
    let server = FakeBitget::start(FakeState {
        cancel_symbol_429: 2,
        ..FakeState::default()
    });
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), fast_timing()).unwrap();
    venue.submit(submit_req("r1", 1000.0, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("r1"));
    server.close(1);
    let events = poll_until(&mut venue, Duration::from_secs(8), expired("r1"));
    assert!(events.iter().any(expired("r1")), "{events:?}");
    assert!(server.state.lock().unwrap().cancel_symbol_calls >= 3);
    assert!(venue.check_health().is_ok());
}

/// Past the `batch-cancel` cap, cancels go one by one at once.
#[test]
fn exhausted_batch_cancel_cap_degrades_to_single_cancels() {
    let server = FakeBitget::start(FakeState::default());
    let mut config = live_config(&server);
    config.batch_cancel_per_sec = 1;
    let (mut venue, _) = spawn_live_venue_with(config, limits(), fast_timing()).unwrap();
    let ids = ["c1", "c2", "c3", "c4"];
    for (n, id) in ids.iter().enumerate() {
        venue
            .submit(submit_req(id, 1000.0 + n as f64, 0.02))
            .unwrap();
    }
    poll_until(&mut venue, Duration::from_secs(3), accepted("c4"));
    venue
        .cancel_all(vec![cancel_req("c1"), cancel_req("c2")])
        .unwrap();
    poll_until(&mut venue, Duration::from_secs(3), cancelled("c2"));
    venue
        .cancel_all(vec![cancel_req("c3"), cancel_req("c4")])
        .unwrap();
    poll_until(&mut venue, Duration::from_secs(3), cancelled("c4"));
    let topics: Vec<String> = server
        .topics_on(1)
        .into_iter()
        .filter(|t| t != "place-order")
        .collect();
    assert_eq!(topics, vec!["batch-cancel", "cancel-order", "cancel-order"]);
}

fn rotation_timing() -> Timing {
    Timing {
        rotate_after: Duration::from_millis(300),
        ..fast_timing()
    }
}

/// While the new connection stalls in its login, the old one
/// keeps trading; the stalled attempt is dropped and retried.
#[test]
fn rotation_keeps_trading_on_the_old_connection_and_retries_a_stalled_one() {
    let server = FakeBitget::start(FakeState {
        stall_login: vec![2],
        ..FakeState::default()
    });
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), rotation_timing()).unwrap();
    venue.submit(submit_req("o1", 1000.0, 0.02)).unwrap();
    venue.submit(submit_req("o2", 1000.01, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("o2"));
    assert!(
        wait_for(Duration::from_secs(3), || server
            .state
            .lock()
            .unwrap()
            .connections
            >= 2),
        "rotation began"
    );
    let sent_at = Instant::now();
    venue.cancel(cancel_req("o1")).unwrap();
    poll_until(&mut venue, Duration::from_secs(2), cancelled("o1"));
    assert!(
        sent_at.elapsed() < Duration::from_millis(500),
        "the cancel did not wait for the rotation"
    );
    assert_eq!(
        server.topics_on(1).last().map(String::as_str),
        Some("cancel-order")
    );
    // The stalled attempt times out and another one completes the switch.
    assert!(
        wait_for(Duration::from_secs(5), || server
            .state
            .lock()
            .unwrap()
            .connections
            >= 3),
        "retried"
    );
    assert!(wait_for(Duration::from_secs(3), || {
        let s = server.state.lock().unwrap();
        s.pings.contains(&3)
    }));
    venue.cancel(cancel_req("o2")).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), cancelled("o2"));
    let last_cancel_conn = {
        let s = server.state.lock().unwrap();
        s.ws_frames
            .iter()
            .rev()
            .find(|(_, f)| f["topic"] == "cancel-order")
            .map(|(c, _)| *c)
    };
    assert!(
        last_cancel_conn.is_some_and(|conn| conn >= 3),
        "orders moved to a new connection: {last_cancel_conn:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// The second connection is read before the switch: a fill pushed
/// only there is booked, and its copy on the old connection is not counted
/// twice.
#[test]
fn a_fill_on_the_rotation_connection_before_the_switch_is_booked_once() {
    let server = FakeBitget::start(FakeState::default());
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), rotation_timing()).unwrap();
    venue.submit(submit_req("f1", 1000.0, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("f1"));
    // An unanswered placement keeps the session from switching.
    server.state.lock().unwrap().silent_place = true;
    venue.submit(submit_req("held", 1000.01, 0.02)).unwrap();
    assert!(wait_for(Duration::from_secs(3), || server
        .state
        .lock()
        .unwrap()
        .connections
        >= 2));
    assert!(
        wait_for(Duration::from_secs(2), || server
            .state
            .lock()
            .unwrap()
            .pings
            .contains(&2)),
        "the new connection is pinged"
    );
    let (cloid, oid) = {
        let s = server.state.lock().unwrap();
        let (cloid, oid) = s
            .book
            .iter()
            .next()
            .map(|(c, o)| (c.clone(), o.clone()))
            .unwrap();
        (cloid, oid)
    };
    let mut fill = fill_push(&cloid, "rot-1", "0.01", fee("0.001"));
    fill["data"][0]["orderId"] = json!(oid);
    server.push(2, fill.clone());
    let events = poll_until(&mut venue, Duration::from_secs(2), |e| {
        matches!(e, OrderEvent::Filled { .. })
    });
    assert!(
        events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { fill_id, .. } if fill_id == "rot-1"))
    );
    server.push(1, fill);
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        !venue
            .poll()
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. })),
        "counted once"
    );
    assert_eq!(
        server.topics_on(2),
        Vec::<String>::new(),
        "no switch while a request is unanswered"
    );
    assert!(venue.check_health().is_ok());
}

/// The second connection dropping before the switch is retried.
#[test]
fn a_rotation_connection_lost_before_the_switch_is_retried() {
    let server = FakeBitget::start(FakeState {
        silent_place: true,
        ..FakeState::default()
    });
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), rotation_timing()).unwrap();
    venue.submit(submit_req("held", 1000.0, 0.02)).unwrap();
    assert!(wait_for(Duration::from_secs(3), || server
        .state
        .lock()
        .unwrap()
        .connections
        >= 2));
    std::thread::sleep(Duration::from_millis(100));
    server.close(2);
    assert!(
        wait_for(Duration::from_secs(3), || server
            .state
            .lock()
            .unwrap()
            .connections
            >= 3),
        "retried"
    );
    assert!(venue.check_health().is_ok());
}

#[test]
fn dead_man_switch_arm_failure_aborts_startup_and_off_never_arms_it() {
    let server = FakeBitget::start(FakeState {
        countdown_fail: true,
        ..FakeState::default()
    });
    let error = spawn_live_venue_with(live_config(&server), limits(), fast_timing())
        .err()
        .unwrap();
    assert!(error.message().contains("dead-man switch"), "{error}");

    let server = FakeBitget::start(FakeState {
        countdown_fail: true,
        ..FakeState::default()
    });
    let mut config = live_config(&server);
    config.dead_man_switch = BitgetDeadManSwitch::Off;
    let (mut venue, _) = spawn_live_venue_with(config, limits(), fast_timing()).unwrap();
    venue.submit(submit_req("d1", 1000.0, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("d1"));
    std::thread::sleep(Duration::from_millis(400));
    drop(venue);
    assert!(server.state.lock().unwrap().countdowns.is_empty());
}

#[test]
fn account_uid_is_read_without_changing_anything() {
    let mut state = FakeState::default();
    state.resting.push((
        "USDT-FUTURES".into(),
        SYMBOL.into(),
        "stale".into(),
        String::new(),
    ));
    let server = FakeBitget::start(state);
    let config = live_config(&server);
    let uid = super::fetch_bitget_account_uid(&config.network, &config.credentials).unwrap();
    assert_eq!(uid, "uid-test-1");
    let s = server.state.lock().unwrap();
    assert!(s.rest_cancels.is_empty() && s.countdowns.is_empty() && s.set_leverage_calls == 0);
    assert_eq!(s.resting.len(), 1);
}

/// The second connection, kept waiting for a quiet moment,
/// is read and pinged throughout; every fill it alone carries is booked.
#[test]
fn the_rotation_connection_carries_hundreds_of_fills_while_waiting_for_quiet() {
    let server = FakeBitget::start(FakeState::default());
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), rotation_timing()).unwrap();
    let ids: Vec<String> = (0..120).map(|n| format!("h{n}")).collect();
    for (n, id) in ids.iter().enumerate() {
        venue
            .submit(submit_req(id, 1000.0 + n as f64 * 0.01, 0.02))
            .unwrap();
    }
    assert!(wait_for(Duration::from_secs(5), || server
        .state
        .lock()
        .unwrap()
        .book
        .len()
        == 120));
    server.state.lock().unwrap().silent_place = true;
    venue.submit(submit_req("held", 999.0, 0.02)).unwrap();
    assert!(wait_for(Duration::from_secs(3), || server
        .state
        .lock()
        .unwrap()
        .connections
        >= 2));
    let book: Vec<(String, String)> = server
        .state
        .lock()
        .unwrap()
        .book
        .clone()
        .into_iter()
        .collect();
    for (n, (cloid, oid)) in book.iter().enumerate() {
        let mut fill = fill_push(cloid, &format!("many-{n}"), "0.02", fee("0.002"));
        fill["data"][0]["orderId"] = json!(oid);
        server.push(2, fill);
        server.push(2, json!({"action": "snapshot", "arg": {"instType": "UTA", "topic": "order"},
            "data": [{"category": "usdt-futures", "symbol": SYMBOL, "orderId": oid, "clientOid": cloid,
                      "orderStatus": "filled", "cumExecQty": "0.02", "delegateType": "normal",
                      "createdTime": "1797000000000", "updatedTime": "1797000000700"}]}));
    }
    let mut fills = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while fills < 120 && Instant::now() < deadline {
        fills += venue
            .poll()
            .iter()
            .filter(|e| matches!(e, OrderEvent::Filled { .. }))
            .count();
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(fills, 120);
    let pings_before = server
        .state
        .lock()
        .unwrap()
        .pings
        .iter()
        .filter(|c| **c == 2)
        .count();
    std::thread::sleep(Duration::from_millis(500));
    let pings_after = server
        .state
        .lock()
        .unwrap()
        .pings
        .iter()
        .filter(|c| **c == 2)
        .count();
    assert!(
        pings_after > pings_before,
        "the waiting connection is still pinged"
    );
    assert!(venue.check_health().is_ok());
}

/// Hot-path micro-benchmark (`cargo test --release ... -- --ignored`):
/// encoding a placement, a cancel, and a 20-order `batch-cancel`, and
/// parsing private `order` and `fill` pushes, each op timed on its own.
#[test]
#[ignore = "benchmark; run in release with --ignored --nocapture"]
fn hot_path_benchmark() {
    fn report(name: &str, samples: Vec<u64>) {
        // The later half runs on tables already grown or touched.
        let later = samples[samples.len() / 2..].to_vec();
        summary(name, samples);
        summary(&format!("{name}_later_half"), later);
    }
    fn summary(name: &str, mut samples: Vec<u64>) {
        let slowest = samples
            .iter()
            .enumerate()
            .max_by_key(|(_, ns)| **ns)
            .map_or(0, |(at, _)| at);
        println!("BENCH {name}: slowest op is number {slowest}");
        samples.sort_unstable();
        let pct = |p: f64| samples[((samples.len() as f64 - 1.0) * p).round() as usize];
        let mean = samples.iter().sum::<u64>() as f64 / samples.len() as f64;
        println!(
            "BENCH {name}: n={} mean_us={:.3} p50_us={:.3} p99_us={:.3} max_us={:.3}",
            samples.len(),
            mean / 1000.0,
            pct(0.50) as f64 / 1000.0,
            pct(0.99) as f64 / 1000.0,
            *samples.last().unwrap() as f64 / 1000.0
        );
    }
    let n: usize = std::env::var("BITGET_BENCH_N")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(20_000);
    let mut h = Harness::new();
    let mut submit_ns = Vec::with_capacity(n);
    let mut cancel_ns = Vec::with_capacity(n);
    let mut batch_ns = Vec::with_capacity(n / 20);
    let mut order_ns = Vec::with_capacity(n);
    let mut fill_ns = Vec::with_capacity(n);
    for round in 0..n / 20 {
        let mut ids = Vec::with_capacity(20);
        for n in 0..20 {
            let request = submit_req(&format!("b{round}-{n}"), 1000.0, 0.02);
            let now = h.now();
            let start = Instant::now();
            h.orders.prepare_submit(request).unwrap();
            let frame = h.orders.build_submit(true, now).unwrap();
            submit_ns.push(start.elapsed().as_nanos() as u64);
            std::hint::black_box(frame);
            ids.push(format!("b{round}-{n}"));
        }
        for id in &ids {
            let cloid = h.orders.by_internal[&InternalOrderId::from(id.as_str())].clone();
            let push = order_push(&cloid, "live", "0", 1797000000100, "").to_string();
            let now = h.now();
            let start = Instant::now();
            let events = h.orders.on_text(&push, now).unwrap();
            order_ns.push(start.elapsed().as_nanos() as u64);
            std::hint::black_box(events);
        }
        for id in ids.iter().take(10) {
            let request = cancel_req(id);
            let now = h.now();
            let start = Instant::now();
            let _ = h.orders.prepare_cancel(&request, now);
            let frame = h.orders.build_single_cancel(now).unwrap();
            cancel_ns.push(start.elapsed().as_nanos() as u64);
            std::hint::black_box(frame);
        }
        for id in ids.iter().skip(10) {
            let _ = h.orders.prepare_cancel(&cancel_req(id), h.now());
        }
        let now = h.now();
        let start = Instant::now();
        let frame = h.orders.build_batch_cancel(MAX_BATCH_CANCEL, now).unwrap();
        batch_ns.push(start.elapsed().as_nanos() as u64);
        std::hint::black_box(frame);
        for (n, id) in ids.iter().enumerate() {
            let cloid = h.orders.by_internal[&InternalOrderId::from(id.as_str())].clone();
            let push =
                fill_push(&cloid, &format!("x{round}-{n}"), "0.01", fee("0.001")).to_string();
            let now = h.now();
            let start = Instant::now();
            let events = h.orders.on_text(&push, now).unwrap();
            fill_ns.push(start.elapsed().as_nanos() as u64);
            std::hint::black_box(events);
        }
        h.orders.in_flight.clear();
    }
    report("submit_encode", submit_ns);
    report("cancel_encode", cancel_ns);
    report("batch_cancel_encode_20", batch_ns);
    report("order_push_parse_apply", order_ns);
    report("fill_push_parse_apply", fill_ns);
}
