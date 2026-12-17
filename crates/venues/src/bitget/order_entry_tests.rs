//! Tests for Bitget order entry: the order state driven into a real
//! `monte_execution::OrderManager` (every event it emits must be a valid
//! transition), and the live session against a fake Bitget websocket and
//! REST venue.

use super::live::rest::{BitgetRest, CancelLine, RestError};
use super::live::{BitgetLiveConfig, RecoveryLimits, Timing, spawn_live_venue_with};
use super::orders::{
    BitgetOrders, CancelOutcome, CancelState, FillRow, MAX_BATCH_CANCEL, MAX_IN_FLIGHT,
    NOT_FOUND_GRACE_MS, Now, OrderRow, QueryKind, RecoveryStep, RestOutcome, SENT_TIMEOUT_MS,
};
use super::units::OrderUnits;
use super::{
    BitgetCredentials, BitgetDeadManSwitch, BitgetNetwork, Category, DEFINITION_SCHEMA_VERSION,
    DcpLease, MarketDefinition, OrderSnapshot, OrderSnapshotHandle,
};
use crate::worker::VenueEvent;
use futures_util::{SinkExt, StreamExt};
use monte_actors::OrderIntent;
use monte_core::{ActorId, InstrumentId, InternalOrderId, Side};
use monte_execution::{
    ExecutionError, ExecutionVenue, FatalKind, FillLiquidity, OrderEvent, OrderManager,
    OrderRequest, OrderStatus, RejectReason,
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
                reduce_only: false,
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

/// Two resting orders, acknowledged, with a cancel of each sent as one
/// `batch-cancel` frame.
fn batch_cancel_of_two(h: &mut Harness) -> (InternalOrderId, InternalOrderId, Value) {
    let a = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let b = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    for frame in h.flush(true) {
        let order_id = format!("oid-{}", frame["args"][0]["clientOid"].as_str().unwrap());
        h.recv(ack(&frame, &order_id));
    }
    h.cancel(&a);
    h.cancel(&b);
    let batch = h.flush(true).remove(0);
    assert_eq!(batch["topic"], "batch-cancel");
    (a, b, batch)
}

/// `batch-cancel` as mainnet answers it. A batch of one resting order and
/// one gone succeeds as a frame with a line an order, the gone one `25204`
/// without an `orderId`; it ends like a single cancel's `25204`. A batch of
/// orders all gone is an `error` frame naming the request, with no lines: a
/// refusal of the request, not of the connection, so each order is
/// cancelled again on its own, which ends the same way.
#[test]
fn batch_cancel_reads_mainnet_mixed_and_all_gone_answers() {
    let mut h = Harness::new();
    let (live, gone, batch) = batch_cancel_of_two(&mut h);
    let gone_cloid = h.cloid(&gone);
    h.recv(json!({
        "event": "trade", "id": batch["id"], "topic": "batch-cancel",
        "code": "0", "msg": "Success",
        "args": [
            {"code": "0", "msg": "Success", "orderId": format!("oid-{}", h.cloid(&live)),
             "clientOid": h.cloid(&live)},
            {"code": "25204", "msg": "Order does not exist", "clientOid": gone_cloid}
        ]
    }));
    assert_eq!(h.status(&live), OrderStatus::PendingCancel);
    // Gone before the cancel reached it: its own state says filled or not.
    assert_eq!(h.status(&gone), OrderStatus::PendingFill);
    assert!(h.due().contains(&(gone_cloid, QueryKind::Info)));
    assert!(h.orders.take_needs_recovery().is_none());

    let mut h = Harness::new();
    let (a, b, batch) = batch_cancel_of_two(&mut h);
    h.recv(json!({
        "event": "error", "id": batch["id"], "code": "25204", "msg": "Order does not exist"
    }));
    assert!(h.orders.take_needs_recovery().is_none());
    assert_eq!(h.status(&a), OrderStatus::PendingCancel);
    assert_eq!(h.status(&b), OrderStatus::PendingCancel);
    let singles = h.flush(true);
    assert_eq!(singles.len(), 2);
    assert!(singles.iter().all(|frame| frame["topic"] == "cancel-order"));
    for single in &singles {
        h.recv(error_reply(single, "25204", "Order does not exist"));
    }
    assert_eq!(h.status(&a), OrderStatus::PendingFill);
    assert_eq!(h.status(&b), OrderStatus::PendingFill);
    let due = h.due();
    for id in [&a, &b] {
        assert!(due.contains(&(h.cloid(id), QueryKind::Info)), "{due:?}");
    }
}

/// A mainnet `fill` row of 0.01 ETHUSDT taken at `price`, its taker fee
/// `fee` in USDT as `feeDetail` writes it.
fn mainnet_taker_fill(cloid: &str, exec_id: &str, side: &str, price: &str, fee: &str) -> Value {
    json!({
        "category": "usdt-futures", "symbol": SYMBOL, "orderId": format!("oid-{cloid}"),
        "clientOid": cloid, "execId": exec_id, "side": side, "orderType": "limit",
        "execPrice": price, "execQty": "0.01", "tradeScope": "taker",
        "feeDetail": [{"feeCoin": "USDT", "fee": fee}],
        "execTime": "1797520514462", "createdTime": "1797520514462",
        "updatedTime": "1797520514462"
    })
}

/// A taker order as mainnet reported it: its `order` snapshot, `filled`,
/// arrives before its `fill`, both stamped `1797520514462`, and the fill's
/// `feeDetail.fee` is positive for the fee paid (the position's
/// `openFeeTotal` shows the same fee negative, and is not read). Monte's
/// `fee_quote` is positive for a fee paid and negative for a rebate, so the
/// sign is kept, whether the fill comes pushed or read over REST.
#[test]
fn a_mainnet_taker_fill_after_its_filled_snapshot_books_its_fee_as_paid() {
    let mut h = Harness::new();
    let buy = h.submit(Kind::Ioc, Side::Buy, 1476.0, 0.01);
    let place = h.flush(true).remove(0);
    let cloid = h.cloid(&buy);
    h.recv(ack(&place, &format!("oid-{cloid}")));
    h.recv(order_push(&cloid, "filled", "0.01", 1797520514462, ""));
    assert_eq!(h.terminal_events(&buy), 0, "the fill is still to come");
    h.recv(json!({
        "action": "snapshot", "arg": {"instType": "UTA", "topic": "fill"},
        "ts": 1797520514462u64,
        "data": [mainnet_taker_fill(&cloid, "x1", "buy", "1475.09", "0.003392707")]
    }));
    match h
        .events
        .iter()
        .find(|e| matches!(e, OrderEvent::Filled { .. }))
    {
        Some(OrderEvent::Filled {
            fee_quote,
            liquidity,
            side,
            price,
            quantity,
            left_book,
            ..
        }) => {
            assert!((fee_quote - 0.003392707).abs() < 1e-12, "{fee_quote}");
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert_eq!(*side, Side::Buy);
            assert!((price - 1475.09).abs() < 1e-9);
            assert!((quantity - 0.01).abs() < 1e-12);
            assert!(*left_book);
        }
        other => panic!("expected a fill, got {other:?}"),
    }
    assert_eq!(h.status(&buy), OrderStatus::Filled);
    assert_eq!(h.terminal_events(&buy), 1);
    assert_eq!(h.orders.position_steps(), 1);

    // The closing sell, its fill read over REST.
    let sell = h.submit(Kind::Ioc, Side::Sell, 1474.0, 0.01);
    let place = h.flush(true).remove(0);
    let cloid = h.cloid(&sell);
    h.recv(ack(&place, &format!("oid-{cloid}")));
    h.recv(order_push(&cloid, "filled", "0.01", 1797520514900, ""));
    let mut row = mainnet_taker_fill(&cloid, "x2", "sell", "1475.52", "0.00339369");
    row["category"] = json!("USDT-FUTURES");
    let text = row.to_string();
    let row = serde_json::from_str::<FillRow<'_>>(&text)
        .unwrap()
        .into_owned();
    h.fills(&cloid, RestOutcome::Found(vec![row])).unwrap();
    let fee_quote = h
        .events
        .iter()
        .rev()
        .find_map(|event| match event {
            OrderEvent::Filled { fee_quote, .. } => Some(*fee_quote),
            _ => None,
        })
        .unwrap();
    assert!((fee_quote - 0.00339369).abs() < 1e-12, "{fee_quote}");
    assert_eq!(h.status(&sell), OrderStatus::Filled);
    assert_eq!(h.orders.position_steps(), 0);
}

/// A `post_only` order that would cross, as mainnet reports it after
/// acknowledging it: `cancelled` with `post_only_fill_cancel`, nothing
/// filled, and an empty `feeDetail`.
#[test]
fn a_mainnet_post_only_cross_after_its_ack_is_rejected_once() {
    let mut h = Harness::new();
    let id = h.submit(Kind::PostOnly, Side::Buy, 1480.0, 0.01);
    let place = h.flush(true).remove(0);
    let cloid = h.cloid(&id);
    h.recv(ack(&place, &format!("oid-{cloid}")));
    assert_eq!(h.status(&id), OrderStatus::PendingSubmit);
    let push = order_push(
        &cloid,
        "cancelled",
        "0",
        1797520515000,
        "post_only_fill_cancel",
    );
    assert_eq!(push["data"][0]["feeDetail"], json!([]));
    h.recv(push);
    assert!(matches!(
        h.events.last(),
        Some(OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        })
    ));
    assert_eq!(h.status(&id), OrderStatus::Rejected);
    assert_eq!(h.terminal_events(&id), 1);
    assert_eq!(h.orders.position_steps(), 0);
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
    let error = h.recv_fatal(push);
    assert!(error.message().contains("liquidation"));
    assert_eq!(error.fatal_kind(), FatalKind::Liquidation);
    let mut other = order_push(&cloid, "live", "0", 1, "");
    other["data"][0]["symbol"] = json!("BTCUSDT");
    let error = h.recv_fatal(other);
    assert!(error.message().contains("another market"));
    assert_eq!(error.fatal_kind(), FatalKind::ForeignOrder);
    let mut spot = fill_push(&cloid, "s1", "0.01", fee("0.01"));
    spot["data"][0]["category"] = json!("spot");
    let error = h.recv_fatal(spot);
    assert!(error.message().contains("another market"));
    assert_eq!(error.fatal_kind(), FatalKind::ForeignOrder);
    for push in [
        order_push("someone-else", "live", "0", 1, ""),
        fill_push("someone-else", "s2", "0.01", fee("0.01")),
    ] {
        let error = h.recv_fatal(push);
        assert!(error.message().contains("did not place"));
        assert_eq!(error.fatal_kind(), FatalKind::ForeignOrder);
    }
    let mut adl = fill_push(&cloid, "a1", "0.01", fee("0.01"));
    adl["data"][0]["tradeSide"] = json!("adl_close");
    let error = h.recv_fatal(adl);
    assert!(error.message().contains("ADL"));
    assert_eq!(error.fatal_kind(), FatalKind::Liquidation);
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
    uid: String,
    /// The next `countdown-cancel-all` calls answered with HTTP 429.
    countdown_429: usize,
    /// The next `countdown-cancel-all` calls answered with an HTTP 502 page.
    countdown_502: usize,
    /// The next `countdown-cancel-all` calls answered with a JSON error:
    /// `(HTTP status, Bitget code)`.
    countdown_errors: Vec<(u16, &'static str)>,
    /// Orders whose REST `cancel-order` is never answered.
    hang_cancel_order: Vec<String>,
    /// Rows a list page carries; the last page still names a cursor.
    page_size: usize,
    /// REST `fills` rows, listed whatever `orderId` asks for.
    fills: Vec<Value>,
    /// `current-position` `list`.
    position: Value,
    /// The next `current-position` reads report 0.01 long.
    position_off: usize,
    refuse_cancel_batch: bool,
    refuse_cancel_order: Vec<String>,
    single_cancels: Vec<String>,
    /// Connections that report a connection error right after subscribing.
    error_after_subscribe: Vec<usize>,
    /// `cancel-symbol-order` and `unfilled-orders` miss the websocket's
    /// orders (they reached the book after the sweep).
    hide_book: bool,
    /// `current-position` reads are answered with an error.
    position_unreadable: bool,
    /// How many times the dead-man switch had been armed or disarmed as each
    /// placement arrived.
    countdowns_at_place: Vec<usize>,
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
            uid: "uid-test-1".to_owned(),
            countdown_429: 0,
            countdown_502: 0,
            countdown_errors: Vec::new(),
            hang_cancel_order: Vec::new(),
            page_size: 100,
            fills: Vec::new(),
            position: Value::Null,
            position_off: 0,
            refuse_cancel_batch: false,
            refuse_cancel_order: Vec::new(),
            single_cancels: Vec::new(),
            error_after_subscribe: Vec::new(),
            hide_book: false,
            position_unreadable: false,
            countdowns_at_place: Vec::new(),
        }
    }
}

/// One page of `rows` from `cursor` (an offset); the cursor stays set on the
/// last page, as Bitget's does, and only an empty page carries none.
fn page_of(rows: &[Value], path: &str, page_size: usize) -> Value {
    let offset: usize = query_param(path, "cursor")
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let page: Vec<Value> = rows.iter().skip(offset).take(page_size).cloned().collect();
    let cursor = if page.is_empty() {
        Value::Null
    } else {
        json!((offset + page.len()).to_string())
    };
    json!({"list": page, "cursor": cursor})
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
                            if status == HANG {
                                std::future::pending::<()>().await;
                            }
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

/// The status [`fake_http`] returns for a request it never answers.
const HANG: u16 = 0;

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
            "uid": s.uid, "accountMode": s.account_mode, "holdMode": s.hold_mode,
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
            let mut rows: Vec<Value> = s
                .resting
                .iter()
                .filter(|(c, sym, _, _)| c == category && symbol.is_none_or(|want| want == sym))
                .map(|(c, sym, oid, cloid)| json!({"category": c, "symbol": sym, "orderId": oid, "clientOid": cloid, "orderStatus": "live"}))
                .collect();
            if category == "USDT-FUTURES"
                && symbol.is_none_or(|want| want == SYMBOL)
                && !s.hide_book
            {
                rows.extend(s.book.iter().map(|(cloid, oid)| {
                    json!({"category": "USDT-FUTURES", "symbol": SYMBOL, "orderId": oid, "clientOid": cloid, "orderStatus": "live"})
                }));
            }
            ok(page_of(&rows, path, s.page_size))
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
            let single = route.ends_with("cancel-order");
            let mut lines = Vec::new();
            for item in items {
                let id = item["orderId"]
                    .as_str()
                    .or(item["clientOid"].as_str())
                    .unwrap_or("")
                    .to_owned();
                s.rest_cancels.push(id.clone());
                if single {
                    s.single_cancels.push(id.clone());
                    if s.hang_cancel_order.contains(&id) {
                        return (HANG, String::new());
                    }
                    if s.refuse_cancel_order.contains(&id) {
                        return ok_err("22002", "No position to close");
                    }
                } else if s.refuse_cancel_batch {
                    lines.push(json!({"orderId": id, "clientOid": item["clientOid"], "code": "22002", "msg": "refused"}));
                    continue;
                }
                s.resting
                    .retain(|(_, _, oid, cloid)| oid != &id && cloid != &id);
                let in_book: Vec<String> = s
                    .book
                    .iter()
                    .filter(|(cloid, oid)| **oid == id || **cloid == id)
                    .map(|(cloid, _)| cloid.clone())
                    .collect();
                for cloid in in_book {
                    if let Some(oid) = s.book.remove(&cloid) {
                        s.ended.insert(cloid, (oid, "cancelled".to_owned()));
                    }
                }
                lines.push(json!({"orderId": id, "clientOid": item["clientOid"]}));
            }
            if single {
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
            let book = if s.hide_book {
                BTreeMap::new()
            } else {
                std::mem::take(&mut s.book)
            };
            if book.is_empty() && !s.resting.iter().any(|(_, sym, _, _)| sym == SYMBOL) {
                // Mainnet answers a contract with nothing resting this way,
                // not with an empty list.
                return ok_err("25204", "Order does not exist");
            }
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
        ("GET", "/api/v3/trade/fills") => ok(page_of(&s.fills, path, s.page_size)),
        ("GET", "/api/v3/position/current-position") => {
            if s.position_unreadable {
                return ok_err("40010", "Request timed out");
            }
            if s.position_off > 0 {
                s.position_off -= 1;
                let off = json!({"symbol": SYMBOL, "posSide": "long", "total": "0.01"});
                return ok(json!({ "list": [off] }));
            }
            ok(json!({"list": s.position}))
        }
        ("POST", "/api/v3/trade/countdown-cancel-all") => {
            let v: Value = serde_json::from_str(body).unwrap_or_default();
            s.countdowns
                .push(v["countdown"].as_str().unwrap_or("").to_owned());
            if s.countdown_fail {
                return ok_err("40054", "The function is not enabled for this account");
            }
            if s.countdown_429 > 0 {
                s.countdown_429 -= 1;
                return (
                    429,
                    json!({"code": "429", "msg": "Too Many Requests"}).to_string(),
                );
            }
            if s.countdown_502 > 0 {
                s.countdown_502 -= 1;
                return (502, "<html>502 Bad Gateway</html>".to_owned());
            }
            if !s.countdown_errors.is_empty() {
                let (status, code) = s.countdown_errors.remove(0);
                let reply = json!({"code": code, "msg": "try again", "requestTime": 1797000000000u64, "data": null});
                return (status, reply.to_string());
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
        Some("subscribe") => {
            let mut replies: Vec<String> = ["order", "fill"]
                .iter()
                .map(|topic| {
                    json!({"event": "subscribe", "arg": {"instType": "UTA", "topic": topic}})
                        .to_string()
                })
                .collect();
            if s.error_after_subscribe.contains(&conn) {
                replies.push(
                    json!({"event": "error", "code": "30001", "msg": "connection fault"})
                        .to_string(),
                );
            }
            replies
        }
        Some("trade") => {
            s.ws_frames.push((conn, v.clone()));
            let id = v["id"].clone();
            let topic = v["topic"].as_str().unwrap_or("").to_owned();
            match topic.as_str() {
                "place-order" => {
                    let countdowns = s.countdowns.len();
                    s.countdowns_at_place.push(countdowns);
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
        dcp_lease: None,
        order_snapshot: None,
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
        reduce_only: false,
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

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn rest_client(server: &FakeBitget) -> BitgetRest {
    BitgetRest::new(&server.rest_url, live_config(server).credentials).unwrap()
}

fn armed(server: &FakeBitget) -> usize {
    let s = server.state.lock().unwrap();
    s.countdowns.iter().filter(|c| *c == "30").count()
}

/// Arming the dead-man switch again after recovery backs off its own rate
/// limit (one call a second) and a transport failure instead of stopping.
#[test]
fn recovery_backs_off_a_rate_limited_or_failed_dead_man_switch_re_arm() {
    for (limited, failed) in [(1, 0), (0, 1)] {
        let server = FakeBitget::start(FakeState::default());
        // No refresh during the test: only startup and recovery arm it.
        let timing = Timing {
            dcp_refresh: Duration::from_secs(3600),
            ..fast_timing()
        };
        let (mut venue, _) = spawn_live_venue_with(live_config(&server), limits(), timing).unwrap();
        venue.submit(submit_req("r1", 1000.0, 0.02)).unwrap();
        poll_until(&mut venue, Duration::from_secs(3), accepted("r1"));
        {
            let mut s = server.state.lock().unwrap();
            s.countdown_429 = limited;
            s.countdown_502 = failed;
        }
        server.close(1);
        let events = poll_until(&mut venue, Duration::from_secs(8), expired("r1"));
        assert!(events.iter().any(expired("r1")), "{events:?}");
        // Startup, the refused call, and its retry.
        assert!(
            wait_for(Duration::from_secs(5), || armed(&server) >= 3),
            "{:?}",
            server.state.lock().unwrap().countdowns
        );
        std::thread::sleep(Duration::from_millis(200));
        {
            let s = server.state.lock().unwrap();
            assert_eq!((s.countdown_429, s.countdown_502), (0, 0));
            assert!(!s.countdowns.iter().any(|c| c == "0"), "{:?}", s.countdowns);
        }
        assert!(venue.check_health().is_ok());
    }
}

/// Arming the dead-man switch again after recovery also tries again on a
/// code that leaves the outcome unknown, in a JSON body under HTTP 200 or
/// 5xx (a timeout or an internal error on Bitget's side); a refusal, such as
/// a missing permission, is fatal at once and never tried again.
#[test]
fn recovery_re_arms_the_dead_man_switch_through_an_unknown_outcome_not_a_refusal() {
    for (status, code, recovers) in [
        (200, "40010", true),
        (500, "45001", true),
        (400, "40054", false),
    ] {
        let server = FakeBitget::start(FakeState::default());
        let timing = Timing {
            dcp_refresh: Duration::from_secs(3600),
            ..fast_timing()
        };
        let (mut venue, _) = spawn_live_venue_with(live_config(&server), limits(), timing).unwrap();
        venue.submit(submit_req("r1", 1000.0, 0.02)).unwrap();
        poll_until(&mut venue, Duration::from_secs(3), accepted("r1"));
        server.state.lock().unwrap().countdown_errors = vec![(status, code)];
        server.close(1);
        let events = poll_until(&mut venue, Duration::from_secs(8), expired("r1"));
        assert!(events.iter().any(expired("r1")), "{code}: {events:?}");
        if recovers {
            // Startup, the answer with the unknown outcome, and its retry.
            assert!(
                wait_for(Duration::from_secs(5), || armed(&server) >= 3),
                "{code}: {:?}",
                server.state.lock().unwrap().countdowns
            );
            std::thread::sleep(Duration::from_millis(200));
            {
                let s = server.state.lock().unwrap();
                assert!(s.countdown_errors.is_empty(), "{code}");
                assert!(
                    !s.countdowns.iter().any(|c| c == "0"),
                    "{code}: {:?}",
                    s.countdowns
                );
            }
            assert!(venue.check_health().is_ok(), "{code}");
        } else {
            assert!(
                wait_for(Duration::from_secs(5), || venue.check_health().is_err()),
                "{code}"
            );
            let error = venue.check_health().unwrap_err();
            assert!(error.message().contains("dead-man switch"), "{error}");
            // Startup and the refused call; no retry.
            assert_eq!(
                armed(&server),
                2,
                "{:?}",
                server.state.lock().unwrap().countdowns
            );
        }
    }
}

/// An order that reached the book after recovery's sweep, so the sweep
/// missed it, is cancelled again from recovery's reads.
#[test]
fn recovery_cancels_again_an_order_its_sweep_missed() {
    let server = FakeBitget::start(FakeState::default());
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), fast_timing()).unwrap();
    venue.submit(submit_req("late", 1000.0, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("late"));
    server.state.lock().unwrap().hide_book = true;
    server.close(1);
    let events = poll_until(&mut venue, Duration::from_secs(4), expired("late"));
    assert!(events.iter().any(expired("late")), "{events:?}");
    {
        let s = server.state.lock().unwrap();
        assert!(s.book.is_empty());
        assert!(s.rest_cancels.iter().any(|id| id.starts_with("oid-")));
    }
    assert!(venue.check_health().is_ok());
}

/// Recovery believes an unanswered placement absent only once
/// [`NOT_FOUND_GRACE_MS`] has passed since it was sent.
#[test]
fn recovery_waits_out_the_grace_before_refusing_an_unanswered_placement() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let cloid = h.cloid(&id);
    h.flush(false);
    let events = h.orders.clear_on_disconnect(h.now());
    h.apply(events);
    let settle = |h: &mut Harness| {
        let now = h.now();
        let mut events = Vec::new();
        let step = h
            .orders
            .settle_in_recovery(&cloid, RestOutcome::NotFound, None, now, &mut events)
            .unwrap();
        h.apply(events);
        step
    };
    h.advance(100);
    assert_eq!(settle(&mut h), RecoveryStep::Retry);
    assert_eq!(h.terminal_events(&id), 0);
    h.advance(NOT_FOUND_GRACE_MS);
    assert_eq!(settle(&mut h), RecoveryStep::Settled);
    assert!(matches!(
        h.events.last(),
        Some(OrderEvent::Rejected {
            reason: RejectReason::NotSent(_),
            ..
        })
    ));
}

/// An accepted order gets the same grace in recovery: Bitget's read may lag
/// its acknowledgment, so "does not exist" within [`NOT_FOUND_GRACE_MS`] of
/// the placement is read again, and the order settles once the read shows
/// it. Still missing past the grace, an accepted order is fatal.
#[test]
fn recovery_gives_an_accepted_order_the_grace_before_calling_it_vanished() {
    for shows_up in [true, false] {
        let mut h = Harness::new();
        let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
        let cloid = h.cloid(&id);
        let frames = h.flush(false);
        h.recv(ack(&frames[0], &format!("oid-{cloid}")));
        assert!(matches!(h.events.last(), Some(OrderEvent::Accepted { .. })));
        let events = h.orders.clear_on_disconnect(h.now());
        h.apply(events);
        let settle = |h: &mut Harness, info: RestOutcome<OrderRow<'static>>| {
            let now = h.now();
            let mut events = Vec::new();
            let step =
                h.orders
                    .settle_in_recovery(&cloid, info, Some(Vec::new()), now, &mut events);
            h.apply(events);
            step
        };
        h.advance(100);
        assert_eq!(
            settle(&mut h, RestOutcome::NotFound).unwrap(),
            RecoveryStep::Retry
        );
        h.advance(NOT_FOUND_GRACE_MS - 200);
        assert_eq!(
            settle(&mut h, RestOutcome::NotFound).unwrap(),
            RecoveryStep::Retry
        );
        assert_eq!(h.terminal_events(&id), 0);
        if shows_up {
            // Recovery's sweep cancelled it, and the read now has it.
            let row = order_row(&cloid, "cancelled", "0", 1_797_000_009_000);
            assert_eq!(
                settle(&mut h, RestOutcome::Found(row)).unwrap(),
                RecoveryStep::Settled
            );
            assert_eq!(h.terminal_events(&id), 1);
        } else {
            h.advance(200);
            let error = settle(&mut h, RestOutcome::NotFound).unwrap_err();
            assert!(error.message().contains("vanished"), "{error}");
            assert_eq!(h.terminal_events(&id), 0);
        }
    }
}

/// Two frames a second is the least cap (one would be all reserve), and
/// openings still go under it; nothing changes before the check.
#[test]
fn a_frame_cap_needs_two_a_second_and_still_lets_openings_go() {
    let server = FakeBitget::start(FakeState::default());
    for rate in [0, 1, 601] {
        let mut config = live_config(&server);
        config.orders_per_second = Some(rate);
        let error = spawn_live_venue_with(config, limits(), fast_timing())
            .err()
            .expect("refused");
        assert!(error.message().contains("2..=600"), "{error}");
    }
    assert_eq!(server.state.lock().unwrap().connections, 0);
    let mut config = live_config(&server);
    config.orders_per_second = Some(2);
    let (mut venue, _) = spawn_live_venue_with(config, limits(), fast_timing()).unwrap();
    venue.submit(submit_req("p1", 1000.0, 0.02)).unwrap();
    venue.submit(submit_req("p2", 1000.01, 0.02)).unwrap();
    let events = poll_until(&mut venue, Duration::from_secs(4), accepted("p2"));
    assert!(events.iter().any(accepted("p1")), "{events:?}");
    assert!(venue.check_health().is_ok());
}

/// A request whose reply never came stops counting as in flight once the
/// watchdog reads its order, or once the order ends: lost replies neither
/// hold off the rotation nor fill the in-flight cap.
#[test]
fn lost_replies_stop_counting_once_the_watchdog_reads_the_order() {
    let mut h = Harness::new();
    let ids: Vec<InternalOrderId> = (0..MAX_IN_FLIGHT)
        .map(|n| h.submit(Kind::Gtc, Side::Buy, 1000.0 + n as f64 * 0.01, 0.02))
        .collect();
    h.flush(false);
    assert_eq!(h.orders.in_flight_len(), MAX_IN_FLIGHT);
    h.advance(SENT_TIMEOUT_MS);
    h.tick();
    assert_eq!(h.orders.in_flight_len(), 0);
    loop {
        let due = h.due();
        if due.is_empty() {
            break;
        }
        for (cloid, kind) in due {
            assert_eq!(kind, QueryKind::Info);
            let row = order_row(&cloid, "live", "0", 1797000000100);
            h.info(&cloid, RestOutcome::Found(row)).unwrap();
        }
    }
    assert!(ids.iter().all(|id| h.status(id) == OrderStatus::Resting));
    assert!(h.orders.is_quiescent());

    // A cancel whose reply is lost, then the order ends by its push.
    h.cancel(&ids[0]);
    h.flush(false);
    assert_eq!(h.orders.in_flight_len(), 1);
    let cloid = h.cloid(&ids[0]);
    h.recv(order_push(&cloid, "cancelled", "0", 1797000001000, ""));
    assert_eq!(h.terminal_events(&ids[0]), 1);
    assert_eq!(h.orders.in_flight_len(), 0);
    assert!(h.orders.is_quiescent());

    // A cancel whose reply is lost while the order rests.
    h.cancel(&ids[1]);
    h.flush(false);
    assert_eq!(h.orders.in_flight_len(), 1);
    h.advance(SENT_TIMEOUT_MS);
    h.tick();
    assert_eq!(h.orders.in_flight_len(), 0);
    assert_eq!(h.due(), vec![(h.cloid(&ids[1]), QueryKind::Info)]);
}

/// Ended orders leave the set the session loop scans, kept only for late
/// pushes; a newer active push of one brings it back for its read.
#[test]
fn ended_orders_leave_the_scanned_set_until_a_newer_push_needs_a_read() {
    let mut h = Harness::new();
    let mut cloids = Vec::new();
    for n in 0..50 {
        let id = h.submit(Kind::Gtc, Side::Buy, 1000.0 + f64::from(n) * 0.01, 0.02);
        let frames = h.flush(false);
        let cloid = h.cloid(&id);
        h.recv(ack(&frames[0], &format!("oid-{cloid}")));
        h.recv(fill_push(&cloid, &format!("e{n}"), "0.02", fee("0.002")));
        h.recv(order_push(&cloid, "filled", "0.02", 1797000000300, ""));
        assert_eq!(h.terminal_events(&id), 1);
        cloids.push(cloid);
    }
    h.tick();
    assert!(h.orders.active.is_empty());
    assert_eq!(h.orders.orders.len(), 50, "kept for late pushes");
    assert!(h.due().is_empty());
    h.recv(order_push(&cloids[7], "live", "0.02", 1797000000900, ""));
    h.recv(order_push(&cloids[7], "live", "0.02", 1797000000901, ""));
    assert_eq!(h.orders.active, vec![cloids[7].clone()]);
    assert_eq!(h.due(), vec![(cloids[7].clone(), QueryKind::Info)]);
    let row = order_row(&cloids[7], "filled", "0.02", 1797000000300);
    h.info(&cloids[7], RestOutcome::Found(row)).unwrap();
    h.tick();
    assert!(h.orders.active.is_empty());
}

/// A cancel Bitget acknowledges again and again while the order stays open
/// goes to recovery 15 s after the watchdog first looked, not never.
#[test]
fn a_cancel_acknowledged_again_and_again_escalates() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let frames = h.flush(false);
    let cloid = h.cloid(&id);
    h.recv(ack(&frames[0], "oid-1"));
    h.cancel(&id);
    let mut escalated_at = None;
    for second in 1..=30 {
        for frame in h.flush(false) {
            h.recv(json!({"event": "trade", "code": "0", "msg": "Success", "id": frame["id"],
                          "topic": frame["topic"], "args": [{"clientOid": cloid, "orderId": "oid-1"}]}));
        }
        h.advance(1_000);
        h.tick();
        for (queried, kind) in h.due() {
            assert_eq!((queried.as_str(), kind), (cloid.as_str(), QueryKind::Info));
            let row = order_row(&cloid, "live", "0", 1797000000100);
            h.info(&cloid, RestOutcome::Found(row)).unwrap();
        }
        if h.orders.take_needs_recovery().is_some() {
            escalated_at = Some(second);
            break;
        }
    }
    // First looked at 2 s (the acknowledged cancel's push timeout).
    assert_eq!(escalated_at, Some(17));
}

/// A placement Bitget refuses takes the strategy's cancel queued behind it
/// along: nothing waits to be written or timed for it any more.
#[test]
fn a_refused_placement_drops_the_cancel_queued_behind_it() {
    let mut h = Harness::new();
    let id = h.submit(Kind::Gtc, Side::Buy, 1000.0, 0.02);
    let frames = h.flush(false);
    h.cancel(&id);
    assert!(h.orders.is_queued(&id));
    h.recv(error_reply(&frames[0], "43027", "order value too small"));
    assert_eq!(h.terminal_events(&id), 1);
    assert!(!h.orders.is_queued(&id));
    let order = &h.orders.orders[&h.cloid(&id)];
    assert_eq!(order.cancel, CancelState::None);
    assert!(!order.cancel_untimed);
    assert!(h.flush(false).is_empty());
}

/// A connection error the new connection reports while recovery runs is
/// not swallowed: another recovery follows.
#[test]
fn a_connection_error_reported_during_recovery_starts_another() {
    let server = FakeBitget::start(FakeState {
        error_after_subscribe: vec![2],
        ..FakeState::default()
    });
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), fast_timing()).unwrap();
    // The first position read disagrees, so recovery polls (reading the
    // websocket) once.
    server.state.lock().unwrap().position_off = 1;
    server.close(1);
    assert!(
        wait_for(Duration::from_secs(6), || server
            .state
            .lock()
            .unwrap()
            .connections
            >= 3),
        "recovered again"
    );
    assert!(venue.check_health().is_ok());
}

/// A connection's 24-hour clock starts when it opened, not when it took
/// over: one that waited past `rotate_after` for a quiet moment is replaced
/// right after the switch.
#[test]
fn the_rotation_clock_counts_from_when_the_connection_opened() {
    let server = FakeBitget::start(FakeState::default());
    let timing = Timing {
        rotate_after: Duration::from_secs(1),
        ..fast_timing()
    };
    let (mut venue, _) = spawn_live_venue_with(live_config(&server), limits(), timing).unwrap();
    // An unanswered placement keeps the session from switching.
    server.state.lock().unwrap().silent_place = true;
    venue.submit(submit_req("held", 1000.0, 0.02)).unwrap();
    assert!(wait_for(Duration::from_secs(3), || server
        .state
        .lock()
        .unwrap()
        .connections
        >= 2));
    std::thread::sleep(Duration::from_millis(1_500));
    let request = {
        let s = server.state.lock().unwrap();
        assert_eq!(s.connections, 2);
        s.ws_frames
            .iter()
            .rev()
            .find(|(conn, frame)| *conn == 1 && frame["topic"] == "place-order")
            .map(|(_, frame)| frame.clone())
            .unwrap()
    };
    let cloid = request["args"][0]["clientOid"].as_str().unwrap().to_owned();
    server.push(1, ack(&request, "oid-held"));
    server.push(1, order_push(&cloid, "live", "0", 1797000000100, ""));
    poll_until(&mut venue, Duration::from_secs(2), accepted("held"));
    // Quiet now: it switches, and the connection it switched to, already
    // older than `rotate_after`, is replaced at once.
    assert!(
        wait_for(Duration::from_millis(700), || server
            .state
            .lock()
            .unwrap()
            .connections
            >= 3),
        "replaced at once"
    );
    assert!(venue.check_health().is_ok());
}

/// An account with no `uid` refuses startup before leverage is set or any
/// order cancelled.
#[test]
fn an_account_without_a_uid_refuses_startup_before_changing_anything() {
    let mut state = FakeState {
        uid: String::new(),
        leverage: "10".to_owned(),
        ..FakeState::default()
    };
    state.resting.push((
        "USDT-FUTURES".into(),
        SYMBOL.into(),
        "stale".into(),
        String::new(),
    ));
    let server = FakeBitget::start(state);
    let mut config = live_config(&server);
    config.set_leverage_at_startup = true;
    let error = spawn_live_venue_with(config, limits(), fast_timing())
        .err()
        .expect("refused");
    assert!(error.message().contains("uid"), "{error}");
    let s = server.state.lock().unwrap();
    assert_eq!(s.set_leverage_calls, 0);
    assert!(s.rest_cancels.is_empty() && s.countdowns.is_empty());
    assert_eq!(s.connections, 0);
}

/// A position row missing its size or side is an error, never a flat
/// position; a flat account lists none.
#[test]
fn a_position_row_without_its_size_or_side_is_an_error_never_flat() {
    let server = FakeBitget::start(FakeState::default());
    let rest = rest_client(&server);
    let cases = [
        (Value::Null, Ok(0)),
        (json!([]), Ok(0)),
        (
            json!([{"symbol": SYMBOL, "posSide": "long", "total": "0.05", "holdMode": "one_way_mode"}]),
            Ok(5),
        ),
        (
            json!([{"symbol": SYMBOL, "posSide": "short", "total": "0.05"}]),
            Ok(-5),
        ),
        (
            json!([{"symbol": "BTCUSDT", "posSide": "long", "total": "1"}]),
            Ok(0),
        ),
        (json!([{"symbol": SYMBOL, "posSide": "long"}]), Err("total")),
        (json!([{"symbol": SYMBOL, "total": "0.05"}]), Err("posSide")),
        (
            json!([{"symbol": SYMBOL, "posSide": "net", "total": "-0.05"}]),
            Err("posSide"),
        ),
        (json!([{"posSide": "long", "total": "0.05"}]), Err("symbol")),
    ];
    for (list, want) in cases {
        server.state.lock().unwrap().position = list.clone();
        let got = block_on(rest.position_steps(&units()));
        match want {
            Ok(steps) => assert_eq!(got, Ok(steps), "{list}"),
            Err(word) => assert!(
                matches!(&got, Err(RestError::Invalid(text)) if text.contains(word)),
                "{list}: {got:?}"
            ),
        }
    }
}

/// The row mainnet's `current-position` returned while 0.01 ETHUSDT was
/// held long, every field it carried that is not an account's (its
/// `openFeeTotal` is the opening fee, negative): one step long.
#[test]
fn a_mainnet_long_position_row_reads_its_size() {
    let server = FakeBitget::start(FakeState {
        position: json!([{
            "category": "USDT-FUTURES", "symbol": SYMBOL, "marginCoin": "USDT",
            "holdMode": "one_way_mode", "posSide": "long", "marginMode": "crossed",
            "leverage": "20", "total": "0.01", "available": "0.01", "frozen": "0",
            "avgPrice": "1475.09", "openFeeTotal": "-0.0033927",
            "createdTime": "1797520514462", "updatedTime": "1797520514462"
        }]),
        ..FakeState::default()
    });
    let rest = rest_client(&server);
    assert_eq!(block_on(rest.position_steps(&units())), Ok(1));
}

/// `cancel-symbol-order` as mainnet answers it: a line an order naming only
/// its `orderId` and `clientOid`, with no code of its own, each a cancel
/// taken; and, with nothing resting on the contract, `25204`, which is no
/// order to cancel rather than a failure.
#[test]
fn cancel_symbol_order_reads_mainnet_lines_and_an_empty_contract() {
    let server = FakeBitget::start(FakeState::default());
    {
        let mut s = server.state.lock().unwrap();
        s.book.insert("bg_a".to_owned(), "oid-a".to_owned());
        s.book.insert("bg_b".to_owned(), "oid-b".to_owned());
    }
    let rest = rest_client(&server);
    assert_eq!(
        block_on(rest.cancel_symbol_order(SYMBOL)),
        Ok(vec![CancelLine::Taken, CancelLine::Taken])
    );
    assert_eq!(block_on(rest.cancel_symbol_order(SYMBOL)), Ok(Vec::new()));
    assert_eq!(server.state.lock().unwrap().cancel_symbol_calls, 2);
}

/// Lists are read by their cursor to the end, short pages included, and a
/// list longer than the client reads is an error, never cut short. A `fills`
/// answer that ignored its `orderId` keeps only that order's rows.
#[test]
fn lists_are_read_by_cursor_to_the_end_and_never_cut_short() {
    let mut state = FakeState {
        page_size: 30,
        ..FakeState::default()
    };
    for n in 0..70 {
        state.resting.push((
            "USDT-FUTURES".into(),
            SYMBOL.into(),
            format!("own-{n}"),
            format!("c{n}"),
        ));
    }
    for n in 0..30 {
        for (cloid, oid) in [("cl-a", "oid-a"), ("cl-b", "oid-b")] {
            let mut fill = fill_json(cloid, &format!("{oid}-{n}"), "0.01", fee("0.001"));
            fill["orderId"] = json!(oid);
            state.fills.push(fill);
        }
    }
    let server = FakeBitget::start(state);
    let rest = rest_client(&server);
    let open = block_on(rest.unfilled_orders("USDT-FUTURES", None)).unwrap();
    assert_eq!(open.len(), 70);
    let RestOutcome::Found(fills) = block_on(rest.fills("oid-a")) else {
        panic!("fills unread");
    };
    let exec_ids: Vec<String> = fills
        .iter()
        .map(|fill| fill.exec_id.as_str().unwrap().to_owned())
        .collect();
    let want: Vec<String> = (0..30).map(|n| format!("oid-a-{n}")).collect();
    assert_eq!(exec_ids, want);

    server.state.lock().unwrap().page_size = 1;
    let error = block_on(rest.unfilled_orders("USDT-FUTURES", None)).unwrap_err();
    assert!(matches!(error, RestError::Invalid(_)), "{error}");
    let outcome = block_on(rest.fills("oid-a"));
    assert!(matches!(outcome, RestOutcome::Failed(_)), "{outcome:?}");

    // At startup, an order on another market on a later short page.
    let mut state = FakeState {
        page_size: 30,
        ..FakeState::default()
    };
    for n in 0..40 {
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
        "foreign-41".into(),
        "x".into(),
    ));
    let server = FakeBitget::start(state);
    let error = spawn_live_venue_with(live_config(&server), limits(), fast_timing())
        .err()
        .expect("refused");
    assert!(error.message().contains("BTCUSDT"), "{error}");
    assert!(server.state.lock().unwrap().rest_cancels.is_empty());
}

/// A refused single cancel does not skip the orders after it: every one is
/// tried, and every failure reported.
#[test]
fn a_refused_single_cancel_does_not_skip_the_orders_after_it() {
    let mut state = FakeState {
        refuse_cancel_batch: true,
        refuse_cancel_order: vec!["o1".to_owned()],
        ..FakeState::default()
    };
    for n in 1..=3 {
        state.resting.push((
            "USDT-FUTURES".into(),
            SYMBOL.into(),
            format!("o{n}"),
            String::new(),
        ));
    }
    let server = FakeBitget::start(state);
    let rest = rest_client(&server);
    let orders = block_on(rest.unfilled_orders("USDT-FUTURES", Some(SYMBOL))).unwrap();
    assert_eq!(orders.len(), 3);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let error = block_on(rest.cancel_orders(SYMBOL, &orders, deadline)).unwrap_err();
    assert!(error.contains("1 of 3") && error.contains("o1"), "{error}");
    let s = server.state.lock().unwrap();
    assert_eq!(s.single_cancels, ["o1", "o2", "o3"]);
    assert!(s.resting.iter().all(|(_, _, oid, _)| oid == "o1"));
}

/// A single cancel left unanswered is given up at the deadline, and no order
/// after it is tried past the deadline: every order not cancelled is
/// reported, and the cancels end with the deadline rather than a request
/// timeout an order.
#[test]
fn a_hung_single_cancel_is_cut_off_at_the_deadline() {
    let mut state = FakeState {
        refuse_cancel_batch: true,
        refuse_cancel_order: vec!["o1".to_owned()],
        hang_cancel_order: vec!["o2".to_owned()],
        ..FakeState::default()
    };
    for n in 1..=4 {
        state.resting.push((
            "USDT-FUTURES".into(),
            SYMBOL.into(),
            format!("o{n}"),
            String::new(),
        ));
    }
    let server = FakeBitget::start(state);
    let rest = rest_client(&server);
    let orders = block_on(rest.unfilled_orders("USDT-FUTURES", Some(SYMBOL))).unwrap();
    assert_eq!(orders.len(), 4);
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(800);
    let error = block_on(rest.cancel_orders(SYMBOL, &orders, deadline)).unwrap_err();
    let took = started.elapsed();
    // Unbounded, the hung cancel alone would wait out the 15 s request timeout.
    assert!(took < Duration::from_secs(3), "{took:?}");
    assert!(error.contains("4 of 4"), "{error}");
    assert!(error.contains("unanswered at the deadline"), "{error}");
    assert!(error.contains("not tried"), "{error}");
    let s = server.state.lock().unwrap();
    // o1 refused, o2 hung; o3 and o4 never tried.
    assert_eq!(s.single_cancels, ["o1", "o2"]);
    assert_eq!(s.resting.len(), 4);
}

/// A reduce-only order is sent as one, an ordinary order says it is not, and
/// a reduce-only order leaves with those that reduce the position, whatever
/// position is known.
#[test]
fn a_reduce_only_order_is_sent_as_one_and_ahead_of_openings() {
    let mut h = Harness::new();
    let now = h.now();
    h.orders
        .prepare_submit(submit_req("open", 1000.0, 0.01))
        .unwrap();
    h.orders
        .prepare_submit(monte_execution::SubmitOrderRequest {
            reduce_only: true,
            post_only: false,
            order_type: monte_core::OrderType::Ioc,
            time_in_force: monte_core::TimeInForce::Ioc,
            ..submit_req("reduce", 1000.0, 0.01)
        })
        .unwrap();
    assert_eq!(h.orders.next_placement_reduces(), Some(true));
    let mut frame = |opening| {
        let frame = h.orders.build_submit(opening, now).unwrap();
        (
            frame.requests[0].as_str().to_owned(),
            serde_json::from_str::<Value>(&frame.text).unwrap()["args"][0]["reduceOnly"].clone(),
        )
    };
    assert_eq!(frame(false), ("reduce".to_owned(), json!("yes")));
    assert_eq!(frame(true), ("open".to_owned(), json!("no")));
}

/// A request stored before the field existed reads as an ordinary order.
#[test]
fn a_stored_request_without_reduce_only_is_an_ordinary_order() {
    let mut request = submit_req("o", 1000.0, 0.01);
    request.reduce_only = true;
    let mut stored = serde_json::to_value(&request).unwrap();
    assert_eq!(stored["reduce_only"], json!(true));
    stored.as_object_mut().unwrap().remove("reduce_only");
    let read: monte_execution::SubmitOrderRequest = serde_json::from_value(stored).unwrap();
    assert!(!read.reduce_only);
}

#[test]
fn the_codes_for_an_unknown_order_are_these_four() {
    for code in ["25204", "22001", "43001", "24056"] {
        assert!(super::is_order_not_found_code(code), "{code}");
    }
    for code in ["0", "00000", "40010", "429", "22002", "25207", ""] {
        assert!(!super::is_order_not_found_code(code), "{code}");
    }
}

/// The worker counts milliseconds from its own start, the takeover from some
/// other moment, here 60 s apart either way. An unanswered order written 1 s
/// ago must read as 1 s old to both: 60 s more would pass for long enough to
/// believe Bitget that the order does not exist.
#[test]
fn a_snapshot_dates_an_unanswered_order_on_no_clock_of_its_own() {
    let now = Instant::now() + Duration::from_secs(3_600);
    let sent = now - Duration::from_secs(1);
    let grace = Duration::from_millis(super::orders::NOT_FOUND_GRACE_MS);
    for running in [Duration::from_millis(200), Duration::from_secs(60)] {
        let epoch = sent - running;
        let mut h = Harness::new();
        h.orders
            .prepare_submit(submit_req("o", 1000.0, 0.01))
            .unwrap();
        h.orders
            .prepare_submit(submit_req("queued", 1000.0, 0.01))
            .unwrap();
        let at = Now {
            wall: 1,
            mono_ms: running.as_millis() as u64,
        };
        h.orders.build_submit(true, at).unwrap();
        let snapshot = h.orders.snapshot(epoch);
        let [order, queued] = snapshot.orders.as_slice() else {
            panic!("{snapshot:?}");
        };
        assert!(!order.accepted);
        assert_eq!(order.sent_ago(now), Some(Duration::from_secs(1)));
        assert!(order.sent_ago(now).unwrap() < grace);
        // The worker's own count, read on a clock started 60 s before its
        // own, is past the grace.
        let takeover_ms = (running + Duration::from_secs(1 + 60)).as_millis() as u64;
        assert!(takeover_ms - at.mono_ms > super::orders::NOT_FOUND_GRACE_MS);
        // One never written has no send time at all.
        assert_eq!(queued.sent_at, None);
        assert!(queued.client_oid.is_some());
    }
}

/// `connect` with a takeover's lease and snapshot attached.
fn takeover_config(server: &FakeBitget, lease: &Arc<DcpLease>) -> BitgetLiveConfig {
    BitgetLiveConfig {
        dcp_lease: Some(Arc::clone(lease)),
        order_snapshot: Some(Arc::new(OrderSnapshotHandle::default())),
        ..live_config(server)
    }
}

/// No refresh comes due during a test, so any arming after the first is the
/// lease's doing.
fn no_refresh_timing() -> Timing {
    Timing {
        dcp_refresh: Duration::from_secs(60),
        ..fast_timing()
    }
}

fn placements(server: &FakeBitget) -> usize {
    server.state.lock().unwrap().countdowns_at_place.len()
}

fn wait_unhealthy(venue: &mut impl ExecutionVenue) -> ExecutionError {
    let mut error = None;
    wait_for(Duration::from_secs(10), || {
        error = venue.check_health().err();
        error.is_some()
    });
    error.expect("the venue stays healthy")
}

/// The first of the three places the switch is armed: startup. A lease that
/// ran out before it is not armed, opening orders wait, and the renewal arms
/// the switch before any of them goes.
#[test]
fn a_lease_expired_at_startup_is_not_armed_and_openings_wait_for_its_renewal() {
    let server = FakeBitget::start(FakeState::default());
    let lease = Arc::new(DcpLease::new(Duration::from_millis(400)));
    std::thread::sleep(Duration::from_millis(450));
    let config = takeover_config(&server, &lease);
    let (mut venue, _) = spawn_live_venue_with(config, limits(), no_refresh_timing()).unwrap();
    venue.submit(submit_req("a", 1000.0, 0.01)).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(armed(&server), 0, "armed under an expired lease");
    assert_eq!(placements(&server), 0, "an opening went out unguarded");

    lease.touch(Instant::now());
    let events = poll_until(&mut venue, Duration::from_secs(3), accepted("a"));
    assert!(
        events.iter().any(|event| accepted("a")(event)),
        "{events:?}"
    );
    let state = server.state.lock().unwrap();
    assert_eq!(state.countdowns, ["30"]);
    assert_eq!(
        state.countdowns_at_place,
        [1],
        "the opening went before the switch"
    );
}

/// The second: the periodic refresh. It stops with the lease, and the
/// renewal arms the switch at once, long before the next refresh, with
/// openings held until Bitget has confirmed it.
#[test]
fn refreshes_stop_with_the_lease_and_its_renewal_arms_before_openings() {
    let server = FakeBitget::start(FakeState::default());
    let lease = Arc::new(DcpLease::new(Duration::from_millis(400)));
    let config = takeover_config(&server, &lease);
    let timing = Timing {
        dcp_refresh: Duration::from_millis(100),
        ..fast_timing()
    };
    let (mut venue, _) = spawn_live_venue_with(config, limits(), timing).unwrap();
    assert!(wait_for(Duration::from_secs(3), || {
        lease.touch(Instant::now());
        armed(&server) >= 4
    }));
    // The engine hangs.
    std::thread::sleep(Duration::from_millis(500));
    let stopped_at = armed(&server);
    venue.submit(submit_req("a", 1000.0, 0.01)).unwrap();
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(armed(&server), stopped_at, "refreshed for a hung engine");
    assert_eq!(placements(&server), 0);
    // It resumes, and the first arming is refused: still nothing goes.
    server.state.lock().unwrap().countdown_429 = 1;
    let resumed = Instant::now();
    let mut seen = Vec::new();
    while placements(&server) == 0 && resumed.elapsed() < Duration::from_secs(8) {
        lease.touch(Instant::now());
        seen.extend(venue.poll());
        // Recovery refused what was queued; the strategy quotes again.
        if seen
            .iter()
            .any(|event| matches!(event, OrderEvent::Rejected { .. }))
        {
            let _ = venue.submit(submit_req(&format!("b{}", seen.len()), 1000.0, 0.01));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let state = server.state.lock().unwrap();
    assert!(
        state.countdowns_at_place[0] >= stopped_at + 2,
        "placed after {} armings, {stopped_at} of them before the lease lapsed and one refused",
        state.countdowns_at_place[0]
    );
}

/// The renewal itself arms the switch, not the next refresh.
#[test]
fn a_renewed_lease_arms_the_switch_at_once() {
    let server = FakeBitget::start(FakeState::default());
    let lease = Arc::new(DcpLease::new(Duration::from_millis(200)));
    let config = takeover_config(&server, &lease);
    let (_venue, _) = spawn_live_venue_with(config, limits(), no_refresh_timing()).unwrap();
    assert_eq!(armed(&server), 1);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(armed(&server), 1);
    lease.touch(Instant::now());
    assert!(
        wait_for(Duration::from_secs(1), || armed(&server) == 2),
        "the switch was not armed again"
    );
}

/// The third: recovery. A reconnect while the engine hangs leaves the switch
/// to run out.
#[test]
fn recovery_under_an_expired_lease_does_not_arm_the_switch() {
    let server = FakeBitget::start(FakeState::default());
    let lease = Arc::new(DcpLease::new(Duration::from_millis(200)));
    let config = takeover_config(&server, &lease);
    let (_venue, _) = spawn_live_venue_with(config, limits(), no_refresh_timing()).unwrap();
    std::thread::sleep(Duration::from_millis(250));
    server.close(1);
    assert!(wait_for(Duration::from_secs(3), || {
        let state = server.state.lock().unwrap();
        state.connections == 2 && state.cancel_symbol_calls == 1
    }));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        armed(&server),
        1,
        "recovery armed the switch for a hung engine"
    );
    lease.touch(Instant::now());
    assert!(wait_for(Duration::from_secs(1), || armed(&server) == 2));
}

/// A foreign order, a liquidation, or a position that is not what our fills
/// add up to: nothing on the contract is swept, the switch is not disarmed
/// even with a permit, and the order of ours still resting is left, by its
/// `clientOid`, to the takeover.
#[test]
fn an_untrusted_account_is_neither_swept_nor_disarmed() {
    for kind in [
        FatalKind::ForeignOrder,
        FatalKind::Liquidation,
        FatalKind::PositionMismatch,
    ] {
        let server = FakeBitget::start(FakeState::default());
        let lease = Arc::new(DcpLease::default());
        lease.permit_disarm();
        let config = takeover_config(&server, &lease);
        let handle = config.order_snapshot.clone().unwrap();
        let limits = RecoveryLimits {
            settle: Duration::from_millis(400),
            ..limits()
        };
        let (mut venue, _) = spawn_live_venue_with(config, limits, no_refresh_timing()).unwrap();
        venue.submit(submit_req("ours", 1000.0, 0.01)).unwrap();
        poll_until(&mut venue, Duration::from_secs(3), accepted("ours"));
        assert_eq!(handle.read(), None, "a snapshot while trading");
        let (cloid, oid) = {
            let mut state = server.state.lock().unwrap();
            // Someone else's order on the same contract.
            state.resting.push((
                "USDT-FUTURES".into(),
                SYMBOL.into(),
                "theirs".into(),
                "t1".into(),
            ));
            let (cloid, oid) = state.book.iter().next().unwrap();
            (cloid.clone(), oid.clone())
        };
        let sweeps = match kind {
            FatalKind::ForeignOrder => {
                server.push(
                    1,
                    serde_json::from_str(&ws_order_push("t1", "theirs", "live")).unwrap(),
                );
                0
            }
            FatalKind::Liquidation => {
                let mut push: Value =
                    serde_json::from_str(&ws_order_push(&cloid, &oid, "live")).unwrap();
                push["data"][0]["delegateType"] = json!("liquidation");
                server.push(1, push);
                0
            }
            _ => {
                // Recovery sweeps before it reads the position: that one
                // call is its own.
                server.state.lock().unwrap().position_off = usize::MAX;
                server.close(1);
                1
            }
        };
        let error = wait_unhealthy(&mut venue);
        assert_eq!(error.fatal_kind(), kind, "{error}");
        let snapshot = handle.read().expect("a fatal venue has its snapshot");
        std::thread::sleep(Duration::from_millis(400));
        {
            let state = server.state.lock().unwrap();
            assert_eq!(
                state.cancel_symbol_calls, sweeps,
                "{kind:?}: swept the contract"
            );
            assert!(
                state.rest_cancels.is_empty(),
                "{kind:?}: {:?}",
                state.rest_cancels
            );
            assert!(
                !state.countdowns.contains(&"0".to_owned()),
                "{kind:?}: disarmed"
            );
            if sweeps == 0 {
                assert_eq!(state.resting.len(), 1, "{kind:?}: their order is gone");
                let [order] = snapshot.orders.as_slice() else {
                    panic!("{snapshot:?}");
                };
                assert_eq!(order.internal_order_id.as_str(), "ours");
                assert_eq!(order.client_oid.as_deref(), Some(cloid.as_str()));
                assert_eq!(order.venue_order_id.as_ref().unwrap().as_str(), oid);
                assert!(order.accepted);
            }
        }
        drop(venue);
        assert!(
            !server
                .state
                .lock()
                .unwrap()
                .countdowns
                .contains(&"0".to_owned()),
            "{kind:?}: disarmed while closing"
        );
    }
}

/// With no takeover to come, the worker cancels its own orders itself, by
/// ID, and still nothing else.
#[test]
fn without_a_takeover_an_untrusted_account_has_only_our_orders_cancelled() {
    let server = FakeBitget::start(FakeState::default());
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits(), no_refresh_timing()).unwrap();
    venue.submit(submit_req("ours", 1000.0, 0.01)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("ours"));
    server.state.lock().unwrap().resting.push((
        "USDT-FUTURES".into(),
        SYMBOL.into(),
        "theirs".into(),
        "t1".into(),
    ));
    server.push(
        1,
        serde_json::from_str(&ws_order_push("t1", "theirs", "live")).unwrap(),
    );
    assert_eq!(
        wait_unhealthy(&mut venue).fatal_kind(),
        FatalKind::ForeignOrder
    );
    assert!(wait_for(Duration::from_secs(3), || {
        server.state.lock().unwrap().book.is_empty()
    }));
    drop(venue);
    let state = server.state.lock().unwrap();
    assert_eq!(state.cancel_symbol_calls, 0);
    assert_eq!(state.resting.len(), 1, "their order is gone");
    assert_eq!(state.countdowns, ["30"]);
}

/// A venue lost to its connection sweeps the contract as before. With a
/// lease it disarms the switch only once permitted.
#[test]
fn a_lost_venue_sweeps_and_disarms_only_as_its_lease_permits() {
    for (leased, permitted, disarms) in [
        (false, false, true),
        (true, false, false),
        (true, true, true),
    ] {
        let server = FakeBitget::start(FakeState::default());
        let lease = Arc::new(DcpLease::default());
        if permitted {
            lease.permit_disarm();
        }
        let mut config = takeover_config(&server, &lease);
        if !leased {
            config.dcp_lease = None;
        }
        let limits = RecoveryLimits {
            reconnect: Duration::from_millis(100),
            ..limits()
        };
        let (mut venue, _) = spawn_live_venue_with(config, limits, no_refresh_timing()).unwrap();
        server.state.lock().unwrap().position_unreadable = true;
        server.state.lock().unwrap().stall_login = (2..50).collect();
        server.close(1);
        // The login stalls until its own limit, so cut it off.
        wait_for(Duration::from_secs(3), || {
            server.state.lock().unwrap().connections >= 2
        });
        server.close(2);
        let error = wait_unhealthy(&mut venue);
        assert_eq!(error.fatal_kind(), FatalKind::Transport, "{error}");
        assert!(wait_for(Duration::from_secs(3), || {
            server.state.lock().unwrap().cancel_symbol_calls >= 1
        }));
        let disarmed = || {
            server
                .state
                .lock()
                .unwrap()
                .countdowns
                .contains(&"0".to_owned())
        };
        wait_for(
            Duration::from_millis(if disarms { 3_000 } else { 400 }),
            disarmed,
        );
        assert_eq!(
            disarmed(),
            disarms,
            "leased {leased}, permitted {permitted}"
        );
    }
}

/// A position recovery cannot read is a transport failure, not a mismatch.
#[test]
fn a_position_recovery_cannot_read_is_a_transport_failure() {
    let server = FakeBitget::start(FakeState::default());
    let limits = RecoveryLimits {
        settle: Duration::from_millis(400),
        ..limits()
    };
    let (mut venue, _) =
        spawn_live_venue_with(live_config(&server), limits, no_refresh_timing()).unwrap();
    server.state.lock().unwrap().position_unreadable = true;
    server.close(1);
    let error = wait_unhealthy(&mut venue);
    assert!(error.message().contains("cannot confirm"), "{error}");
    assert_eq!(error.fatal_kind(), FatalKind::Transport);
}

/// A clean close leaves a snapshot too, and disarms the switch only with a
/// permit.
#[test]
fn a_clean_close_disarms_only_with_a_permit() {
    for permitted in [false, true] {
        let server = FakeBitget::start(FakeState::default());
        let lease = Arc::new(DcpLease::default());
        let config = takeover_config(&server, &lease);
        let handle = config.order_snapshot.clone().unwrap();
        let (venue, _) = spawn_live_venue_with(config, limits(), no_refresh_timing()).unwrap();
        if permitted {
            lease.permit_disarm();
        }
        drop(venue);
        let expected: &[&str] = if permitted { &["30", "0"] } else { &["30"] };
        assert_eq!(server.state.lock().unwrap().countdowns, expected);
        assert_eq!(handle.read(), Some(OrderSnapshot::default()));
    }
}

/// The snapshot of a venue that died with an order unanswered and another
/// not yet written tells them apart, dates the first, and names every fill
/// already counted.
#[test]
fn a_fatal_snapshot_tells_unanswered_orders_from_unsent_ones() {
    let server = FakeBitget::start(FakeState::default());
    let lease = Arc::new(DcpLease::new(Duration::from_millis(600)));
    let config = takeover_config(&server, &lease);
    let handle = config.order_snapshot.clone().unwrap();
    let (mut venue, _) = spawn_live_venue_with(config, limits(), no_refresh_timing()).unwrap();
    venue.submit(submit_req("filled", 1000.0, 0.02)).unwrap();
    poll_until(&mut venue, Duration::from_secs(3), accepted("filled"));
    let cloid = server
        .state
        .lock()
        .unwrap()
        .book
        .keys()
        .next()
        .unwrap()
        .clone();
    server.push(1, fill_push(&cloid, "exec-1", "0.01", fee("0.01")));
    poll_until(&mut venue, Duration::from_secs(3), |event| {
        matches!(event, OrderEvent::Filled { .. })
    });
    server.state.lock().unwrap().silent_place = true;
    lease.touch(Instant::now());
    let before = Instant::now();
    venue
        .submit(submit_req("unanswered", 1000.0, 0.01))
        .unwrap();
    assert!(wait_for(Duration::from_secs(3), || placements(&server) == 2));
    let after = Instant::now();
    // The lease lapses, which holds the next opening back unsent.
    std::thread::sleep(Duration::from_millis(700));
    venue.submit(submit_req("unsent", 1000.0, 0.01)).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    server.push(
        1,
        serde_json::from_str(&ws_order_push("t1", "theirs", "live")).unwrap(),
    );
    wait_unhealthy(&mut venue);
    let snapshot = handle.read().unwrap();
    assert_eq!(
        snapshot.seen_exec_ids.iter().collect::<Vec<_>>(),
        ["exec-1"]
    );
    let order = |id: &str| {
        snapshot
            .orders
            .iter()
            .find(|order| order.internal_order_id.as_str() == id)
            .unwrap_or_else(|| panic!("no {id} in {snapshot:?}"))
    };
    assert_eq!(snapshot.orders.len(), 3);
    assert!((order("filled").filled_qty - 0.01).abs() < 1e-12);
    let unanswered = order("unanswered");
    assert!(!unanswered.accepted && unanswered.venue_order_id.is_none());
    let sent_at = unanswered.sent_at.unwrap();
    assert!(
        sent_at + Duration::from_millis(1) >= before && sent_at <= after,
        "dated {:?} from when it was sent",
        sent_at.saturating_duration_since(after)
    );
    assert_eq!(order("unsent").sent_at, None);
    handle.add_never_sent([InternalOrderId::from("late")]);
    let late = handle.read().unwrap().orders.pop().unwrap();
    assert_eq!((late.client_oid, late.sent_at), (None, None));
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

    // The order work of one session-loop turn (a push applied, the flush's
    // checks, the due REST reads) and of a watchdog tick, with ten minutes of
    // ended orders kept (6,000 at ten a second) and 20 resting.
    let kept: usize = std::env::var("BITGET_BENCH_KEPT")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(6_000);
    let mut h = Harness::new();
    let place = |h: &mut Harness, id: &str| {
        h.orders
            .prepare_submit(submit_req(id, 1000.0, 0.02))
            .unwrap();
        let now = h.now();
        h.orders.build_submit(true, now).unwrap();
        h.orders.by_internal[&InternalOrderId::from(id)].clone()
    };
    for n in 0..kept {
        let cloid = place(&mut h, &format!("k{n}"));
        let now = h.now();
        let fill = fill_push(&cloid, &format!("k{n}"), "0.02", fee("0.002")).to_string();
        h.orders.on_text(&fill, now).unwrap();
        let ended = order_push(&cloid, "filled", "0.02", 1797000000300, "").to_string();
        h.orders.on_text(&ended, now).unwrap();
    }
    let mut resting = Vec::new();
    for n in 0..20 {
        let cloid = place(&mut h, &format!("l{n}"));
        let push = order_push(&cloid, "live", "0", 1797000000100, "").to_string();
        h.orders.on_text(&push, h.now()).unwrap();
        resting.push(push);
    }
    h.orders.in_flight.clear();
    h.tick();
    let ended = h
        .orders
        .orders
        .values()
        .filter(|order| order.terminal)
        .count();
    println!(
        "BENCH session_loop: kept_ended={ended} scanned={} resting={}",
        h.orders.active.len(),
        resting.len()
    );
    let mut turn_ns = Vec::with_capacity(n);
    let mut due_ns = Vec::with_capacity(n);
    for round in 0..n {
        let now = h.now();
        let start = Instant::now();
        let events = h
            .orders
            .on_text(&resting[round % resting.len()], now)
            .unwrap();
        let ready = h.orders.ready_cancels();
        let frame = h.orders.build_submit(true, now);
        let queued = h.orders.has_queued_work();
        let due = h.orders.take_due_queries(now, 4);
        turn_ns.push(start.elapsed().as_nanos() as u64);
        std::hint::black_box((events, ready, frame, queued, due));
        let start = Instant::now();
        let due = h.orders.take_due_queries(now, 4);
        due_ns.push(start.elapsed().as_nanos() as u64);
        std::hint::black_box(due);
    }
    let mut tick_ns = Vec::with_capacity(2_000);
    for _ in 0..2_000 {
        let now = h.now();
        let start = Instant::now();
        h.orders.tick(now);
        tick_ns.push(start.elapsed().as_nanos() as u64);
    }
    report("session_turn_with_kept_orders", turn_ns);
    report("take_due_queries_with_kept_orders", due_ns);
    report("watchdog_tick_with_kept_orders", tick_ns);
}
