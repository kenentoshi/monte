use super::live::{
    HyperliquidListingGuards, HyperliquidLiveConfig, RecoveryLimits, account_mode_message,
    order_units, schedule_cancel_action, spawn_live_venue_with, spawn_live_venue_with_guards,
    spawn_live_venue_with_heartbeat,
};
use super::orders::{
    ACCEPT_WAIT_NS, CancelAction, Cloid, HISTORY_LIMIT, HyperliquidOrders, MAX_BATCH_SIZE,
    MAX_POSTS_IN_FLIGHT, cloid_text,
};
use super::signing::{HyperliquidSigner, parse_vault_address};
use super::units::OrderUnits;
use super::{DmsRefusalPolicy, HyperliquidMarginMode};
use crate::worker::{VenueEvent, wait_for_events};
use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce, Timestamp};
use monte_execution::VenueTime;
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, FundingPayment, OrderEvent, RejectKind,
    RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const KEY: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
const ACCOUNT: &str = "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a";
/// 2026-09-21.
const NOW: Timestamp = 1_790_000_000_000_000_000;

fn instrument() -> InstrumentId {
    InstrumentId::from("HYPERLIQUID.BTCUSDCP")
}

fn orders() -> HyperliquidOrders {
    HyperliquidOrders::new(
        instrument(),
        OrderUnits::new(0, "BTC", 5),
        HyperliquidSigner::new(KEY, true).unwrap(),
        ACCOUNT,
        NOW,
    )
}

/// The cloid of the `n`th order a state made at `NOW` issues.
fn cloid(n: u64) -> Cloid {
    (Cloid::from(NOW) << 64) | Cloid::from(n)
}

fn submit(id: &str, side: Side, price: f64, quantity: f64) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: NOW,
        internal_order_id: id.into(),
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument(),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only: true,
        reference_price: None,
        reduce_only: false,
        priority_fee_rate: None,
    }
}

fn cancel(id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: NOW,
        internal_order_id: id.into(),
        venue_order_id: None,
        actor_id: ActorId::from("Quoter:q"),
        instrument: instrument(),
        side,
    }
}

/// Flush the state and parse each post.
fn posts(orders: &mut HyperliquidOrders) -> Vec<Value> {
    orders
        .take_posts(NOW)
        .unwrap()
        .iter()
        .map(|post| {
            orders.mark_sending(post.id);
            serde_json::from_str(&post.text).unwrap()
        })
        .collect()
}

fn action(post: &Value) -> &Value {
    &post["request"]["payload"]["action"]
}

fn reply(post: &Value, statuses: Value) -> Value {
    json!({"channel": "post", "data": {"id": post["id"], "response": {
        "type": "action",
        "payload": {"status": "ok", "response": {"type": "order", "data": {"statuses": statuses}}},
    }}})
}

fn update(cloid: Cloid, oid: u64, status: &str, original: &str, remaining: &str) -> Value {
    json!({"channel": "orderUpdates", "data": [{
        "order": {
            "coin": "BTC", "side": "B", "limitPx": "60000", "sz": remaining, "oid": oid,
            "timestamp": 1_790_000_000_000u64, "origSz": original, "cloid": cloid_text(cloid),
        },
        "status": status,
        "statusTimestamp": 1_790_000_000_500u64,
    }]})
}

fn fill_json(oid: u64, tid: u64, side: &str, size: &str, crossed: bool) -> Value {
    json!({
        "coin": "BTC", "px": "60000.0", "sz": size, "side": side, "time": 1_790_000_000_400u64,
        "startPosition": "0.0", "dir": "Open Long", "closedPnl": "0.0", "hash": "0x00",
        "oid": oid, "crossed": crossed, "fee": "-0.0012", "tid": tid, "feeToken": "USDC",
    })
}

fn fills(fills: Vec<Value>) -> Value {
    json!({"channel": "userFills", "data": {"user": ACCOUNT, "fills": fills}})
}

fn events(orders: &mut HyperliquidOrders, message: Value) -> Vec<OrderEvent> {
    venue_events(orders, message)
        .into_iter()
        .map(|event| event.event)
        .collect()
}

/// The events of `message`, each with its venue time, if any.
fn venue_events(orders: &mut HyperliquidOrders, message: Value) -> Vec<VenueEvent> {
    orders.on_message(&message, NOW).unwrap()
}

/// Submit `id` and acknowledge it as resting with `oid`.
fn resting(orders: &mut HyperliquidOrders, id: &str, quantity: f64, oid: u64) {
    orders
        .submit(&submit(id, Side::Buy, 60_000.0, quantity), NOW)
        .unwrap();
    let post = posts(orders).remove(0);
    let accepted = events(orders, reply(&post, json!([{"resting": {"oid": oid}}])));
    assert!(matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]));
}

fn replace(old: &str, new: &str, price: f64) -> ReplaceOrderRequest {
    ReplaceOrderRequest {
        cancel: cancel(old, Side::Buy),
        submit: submit(new, Side::Buy, price, 0.003),
    }
}

fn modify_error(post: &Value, error: &str) -> Value {
    reply(post, json!([{"error": error}]))
}

fn rejected(id: &str, reason: RejectReason) -> OrderEvent {
    OrderEvent::Rejected {
        timestamp: NOW,
        internal_order_id: id.into(),
        reason,
        transaction_hash: None,
    }
}

fn rolled_back(id: &str) -> OrderEvent {
    OrderEvent::CancelRejected {
        timestamp: NOW,
        internal_order_id: id.into(),
        reason: RejectReason::BatchRolledBack,
        transaction_hash: None,
    }
}

fn cancel_accepted(id: &str) -> OrderEvent {
    OrderEvent::CancelAccepted {
        timestamp: 1_790_000_000_500_000_000,
        internal_order_id: id.into(),
        transaction_hash: None,
    }
}

/// A replace is one `batchModify` entry: the old order by cloid, the new one
/// under its own. Its reply accepts the new order, and the old order's update
/// ends it as cancelled.
#[test]
fn a_replace_is_one_modify_that_cancels_the_old_order_and_rests_the_new() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let posts = posts(&mut orders);
    assert_eq!(posts.len(), 1);
    assert_eq!(
        action(&posts[0]),
        &json!({"type": "batchModify", "modifies": [{
            "oid": cloid_text(cloid(1)),
            "order": {"a": 0, "b": true, "p": "60001", "s": "0.003", "r": false,
                      "t": {"limit": {"tif": "Alo"}}, "c": cloid_text(cloid(1))},
        }]})
    );
    let accepted = events(
        &mut orders,
        reply(
            &posts[0],
            json!([{"resting": {"oid": 78, "cloid": cloid_text(cloid(1))}}]),
        ),
    );
    assert!(
        matches!(accepted.as_slice(), [OrderEvent::Accepted { internal_order_id, .. }] if internal_order_id.as_str() == "o2")
    );
    assert_eq!(
        events(
            &mut orders,
            update(cloid(1), 77, "canceled", "0.003", "0.003")
        ),
        vec![cancel_accepted("o1")]
    );
}

/// A new order the venue refuses after cancelling the old one, such as a
/// post-only order that would cross, leaves the old order to its update.
#[test]
fn a_modify_whose_new_order_is_refused_still_cancels_the_old_order() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_100.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    assert_eq!(
        events(
            &mut orders,
            modify_error(
                &post,
                "Error placing new order during modify: Post only order would have immediately matched, bbo was 60050@60060."
            )
        ),
        vec![rejected(
            "o2",
            RejectReason::PostOnlyWouldCross("post-only order would have crossed".to_owned())
        )]
    );
    assert_eq!(
        events(
            &mut orders,
            update(cloid(1), 77, "canceled", "0.003", "0.003")
        ),
        vec![cancel_accepted("o1")]
    );
}

/// A modify of an order the venue does not hold rolls back only when the old
/// order's placement is still unacknowledged (the modify may have overtaken
/// it). Once the old order was acknowledged, it has filled or cancelled on the
/// venue with its update in flight, so only the new order is rejected while
/// the old order stays pending cancel until that update arrives.
#[test]
fn a_modify_of_an_order_the_venue_does_not_hold_rolls_back_only_while_placing() {
    // Unacknowledged parent (already sent): modify may have overtaken the placement, so roll back.
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let _place = posts(&mut orders).remove(0);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let modify = posts(&mut orders).remove(0);
    assert_eq!(
        events(
            &mut orders,
            modify_error(&modify, "Cannot modify canceled or filled order")
        ),
        vec![
            rolled_back("o1"),
            rejected("o2", RejectReason::ReplacedOrderGone)
        ]
    );
    // The old order is untouched and can be cancelled or modified again.
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Queued
    );

    // Unacknowledged parent when modify was sent, then placement ack arrives
    // before the modify's MODIFY_TARGET_GONE error: still rolls back parent.
    let mut orders = self::orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let place = posts(&mut orders).remove(0);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let modify = posts(&mut orders).remove(0);
    // Placement ack arrives first, clearing `placing`, while `cancel_early` remembers.
    let accepted = events(
        &mut orders,
        reply(&place, json!([{"resting": {"oid": 77}}])),
    );
    assert!(matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]));
    assert_eq!(
        events(
            &mut orders,
            modify_error(&modify, "Cannot modify canceled or filled order")
        ),
        vec![
            rolled_back("o1"),
            rejected("o2", RejectReason::ReplacedOrderGone)
        ]
    );
    // Parent rolled back to resting and can be cancelled again.
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Queued
    );

    // Already-acknowledged parent whose fill is in flight: do not roll back.
    let mut orders = self::orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    assert_eq!(
        events(
            &mut orders,
            modify_error(&post, "Cannot modify canceled or filled order")
        ),
        vec![rejected("o2", RejectReason::ReplacedOrderGone)]
    );
    // The old order stays pending cancel rather than returning to resting.
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Deferred
    );
    // When the in-flight fill and update arrive, the old order finishes cleanly.
    let fill_events = events(
        &mut orders,
        fills(vec![fill_json(77, 1, "B", "0.003", false)]),
    );
    assert!(
        matches!(fill_events.as_slice(), [OrderEvent::Filled { internal_order_id, .. }] if internal_order_id.as_str() == "o1")
    );
    assert_eq!(
        events(&mut orders, update(cloid(1), 77, "filled", "0.003", "0.0")),
        Vec::<OrderEvent>::new()
    );
    assert!(!orders.has_open_orders());

    // Already-acknowledged parent whose cancel update is in flight: do not roll back.
    let mut orders = self::orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    assert_eq!(
        events(
            &mut orders,
            modify_error(&post, "Cannot modify canceled or filled order")
        ),
        vec![rejected("o2", RejectReason::ReplacedOrderGone)]
    );
    assert_eq!(
        events(
            &mut orders,
            update(cloid(1), 77, "canceled", "0.003", "0.003")
        ),
        vec![cancel_accepted("o1")]
    );
    assert!(!orders.has_open_orders());

    // Parent already ended locally before the modify reply arrived.
    let mut orders = self::orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    assert_eq!(
        events(
            &mut orders,
            modify_error(&post, "Cannot modify canceled or filled order")
        ),
        vec![rejected("o2", RejectReason::ReplacedOrderGone)]
    );
}

#[test]
fn a_rejected_middle_modify_does_not_roll_back_the_shared_quote() {
    let mut orders = orders();
    let sent = three_modifies(&mut orders);
    let rejected = events(&mut orders, modify_error(&sent[1], "rate limited"));
    assert!(
        matches!(rejected.as_slice(),[OrderEvent::Rejected {internal_order_id,..}] if internal_order_id.as_str()=="c")
    );
    for (i, oid) in [(2, 79), (0, 78)] {
        events(
            &mut orders,
            reply(&sent[i], json!([{"resting":{"oid":oid}}])),
        );
    }
    for oid in [77, 78] {
        events(
            &mut orders,
            update(cloid(1), oid, "canceled", "0.003", "0.003"),
        );
    }
    assert_eq!(orders.open_orders().len(), 1);
    orders.replace(&replace("d", "e", 60_004.0), NOW).unwrap();
}

fn three_modifies(orders: &mut HyperliquidOrders) -> Vec<Value> {
    resting(orders, "a", 0.003, 77);
    [("a", "b"), ("b", "c"), ("c", "d")]
        .into_iter()
        .enumerate()
        .map(|(i, (old, new))| {
            orders
                .replace(&replace(old, new, 60_001.0 + i as f64), NOW)
                .unwrap();
            let post = posts(orders).remove(0);
            let entry = &action(&post)["modifies"][0];
            assert_eq!(entry["oid"], cloid_text(cloid(1)));
            assert_eq!(entry["order"]["c"], entry["oid"]);
            post
        })
        .collect()
}

#[test]
fn a_middle_rejection_rechecks_the_older_survivor_regardless_of_reply_order() {
    for reject_last in [false, true] {
        let mut orders = orders();
        let sent = three_modifies(&mut orders);
        // D runs first, then B displaces it. Only C is refused.
        let refusal = modify_error(&sent[1], "venue refused modify");
        let mut seen = vec![];
        if !reject_last {
            seen.extend(events(&mut orders, refusal.clone()));
        }
        for (index, oid) in [(2, 78), (0, 79)] {
            seen.extend(events(
                &mut orders,
                reply(&sent[index], json!([{"resting":{"oid":oid}}])),
            ));
        }
        for oid in [77, 78] {
            seen.extend(events(
                &mut orders,
                update(cloid(1), oid, "canceled", "0.003", "0.003"),
            ));
        }
        if reject_last {
            seen.extend(events(&mut orders, refusal));
        }
        let restores: Vec<_> = seen
            .iter()
            .filter_map(|event| match event {
                OrderEvent::CancelRejected {
                    internal_order_id,
                    reason,
                    ..
                } => Some((internal_order_id.as_str(), reason)),
                _ => None,
            })
            .collect();
        assert_eq!(restores, [("b", &RejectReason::ModifyOvertaken)]);
        assert_eq!(orders.open_orders().len(), 1);
        orders.replace(&replace("b", "e", 60_003.), NOW).unwrap();
    }
}

#[test]
fn pipelined_modifies_find_the_survivor_in_every_execution_and_reply_order() {
    let permutations = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for execution in permutations {
        for replies in permutations {
            let mut orders = orders();
            let sent = three_modifies(&mut orders);
            let mut oids = [0; 3];
            for (index, request) in execution.into_iter().enumerate() {
                oids[request] = 78 + index as u64;
            }
            let mut seen = vec![];
            // Terminal updates can precede the replies that identify them.
            for oid in [79, 77, 78] {
                let msg = update(cloid(1), oid, "canceled", "0.003", "0.003");
                seen.extend(orders.on_text(&msg.to_string(), NOW).unwrap());
            }
            for request in replies {
                let msg = reply(&sent[request], json!([{"resting":{"oid":oids[request]}}]));
                seen.extend(orders.on_text(&msg.to_string(), NOW).unwrap());
            }
            let winner = ["b", "c", "d"][execution[2]];
            let restored: Vec<_> = seen
                .iter()
                .filter_map(|e| match &e.event {
                    OrderEvent::CancelRejected {
                        internal_order_id,
                        reason: RejectReason::ModifyOvertaken,
                        ..
                    } => Some(internal_order_id.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(restored, if winner == "d" { vec![] } else { vec![winner] });
            assert_eq!(orders.open_orders().len(), 1);
            orders
                .replace(&replace(winner, "e", 60_004.0), NOW)
                .unwrap();
            assert_eq!(
                action(&posts(&mut orders)[0])["modifies"][0]["oid"],
                cloid_text(cloid(1))
            );
        }
    }
}

#[test]
fn a_full_fill_never_restores_a_superseded_order_with_a_delayed_cancel() {
    let mut orders = orders();
    let sent = three_modifies(&mut orders);
    for (i, oid) in [(0, 78), (1, 79), (2, 80)] {
        events(
            &mut orders,
            reply(&sent[i], json!([{"resting":{"oid":oid}}])),
        );
    }
    for oid in [77, 79] {
        events(
            &mut orders,
            update(cloid(1), oid, "canceled", "0.003", "0.003"),
        );
    }
    let result = events(
        &mut orders,
        fills(vec![fill_json(80, 1, "B", "0.003", false)]),
    );
    assert!(matches!(result.as_slice(), [OrderEvent::Filled { .. }]));
    assert_eq!(
        events(
            &mut orders,
            update(cloid(1), 78, "canceled", "0.003", "0.003")
        ),
        vec![cancel_accepted("b")]
    );
    assert!(!orders.has_open_orders());
}

#[test]
fn canceled_versions_waiting_for_partial_fills_do_not_hide_the_survivor() {
    for delayed in [77, 79] {
        let mut orders = orders();
        let sent = three_modifies(&mut orders);
        // C then D then B. A or D was partially filled before cancellation.
        for (i, oid) in [(1, 78), (2, 79), (0, 80)] {
            events(
                &mut orders,
                reply(&sent[i], json!([{"resting":{"oid":oid}}])),
            );
        }
        let mut seen = Vec::new();
        for oid in [77, 78, 79]
            .into_iter()
            .filter(|oid| *oid != delayed)
            .chain([delayed])
        {
            seen.extend(events(
                &mut orders,
                update(
                    cloid(1),
                    oid,
                    "canceled",
                    "0.003",
                    if oid == delayed { "0.002" } else { "0.003" },
                ),
            ));
        }
        let expected = if delayed == 77 { "a" } else { "d" };
        assert!(
            seen.iter()
                .any(|event| matches!(event, OrderEvent::CancelRejected {
            internal_order_id, reason: RejectReason::ModifyFillPending, ..
        } if internal_order_id.as_str() == expected))
        );
        assert!(
            !seen
                .iter()
                .any(|event| matches!(event, OrderEvent::Expired {
            internal_order_id, ..
        } if internal_order_id.as_str() == expected))
        );
        assert!(
            matches!(seen.last(),Some(OrderEvent::CancelRejected{internal_order_id, reason:RejectReason::ModifyOvertaken,..}) if internal_order_id.as_str()=="b")
        );
        assert_eq!(orders.cancel(&cancel("b", Side::Buy)), CancelAction::Queued);
        assert_eq!(
            action(&posts(&mut orders)[0])["cancels"][0]["cloid"],
            cloid_text(cloid(1))
        );
        let late = events(
            &mut orders,
            fills(vec![fill_json(delayed, 1, "B", "0.001", false)]),
        );
        assert!(
            matches!(&late[0], OrderEvent::Filled{internal_order_id,..} if internal_order_id.as_str()==expected)
        );
        assert_eq!(late.len(), 2);
        if delayed == 77 {
            assert_eq!(late[1], cancel_accepted("a"));
        } else {
            assert!(
                matches!(&late[1], OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "d")
            );
        }
        assert_eq!(
            events(
                &mut orders,
                update(cloid(1), 80, "canceled", "0.003", "0.003")
            ),
            vec![cancel_accepted("b")]
        );
        assert!(!orders.has_open_orders());
    }
}

#[test]
fn only_a_cancel_requested_before_the_terminal_update_follows_the_survivor() {
    for early in [false, true] {
        let mut orders = orders();
        let sent = three_modifies(&mut orders);
        for (i, oid) in [(1, 78), (2, 79), (0, 80)] {
            events(
                &mut orders,
                reply(&sent[i], json!([{"resting":{"oid":oid}}])),
            );
        }
        for oid in [77, 78] {
            events(
                &mut orders,
                update(cloid(1), oid, "canceled", "0.003", "0.003"),
            );
        }
        let cancel_d = early.then(|| {
            assert_eq!(orders.cancel(&cancel("d", Side::Buy)), CancelAction::Queued);
            posts(&mut orders).remove(0)
        });
        events(
            &mut orders,
            update(cloid(1), 79, "canceled", "0.003", "0.002"),
        );
        if let Some(post) = cancel_d {
            // The original cancel is still in flight for the shared cloid.
            assert!(posts(&mut orders).is_empty());
            let denied = events(&mut orders, reply(&post, json!([{"error":"Rate limited"}])));
            assert!(
                matches!(denied.as_slice(), [OrderEvent::CancelRejected {internal_order_id, reason: RejectReason::RateLimited(_), ..}] if internal_order_id.as_str()=="b")
            );
        } else {
            assert_eq!(
                orders.cancel(&cancel("d", Side::Buy)),
                CancelAction::Deferred
            );
            assert!(posts(&mut orders).is_empty());
        }
        orders.replace(&replace("b", "e", 60_004.), NOW).unwrap();
        let post = posts(&mut orders).remove(0);
        let rollback = events(&mut orders, modify_error(&post, "rate limited"));
        assert!(rollback.iter().any(|event| matches!(event, OrderEvent::CancelRejected {internal_order_id,..} if internal_order_id.as_str()=="b")));
        assert!(posts(&mut orders).is_empty());
    }
}

#[test]
fn one_shared_cancel_covers_the_survivor_before_and_after_success() {
    for timing in ["queued", "in flight", "accepted"] {
        let mut orders = orders();
        let sent = three_modifies(&mut orders);
        for (i, oid) in [(1, 78), (2, 79), (0, 80)] {
            events(
                &mut orders,
                reply(&sent[i], json!([{"resting":{"oid":oid}}])),
            );
        }
        for oid in [77, 78] {
            events(
                &mut orders,
                update(cloid(1), oid, "canceled", "0.003", "0.003"),
            );
        }
        assert_eq!(orders.cancel(&cancel("d", Side::Buy)), CancelAction::Queued);
        let mut sent = Vec::new();
        if timing != "queued" {
            sent.extend(posts(&mut orders));
        }
        if timing == "accepted" {
            events(&mut orders, reply(&sent[0], json!(["success"])));
        }
        // D remains tracked for its partial fill while B is the survivor.
        events(
            &mut orders,
            update(cloid(1), 79, "canceled", "0.003", "0.002"),
        );
        sent.extend(posts(&mut orders));
        assert_eq!(sent.len(), 1, "{timing}");
        assert_eq!(
            action(&sent[0])["cancels"].as_array().unwrap().len(),
            1,
            "{timing}"
        );
        if timing != "accepted" {
            events(&mut orders, reply(&sent[0], json!(["success"])));
        }
        assert!(posts(&mut orders).is_empty());
        assert_eq!(
            events(
                &mut orders,
                update(cloid(1), 80, "canceled", "0.003", "0.003")
            ),
            vec![cancel_accepted("b")]
        );
        events(
            &mut orders,
            fills(vec![fill_json(79, 1, "B", "0.001", false)]),
        );
        assert!(!orders.has_open_orders());
    }
}

#[test]
fn queued_shared_cancel_does_not_wait_for_the_survivor_ack() {
    for remaining in ["0.003", "0.002"] {
        let mut orders = orders();
        let sent = three_modifies(&mut orders);
        for (i, oid) in [(1, 78), (2, 79)] {
            events(
                &mut orders,
                reply(&sent[i], json!([{"resting":{"oid":oid}}])),
            );
        }
        // B's reply is outstanding. Fill every other post slot.
        let mut padding = Vec::new();
        for i in 1..MAX_POSTS_IN_FLIGHT {
            orders
                .submit(&submit(&format!("pad-{i}"), Side::Buy, 59_000., 0.001), NOW)
                .unwrap();
            padding.extend(posts(&mut orders));
        }
        assert_eq!(orders.cancel(&cancel("d", Side::Buy)), CancelAction::Queued);
        assert!(posts(&mut orders).is_empty());
        for oid in [77, 78, 79] {
            events(
                &mut orders,
                update(
                    cloid(1),
                    oid,
                    "canceled",
                    "0.003",
                    if oid == 79 { remaining } else { "0.003" },
                ),
            );
        }
        assert!(orders.is_queued(&"d".into()));
        events(
            &mut orders,
            reply(&padding[0], json!([{"resting":{"oid":1000}}])),
        );
        let cancels = orders.take_posts(NOW).unwrap();
        assert_eq!(cancels.len(), 1);
        assert!(!orders.is_queued(&"d".into()));
        assert_eq!(
            cancels[0].requests,
            [monte_core::InternalOrderId::from("d")]
        );
        let cancel_post = serde_json::from_str(&cancels[0].text).unwrap();
        assert_eq!(
            action(&cancel_post)["cancels"][0]["cloid"],
            cloid_text(cloid(1))
        );
        assert!(
            events(
                &mut orders,
                reply(&cancel_post, json!([{"error":"Rate limited"}]))
            )
            .is_empty()
        );
        let result = events(
            &mut orders,
            reply(&sent[0], json!([{"resting":{"oid":80}}])),
        );
        assert!(
            matches!(result.as_slice(), [OrderEvent::Accepted { .. }, OrderEvent::CancelRejected {
            internal_order_id, reason: RejectReason::RateLimited(_), ..
        }] if internal_order_id.as_str() == "b")
        );
        assert!(posts(&mut orders).is_empty());
    }
}

#[test]
fn shared_cancel_refusal_waits_for_the_surviving_modify_reply() {
    let mut orders = orders();
    let sent = three_modifies(&mut orders);
    for (i, oid) in [(1, 78), (2, 79)] {
        events(
            &mut orders,
            reply(&sent[i], json!([{"resting":{"oid":oid}}])),
        );
    }
    assert_eq!(orders.cancel(&cancel("d", Side::Buy)), CancelAction::Queued);
    let post = posts(&mut orders).remove(0);
    for oid in [77, 78, 79] {
        events(
            &mut orders,
            update(cloid(1), oid, "canceled", "0.003", "0.003"),
        );
    }
    assert!(events(&mut orders, reply(&post, json!([{"error":"Rate limited"}]))).is_empty());
    let result = events(
        &mut orders,
        reply(&sent[0], json!([{"resting":{"oid":80}}])),
    );
    assert!(
        matches!(result.as_slice(), [OrderEvent::Accepted { .. }, OrderEvent::CancelRejected {
        internal_order_id, reason: RejectReason::RateLimited(_), ..
    }] if internal_order_id.as_str() == "b")
    );
    assert!(posts(&mut orders).is_empty());
    assert_eq!(orders.cancel(&cancel("b", Side::Buy)), CancelAction::Queued);
    assert_eq!(posts(&mut orders).len(), 1);
}

#[test]
fn late_cancel_error_cannot_restore_a_version_waiting_for_fills() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    events(&mut orders, reply(&post, json!([{"resting":{"oid":78}}])));
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    assert_eq!(orders.cancel(&cancel("b", Side::Buy)), CancelAction::Queued);
    let cancel_post = posts(&mut orders).remove(0);
    let pending = events(
        &mut orders,
        update(cloid(1), 78, "canceled", "0.003", "0.002"),
    );
    assert!(matches!(
        pending.as_slice(),
        [OrderEvent::CancelRejected {
            reason: RejectReason::ModifyFillPending,
            ..
        }]
    ));
    assert!(
        events(
            &mut orders,
            reply(&cancel_post, json!([{"error":"rate limited"}]))
        )
        .is_empty()
    );
    let late = events(
        &mut orders,
        fills(vec![fill_json(78, 1, "B", "0.001", false)]),
    );
    assert_eq!(late[1], cancel_accepted("b"));
    assert!(!orders.has_open_orders());
}

#[test]
fn recovery_cannot_lose_an_observed_modify_missing_from_history() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
    posts(&mut orders);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    events(&mut orders, update(cloid(1), 78, "open", "0.003", "0.003"));
    orders.lose_connection(NOW);
    orders.settle_history(&json!([]), NOW).unwrap();
    assert!(orders.unsettled_orders().contains(&cloid_text(cloid(1))));
    assert!(orders.has_open_orders());
}

#[test]
fn recovery_applies_a_parked_cancellation_when_history_only_shows_open() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
    posts(&mut orders);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    // The socket delivered B's terminal update before its post reply.
    assert!(
        events(
            &mut orders,
            update(cloid(1), 78, "canceled", "0.003", "0.002")
        )
        .is_empty()
    );
    orders.lose_connection(NOW);
    let mut open = update(cloid(1), 78, "open", "0.003", "0.003")["data"][0].clone();
    open["order"]["limitPx"] = json!("60001");
    let recovered = orders.settle_history(&json!([open]), NOW).unwrap();
    assert!(matches!(recovered[0].event, OrderEvent::Accepted { .. }));
    assert!(
        orders
            .settle(&json!({"status":"unknownOid"}), NOW)
            .unwrap()
            .is_empty()
    );
    let late = orders
        .apply_fills(&[fill_json(78, 1, "B", "0.001", false)], NOW)
        .unwrap();
    assert_eq!(late.len(), 2);
    assert!(
        matches!(&late[0].event, OrderEvent::Filled { internal_order_id, .. } if internal_order_id.as_str() == "b")
    );
    assert!(
        matches!(&late[1].event, OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "b")
    );
    assert!(!orders.has_open_orders());
}

#[test]
fn history_preserves_open_time_alongside_terminal_state() {
    for reverse in [false, true] {
        let mut orders = orders();
        resting(&mut orders, "a", 0.003, 77);
        orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
        posts(&mut orders);
        events(
            &mut orders,
            update(cloid(1), 77, "canceled", "0.003", "0.003"),
        );
        orders.take_venue_times();
        events(
            &mut orders,
            fills(vec![fill_json(78, 1, "B", "0.001", false)]),
        );
        orders.lose_connection(NOW);
        let row = |status: &str, remaining: &str, ms: u64| {
            let mut row = update(cloid(1), 78, status, "0.003", remaining)["data"][0].clone();
            row["order"]["limitPx"] = json!("60001");
            row["statusTimestamp"] = json!(ms);
            row
        };
        let mut rows = [row("open", "0.003", 1000), row("canceled", "0.002", 2000)];
        if reverse {
            rows.reverse();
        }
        let recovered = orders.settle_history(&json!(rows), NOW).unwrap();
        assert!(matches!(recovered[1].event, OrderEvent::Filled { .. }));
        assert!(matches!(
            recovered[2].event,
            OrderEvent::Expired {
                timestamp: 2_000_000_000,
                ..
            }
        ));
        assert_eq!(
            orders.take_venue_times(),
            [VenueTime {
                internal_order_id: "b".into(),
                venue_ts: Some(1_000_000_000)
            }]
        );
        assert!(!orders.has_open_orders());
    }
}

#[test]
fn missing_modify_reply_stays_due_despite_traffic_and_recovers_parked_fill() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
    posts(&mut orders);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    events(&mut orders, update(cloid(1), 78, "open", "0.003", "0.003"));
    assert!(
        events(
            &mut orders,
            fills(vec![fill_json(78, 1, "B", "0.001", false)])
        )
        .is_empty()
    );
    orders
        .on_text(r#"{"channel":"pong"}"#, NOW + 10_000_000_000)
        .unwrap();
    assert_eq!(orders.oldest_post_sent(), Some(NOW));
    orders.lose_connection(NOW + 15_000_000_000);
    assert_eq!(orders.oldest_post_sent(), None);
    let row = |status: &str, remaining: &str| {
        let mut row = update(cloid(1), 78, status, "0.003", remaining)["data"][0].clone();
        row["order"]["limitPx"] = json!("60001");
        row
    };
    let recovered = orders
        .settle_history(
            &json!([row("open", "0.003"), row("canceled", "0.002")]),
            NOW + 16_000_000_000,
        )
        .unwrap();
    assert_eq!(recovered.iter().filter(|e|matches!(&e.event,OrderEvent::Filled{internal_order_id,..} if internal_order_id.as_str()=="b")).count(),1);
    assert!(
        orders
            .apply_fills(
                &[fill_json(78, 1, "B", "0.001", false)],
                NOW + 17_000_000_000
            )
            .unwrap()
            .is_empty()
    );
    assert!(!orders.has_open_orders());
}

#[test]
fn a_rate_limited_post_does_not_hide_a_retried_placement_rejection() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    events(&mut orders, modify_error(&post, "Rate limited"));
    orders.replace(&replace("a", "c", 60_001.), NOW).unwrap();
    posts(&mut orders);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    orders.lose_connection(NOW);
    let mut row = update(cloid(1), 78, "badAloPxRejected", "0.003", "0.003")["data"][0].clone();
    row["order"]["limitPx"] = json!("60001");
    let recovered = orders.settle_history(&json!([row]), NOW).unwrap();
    assert_eq!(recovered.len(), 1);
    assert!(matches!(&recovered[0].event, OrderEvent::Rejected {
        internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), ..
    } if internal_order_id.as_str() == "c"));
    assert!(!orders.has_open_orders());
}

#[test]
fn recovery_does_not_assign_an_already_rejected_modify_to_an_identical_order() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    let mut sent = vec![];
    for (old, new, price) in [
        ("a", "b", 60_001.),
        ("b", "c", 60_002.),
        ("c", "d", 60_001.),
    ] {
        orders.replace(&replace(old, new, price), NOW).unwrap();
        sent.extend(posts(&mut orders));
    }
    // D failed after canceling C. Its error did not include its oid.
    events(
        &mut orders,
        reply(&sent[1], json!([{"resting":{"oid":79}}])),
    );
    events(
        &mut orders,
        modify_error(
            &sent[2],
            "Error placing new order during modify: badAloPxRejected",
        ),
    );
    for oid in [77, 79] {
        events(
            &mut orders,
            update(cloid(1), oid, "canceled", "0.003", "0.003"),
        );
    }
    events(&mut orders, update(cloid(1), 78, "open", "0.003", "0.003"));
    events(
        &mut orders,
        fills(vec![fill_json(78, 1, "B", "0.001", false)]),
    );
    orders.lose_connection(NOW);
    let row = |oid, status: &str, remaining: &str| {
        let mut row = update(cloid(1), oid, status, "0.003", remaining)["data"][0].clone();
        row["order"]["limitPx"] = json!("60001");
        row
    };
    let rejected = row(80, "badAloPxRejected", "0.003");
    assert!(
        orders
            .settle_history(&json!([rejected]), NOW)
            .unwrap()
            .is_empty()
    );
    assert!(orders.has_open_orders());
    let settled = orders
        .settle_history(&json!([rejected, row(78, "canceled", "0.002")]), NOW)
        .unwrap();
    assert!(
        matches!(&settled[1].event, OrderEvent::Filled {internal_order_id,..} if internal_order_id.as_str() == "b")
    );
    assert!(!orders.has_open_orders());
}

/// A modify back to an earlier price looks in history just like the order
/// that ended there before it.
#[test]
fn recovery_does_not_assign_an_ended_order_to_an_identical_unanswered_modify() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    events(&mut orders, reply(&post, json!([{"resting":{"oid":78}}])));
    let row = |oid| update(cloid(1), oid, "canceled", "0.003", "0.003");
    events(&mut orders, row(77));
    orders.replace(&replace("b", "c", 60_000.), NOW).unwrap();
    posts(&mut orders);
    orders.lose_connection(NOW);

    let mut history = row(77)["data"].clone();
    assert!(orders.settle_history(&history, NOW).unwrap().is_empty());
    let rows = history.as_array_mut().unwrap();
    rows.push(row(79)["data"][0].clone());
    let settled = orders.settle_history(&history, NOW).unwrap();
    assert!(
        matches!(
            settled.first().map(|event| &event.event),
            Some(OrderEvent::Accepted { internal_order_id, venue_order_id, .. })
                if internal_order_id.as_str() == "c" && venue_order_id.to_string() == "79"
        ),
        "{settled:?}"
    );
}
fn unanswered_requotes() -> HyperliquidOrders {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    for (old, new, price) in [
        ("a", "b", 60_001.),
        ("b", "c", 60_002.),
        ("c", "d", 60_001.),
        ("d", "e", 60_002.),
    ] {
        orders.replace(&replace(old, new, price), NOW).unwrap();
        posts(&mut orders);
    }
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    orders.lose_connection(NOW);
    orders
}

fn requote_row(oid: u64, status: &str) -> Value {
    let mut row = update(cloid(1), oid, status, "0.003", "0.003")["data"][0].clone();
    row["order"]["limitPx"] = json!(if oid.is_multiple_of(2) {
        "60001"
    } else {
        "60002"
    });
    row
}

#[test]
fn recovery_retires_identical_unfilled_cancels_without_assigning_venue_ids() {
    let mut orders = unanswered_requotes();
    let mut rows = vec![
        requote_row(78, "canceled"),
        requote_row(78, "open"),
        requote_row(80, "open"),
    ];
    assert!(orders.settle_history(&json!(rows), NOW).unwrap().is_empty());
    assert_eq!(orders.open_orders().len(), 4);
    rows.push(requote_row(80, "canceled"));
    let first = orders.settle_history(&json!(rows), NOW).unwrap();
    assert_eq!(first.len(), 2);
    for (event, id) in first.iter().zip(["b", "d"]) {
        assert!(
            matches!(&event.event, OrderEvent::CancelAccepted {internal_order_id,..} if internal_order_id.as_str() == id)
        );
    }
    assert_eq!(orders.open_orders().len(), 2);
    rows.extend([requote_row(81, "canceled"), requote_row(79, "canceled")]);
    rows.reverse();
    let last = orders.settle_history(&json!(rows), NOW).unwrap();
    assert_eq!(last.len(), 2);
    assert!(
        matches!(&last[0].event, OrderEvent::CancelAccepted {internal_order_id,..} if internal_order_id.as_str() == "c")
    );
    assert!(
        matches!(&last[1].event, OrderEvent::Expired {internal_order_id,..} if internal_order_id.as_str() == "e")
    );
    assert!(!orders.has_open_orders());
    assert_eq!(orders.position(), 0);
    assert!(
        orders
            .apply_fills(&[fill_json(78, 1, "B", "0.001", false)], NOW)
            .is_err()
    );
}

#[test]
fn recovery_rejects_conflicting_evidence_for_identical_cancels() {
    for case in [
        "fill",
        "extra",
        "wrong side",
        "missing size",
        "liquidation",
        "conflict",
        "buffered",
    ] {
        let mut orders = unanswered_requotes();
        let mut rows = vec![requote_row(78, "canceled"), requote_row(80, "canceled")];
        match case {
            "fill" => {
                orders
                    .apply_fills(&[fill_json(78, 1, "B", "0.001", false)], NOW)
                    .unwrap();
            }
            "conflict" => rows.insert(0, requote_row(78, "filled")),
            "buffered" => {
                events(
                    &mut orders,
                    update(cloid(1), 78, "canceled", "0.003", "0.002"),
                );
            }
            "extra" => rows.push(requote_row(82, "open")),
            "wrong side" => rows[0]["order"]["side"] = json!("A"),
            "missing size" => rows[0]["order"]["sz"] = Value::Null,
            "liquidation" => rows[0]["status"] = json!("liquidatedCanceled"),
            _ => unreachable!(),
        }
        assert!(orders.settle_history(&json!(rows), NOW).is_err(), "{case}");
        assert_eq!(orders.open_orders().len(), 4);
    }
}

#[test]
fn recovery_checks_unmatched_socket_opens_before_retiring_groups() {
    let mut orders = unanswered_requotes();
    events(&mut orders, update(cloid(1), 82, "open", "0.003", "0.003"));
    let history = Value::Array((78..=81).map(|oid| requote_row(oid, "canceled")).collect());
    let plan = orders.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert_eq!(plan.projected_position(&orders), None);
    assert!(orders.unexpected_oids().any(|oid| oid == 82));
    orders
        .settle(
            &json!({"status":"order","order":requote_row(82,"canceled")}),
            NOW,
        )
        .unwrap();
    let plan = orders.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert_eq!(plan.projected_position(&orders), Some(0));
}

#[test]
fn recovery_defers_rest_order_identity_until_modify_history_is_complete() {
    let mut orders = unanswered_requotes();
    orders.observe_resting(78, 1);
    orders.observe_resting(82, 1);
    let history = Value::Array((78..=81).map(|oid| requote_row(oid, "canceled")).collect());
    let plan = orders.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert!(orders.reconcile_resting(Some(&plan)));
    assert_eq!(orders.unexpected_oids().collect::<Vec<_>>(), [82]);
    assert_eq!(plan.projected_position(&orders), None);
    assert_eq!(orders.sweep_oids().collect::<Vec<_>>(), [82]);
    // Replacing the staged plan must restore cancellation coverage.
    assert!(orders.begin_history_read().is_some());
    assert_eq!(orders.sweep_oids().collect::<Vec<_>>(), [78, 82]);
}

#[test]
fn recovery_waits_for_rest_confirmation_of_a_buffered_trade() {
    let mut orders = unanswered_requotes();
    let trade = fill_json(80, 91, "B", "0.001", false);
    events(&mut orders, fills(vec![trade.clone()]));
    let mut history = Value::Array((78..=81).map(|oid| requote_row(oid, "canceled")).collect());
    history[2]["order"]["sz"] = json!("0.002");
    let plan = orders.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert_eq!(plan.projected_position(&orders), Some(100));
    assert!(!plan.confirmed_by("BTC", &[]));
    assert!(plan.confirmed_by("BTC", &[trade]));
    assert_eq!(orders.position(), 0);
    assert_eq!(orders.open_orders().len(), 4);
}

#[test]
fn invalid_distinct_order_cannot_consume_an_ambiguous_trade() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    for (old, new, price) in [
        ("a", "b", 60_001.),
        ("b", "c", 60_002.),
        ("c", "d", 60_001.),
    ] {
        orders.replace(&replace(old, new, price), NOW).unwrap();
        posts(&mut orders);
    }
    orders.lose_connection(NOW);
    let trade = fill_json(78, 91, "B", "0.001", false);
    orders.apply_fills(&[trade], NOW).unwrap();
    let mut history = json!([
        requote_row(78, "canceled"),
        requote_row(80, "canceled"),
        requote_row(79, "liquidatedCanceled")
    ]);
    history[0]["order"]["sz"] = json!("0.002");
    let mut emitted = Vec::new();
    assert!(orders.stage_history(&history, NOW, &mut emitted).is_err());
    assert_eq!(orders.position(), 0);
    assert!(
        !emitted
            .iter()
            .any(|event| matches!(event.event, OrderEvent::GroupFill { .. }))
    );
    assert_eq!(
        orders
            .settle_history(&json!([history[0], history[1]]), NOW)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(orders.position(), 100);
}

#[test]
fn recovery_does_not_guess_between_identical_unanswered_modifies() {
    let mut orders = orders();
    resting(&mut orders, "a", 0.003, 77);
    for (old, new, price) in [
        ("a", "b", 60_001.),
        ("b", "c", 60_002.),
        ("c", "d", 60_001.),
    ] {
        orders.replace(&replace(old, new, price), NOW).unwrap();
        posts(&mut orders);
    }
    orders.lose_connection(NOW);
    let mut history = vec![];
    for (oid, price, remaining) in [
        (80, "60001", "0.002"),
        (79, "60002", "0.003"),
        (78, "60001", "0.003"),
    ] {
        let mut row = update(cloid(1), oid, "canceled", "0.003", remaining)["data"][0].clone();
        row["order"]["limitPx"] = json!(price);
        history.push(row);
    }
    // The distinct price settles. The two identical requests need a trade.
    orders.settle_history(&json!(history), NOW).unwrap();
    assert_eq!(orders.status_queries(), (vec![json!(77)], true));
    assert_eq!(orders.open_orders().len(), 3);
    let mut fill = fill_json(80, 91, "B", "0.001", false);
    fill["fee"] = json!("-0.02");
    events(&mut orders, fills(vec![fill.clone()]));
    orders.apply_fills(&[fill.clone()], NOW).unwrap();
    let recovered = orders.settle_history(&json!(history), NOW).unwrap();
    assert_eq!(recovered.len(), 3);
    let OrderEvent::GroupFill {
        fill: trade,
        timestamp,
        ..
    } = &recovered[0].event
    else {
        panic!("missing grouped fill");
    };
    assert_eq!(trade.venue_order_id.as_str(), "80");
    assert_eq!(trade.fill_id, "91");
    assert_eq!(
        trade
            .candidates
            .iter()
            .map(|id| id.as_str())
            .collect::<Vec<_>>(),
        ["b", "d"]
    );
    assert_eq!(
        (trade.price, trade.quantity, trade.fee_quote),
        (60000., 0.001, -0.02)
    );
    assert_eq!(*timestamp, 1_790_000_000_400_000_000);
    assert!(orders.apply_fills(&[fill], NOW).unwrap().is_empty());
    assert!(
        orders
            .settle_history(&json!(history), NOW)
            .unwrap()
            .is_empty()
    );
    orders.check_settled_fills(None).unwrap();
    assert_eq!(orders.position(), 100);
}

#[test]
fn repeated_prices_require_distinct_trades_and_per_order_totals() {
    for case in [
        "ok",
        "wrong oid",
        "duplicate tid",
        "overfill",
        "wrong side",
        "bad fee",
    ] {
        let mut orders = unanswered_requotes();
        let mut rows = vec![requote_row(78, "canceled"), requote_row(80, "canceled")];
        rows[0]["order"]["sz"] = json!("0.001");
        rows[1]["order"]["sz"] = json!("0.002");
        let mut trades = vec![
            fill_json(78, 1, "B", "0.001", false),
            fill_json(78, 2, "B", "0.001", false),
            fill_json(80, 3, "B", "0.001", false),
        ];
        match case {
            "ok" => {}
            "wrong oid" => trades[1]["oid"] = json!(80),
            "duplicate tid" => trades[2]["tid"] = json!(1),
            "overfill" => trades[0]["sz"] = json!("0.002"),
            "wrong side" => trades[2]["side"] = json!("A"),
            "bad fee" => trades[2]["fee"] = json!("NaN"),
            _ => unreachable!(),
        }
        orders.apply_fills(&trades, NOW).unwrap();
        let result = orders.settle_history(&json!(rows), NOW);
        if case == "ok" {
            assert_eq!(result.unwrap().len(), 5);
            assert_eq!(orders.position(), 300);
        } else {
            assert!(result.is_err(), "{case}");
            assert_eq!(orders.position(), 0);
            assert_eq!(orders.open_orders().len(), 4);
        }
    }
}

#[test]
fn recovery_deduplicates_shared_cloids_and_identifies_unanswered_modifies() {
    let mut orders = orders();
    let sent = three_modifies(&mut orders);
    events(
        &mut orders,
        reply(&sent[1], json!([{"resting":{"oid":78}}])),
    );
    orders.lose_connection(NOW);
    let cancels = orders.cancel_all_posts(NOW).unwrap();
    let post: Value = serde_json::from_str(&cancels[0].1).unwrap();
    assert_eq!(
        action(&post)["cancels"],
        json!([{"asset":0,"cloid":cloid_text(cloid(1))}])
    );
    assert_eq!(orders.status_queries(), (vec![json!(77), json!(78)], true));

    let mut history = vec![];
    for (oid, price) in [(80, "60001.0"), (79, "60003")] {
        let mut row = update(cloid(1), oid, "canceled", "0.003", "0.003")["data"][0].clone();
        row["order"]["limitPx"] = json!(price);
        history.push(row);
    }
    let recovered = orders.settle_history(&json!(history), NOW).unwrap();
    let accepted: Vec<_> = recovered
        .iter()
        .filter_map(|event| match &event.event {
            OrderEvent::Accepted {
                internal_order_id,
                venue_order_id,
                ..
            } => Some((internal_order_id.to_string(), venue_order_id.to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(
        accepted,
        [
            ("d".to_owned(), "79".to_owned()),
            ("b".to_owned(), "80".to_owned())
        ]
    );
    assert_eq!(orders.status_queries(), (vec![json!(77), json!(78)], false));
    for oid in [77, 78] {
        let row = update(cloid(1), oid, "canceled", "0.003", "0.003");
        orders
            .settle(&json!({"status":"order","order":row["data"][0]}), NOW)
            .unwrap();
    }
    assert!(!orders.has_open_orders());
}

#[test]
fn late_fill_and_explicit_cancel_follow_their_own_oids() {
    let mut orders = orders();
    let sent = three_modifies(&mut orders);
    assert_eq!(orders.cancel(&cancel("d", Side::Buy)), CancelAction::Queued);
    assert_eq!(
        action(&posts(&mut orders)[0])["cancels"][0]["cloid"],
        cloid_text(cloid(1))
    );
    assert!(
        events(
            &mut orders,
            fills(vec![fill_json(78, 1, "B", "0.001", false)])
        )
        .is_empty()
    );
    let mut seen = vec![];
    for (i, oid) in [(2, 79), (0, 80), (1, 78)] {
        seen.extend(events(
            &mut orders,
            reply(&sent[i], json!([{"resting":{"oid":oid}}])),
        ));
    }
    for oid in [79, 77, 78, 80] {
        seen.extend(events(
            &mut orders,
            update(
                cloid(1),
                oid,
                "canceled",
                "0.003",
                if oid == 78 { "0.002" } else { "0.003" },
            ),
        ));
    }
    assert!(seen.iter().any(
        |e| matches!(e,OrderEvent::Filled{internal_order_id,..} if internal_order_id.as_str()=="c")
    ));
    assert!(
        !seen
            .iter()
            .any(|e| matches!(e, OrderEvent::CancelRejected { .. }))
    );
    assert!(!orders.has_open_orders());
}

/// While `in_flight` is full, a queued modify sits in `queued_modifies` with
/// `placement_sent == false`; attempting to chain another modify onto its
/// unsent child is refused locally so the queue cannot grow into a chain.
#[test]
fn chained_modifies_while_in_flight_full_are_refused() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);

    // Fill all MAX_POSTS_IN_FLIGHT slots with unacknowledged placements.
    let mut in_flight_posts = Vec::new();
    for i in 0..MAX_POSTS_IN_FLIGHT {
        orders
            .submit(
                &submit(&format!("pad-{i}"), Side::Buy, 59_000.0, 0.001),
                NOW,
            )
            .unwrap();
        let sent = posts(&mut orders);
        assert_eq!(sent.len(), 1);
        in_flight_posts.push(sent.into_iter().next().unwrap());
    }

    // Queue a valid modify on resting o1: stays queued because in_flight is full.
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    assert!(posts(&mut orders).is_empty());
    assert!(orders.is_queued(&"o2".into()));

    // Attempting to chain o2 -> o3 (or more) while o2 is unsent is refused.
    assert!(matches!(
        orders.replace(&replace("o2", "o3", 60_002.0), NOW),
        Err(RejectReason::OrderNotLive(_))
    ));
    assert!(!orders.is_queued(&"o3".into()));

    // Free one in-flight slot: only the single queued modify o1 -> o2 goes out.
    events(
        &mut orders,
        reply(&in_flight_posts[0], json!([{"resting": {"oid": 1000}}])),
    );
    let sent = posts(&mut orders);
    assert_eq!(sent.len(), 1);
    assert_eq!(action(&sent[0])["type"], "batchModify");
    assert_eq!(action(&sent[0])["modifies"].as_array().unwrap().len(), 1);
    assert_eq!(action(&sent[0])["modifies"][0]["oid"], cloid_text(cloid(1)));
}

/// Signed `order`, `batchModify`, `cancelByCloid`, and `cancel_all_posts`
/// batches are chunked to at most `MAX_BATCH_SIZE` entries per signed action
/// so a single post can never exceed Hyperliquid's per-action weight limit of
/// 200, and any chunks past `MAX_POSTS_IN_FLIGHT` remain queued for the next
/// flush.
#[test]
fn batches_are_chunked_to_max_batch_size() {
    let total = MAX_BATCH_SIZE * 2 + 5;
    let mut orders = orders();

    // 1. Place `total` ALO orders in one flush -> chunked into [50, 50, 5].
    for i in 0..total {
        orders
            .submit(&submit(&format!("p-{i}"), Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    let place_posts = posts(&mut orders);
    let place_sizes: Vec<usize> = place_posts
        .iter()
        .map(|p| {
            assert_eq!(action(p)["type"], "order");
            action(p)["orders"].as_array().unwrap().len()
        })
        .collect();
    assert_eq!(place_sizes, vec![MAX_BATCH_SIZE, MAX_BATCH_SIZE, 5]);
    assert!(!orders.has_queued());

    // Acknowledge all `total` placements.
    let mut oid = 1_000u64;
    for post in &place_posts {
        let count = action(post)["orders"].as_array().unwrap().len();
        let statuses: Vec<Value> = (0..count)
            .map(|_| {
                let id = oid;
                oid += 1;
                json!({"resting": {"oid": id}})
            })
            .collect();
        events(&mut orders, reply(post, Value::Array(statuses)));
    }

    // 2. Queue `total` independent modifies -> chunked into [50, 50, 5].
    for i in 0..total {
        orders
            .replace(
                &replace(&format!("p-{i}"), &format!("m-{i}"), 60_001.0),
                NOW,
            )
            .unwrap();
    }
    let modify_posts = posts(&mut orders);
    let modify_sizes: Vec<usize> = modify_posts
        .iter()
        .map(|p| {
            assert_eq!(action(p)["type"], "batchModify");
            action(p)["modifies"].as_array().unwrap().len()
        })
        .collect();
    assert_eq!(modify_sizes, vec![MAX_BATCH_SIZE, MAX_BATCH_SIZE, 5]);
    assert!(!orders.has_queued());

    // Acknowledge all `total` modifies and cancel their parents.
    for post in &modify_posts {
        let count = action(post)["modifies"].as_array().unwrap().len();
        let statuses: Vec<Value> = (0..count)
            .map(|_| {
                let id = oid;
                oid += 1;
                json!({"resting": {"oid": id}})
            })
            .collect();
        events(&mut orders, reply(post, Value::Array(statuses)));
    }
    for i in 0..total {
        events(
            &mut orders,
            update(
                cloid((i + 1) as u64),
                1_000 + i as u64,
                "canceled",
                "0.001",
                "0.001",
            ),
        );
    }

    // 3. `cancel_all_posts` also chunks all `total` open orders into [50, 50, 5].
    let cancel_all = orders.cancel_all_posts(NOW).unwrap();
    let cancel_all_sizes: Vec<usize> = cancel_all
        .iter()
        .map(|(_, text, _)| {
            let v: Value = serde_json::from_str(text).unwrap();
            assert_eq!(action(&v)["type"], "cancelByCloid");
            action(&v)["cancels"].as_array().unwrap().len()
        })
        .collect();
    assert_eq!(cancel_all_sizes, vec![MAX_BATCH_SIZE, MAX_BATCH_SIZE, 5]);

    // 4. Queue `total` cancels -> chunked into [50, 50, 5].
    for i in 0..total {
        assert_eq!(
            orders.cancel(&cancel(&format!("m-{i}"), Side::Buy)),
            CancelAction::Queued
        );
    }
    let cancel_posts = posts(&mut orders);
    let cancel_sizes: Vec<usize> = cancel_posts
        .iter()
        .map(|p| {
            assert_eq!(action(p)["type"], "cancelByCloid");
            action(p)["cancels"].as_array().unwrap().len()
        })
        .collect();
    assert_eq!(cancel_sizes, vec![MAX_BATCH_SIZE, MAX_BATCH_SIZE, 5]);
    assert!(!orders.has_queued());

    // 5. Spillover past `MAX_POSTS_IN_FLIGHT`: fill in_flight to
    // `MAX_POSTS_IN_FLIGHT - 1`, then queue `total` places (3 chunks). Only 1
    // chunk flushes immediately; the remaining 2 chunks stay queued until an
    // in-flight slot frees up.
    let mut spillover = self::orders();
    let mut filler_posts = Vec::new();
    for i in 0..(MAX_POSTS_IN_FLIGHT - 1) {
        spillover
            .submit(&submit(&format!("f-{i}"), Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
        let flushed = posts(&mut spillover);
        assert_eq!(flushed.len(), 1);
        filler_posts.push(flushed.into_iter().next().unwrap());
    }
    for i in 0..total {
        spillover
            .submit(&submit(&format!("s-{i}"), Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    let first_chunk = posts(&mut spillover);
    assert_eq!(first_chunk.len(), 1);
    assert_eq!(
        action(&first_chunk[0])["orders"].as_array().unwrap().len(),
        MAX_BATCH_SIZE
    );
    assert!(
        spillover.has_queued(),
        "remaining chunks must stay queued while in_flight is full"
    );

    // Free two in-flight slots and confirm the remaining [50, 5] chunks flush.
    for (i, post) in filler_posts.iter().take(2).enumerate() {
        events(
            &mut spillover,
            reply(post, json!([{"resting": {"oid": 9_000 + i}}])),
        );
    }
    let remaining_chunks = posts(&mut spillover);
    let remaining_sizes: Vec<usize> = remaining_chunks
        .iter()
        .map(|p| action(p)["orders"].as_array().unwrap().len())
        .collect();
    assert_eq!(remaining_sizes, vec![MAX_BATCH_SIZE, 5]);
    assert!(!spillover.has_queued());
}

/// What a replace cannot do is refused before anything is sent, and a refusal
/// of the whole post rolls the modify back.
#[test]
fn replaces_are_refused_or_rolled_back_when_they_cannot_apply() {
    let mut orders = orders();
    assert!(matches!(
        orders.replace(&replace("missing", "o2", 60_001.0), NOW),
        Err(RejectReason::OrderNotLive(_))
    ));
    resting(&mut orders, "o1", 0.003, 77);
    let mut ioc = replace("o1", "o2", 60_001.0);
    ioc.submit.time_in_force = TimeInForce::Ioc;
    ioc.submit.order_type = OrderType::Ioc;
    ioc.submit.post_only = false;
    assert!(matches!(
        orders.replace(&ioc, NOW),
        Err(RejectReason::InvalidOrder(_))
    ));
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Queued
    );
    assert!(matches!(
        orders.replace(&replace("o1", "o2", 60_001.0), NOW),
        Err(RejectReason::OrderNotLive(_))
    ));

    let mut orders = self::orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    let refused = json!({"channel": "post", "data": {"id": post["id"], "response": {
        "type": "action", "payload": {"status": "err", "response": "Too many cumulative requests sent"},
    }}});
    let events = events(&mut orders, refused);
    assert_eq!(events[0], rolled_back("o1"));
    assert!(
        matches!(&events[1], OrderEvent::Rejected { internal_order_id, reason: RejectReason::RateLimited(_), .. } if internal_order_id.as_str() == "o2")
    );
}

/// A modify still queued when the connection drops never went out: its new
/// order is rejected, and recovery's cancel-all cancels the old one.
#[test]
fn a_lost_connection_rejects_the_new_order_of_an_unsent_modify() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    let events = orders.lose_connection(NOW);
    assert!(
        matches!(events.as_slice(), [OrderEvent::Rejected { internal_order_id, reason: RejectReason::NotSent(_), .. }] if internal_order_id.as_str() == "o2")
    );
    assert_eq!(orders.open_orders(), vec![cloid(1)]);
}

#[test]
fn queued_orders_go_out_as_one_signed_action_per_time_in_force() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    orders
        .submit(&submit("o2", Side::Sell, 60_010.0, 0.002), NOW)
        .unwrap();
    let mut gtc = submit("o3", Side::Sell, 60_020.0, 0.003);
    gtc.post_only = false;
    orders.submit(&gtc, NOW).unwrap();
    let posts = posts(&mut orders);
    assert_eq!(posts.len(), 2);
    let alo = action(&posts[0]);
    assert_eq!(posts[0]["method"], "post");
    assert_eq!(posts[0]["request"]["type"], "action");
    assert_eq!(alo["type"], "order");
    assert_eq!(alo["grouping"], "na");
    assert_eq!(
        alo["orders"][0],
        json!({"a": 0, "b": true, "p": "60000", "s": "0.001", "r": false,
               "t": {"limit": {"tif": "Alo"}}, "c": cloid_text(cloid(1))})
    );
    assert_eq!(alo["orders"][1]["b"], false);
    assert_eq!(alo["orders"][1]["c"], cloid_text(cloid(2)));
    assert_eq!(action(&posts[1])["orders"][0]["t"]["limit"]["tif"], "Gtc");
    // Each action takes its own action nonce.
    let nonce = |post: &Value| post["request"]["payload"]["nonce"].as_u64().unwrap();
    assert_eq!(nonce(&posts[0]), NOW / 1_000_000);
    assert_eq!(nonce(&posts[1]), NOW / 1_000_000 + 1);
    assert_ne!(
        posts[0]["request"]["payload"]["signature"]["r"],
        posts[1]["request"]["payload"]["signature"]["r"]
    );
    // Keys go out in the order they are signed in.
    let text = orders_take_text(&mut orders, "o4");
    assert!(
        text.contains(r#""orders":[{"a":0,"b":true,"p":"60000","s":"0.001","r":false,"t":{"limit":{"tif":"Alo"}},"c":"0x"#),
        "{text}"
    );
}

fn orders_take_text(orders: &mut HyperliquidOrders, id: &str) -> String {
    orders
        .submit(&submit(id, Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    let post = orders.take_posts(NOW).unwrap().remove(0);
    orders.mark_sending(post.id);
    post.text
}

#[test]
fn orders_off_the_venue_grid_are_refused() {
    let mut orders = orders();
    let error = orders
        .submit(&submit("o1", Side::Buy, 60_000.5, 0.001), NOW)
        .unwrap_err();
    assert!(
        matches!(&error, RejectReason::InvalidPrice(text) if text.contains("significant figures")),
        "{error:?}"
    );
    assert!(
        orders
            .submit(&submit("o2", Side::Buy, 60_000.0, 0.000001), NOW)
            .is_err()
    );
    let mut ioc = submit("o3", Side::Buy, 60_000.0, 0.001);
    ioc.time_in_force = TimeInForce::Ioc;
    let error = orders.submit(&ioc, NOW).unwrap_err();
    assert!(error.message().contains("must rest"), "{error}");
    assert_eq!(error.kind(), RejectKind::LocalCheck);
    assert!(!orders.has_queued());
}

#[test]
fn a_resting_order_fills_and_ends_with_its_last_fill() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    let accepted = events(&mut orders, reply(&post, json!([{"resting": {"oid": 77}}])));
    assert!(matches!(
        accepted.as_slice(),
        [OrderEvent::Accepted { internal_order_id, venue_order_id, .. }]
            if internal_order_id.as_str() == "o1" && venue_order_id.as_str() == "77"
    ));
    let filled = events(
        &mut orders,
        fills(vec![fill_json(77, 1, "B", "0.001", false)]),
    );
    assert!(matches!(
        filled.as_slice(),
        [OrderEvent::Filled { fill_id, liquidity: FillLiquidity::Passive, side: Side::Buy,
                              price, quantity, fee_quote, left_book: false, timestamp, .. }]
            if fill_id == "1" && *price == 60_000.0 && *quantity == 0.001
               && *fee_quote == -0.0012 && *timestamp == 1_790_000_000_400_000_000
    ));
    assert_eq!(orders.position(), 100);
    // A fill both streams report counts once.
    assert!(
        events(
            &mut orders,
            fills(vec![fill_json(77, 1, "B", "0.001", false)])
        )
        .is_empty()
    );
    let last = events(
        &mut orders,
        fills(vec![fill_json(77, 2, "B", "0.002", true)]),
    );
    assert!(matches!(
        last.as_slice(),
        [OrderEvent::Filled {
            liquidity: FillLiquidity::Aggressive,
            ..
        }]
    ));
    assert!(!orders.has_open_orders());
    assert_eq!(orders.position(), 300);
    // The venue's own word that it filled comes after, and changes nothing.
    assert!(events(&mut orders, update(cloid(1), 77, "filled", "0.003", "0.0")).is_empty());
}

#[test]
fn a_late_open_after_a_full_fill_only_ignores_the_filled_oid() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    let filled = events(
        &mut orders,
        fills(vec![fill_json(77, 1, "B", "0.003", false)]),
    );
    assert!(matches!(filled.as_slice(), [OrderEvent::Filled { .. }]));

    // userFills overtook both orderUpdates for this order.
    assert!(events(&mut orders, update(cloid(1), 77, "open", "0.003", "0.003")).is_empty());
    assert!(!orders.has_open_orders());
    assert!(events(&mut orders, update(cloid(1), 77, "filled", "0.003", "0.0")).is_empty());
    assert_eq!(orders.position(), 300);

    // Even the same client order ID must not hide a different venue order.
    events(&mut orders, update(cloid(1), 78, "open", "0.003", "0.003"));
    assert!(orders.unexpected_oids().any(|oid| oid == 78));
    let error = orders
        .on_message(&update(cloid(1), 78, "filled", "0.003", "0.0"), NOW)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Hyperliquid unexpected order 78 ended as filled"
    );
}

/// A cancel goes out by cloid at the next flush, without waiting for its
/// placement's acknowledgment.
#[test]
fn a_cancel_goes_out_by_cloid_before_the_placement_is_acknowledged() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Queued
    );
    let cancels = posts(&mut orders);
    assert_eq!(
        action(&cancels[0]),
        &json!({"type": "cancelByCloid", "cancels": [{"asset": 0, "cloid": cloid_text(cloid(1))}], "f": true})
    );
    // One cancel at a time.
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Deferred
    );
    assert!(posts(&mut orders).is_empty());
    let accepted = events(&mut orders, reply(&post, json!([{"resting": {"oid": 77}}])));
    assert!(matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]));
    assert!(events(&mut orders, reply(&cancels[0], json!(["success"]))).is_empty());
    // Nothing more to send: the cancel was not held for the acknowledgment.
    assert!(posts(&mut orders).is_empty());
    let ended = events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    assert!(matches!(
        ended.as_slice(),
        [OrderEvent::CancelAccepted { internal_order_id, timestamp, .. }]
            if internal_order_id.as_str() == "o1" && *timestamp == 1_790_000_000_500_000_000
    ));
    assert!(matches!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Refused(_)
    ));
}

/// A cancel requested before its placement is sent cancels the order locally
/// without sending either the placement or the cancel to the venue.
#[test]
fn a_cancel_of_an_unsent_placement_skips_the_wire_and_cancels_locally() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders
        .submit(&submit("o2", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    assert_eq!(
        orders.cancel(&cancel("o2", Side::Buy)),
        CancelAction::CancelledLocally(vec!["o2".into()])
    );
    assert!(!orders.is_queued(&"o2".into()));
    assert!(matches!(
        orders.cancel(&cancel("o2", Side::Buy)),
        CancelAction::Refused(RejectReason::OrderNotLive(_))
    ));
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Queued
    );
    let sent = posts(&mut orders);
    let kinds: Vec<&str> = sent
        .iter()
        .map(|post| action(post)["type"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["cancelByCloid"]);
    assert_eq!(
        action(&sent[0])["cancels"][0]["cloid"],
        cloid_text(cloid(1))
    );
}

/// Cancelling the unsent child of a queued modify skips the modify and cancels
/// the resting parent via `cancelByCloid`; if the parent was also unsent, both
/// cancel locally without hitting the wire.
#[test]
fn a_cancel_of_an_unsent_modify_child_cancels_locally_and_preserves_parent_cancel() {
    // Case 1: resting parent o1, queued modify o1 -> o2, then cancel o2.
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.replace(&replace("o1", "o2", 60_001.0), NOW).unwrap();
    assert_eq!(
        orders.cancel(&cancel("o2", Side::Buy)),
        CancelAction::CancelledLocally(vec!["o2".into()])
    );
    assert!(!orders.is_queued(&"o2".into()));
    let sent = posts(&mut orders);
    assert_eq!(sent.len(), 1);
    assert_eq!(action(&sent[0])["type"], "cancelByCloid");
    assert_eq!(
        action(&sent[0])["cancels"][0]["cloid"],
        cloid_text(cloid(1))
    );

    // Case 2: unsent parent o1 cannot be replaced; cancelling o1 cancels it locally.
    let mut orders = self::orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    assert!(matches!(
        orders.replace(&replace("o1", "o2", 60_001.0), NOW),
        Err(RejectReason::OrderNotLive(_))
    ));
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::CancelledLocally(vec!["o1".into()])
    );
    assert!(!orders.has_queued());
    assert!(!orders.has_open_orders());
    assert!(posts(&mut orders).is_empty());
}

/// The venue may apply a cancel ahead of the unacknowledged placement it
/// follows, and refuse it as never placed. Sent once more, at the
/// acknowledgment, it cancels the order.
#[test]
fn an_early_cancel_refused_as_never_placed_is_sent_again_at_the_acknowledgment() {
    let gone =
        || json!([{"error": "Order was never placed, already canceled, or filled. asset=0"}]);
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    orders.cancel(&cancel("o1", Side::Buy));
    let first = posts(&mut orders).remove(0);
    assert!(events(&mut orders, reply(&first, gone())).is_empty());
    assert!(posts(&mut orders).is_empty());
    events(&mut orders, reply(&post, json!([{"resting": {"oid": 77}}])));
    let again = posts(&mut orders);
    assert_eq!(
        action(&again[0]),
        &json!({"type": "cancelByCloid", "cancels": [{"asset": 0, "cloid": cloid_text(cloid(1))}], "f": true})
    );
    events(&mut orders, reply(&again[0], json!(["success"])));
    let ended = events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    assert!(matches!(
        ended.as_slice(),
        [OrderEvent::CancelAccepted { .. }]
    ));

    // Acknowledged before the refusal arrives, it goes again at once; refused
    // again, it raced a fill, which ends the order.
    orders
        .submit(&submit("o2", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    orders.cancel(&cancel("o2", Side::Buy));
    let first = posts(&mut orders).remove(0);
    events(&mut orders, reply(&post, json!([{"resting": {"oid": 78}}])));
    assert!(events(&mut orders, reply(&first, gone())).is_empty());
    let again = posts(&mut orders);
    assert_eq!(again.len(), 1);
    assert!(events(&mut orders, reply(&again[0], gone())).is_empty());
    assert!(posts(&mut orders).is_empty());
    let filled = events(
        &mut orders,
        fills(vec![fill_json(78, 4, "B", "0.003", false)]),
    );
    assert!(matches!(filled.as_slice(), [OrderEvent::Filled { .. }]));
    assert!(!orders.has_open_orders());
}

/// The cancel's update can overtake the report of the fill before it: the
/// order ends only once its fills add up to what the update says it filled.
#[test]
fn a_cancelled_order_waits_for_the_fills_its_update_counts() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Buy)),
        CancelAction::Queued
    );
    posts(&mut orders);
    assert!(
        events(
            &mut orders,
            update(cloid(1), 77, "canceled", "0.003", "0.001")
        )
        .is_empty()
    );
    let settled = events(
        &mut orders,
        fills(vec![fill_json(77, 9, "B", "0.002", false)]),
    );
    assert!(matches!(
        settled.as_slice(),
        [OrderEvent::Filled { quantity, .. }, OrderEvent::CancelAccepted { .. }]
            if *quantity == 0.002
    ));
}

#[test]
fn the_venue_ending_an_order_on_its_own_expires_it() {
    for status in ["marginCanceled", "reduceOnlyCanceled"] {
        let mut orders = orders();
        resting(&mut orders, "o1", 0.003, 77);
        let ended = events(&mut orders, update(cloid(1), 77, status, "0.003", "0.003"));
        assert!(
            matches!(ended.as_slice(), [OrderEvent::Expired { .. }]),
            "{status}"
        );
    }
}

#[test]
fn rejections_name_their_reason() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    orders
        .submit(&submit("o2", Side::Buy, 60_001.0, 0.001), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    let rejected = events(
        &mut orders,
        reply(
            &post,
            json!([
                {"error": "Post only order would have immediately matched, bbo was 59999@60000"},
                {"error": "Insufficient margin to place order. asset=0"}
            ]),
        ),
    );
    assert!(matches!(
        rejected.as_slice(),
        [OrderEvent::Rejected { reason: crossed, .. }, OrderEvent::Rejected { reason: margin, .. }]
            if crossed == "post-only order would have crossed"
               && crossed.kind() == RejectKind::Expected
               && margin == "Hyperliquid: Insufficient margin to place order. asset=0"
               && margin.kind() == RejectKind::Unexpected
    ));
    assert!(!orders.has_open_orders());

    // A price off the tick, or an order under the minimum value, fails the
    // same way every time it is sent, from the reply or from an update.
    for id in ["o3", "o4"] {
        orders
            .submit(&submit(id, Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    let post = posts(&mut orders).remove(0);
    let rejected = events(
        &mut orders,
        reply(
            &post,
            json!([
                {"error": "Price must be divisible by tick size. asset=0"},
                {"error": "Order must have minimum value of $10. asset=0"}
            ]),
        ),
    );
    assert!(matches!(
        rejected.as_slice(),
        [OrderEvent::Rejected { reason: tick, .. }, OrderEvent::Rejected { reason: small, .. }]
            if matches!(tick, RejectReason::InvalidPrice(_))
               && tick == "Hyperliquid: Price must be divisible by tick size. asset=0"
               && matches!(small, RejectReason::BelowMinimumValue(_))
               && tick.kind() == RejectKind::LocalCheck
               && small.kind() == RejectKind::LocalCheck
    ));
    for id in ["o5", "o6"] {
        orders
            .submit(&submit(id, Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    posts(&mut orders);
    let tick = events(
        &mut orders,
        update(cloid(5), 81, "tickRejected", "0.001", "0.001"),
    );
    let small = events(
        &mut orders,
        update(cloid(6), 82, "minTradeNtlRejected", "0.001", "0.001"),
    );
    assert!(matches!(
        (tick.as_slice(), small.as_slice()),
        (
            [OrderEvent::Rejected {
                reason: RejectReason::InvalidPrice(_),
                ..
            }],
            [OrderEvent::Rejected {
                reason: RejectReason::BelowMinimumValue(_),
                ..
            }],
        )
    ));
    assert!(!orders.has_open_orders());
}

/// Submit `id` as an IOC and flush it.
fn ioc(orders: &mut HyperliquidOrders, id: &str) -> Value {
    let mut request = submit(id, Side::Buy, 60_000.0, 0.001);
    request.time_in_force = TimeInForce::Ioc;
    request.post_only = false;
    orders.submit(&request, NOW).unwrap();
    posts(orders).remove(0)
}

#[test]
fn a_completed_ioc_ignores_late_updates_only_for_its_own_oid() {
    for (size, lots) in [("0.001", 100), ("0.0006", 60)] {
        let mut orders = orders();
        let post = ioc(&mut orders, "o1");
        let status = json!([{"filled": {"totalSz": size, "avgPx": "60000.0", "oid": 77}}]);
        assert!(matches!(
            events(&mut orders, reply(&post, status)).as_slice(),
            [OrderEvent::Accepted { .. }]
        ));
        assert!(orders.has_open_orders());
        let result = events(&mut orders, fills(vec![fill_json(77, 1, "B", size, true)]));
        if lots == 100 {
            assert!(matches!(result.as_slice(), [OrderEvent::Filled { .. }]));
        } else {
            assert!(matches!(
                result.as_slice(),
                [OrderEvent::Filled { .. }, OrderEvent::Expired { .. }]
            ));
        }
        assert!(!orders.has_open_orders());

        assert!(events(&mut orders, update(cloid(1), 77, "open", "0.001", "0.001")).is_empty());
        assert!(events(&mut orders, update(cloid(1), 77, "filled", "0.001", "0")).is_empty());
        assert!(!orders.has_open_orders());
        assert_eq!(orders.position(), lots);

        events(&mut orders, update(cloid(1), 78, "open", "0.001", "0.001"));
        assert!(orders.unexpected_oids().any(|oid| oid == 78));
        let error = orders
            .on_message(&update(cloid(1), 78, "filled", "0.001", "0"), NOW)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Hyperliquid unexpected order 78 ended as filled"
        );
    }
}

#[test]
fn an_ioc_that_matches_nothing_expires_rather_than_rejects() {
    let mut orders = orders();
    let post = ioc(&mut orders, "o1");
    let missed = events(
        &mut orders,
        reply(
            &post,
            json!([{"error": "Order could not immediately match against any resting orders. \
                              asset=0"}]),
        ),
    );
    assert!(matches!(
        missed.as_slice(),
        [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "o1"
    ));
    assert!(!orders.has_open_orders());

    // The update can come first; the reply then finds nothing left.
    let post = ioc(&mut orders, "o2");
    let missed = events(
        &mut orders,
        update(cloid(2), 78, "iocCancelRejected", "0.001", "0.001"),
    );
    assert!(matches!(
        missed.as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Expired { internal_order_id, .. }]
            if internal_order_id.as_str() == "o2"
    ));
    let error = json!([{"error": "Order could not immediately match against any resting orders."}]);
    assert!(events(&mut orders, reply(&post, error)).is_empty());
    assert!(!orders.has_open_orders());
}

#[test]
fn a_partly_filled_ioc_reported_as_filled_expires() {
    let mut orders = orders();
    let post = ioc(&mut orders, "o1");
    let partial = fills(vec![fill_json(77, 1, "B", "0.0006", true)]);
    assert!(events(&mut orders, partial).is_empty());
    let ended = events(
        &mut orders,
        update(cloid(1), 77, "filled", "0.001", "0.0004"),
    );
    assert!(matches!(
        ended.as_slice(),
        [
            OrderEvent::Accepted { .. },
            OrderEvent::Filled { quantity, .. },
            OrderEvent::Expired { .. },
        ] if *quantity == 0.0006
    ));
    let status = json!([{"filled": {"totalSz": "0.0006", "avgPx": "60000.0", "oid": 77}}]);
    assert!(events(&mut orders, reply(&post, status)).is_empty());
    assert!(!orders.has_open_orders());
    assert_eq!(orders.position(), 60);
}

#[test]
fn an_error_for_the_whole_batch_rejects_every_order_in_it() {
    let mut orders = orders();
    for id in ["o1", "o2"] {
        orders
            .submit(&submit(id, Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    let post = posts(&mut orders).remove(0);
    let failed = json!({"channel": "post", "data": {"id": post["id"], "response": {
        "type": "action", "payload": {"status": "err", "response": "User or API Wallet does not exist."},
    }}});
    let rejected = events(&mut orders, failed);
    assert_eq!(rejected.len(), 2);
    assert!(rejected.iter().all(|event| matches!(
        event,
        OrderEvent::Rejected { reason, .. } if reason.message().contains("does not exist")
    )));
    // One status for a whole batch, found before it ran, applies to each.
    for id in ["o3", "o4"] {
        orders
            .submit(&submit(id, Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    let post = posts(&mut orders).remove(0);
    let rejected = events(
        &mut orders,
        reply(&post, json!([{"error": "Order price too far from oracle"}])),
    );
    assert_eq!(rejected.len(), 2);
    // So does a websocket-level error.
    orders
        .submit(&submit("o5", Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    let error = json!({"channel": "post", "data": {"id": post["id"], "response": {
        "type": "error", "payload": "rate limited",
    }}});
    assert!(matches!(
        events(&mut orders, error).as_slice(),
        [OrderEvent::Rejected { reason, .. }] if reason == "Hyperliquid: rate limited"
    ));
}

/// The venue's rate limits are `RateLimited`, so the strategy backs off the
/// venue rather than counting them toward a reject policy and stopping:
/// placements, modifies, and cancels alike.
#[test]
fn rate_limit_refusals_are_rate_limited() {
    const CONGESTED: &str = "L1 is congested. Rate limited based on master account maker share.";
    let mut orders = orders();
    for id in ["o1", "o2"] {
        orders
            .submit(&submit(id, Side::Buy, 60_000.0, 0.001), NOW)
            .unwrap();
    }
    let post = posts(&mut orders).remove(0);
    let failed = json!({"channel": "post", "data": {"id": post["id"], "response": {
        "type": "action", "payload": {"status": "err", "response": CONGESTED},
    }}});
    let refused = events(&mut orders, failed);
    assert_eq!(refused.len(), 2);
    assert!(refused.iter().all(|event| matches!(
        event,
        OrderEvent::Rejected { reason: RejectReason::RateLimited(text), .. }
            if text == &format!("Hyperliquid: {CONGESTED}")
    )));

    orders
        .submit(&submit("o3", Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    let budget = "Too many cumulative requests sent (10001 > 10000) for cumulative volume \
                  traded $0.00. Place taker orders to free up 1 request per USDC traded.";
    assert!(matches!(
        events(&mut orders, reply(&post, json!([{"error": budget}]))).as_slice(),
        [OrderEvent::Rejected {
            reason: RejectReason::RateLimited(_),
            ..
        }]
    ));

    // A modify refused whole: the old order stays, the new one is refused.
    resting(&mut orders, "o5", 0.003, 80);
    orders.replace(&replace("o5", "o6", 60_100.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    assert_eq!(
        events(&mut orders, modify_error(&post, CONGESTED)),
        vec![
            rolled_back("o5"),
            rejected(
                "o6",
                RejectReason::RateLimited(format!("Hyperliquid: {CONGESTED}"))
            ),
        ]
    );

    resting(&mut orders, "o4", 0.003, 79);
    orders.cancel(&cancel("o4", Side::Buy));
    let post = posts(&mut orders).remove(0);
    assert!(matches!(
        events(&mut orders, reply(&post, json!([{"error": CONGESTED}]))).as_slice(),
        [OrderEvent::CancelRejected {
            reason: RejectReason::RateLimited(_),
            ..
        }]
    ));
}

#[test]
fn a_failed_cancel_is_rejected_unless_the_order_already_left() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders.cancel(&cancel("o1", Side::Buy));
    let post = posts(&mut orders).remove(0);
    let gone = json!([{"error": "Order was never placed, already canceled, or filled. asset=0"}]);
    assert!(events(&mut orders, reply(&post, gone)).is_empty());
    // The cancel raced a fill. Do not retry it while waiting for that fill.
    assert!(posts(&mut orders).is_empty());
    let filled = events(
        &mut orders,
        fills(vec![fill_json(77, 3, "B", "0.003", false)]),
    );
    assert!(matches!(filled.as_slice(), [OrderEvent::Filled { .. }]));

    resting(&mut orders, "o2", 0.003, 78);
    orders.cancel(&cancel("o2", Side::Buy));
    let post = posts(&mut orders).remove(0);
    let refused = events(
        &mut orders,
        reply(&post, json!([{"error": "rate limited"}])),
    );
    assert!(matches!(
        refused.as_slice(),
        [OrderEvent::CancelRejected { reason, .. }] if reason == "Hyperliquid: rate limited"
    ));
    // The order can be cancelled again.
    assert_eq!(
        orders.cancel(&cancel("o2", Side::Buy)),
        CancelAction::Queued
    );
}

/// Fills name only the venue's `oid`, which can reach us before the reply
/// that tells us whose it is.
#[test]
fn a_fill_before_its_placement_reply_waits_for_it() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    assert!(
        events(
            &mut orders,
            fills(vec![fill_json(77, 1, "B", "0.001", true)])
        )
        .is_empty()
    );
    let accepted = events(&mut orders, reply(&post, json!([{"resting": {"oid": 77}}])));
    assert!(matches!(
        accepted.as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }] if *quantity == 0.001
    ));
}

#[test]
fn an_order_filled_on_arrival_ends_with_its_fills() {
    let mut orders = orders();
    let mut gtc = submit("o1", Side::Buy, 60_000.0, 0.002);
    gtc.post_only = false;
    orders.submit(&gtc, NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    let status = json!([{"filled": {"totalSz": "0.002", "avgPx": "60000.0", "oid": 77}}]);
    assert!(matches!(
        events(&mut orders, reply(&post, status)).as_slice(),
        [OrderEvent::Accepted { .. }]
    ));
    events(
        &mut orders,
        fills(vec![fill_json(77, 1, "B", "0.002", true)]),
    );
    assert!(!orders.has_open_orders());
}

/// `message`, an `orderUpdates` entry, without the order's cloid.
fn without_cloid(mut message: Value) -> Value {
    message["data"][0]["order"]["cloid"] = Value::Null;
    message
}

/// The reply to an IOC that filled `total` on arrival, as oid 77.
fn ioc_filled(post: &Value, total: &str) -> Value {
    reply(
        post,
        json!([{"filled": {"totalSz": total, "avgPx": "60000.0", "oid": 77}}]),
    )
}

/// The reply, `orderUpdates`, and `userFills` keep no order between them, so
/// an IOC filled on arrival, in whole or in part, must end the same way in
/// every interleaving. Only its own updates keep theirs: `open` first.
#[test]
fn an_ioc_ends_once_however_its_streams_interleave() {
    for (filled, status, remaining) in
        [("0.001", "filled", "0.0"), ("0.0004", "canceled", "0.0006")]
    {
        for (reply_at, fill_at) in (0..=2).flat_map(|r| (0..=3).map(move |f| (r, f))) {
            for cloid_sent in [true, false] {
                // Without a cloid only the reply tells whose the oid is.
                if !cloid_sent && reply_at > 0 {
                    continue;
                }
                let case = format!("{status}, reply {reply_at}, fill {fill_at}, {cloid_sent}");
                let mut orders = orders();
                let post = ioc(&mut orders, "o1");
                let mut messages: Vec<Value> = [("open", "0.001"), (status, remaining)]
                    .into_iter()
                    .map(|(status, left)| update(cloid(1), 77, status, "0.001", left))
                    .map(|message| {
                        if cloid_sent {
                            message
                        } else {
                            without_cloid(message)
                        }
                    })
                    .collect();
                messages.insert(reply_at, ioc_filled(&post, filled));
                messages.insert(fill_at, fills(vec![fill_json(77, 1, "B", filled, true)]));

                let mut seen = Vec::new();
                for message in messages {
                    match orders.on_text(&message.to_string(), NOW) {
                        Ok(events) => seen.extend(events.into_iter().map(|event| event.event)),
                        Err(error) => panic!("{case}: {error}"),
                    }
                    assert!(orders.unexpected_oids().next().is_none(), "{case}");
                }
                assert!(
                    matches!(
                        seen.as_slice(),
                        [OrderEvent::Accepted { .. }, OrderEvent::Filled { .. }, rest @ ..]
                            if match rest {
                                [] => status == "filled",
                                [OrderEvent::Expired { .. }] => status == "canceled",
                                _ => false,
                            }
                    ),
                    "{case}: {seen:?}"
                );
                assert!(!orders.has_open_orders(), "{case}");
                let lots = if status == "filled" { 100 } else { 40 };
                assert_eq!(orders.position(), lots, "{case}");
            }
        }
    }
}

/// However an order ended, its own updates can still be in transit.
#[test]
fn late_updates_for_an_ended_order_are_dropped() {
    let endings: [(&str, fn(&mut HyperliquidOrders)); 4] = [
        ("an IOC filled on arrival", |orders| {
            let post = ioc(orders, "o1");
            events(orders, ioc_filled(&post, "0.001"));
            events(orders, fills(vec![fill_json(77, 1, "B", "0.001", true)]));
        }),
        ("an IOC filled in part", |orders| {
            let post = ioc(orders, "o1");
            events(orders, ioc_filled(&post, "0.0004"));
            events(orders, fills(vec![fill_json(77, 1, "B", "0.0004", true)]));
        }),
        ("a resting order filled", |orders| {
            resting(orders, "o1", 0.001, 77);
            events(orders, fills(vec![fill_json(77, 1, "B", "0.001", false)]));
        }),
        ("a cancelled order", |orders| {
            resting(orders, "o1", 0.001, 77);
            assert_eq!(
                orders.cancel(&cancel("o1", Side::Buy)),
                CancelAction::Queued
            );
            posts(orders);
            events(orders, update(cloid(1), 77, "canceled", "0.001", "0.001"));
        }),
    ];
    for (name, end) in endings {
        for status in ["filled", "canceled"] {
            for cloid_sent in [true, false] {
                let mut orders = orders();
                end(&mut orders);
                assert!(!orders.has_open_orders(), "{name}");
                orders.take_venue_times();
                let position = orders.position();
                for status in ["open", status] {
                    let mut late = update(cloid(1), 77, status, "0.001", "0.0");
                    if !cloid_sent {
                        late = without_cloid(late);
                    }
                    let seen = orders.on_message(&late, NOW);
                    assert!(
                        matches!(&seen, Ok(events) if events.is_empty()),
                        "{name}, {status}, cloid {cloid_sent}: {seen:?}"
                    );
                    assert!(
                        orders.unexpected_oids().next().is_none(),
                        "{name}, {status}"
                    );
                }
                assert!(orders.take_venue_times().is_empty(), "{name}");
                assert_eq!(orders.position(), position, "{name}");
                assert!(!orders.has_open_orders(), "{name}");
                resting(&mut orders, "next", 0.003, 78);
            }
        }
    }
}

/// The last version of a modified order to end takes the group with it, but
/// not what is known of the versions before it.
#[test]
fn late_updates_for_any_version_of_an_ended_modify_are_dropped() {
    for (oid, cloid_sent) in [(77, true), (77, false), (78, true), (78, false)] {
        for status in ["open", "canceled", "filled"] {
            let mut orders = orders();
            resting(&mut orders, "a", 0.003, 77);
            orders.replace(&replace("a", "b", 60_001.0), NOW).unwrap();
            let post = posts(&mut orders).remove(0);
            events(&mut orders, reply(&post, json!([{"resting": {"oid": 78}}])));
            assert_eq!(
                events(
                    &mut orders,
                    update(cloid(1), 77, "canceled", "0.003", "0.003")
                ),
                vec![cancel_accepted("a")]
            );
            events(
                &mut orders,
                fills(vec![fill_json(78, 1, "B", "0.003", false)]),
            );
            assert!(!orders.has_open_orders());

            // `open` first: remembered as unexpected, it would make any end
            // but a cancellation fatal.
            for status in ["open", status] {
                let mut late = update(cloid(1), oid, status, "0.003", "0.003");
                if !cloid_sent {
                    late = without_cloid(late);
                }
                let seen = orders.on_message(&late, NOW);
                assert!(
                    matches!(&seen, Ok(events) if events.is_empty()),
                    "{oid}, {status}, cloid {cloid_sent}: {seen:?}"
                );
                assert!(orders.unexpected_oids().next().is_none(), "{oid}, {status}");
            }
        }
    }
}

/// Only the oid an order ended under, with its own cloid or none, is late
/// news. Anything else on the coin is still an order this run did not place.
#[test]
fn an_order_this_run_did_not_place_is_unexpected_whatever_ended_before() {
    let foreign = Cloid::from(NOW - 1) << 64 | 1;
    for (case, wire, oid) in [
        ("another run's order", Some(foreign), 900),
        ("an order without a cloid", None, 900),
        (
            "an ended order's cloid under another oid",
            Some(cloid(1)),
            900,
        ),
        (
            "an ended order's oid under another cloid",
            Some(foreign),
            77,
        ),
    ] {
        let mut orders = orders();
        let post = ioc(&mut orders, "o1");
        events(&mut orders, ioc_filled(&post, "0.001"));
        events(
            &mut orders,
            fills(vec![fill_json(77, 1, "B", "0.001", true)]),
        );
        let seen = |status| match wire {
            Some(wire) => update(wire, oid, status, "0.001", "0.001"),
            None => without_cloid(update(foreign, oid, status, "0.001", "0.001")),
        };
        assert!(events(&mut orders, seen("open")).is_empty(), "{case}");
        assert!(orders.unexpected_oids().eq([oid]), "{case}");
        assert!(orders.has_open_orders(), "{case}");
        let error = orders.on_message(&seen("filled"), NOW).unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("unexpected order {oid} ended as filled")),
            "{case}: {error}"
        );
    }
}

/// An update that names a live order's cloid but an ended order's oid is a
/// conflict, not late news.
#[test]
fn an_ended_orders_oid_does_not_excuse_an_update_for_a_live_order() {
    let ended = || {
        let mut orders = orders();
        resting(&mut orders, "o1", 0.003, 77);
        events(
            &mut orders,
            fills(vec![fill_json(77, 1, "B", "0.003", false)]),
        );
        resting(&mut orders, "a", 0.003, 78);
        orders
    };
    let conflict = update(cloid(2), 77, "open", "0.003", "0.003");
    let error = ended().on_message(&conflict, NOW).unwrap_err();
    assert!(error.to_string().contains("as oid 77 after 78"), "{error}");

    // A modified order has several oids, so there the oid is unexpected.
    let mut orders = ended();
    orders.replace(&replace("a", "b", 60_001.0), NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    events(&mut orders, reply(&post, json!([{"resting": {"oid": 79}}])));
    assert!(events(&mut orders, conflict).is_empty());
    assert!(orders.unexpected_oids().eq([77]));
}

/// A repeated fill is dropped by its trade ID. A new one for an order that
/// already ended is exposure nothing accounts for, so it stays fatal.
#[test]
fn an_ended_order_takes_no_new_fills() {
    let mut orders = orders();
    let post = ioc(&mut orders, "o1");
    events(&mut orders, ioc_filled(&post, "0.001"));
    let fill = fills(vec![fill_json(77, 1, "B", "0.001", true)]);
    assert_eq!(events(&mut orders, fill.clone()).len(), 1);
    assert!(events(&mut orders, fill).is_empty());
    assert_eq!(orders.position(), 100);
    let error = orders
        .on_message(&fills(vec![fill_json(77, 2, "B", "0.001", true)]), NOW)
        .unwrap_err();
    assert!(error.to_string().contains("did not place"), "{error}");
}

/// An `open` without its cloid can beat the reply that says whose it is. The
/// order's end settles the oid, as nothing after it would.
#[test]
fn an_oid_is_no_longer_unexpected_once_it_ends_as_ours() {
    let mut orders = orders();
    let post = ioc(&mut orders, "o1");
    let open = without_cloid(update(cloid(1), 77, "open", "0.001", "0.001"));
    assert!(events(&mut orders, open).is_empty());
    assert!(orders.unexpected_oids().eq([77]));
    events(&mut orders, ioc_filled(&post, "0.001"));
    events(
        &mut orders,
        fills(vec![fill_json(77, 1, "B", "0.001", true)]),
    );
    assert!(orders.unexpected_oids().next().is_none());
    let filled = without_cloid(update(cloid(1), 77, "filled", "0.001", "0.0"));
    assert!(events(&mut orders, filled).is_empty());
    assert!(!orders.has_open_orders());
}

#[test]
fn only_the_last_orders_to_end_are_remembered() {
    let mut orders = orders();
    // One more than are remembered.
    let oids: Vec<u64> = (1_000..=1_000 + HISTORY_LIMIT as u64).collect();
    for chunk in oids.chunks(MAX_BATCH_SIZE) {
        for oid in chunk {
            orders
                .submit(&submit(&oid.to_string(), Side::Buy, 60_000.0, 0.001), NOW)
                .unwrap();
        }
        let post = posts(&mut orders).remove(0);
        let statuses = chunk.iter().map(|oid| json!({"resting": {"oid": oid}}));
        events(&mut orders, reply(&post, statuses.collect()));
        let filled = chunk
            .iter()
            .map(|oid| fill_json(*oid, *oid, "B", "0.001", false));
        events(&mut orders, fills(filled.collect()));
    }
    assert!(!orders.has_open_orders());
    for oid in &oids[1..] {
        let late = without_cloid(update(cloid(1), *oid, "open", "0.001", "0.001"));
        assert!(events(&mut orders, late).is_empty());
    }
    assert!(orders.unexpected_oids().next().is_none());
    let forgotten = without_cloid(update(cloid(1), oids[0], "open", "0.001", "0.001"));
    events(&mut orders, forgotten);
    assert!(orders.unexpected_oids().eq([oids[0]]));
}
/// The post's reply accepts the order at once, on our clock; the venue's
/// `open` update then brings the accept's venue time, as a `VenueTime`.
#[test]
fn the_open_update_brings_the_accepts_venue_time() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    let accepted = venue_events(&mut orders, reply(&post, json!([{"resting": {"oid": 77}}])));
    assert!(matches!(
        accepted.as_slice(),
        [VenueEvent { event: OrderEvent::Accepted { timestamp, .. }, venue_ts: None, venue_ts_follows: true }]
            if *timestamp == NOW
    ));
    assert_eq!(orders.next_accept_due(), Some(NOW + ACCEPT_WAIT_NS));
    assert!(orders.take_venue_times().is_empty());
    assert!(events(&mut orders, update(cloid(1), 77, "open", "0.003", "0.003")).is_empty());
    assert_eq!(
        orders.take_venue_times(),
        [VenueTime {
            internal_order_id: "o1".into(),
            venue_ts: Some(1_790_000_000_500_000_000),
        }]
    );
    assert_eq!(orders.next_accept_due(), None);
}

#[test]
fn a_buffered_open_supplies_the_accept_time_before_parked_fills() {
    for size in ["0.001", "0.003"] {
        for recovery in [false, true] {
            let mut orders = orders();
            resting(&mut orders, "a", 0.003, 77);
            orders.replace(&replace("a", "b", 60_001.), NOW).unwrap();
            let post = posts(&mut orders).remove(0);
            events(
                &mut orders,
                update(cloid(1), 77, "canceled", "0.003", "0.003"),
            );
            orders.take_venue_times();
            assert!(events(&mut orders, update(cloid(1), 78, "open", "0.003", "0.003")).is_empty());
            assert!(
                events(&mut orders, fills(vec![fill_json(78, 1, "B", size, false)])).is_empty()
            );
            let result = if recovery {
                orders.lose_connection(NOW);
                let (status, remaining) = if size == "0.003" {
                    ("filled", "0")
                } else {
                    ("canceled", "0.002")
                };
                let mut row = update(cloid(1), 78, status, "0.003", remaining)["data"][0].clone();
                row["order"]["limitPx"] = json!("60001");
                orders.settle_history(&json!([row]), NOW).unwrap()
            } else {
                venue_events(&mut orders, reply(&post, json!([{"resting":{"oid":78}}])))
            };
            assert!(matches!(result[0].event, OrderEvent::Accepted { .. }));
            assert!(matches!(result[1].event, OrderEvent::Filled { .. }));
            assert_eq!(
                orders.take_venue_times(),
                [VenueTime {
                    internal_order_id: "b".into(),
                    venue_ts: Some(1_790_000_000_500_000_000),
                }]
            );
            assert_eq!(orders.next_accept_due(), None);
        }
    }
}

/// An accept whose `open` update has not come gets no venue time: once
/// something else about the order is reported, or `ACCEPT_WAIT_NS` after
/// its reply.
#[test]
fn an_accept_without_its_open_update_gets_no_venue_time() {
    let no_time = |id: &str| VenueTime {
        internal_order_id: id.into(),
        venue_ts: None,
    };
    let mut filled_first = orders();
    resting(&mut filled_first, "o1", 0.003, 77);
    let filled = venue_events(
        &mut filled_first,
        fills(vec![fill_json(77, 1, "B", "0.001", false)]),
    );
    assert!(matches!(
        filled.as_slice(),
        [VenueEvent { event: OrderEvent::Filled { timestamp, .. }, venue_ts, venue_ts_follows: false }]
            if *venue_ts == Some(*timestamp)
    ));
    assert_eq!(filled_first.take_venue_times(), [no_time("o1")]);

    let mut waited = orders();
    resting(&mut waited, "o2", 0.003, 78);
    waited.release_due_venue_times(NOW + ACCEPT_WAIT_NS - 1);
    assert!(waited.take_venue_times().is_empty());
    waited.release_due_venue_times(NOW + ACCEPT_WAIT_NS);
    assert_eq!(waited.take_venue_times(), [no_time("o2")]);
    // The update that comes late times nothing.
    assert!(events(&mut waited, update(cloid(1), 78, "open", "0.003", "0.003")).is_empty());
    assert!(waited.take_venue_times().is_empty());
}

/// An `open` update ahead of the post's reply accepts the order on the
/// venue's time, and no venue time follows.
#[test]
fn an_open_update_before_the_reply_accepts_on_the_venues_time() {
    let mut orders = orders();
    orders
        .submit(&submit("o1", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    let post = posts(&mut orders).remove(0);
    let accepted = venue_events(&mut orders, update(cloid(1), 77, "open", "0.003", "0.003"));
    assert!(matches!(
        accepted.as_slice(),
        [VenueEvent { event: OrderEvent::Accepted { timestamp, .. }, venue_ts, venue_ts_follows: false }]
            if *timestamp == 1_790_000_000_500_000_000 && *venue_ts == Some(*timestamp)
    ));
    assert!(events(&mut orders, reply(&post, json!([{"resting": {"oid": 77}}]))).is_empty());
    assert_eq!(orders.next_accept_due(), None);
}

/// A venue message without its time is stamped on our clock, with no venue
/// time, rather than at the epoch.
#[test]
fn a_fill_without_the_venues_time_is_stamped_on_our_clock() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    let mut fill = fill_json(77, 1, "B", "0.001", false);
    fill.as_object_mut().unwrap().remove("time");
    let filled = venue_events(&mut orders, fills(vec![fill]));
    assert!(matches!(
        filled.as_slice(),
        [VenueEvent { event: OrderEvent::Filled { timestamp, .. }, venue_ts: None, .. }]
            if *timestamp == NOW
    ));
}

#[test]
fn what_the_order_state_cannot_explain_is_fatal() {
    let fatal = |message: Value| {
        let mut orders = orders();
        resting(&mut orders, "o1", 0.003, 77);
        orders.on_message(&message, NOW).unwrap_err().to_string()
    };
    assert!(fatal(fills(vec![fill_json(99, 1, "B", "0.001", true)])).contains("did not place"));
    assert!(fatal(fills(vec![fill_json(77, 1, "A", "0.001", true)])).contains("side"));
    assert!(fatal(fills(vec![fill_json(77, 1, "B", "0.004", true)])).contains("past its size"));
    let mut liquidated = fill_json(5, 1, "A", "1.0", true);
    liquidated["liquidation"] =
        json!({"liquidatedUser": ACCOUNT, "markPx": "1", "method": "market"});
    liquidated["coin"] = json!("ETH");
    assert!(fatal(fills(vec![liquidated.clone()])).contains("liquidated"));
    // The account's own liquidation names it in any case, or not at all.
    liquidated["liquidation"]["liquidatedUser"] = json!(ACCOUNT.to_ascii_uppercase());
    assert!(fatal(fills(vec![liquidated.clone()])).contains("liquidated"));
    liquidated["liquidation"] = json!({"markPx": "1", "method": "backstop"});
    assert!(fatal(fills(vec![liquidated])).contains("liquidated"));
    assert!(
        fatal(update(cloid(1), 77, "liquidatedCanceled", "0.003", "0.003")).contains("liquidation")
    );
    assert!(fatal(update(cloid(1), 77, "canceled", "0.002", "0.002")).contains("size"));
    assert!(fatal(update(cloid(1), 77, "filled", "0.003", "0.001")).contains("remaining size"));
    assert!(fatal(update(cloid(1), 78, "open", "0.003", "0.003")).contains("after 77"));
    // Another run's orders and other coins are not ours to account for.
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    let foreign = Cloid::from(NOW - 1) << 64 | 1;
    assert!(events(&mut orders, update(foreign, 5, "canceled", "1", "1")).is_empty());
    let mut eth = fill_json(5, 2, "B", "1", true);
    eth["coin"] = json!("ETH");
    assert!(events(&mut orders, fills(vec![eth])).is_empty());
    // The snapshot on subscribing repeats old fills; they are not counted.
    let snapshot = json!({"channel": "userFills", "data": {"isSnapshot": true, "user": ACCOUNT,
                          "fills": [fill_json(99, 3, "B", "1", true)]}});
    assert!(events(&mut orders, snapshot).is_empty());
}

#[test]
fn a_fill_against_another_users_liquidation_counts_as_any_fill() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    let mut fill = fill_json(77, 1, "B", "0.001", false);
    fill["liquidation"] = json!({
        "liquidatedUser": "0x59f4bc3e6e2f5840beaf0cfb1fd2a8a53aa67716",
        "markPx": "60000", "method": "market",
    });
    let filled = events(&mut orders, fills(vec![fill]));
    assert!(matches!(
        filled.as_slice(),
        [OrderEvent::Filled { fill_id, liquidity: FillLiquidity::Passive, .. }] if fill_id == "1"
    ));
    assert_eq!(orders.position(), 100);
}

#[test]
fn posts_wait_once_too_many_are_in_flight() {
    let mut orders = orders();
    let mut sent = Vec::new();
    for index in 0..=MAX_POSTS_IN_FLIGHT {
        orders
            .submit(
                &submit(&format!("o{index}"), Side::Buy, 60_000.0, 0.001),
                NOW,
            )
            .unwrap();
        sent.extend(posts(&mut orders));
    }
    assert_eq!(sent.len(), MAX_POSTS_IN_FLIGHT);
    assert!(orders.has_queued());
    events(
        &mut orders,
        reply(&sent[0], json!([{"resting": {"oid": 1}}])),
    );
    assert_eq!(posts(&mut orders).len(), 1);
}

#[test]
fn a_lost_connection_rejects_what_never_went_out_and_settles_the_rest() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    orders
        .submit(&submit("o2", Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    posts(&mut orders);
    orders
        .submit(&submit("o3", Side::Buy, 60_000.0, 0.001), NOW)
        .unwrap();
    let lost = orders.lose_connection(NOW);
    assert!(matches!(
        lost.as_slice(),
        [OrderEvent::Rejected { internal_order_id, reason, .. }]
            if internal_order_id.as_str() == "o3" && reason.kind() == RejectKind::UnknownOutcome
    ));
    assert_eq!(orders.open_orders(), vec![cloid(1), cloid(2)]);
    let mut cancel_all_posts = orders.cancel_all_posts(NOW).unwrap();
    assert_eq!(cancel_all_posts.len(), 1);
    let (_, cancel_all, _) = cancel_all_posts.remove(0);
    let cancel_all: Value = serde_json::from_str(&cancel_all).unwrap();
    assert_eq!(action(&cancel_all)["cancels"].as_array().unwrap().len(), 2);
    assert_eq!(orders.oldest_open_ms(), Some(NOW / 1_000_000));

    // o1 filled 0.002 while the connection was down, then was cancelled.
    let status = json!({"status": "order", "order": update(cloid(1), 77, "canceled", "0.003", "0.001")["data"][0]});
    assert!(orders.settle(&status, NOW).unwrap().is_empty());
    let history = vec![
        fill_json(77, 1, "B", "0.002", false),
        fill_json(77, 1, "B", "0.002", false),
    ];
    let settled: Vec<OrderEvent> = orders
        .apply_fills(&history, NOW)
        .unwrap()
        .into_iter()
        .map(|event| event.event)
        .collect();
    assert!(matches!(
        settled.as_slice(),
        [OrderEvent::Filled { quantity, .. }, OrderEvent::Expired { .. }] if *quantity == 0.002
    ));
    // An unknown lookup leaves o2 attributable to a later update.
    assert!(
        orders
            .settle(&json!({"status": "unknownOid"}), NOW)
            .unwrap()
            .is_empty()
    );
    assert_eq!(orders.open_orders(), vec![cloid(2)]);
    let late = events(&mut orders, update(cloid(2), 78, "open", "0.001", "0.001"));
    assert!(matches!(late.as_slice(), [OrderEvent::Accepted { .. }]));
    assert_eq!(orders.position(), 200);
    assert!(orders.check_settled_fills(None).is_ok());
}

#[test]
fn an_acknowledged_order_cannot_be_written_off() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, key) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(300));
    socket.close();
    socket.expect("cancelByCloid");
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains(&cloid_text(key)), "{error}");
    assert!(venue.poll().is_empty());
}

#[test]
fn reads_the_position_from_the_account_state() {
    let orders = orders();
    let state = json!({"assetPositions": [
        {"type": "oneWay", "position": {"coin": "ETH", "szi": "2.5"}},
        {"type": "oneWay", "position": {"coin": "BTC", "szi": "-0.19397"}},
    ]});
    assert_eq!(orders.state_position(&state).unwrap(), -19_397);
    assert_eq!(orders.position_text(-19_397), "-0.19397");
    assert_eq!(
        orders
            .state_position(&json!({"assetPositions": []}))
            .unwrap(),
        0
    );
    assert!(orders.state_position(&json!({})).is_err());
}

// --- The live venue, against local stand-ins for Hyperliquid. ---

type ScriptedFrame = Option<(Value, Option<std_mpsc::Sender<()>>)>;

#[derive(Clone)]
enum Hold {
    None,
    All,
    CancelAfterUpdate(Value),
}

/// A local stand-in for Hyperliquid's websocket. It acknowledges
/// subscriptions, answers pings, and accepts every cancel itself, and hands
/// every request to the test, which scripts the rest.
struct MockSocket {
    url: String,
    received: std_mpsc::Receiver<Value>,
    connections: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<ScriptedFrame>>>>,
    /// How many cancels to come it refuses, as the exchange refuses an action.
    refused_cancels: Arc<AtomicUsize>,
    hold_replies: tokio::sync::watch::Sender<Hold>,
    before_subscribe_reply: Arc<Mutex<HashMap<String, Value>>>,
}

impl MockSocket {
    fn start() -> Self {
        Self::with_cancel_error(None)
    }

    fn missing_order() -> Self {
        Self::with_cancel_error(Some("Order was never placed, already canceled, or filled."))
    }

    fn with_cancel_error(cancel_error: Option<&'static str>) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (received_tx, received) = std_mpsc::channel();
        let connections = Arc::new(Mutex::new(Vec::new()));
        let shared = connections.clone();
        let refused_cancels = Arc::new(AtomicUsize::new(0));
        let refusals = refused_cancels.clone();
        let (hold_replies, held) = tokio::sync::watch::channel(Hold::None);
        let before_subscribe_reply = Arc::new(Mutex::new(HashMap::new()));
        let early = before_subscribe_reply.clone();
        thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                while let Ok((stream, _)) = listener.accept().await {
                    let (to_client, from_test) = tokio::sync::mpsc::unbounded_channel();
                    shared.lock().unwrap().push(to_client);
                    tokio::spawn(serve(
                        stream,
                        received_tx.clone(),
                        from_test,
                        refusals.clone(),
                        held.clone(),
                        cancel_error,
                        early.clone(),
                    ));
                }
            });
        });
        Self {
            url,
            received,
            connections,
            refused_cancels,
            hold_replies,
            before_subscribe_reply,
        }
    }

    fn send_before_subscription_reply(&self, kind: &str, message: Value) {
        self.before_subscribe_reply
            .lock()
            .unwrap()
            .insert(kind.to_owned(), message);
    }

    /// Hold automatic replies after recording each request, until [`Self::release_replies`].
    fn hold_replies(&self) {
        let _ = self.hold_replies.send(Hold::All);
    }

    fn release_replies(&self) {
        let _ = self.hold_replies.send(Hold::None);
    }

    fn refuse_cancels(&self, count: usize) {
        self.refused_cancels.store(count, Ordering::SeqCst);
    }

    /// Send `message` on the newest connection.
    fn send(&self, message: Value) {
        let connections = self.connections.lock().unwrap();
        connections
            .last()
            .unwrap()
            .send(Some((message, None)))
            .unwrap();
    }

    fn send_and_flush(&self, message: Value) {
        let (sent, flushed) = std_mpsc::channel();
        self.connections
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .send(Some((message, Some(sent))))
            .unwrap();
        flushed.recv_timeout(Duration::from_secs(2)).unwrap();
    }

    fn close(&self) {
        let connections = self.connections.lock().unwrap();
        connections.last().unwrap().send(None).unwrap();
    }

    /// The next post whose action is of type `kind`, skipping other requests.
    fn expect(&self, kind: &str) -> Value {
        self.try_expect(kind, Duration::from_secs(5))
            .unwrap_or_else(|| panic!("no {kind} request"))
    }

    fn try_expect(&self, kind: &str, limit: Duration) -> Option<Value> {
        let deadline = Instant::now() + limit;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let message = self.received.recv_timeout(left).ok()?;
            if action(&message)["type"] == kind
                || message["subscription"]["type"] == kind
                || message["method"] == kind
            {
                return Some(message);
            }
        }
    }
}

async fn serve(
    stream: tokio::net::TcpStream,
    received: std_mpsc::Sender<Value>,
    mut from_test: tokio::sync::mpsc::UnboundedReceiver<ScriptedFrame>,
    refused_cancels: Arc<AtomicUsize>,
    mut held: tokio::sync::watch::Receiver<Hold>,
    cancel_error: Option<&'static str>,
    before_subscribe_reply: Arc<Mutex<HashMap<String, Value>>>,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    stream.set_nodelay(true).unwrap();
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    loop {
        tokio::select! {
            frame = socket.next() => {
                let Some(Ok(Message::Text(text))) = frame else {
                    if matches!(frame, None | Some(Err(_)) | Some(Ok(Message::Close(_)))) {
                        return;
                    }
                    continue;
                };
                let request: Value = serde_json::from_str(&text).unwrap();
                let reply = match request["method"].as_str().unwrap() {
                    "subscribe" => Some(json!({"channel": "subscriptionResponse",
                        "data": {"method": "subscribe", "subscription": request["subscription"]}})),
                    "ping" => Some(json!({"channel": "pong"})),
                    "post" if action(&request)["type"] == "cancelByCloid"
                        && refused_cancels
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                            .is_ok() =>
                    {
                        Some(json!({"channel": "post", "data": {"id": request["id"], "response": {
                            "type": "action",
                            "payload": {"status": "err", "response": "Too many cumulative requests"},
                        }}}))
                    }
                    "post" if action(&request)["type"] == "cancelByCloid" => {
                        let count = action(&request)["cancels"].as_array().unwrap().len();
                        let mut statuses = vec![json!("success"); count];
                        if let Some(error) = cancel_error {
                            statuses[0] = json!({"error": error});
                        }
                        let mut response = reply(&request, Value::Array(statuses));
                        response["data"]["response"]["payload"]["response"]["type"] = json!("cancel");
                        Some(response)
                    }
                    _ => None,
                };
                let early = if request["method"] == "subscribe" {
                    let kind = request["subscription"]["type"].as_str().unwrap_or_default();
                    before_subscribe_reply.lock().unwrap().remove(kind)
                } else {
                    None
                };
                if let Some(early) = early {
                    socket.send(Message::Text(early.to_string().into())).await.unwrap();
                }
                let hold = held.borrow().clone();
                if let Hold::CancelAfterUpdate(update) = &hold
                    && request["subscription"]["type"] == "userFills"
                {
                    socket.send(Message::Text(update.to_string().into())).await.unwrap();
                }
                if matches!(hold, Hold::All)
                    || (matches!(hold, Hold::CancelAfterUpdate(_))
                        && action(&request)["type"] == "cancelByCloid")
                {
                    let _ = received.send(request);
                    let _ = held.wait_for(|held| matches!(held, Hold::None)).await;
                    if let Some(reply) = reply {
                        socket.send(Message::Text(reply.to_string().into())).await.unwrap();
                    }
                } else {
                    if let Some(reply) = reply {
                        socket.send(Message::Text(reply.to_string().into())).await.unwrap();
                    }
                    let _ = received.send(request);
                }
            }
            scripted = from_test.recv() => match scripted {
                Some(Some((message, sent))) => {
                    socket.send(Message::Text(message.to_string().into())).await.unwrap();
                    if let Some(sent) = sent {
                        sent.send(()).unwrap();
                    }
                }
                _ => {
                    let _ = socket.close(None).await;
                    return;
                }
            },
        }
    }
}

/// A local stand-in for Hyperliquid's REST API: answers `/info` by request
/// type and `/exchange` by action type, each with its scripted replies (the
/// last repeating), which a test can change while the venue runs. Actions
/// sent are handed to the test.
struct MockApi {
    url: String,
    replies: Arc<Mutex<HashMap<String, VecDeque<Value>>>>,
    route_counts: Arc<Mutex<HashMap<String, usize>>>,
    fill_starts: Arc<Mutex<Vec<u64>>>,
    /// Each `/info` route asked about an account, with the `user` it named.
    users: Arc<Mutex<BTreeSet<(String, String)>>>,
    held_route: Arc<(Mutex<Option<String>>, std::sync::Condvar)>,
    actions: std_mpsc::Receiver<Value>,
}

impl MockApi {
    fn start() -> Self {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let replies = Arc::new(Mutex::new(HashMap::new()));
        let shared = replies.clone();
        let route_counts = Arc::new(Mutex::new(HashMap::new()));
        let shared_counts = route_counts.clone();
        let fill_starts = Arc::new(Mutex::new(Vec::new()));
        let shared_starts = fill_starts.clone();
        let users = Arc::new(Mutex::new(BTreeSet::new()));
        let shared_users = users.clone();
        let held_route = Arc::new((Mutex::new(None::<String>), std::sync::Condvar::new()));
        let shared_held = held_route.clone();
        let (actions_tx, actions) = std_mpsc::channel();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                let mut length = 0;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).unwrap() <= 2 {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let route = if request_line.contains("/exchange") {
                    let _ = actions_tx.send(body.clone());
                    format!(
                        "exchange:{}",
                        body["action"]["type"].as_str().unwrap_or_default()
                    )
                } else {
                    let kind = body["type"].as_str().unwrap_or_default();
                    // A request for a builder dex is answered as that dex's.
                    match body["dex"].as_str() {
                        Some(dex) => format!("{kind}@{dex}"),
                        None => kind.to_owned(),
                    }
                };
                if let Some(user) = body["user"].as_str() {
                    shared_users
                        .lock()
                        .unwrap()
                        .insert((route.clone(), user.to_owned()));
                }
                let route = if route == "orderStatus" && body["oid"].is_u64() {
                    let specific = format!("orderStatus:{}", body["oid"]);
                    if shared.lock().unwrap().contains_key(&specific) {
                        specific
                    } else {
                        route
                    }
                } else {
                    route
                };
                if route == "userFillsByTime" {
                    shared_starts
                        .lock()
                        .unwrap()
                        .push(body["startTime"].as_u64().unwrap());
                }
                *shared_counts
                    .lock()
                    .unwrap()
                    .entry(route.clone())
                    .or_insert(0) += 1;
                let reply = {
                    let mut replies = shared.lock().unwrap();
                    replies
                        .get_mut(&route)
                        .and_then(|queue: &mut VecDeque<Value>| {
                            if queue.len() > 1 {
                                queue.pop_front()
                            } else {
                                queue.front().cloned()
                            }
                        })
                };
                let (status, body) = match reply {
                    Some(body) if body == "mock-429" => {
                        ("429 Too Many Requests", "null".to_owned())
                    }
                    Some(body) => ("200 OK", body.to_string()),
                    None => ("404 Not Found", format!("\"no reply for {route}\"")),
                };
                let mut respond = move || {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                };
                // A held request must not stall unrelated connections.
                if shared_held.0.lock().unwrap().as_deref() == Some(&route) {
                    let gate = shared_held.clone();
                    thread::spawn(move || {
                        let (lock, cvar) = &*gate;
                        let _released = cvar
                            .wait_while(lock.lock().unwrap(), |held| {
                                held.as_deref() == Some(&route)
                            })
                            .unwrap();
                        respond();
                    });
                } else {
                    respond();
                }
            }
        });
        let api = Self {
            url,
            replies,
            route_counts,
            fill_starts,
            users,
            held_route,
            actions,
        };
        api.reply(
            "spotMeta",
            json!({
                "universe": [{"name": "PURR/USDC", "tokens": [1, 0], "index": 0}],
                "tokens": [{"name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0},
                           {"name": "PURR", "szDecimals": 0, "weiDecimals": 5, "index": 1}],
            }),
        );
        api.reply(
            "meta",
            json!({"universe": [
            {"szDecimals": 4, "name": "ETH", "maxLeverage": 25},
            {"szDecimals": 5, "name": "BTC", "maxLeverage": 40},
        ], "collateralToken": 0}),
        );
        api.reply("allMids", json!({"BTC": "60123.5", "ETH": "2345.6"}));
        api.reply("openOrders", json!([]));
        api.reply("clearinghouseState", json!({"assetPositions": []}));
        api.reply(
            "userRateLimit",
            json!({"cumVlm": "0.0", "nRequestsUsed": 3, "nRequestsCap": 10000}),
        );
        api.reply("userAbstraction", json!("default"));
        api.reply("orderStatus", json!({"status": "unknownOid"}));
        api.reply("userFillsByTime", json!([]));
        api.reply(
            "exchange:updateLeverage",
            json!({"status": "ok", "response": {"type": "default"}}),
        );
        api.reply(
            "exchange:scheduleCancel",
            json!({"status": "ok", "response": {"type": "default"}}),
        );
        api.reply("exchange:cancel", json!({"status": "ok", "response": {"type": "cancel", "data": {"statuses": ["success"]}}}));
        api
    }

    fn reply(&self, route: &str, body: Value) {
        self.replies(route, vec![body]);
    }

    /// Answer `route` with each of `bodies` in turn, then the last again.
    fn replies(&self, route: &str, bodies: Vec<Value>) {
        self.replies
            .lock()
            .unwrap()
            .insert(route.to_owned(), bodies.into());
    }

    fn hold_route(&self, route: &str) -> RouteHold<'_> {
        let (lock, _) = &*self.held_route;
        *lock.lock().unwrap() = Some(route.to_owned());
        RouteHold {
            held_route: &self.held_route,
        }
    }

    fn route_count(&self, route: &str) -> usize {
        self.route_counts
            .lock()
            .unwrap()
            .get(route)
            .copied()
            .unwrap_or(0)
    }

    /// The next action sent to `/exchange` of type `kind`, skipping others.
    fn expect_action(&self, kind: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let body = self
                .actions
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no {kind} action"));
            if body["action"]["type"] == kind {
                return body;
            }
        }
    }
}

struct RouteHold<'a> {
    held_route: &'a (Mutex<Option<String>>, std::sync::Condvar),
}

impl Drop for RouteHold<'_> {
    fn drop(&mut self) {
        let (lock, cvar) = self.held_route;
        *lock.lock().unwrap() = None;
        cvar.notify_all();
    }
}

fn warn_config(socket: &MockSocket, api: &MockApi) -> HyperliquidLiveConfig {
    let mut config = live_config(socket, api);
    config.dms_refusal_policy = Some(DmsRefusalPolicy::Warn);
    config
}

fn live_config(socket: &MockSocket, api: &MockApi) -> HyperliquidLiveConfig {
    HyperliquidLiveConfig {
        instrument: instrument(),
        coin: "BTC".to_owned(),
        tick_size: 1.0,
        api_url: api.url.clone(),
        websocket_url: socket.url.clone(),
        mainnet: true,
        private_key_hex: KEY.to_owned(),
        account: None,
        vault_address: None,
        leverage: Some(5),
        margin_mode: HyperliquidMarginMode::Cross,
        skip_dead_man_arm: false,
        dms_refusal_policy: Some(DmsRefusalPolicy::Strict),
    }
}

/// Trading a sub-account: its address rides on every signed action as
/// `vaultAddress`, and the session subscribes to its orders and fills, not
/// the key's.
#[test]
fn the_live_venue_trades_a_sub_account_when_told_to() {
    const VAULT: &str = "0x076c54ad0d44620723cf7a3280455a09382478bb";
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut config = live_config(&socket, &api);
    config.vault_address = Some(VAULT.to_owned());
    let mut venue = spawn(config, Duration::from_secs(1)).unwrap();
    let leverage = api.expect_action("updateLeverage");
    assert_eq!(leverage["action"]["type"], "updateLeverage");
    assert_eq!(leverage["vaultAddress"], VAULT);
    for kind in ["orderUpdates", "userFills"] {
        let subscribe = socket.expect(kind);
        assert_eq!(subscribe["subscription"]["user"], VAULT);
    }
    venue
        .submit(submit("o1", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let post = socket.expect("order");
    assert_eq!(post["request"]["payload"]["vaultAddress"], VAULT);
    assert_eq!(action(&post)["orders"][0]["a"], 1);
}

const TEST_RECOVERY_LIMITS: RecoveryLimits = RecoveryLimits {
    reconnect: Duration::from_secs(2),
    settle: Duration::from_secs(2),
    poll: Duration::from_millis(50),
};
const TEST_HEARTBEAT: Duration = Duration::from_millis(80);

fn spawn(
    config: HyperliquidLiveConfig,
    settle: Duration,
) -> Result<crate::worker::WorkerVenue, monte_execution::ExecutionError> {
    let signer = HyperliquidSigner::new(KEY, config.mainnet).unwrap();
    spawn_live_venue_with(
        config,
        signer,
        RecoveryLimits {
            reconnect: Duration::from_secs(2),
            settle,
            // Also the timeout of each recovery request, so leave the mock
            // time to answer on a busy machine.
            poll: Duration::from_millis(100),
        },
    )
}

// Recovery also uses the poll interval as the timeout for each REST request.
// Give the mock time to deliver its one nonempty snapshot and each cancel
// before the next sweep, even when other tests are running.
fn spawn_for_sweep_test(socket: &MockSocket, api: &MockApi) -> crate::worker::WorkerVenue {
    let config = live_config(socket, api);
    let signer = HyperliquidSigner::new(KEY, config.mainnet).unwrap();
    spawn_live_venue_with(
        config,
        signer,
        RecoveryLimits {
            poll: Duration::from_millis(200),
            ..TEST_RECOVERY_LIMITS
        },
    )
    .unwrap()
}

fn wait_unhealthy(venue: &mut impl ExecutionVenue) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(error) = venue.check_health() {
            return error.to_string();
        }
        assert!(Instant::now() < deadline, "the venue stayed healthy");
        thread::sleep(Duration::from_millis(2));
    }
}

/// Start the venue, rest `o1` for 0.003 as oid 77, and fill 0.001 of it;
/// returns the venue and `o1`'s cloid.
fn trading_with_a_partial_fill(
    socket: &MockSocket,
    api: &MockApi,
    settle: Duration,
) -> (crate::worker::WorkerVenue, Cloid) {
    trading_under(live_config(socket, api), socket, settle)
}

/// [`trading_with_a_partial_fill`] under `config`.
fn trading_under(
    config: HyperliquidLiveConfig,
    socket: &MockSocket,
    settle: Duration,
) -> (crate::worker::WorkerVenue, Cloid) {
    let mut venue = spawn(config, settle).unwrap();
    let cloid = partially_fill_order(&mut venue, socket);
    (venue, cloid)
}

fn partially_fill_order(venue: &mut crate::worker::WorkerVenue, socket: &MockSocket) -> Cloid {
    venue
        .submit(submit("o1", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let post = socket.expect("order");
    let cloid = action(&post)["orders"][0]["c"].as_str().unwrap();
    let cloid = Cloid::from_str_radix(&cloid[2..], 16).unwrap();
    socket.send(reply(&post, json!([{"resting": {"oid": 77}}])));
    socket.send(fills(vec![fill_json(77, 1, "B", "0.001", false)]));
    let events = wait_for_events(venue, |events| events.len() >= 2);
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { quantity, .. }] if *quantity == 0.001
    ));
    cloid
}

#[test]
fn the_live_venue_starts_trades_and_replaces() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    let leverage = api.expect_action("updateLeverage");
    assert_eq!(
        leverage["action"],
        json!({"type": "updateLeverage", "asset": 1, "isCross": true, "leverage": 5})
    );
    for kind in ["orderUpdates", "userFills"] {
        let subscribe = socket.expect(kind);
        assert_eq!(subscribe["subscription"]["user"], ACCOUNT);
    }

    venue
        .submit(submit("o1", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let post = socket.expect("order");
    assert_eq!(action(&post)["orders"][0]["a"], 1);
    // The startup leverage update took the first action nonce.
    assert!(
        post["request"]["payload"]["nonce"].as_u64().unwrap() > leverage["nonce"].as_u64().unwrap()
    );
    let first_cloid = action(&post)["orders"][0]["c"].clone();
    socket.send(reply(&post, json!([{"resting": {"oid": 77}}])));
    wait_for_events(&mut venue, |events| !events.is_empty());

    // A replace goes out as one modify naming the old order by cloid, the new
    // order under its own.
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("o1", Side::Buy),
            submit: submit("o2", Side::Buy, 60_001.0, 0.002),
        })
        .unwrap();
    let modify = socket.expect("batchModify");
    assert_eq!(action(&modify)["modifies"][0]["oid"], first_cloid);
    assert_eq!(action(&modify)["modifies"][0]["order"]["p"], "60001");
    assert_eq!(action(&modify)["modifies"][0]["order"]["c"], first_cloid);
}

#[test]
fn only_modes_without_order_priority_are_warned_about() {
    for mode in ["default", "disabled"] {
        assert_eq!(account_mode_message(Ok(json!(mode))), None);
    }
    for mode in ["unifiedAccount", "portfolioMargin", "dexAbstraction"] {
        let message = account_mode_message(Ok(json!(mode))).unwrap();
        assert!(
            message.starts_with("WARNING") && message.contains(mode),
            "{message}"
        );
    }
    for unreadable in [Ok(Value::Null), Err("timed out".to_owned())] {
        let message = account_mode_message(unreadable).unwrap();
        assert!(message.contains("cannot read"), "{message}");
    }
}

#[test]
fn startup_reads_the_account_mode_and_continues_whatever_it_is() {
    for reply in [json!("unifiedAccount"), json!("mock-429"), Value::Null] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        api.reply("userAbstraction", reply);
        let _venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
        assert_eq!(api.route_count("userAbstraction"), 1);
    }
}

#[test]
fn startup_cancels_the_orders_the_account_already_rests() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let resting = json!([{"coin": "BTC", "side": "B", "limitPx": "59000.0", "sz": "0.01",
                          "oid": 612_653_028_548u64, "timestamp": 1, "origSz": "0.01"}]);
    api.replies("openOrders", vec![resting, json!([])]);
    let _venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    let cancel = api.expect_action("cancel");
    assert_eq!(
        cancel["action"]["cancels"],
        json!([{"a": 1, "o": 612_653_028_548u64}])
    );
}

#[test]
fn startup_refuses_what_does_not_fit_the_venue() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let start = |config: HyperliquidLiveConfig| {
        spawn(config, Duration::from_secs(1))
            .err()
            .unwrap()
            .to_string()
    };
    let mut config = live_config(&socket, &api);
    config.tick_size = 0.5;
    assert!(start(config).contains("significant figures"));
    let mut config = live_config(&socket, &api);
    config.leverage = Some(50);
    assert!(start(config).contains("above Hyperliquid's 40x maximum"));
    let mut config = live_config(&socket, &api);
    config.instrument = InstrumentId::from("HYPERLIQUID.BTCUSD");
    assert!(start(config).contains("names BTC HYPERLIQUID.BTCUSDCP"));
    let mut config = live_config(&socket, &api);
    config.coin = "DOGE".to_owned();
    assert!(start(config).contains("lists no perp DOGE"));
    api.reply(
        "openOrders",
        json!([{"coin": "ETH", "side": "B", "limitPx": "2000.0",
                                     "sz": "1", "oid": 5, "timestamp": 1, "origSz": "1"}]),
    );
    let error = start(live_config(&socket, &api));
    assert!(
        error.contains("rests a Hyperliquid \"ETH\" order"),
        "{error}"
    );
}

/// A dropped connection is recovered: the venue reconnects, cancels its
/// orders, reads what became of them, and reports the fill the lost
/// connection carried. Trading then resumes on the new connection.
#[test]
fn a_lost_connection_reconnects_and_settles_the_missed_fills() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(5));
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o1".to_owned(), true)]
    );

    // While the connection is down, 0.001 more fills; the cancel-all then
    // cancels the rest, which order status shows a poll later.
    let status = update(o1, 77, "canceled", "0.003", "0.001")["data"][0].clone();
    api.replies(
        "orderStatus",
        vec![
            json!({"status": "order", "order": {"order": status["order"], "status": "open",
                                                  "statusTimestamp": 1}}),
            json!({"status": "order", "order": status}),
        ],
    );
    api.reply(
        "userFillsByTime",
        json!([
            fill_json(77, 1, "B", "0.001", false),
            fill_json(77, 2, "B", "0.001", false)
        ]),
    );
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.002"}}]}),
    );
    socket.close();
    socket.expect("orderUpdates");
    let cancel_all = socket.expect("cancelByCloid");
    assert_eq!(action(&cancel_all)["cancels"].as_array().unwrap().len(), 1);

    // Requests meanwhile are refused, not queued.
    venue
        .submit(submit("o2", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    let settled = wait_for_events(&mut venue, |events| events.len() >= 3);
    assert!(
        settled.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason, .. }
                if internal_order_id.as_str() == "o2"
                    && matches!(reason, RejectReason::Reconnecting(text) if text.contains("reconnecting"))
        )),
        "{settled:?}"
    );
    let o1: Vec<&OrderEvent> = settled
        .iter()
        .filter(|event| event.internal_order_id().as_str() == "o1")
        .collect();
    assert!(
        matches!(
            o1.as_slice(),
            [OrderEvent::Filled { fill_id, quantity, .. }, OrderEvent::Expired { .. }]
                if fill_id == "2" && *quantity == 0.001
        ),
        "{settled:?}"
    );
    assert!(venue.check_health().is_ok());
    // The command drained at the end of recover() is timed as locally answered.
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o2".to_owned(), false)]
    );

    // The quote after recovery trades.
    let mut placed = None;
    for index in 3..8 {
        venue
            .submit(submit(&format!("o{index}"), Side::Buy, 60_000.0, 0.001))
            .unwrap();
        placed = socket.try_expect("order", Duration::from_millis(500));
        if placed.is_some() {
            break;
        }
    }
    assert!(
        placed.is_some(),
        "the venue trades again once it has recovered"
    );
    assert!(venue.check_health().is_ok());
}

/// Start the venue and fill an IOC for 0.001 as oid 77, its `orderUpdates`
/// still to come; returns the venue and those updates.
fn trading_with_updates_in_transit(
    socket: &MockSocket,
    api: &MockApi,
) -> (crate::worker::WorkerVenue, Value) {
    let mut venue = spawn(live_config(socket, api), Duration::from_secs(1)).unwrap();
    let mut request = submit("o1", Side::Buy, 60_000.0, 0.001);
    request.time_in_force = TimeInForce::Ioc;
    request.post_only = false;
    venue.submit(request).unwrap();
    let post = socket.expect("order");
    let wire = action(&post)["orders"][0]["c"].as_str().unwrap();
    let key = Cloid::from_str_radix(&wire[2..], 16).unwrap();
    socket.send(ioc_filled(&post, "0.001"));
    socket.send(fills(vec![fill_json(77, 1, "B", "0.001", true)]));
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(matches!(
        events.as_slice(),
        [OrderEvent::Accepted { .. }, OrderEvent::Filled { .. }]
    ));
    let mut late = update(key, 77, "open", "0.001", "0.001");
    let filled = update(key, 77, "filled", "0.001", "0.0")["data"][0].clone();
    late["data"].as_array_mut().unwrap().push(filled);
    (venue, late)
}

#[test]
fn updates_after_an_ioc_filled_do_not_interrupt_trading() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, late) = trading_with_updates_in_transit(&socket, &api);
    socket.send(late);
    // The venue reads the late updates before the reply to the next order.
    venue
        .submit(submit("o2", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let post = socket.expect("order");
    socket.send(reply(&post, json!([{"resting": {"oid": 78}}])));
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Accepted { internal_order_id, .. }] if internal_order_id.as_str() == "o2"
        ),
        "{events:?}"
    );
    assert!(venue.check_health().is_ok());
    assert_eq!(socket.connections.lock().unwrap().len(), 1);
    assert_eq!(api.route_count("exchange:cancel"), 0);
}

#[test]
fn recovery_drops_updates_for_an_order_that_ended_before_the_connection_was_lost() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, late) = trading_with_updates_in_transit(&socket, &api);
    venue
        .submit(submit("o2", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let post = socket.expect("order");
    let wire = action(&post)["orders"][0]["c"].as_str().unwrap();
    let key = Cloid::from_str_radix(&wire[2..], 16).unwrap();
    socket.send(reply(&post, json!([{"resting": {"oid": 78}}])));
    wait_for_events(&mut venue, |events| !events.is_empty());

    // Recovery cannot finish before it reads the end of `o2`, sent last.
    let hold = hold_recovery_snapshot(&socket, &api);
    socket.send(late);
    socket.send(update(key, 78, "canceled", "0.003", "0.003"));
    drop(hold);
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Expired { internal_order_id, .. }] if internal_order_id.as_str() == "o2"
        ),
        "{events:?}"
    );
    api.expect_action("scheduleCancel");
    assert!(venue.check_health().is_ok());
    assert_eq!(api.route_count("exchange:cancel"), 0);
}
#[test]
fn a_reconnect_settles_a_partly_filled_ioc() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    let mut request = submit("o1", Side::Buy, 60_000.0, 0.003);
    request.time_in_force = TimeInForce::Ioc;
    request.post_only = false;
    venue.submit(request).unwrap();
    let post = socket.expect("order");
    let mut status = update(cloid(1), 77, "filled", "0.003", "0.002")["data"][0].clone();
    status["order"]["cloid"] = action(&post)["orders"][0]["c"].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "userFillsByTime",
        json!([fill_json(77, 1, "B", "0.001", true)]),
    );
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.001"}}]}),
    );
    socket.close();
    let settled = wait_for_events(&mut venue, |events| events.len() >= 3);
    assert!(
        matches!(
            settled.as_slice(),
            [
                OrderEvent::Accepted { .. },
                OrderEvent::Filled { .. },
                OrderEvent::Expired { .. },
            ]
        ),
        "{settled:?}"
    );
    venue.check_health().unwrap();
}

/// Commands queued while reconnecting and drained by `try_recv()` at the end
/// of `recover()` are timed as locally answered so no action record leaks.
#[test]
fn commands_queued_during_recovery_are_timed() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(5));
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o1".to_owned(), true)]
    );
    // Order settles on the very first poll (no `idle()` call), so a command
    // queued while reconnecting is drained by `try_recv()` at the end of `recover()`.
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "userFillsByTime",
        json!([fill_json(77, 1, "B", "0.001", false)]),
    );
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.001"}}]}),
    );
    // Hold the reconnect subscribe reply so `o2` is queued in `commands`
    // before `settle()` finishes in one pass and drains `commands.try_recv()`.
    socket.hold_replies();
    socket.close();
    socket.expect("orderUpdates");
    venue
        .submit(submit("o2", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    socket.release_replies();
    socket.expect("cancelByCloid");
    let settled = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        settled.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason, .. }
                if internal_order_id.as_str() == "o2"
                    && matches!(reason, RejectReason::Reconnecting(text) if text.contains("reconnecting"))
        )),
        "{settled:?}"
    );
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o2".to_owned(), false)]
    );
}

/// A cancel-all the exchange refuses leaves the orders resting, so recovery
/// reconnects and sends it again rather than settling as if it went through.
#[test]
fn a_refused_cancel_all_is_sent_again() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(5));
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("o1".to_owned(), true)]
    );
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "userFillsByTime",
        json!([fill_json(77, 1, "B", "0.001", false)]),
    );
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.001"}}]}),
    );
    socket.refuse_cancels(1);
    socket.close();
    let refused = socket.expect("cancelByCloid");
    let retried = socket.expect("cancelByCloid");
    assert_eq!(action(&refused)["cancels"], action(&retried)["cancels"]);
    let settled = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(settled.as_slice(), [OrderEvent::Expired { .. }]),
        "{settled:?}"
    );
    assert!(venue.check_health().is_ok());
}

/// An order status read can use the whole settlement budget. The first
/// position read then gets a 429, but a later read verifies the partial fill.
#[test]
fn slow_settlement_leaves_time_for_position_retry() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(300));
    api.expect_action("scheduleCancel");
    let reads = api.route_count("clearinghouseState");
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.replies(
        "clearinghouseState",
        vec![
            json!("mock-429"),
            json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.001"}}]}),
        ],
    );
    let hold = api.hold_route("orderStatus");
    socket.close();
    socket.expect("cancelByCloid");
    let deadline = Instant::now() + Duration::from_secs(3);
    while api.route_count("orderStatus") == 0 {
        assert!(Instant::now() < deadline, "no order status read");
        thread::sleep(Duration::from_millis(2));
    }
    thread::sleep(Duration::from_millis(320));
    drop(hold);
    // Recovery only re-arms after confirming the position.
    api.expect_action("scheduleCancel");
    assert_eq!(api.route_count("clearinghouseState"), reads + 2);
    venue.check_health().unwrap();
}

#[test]
fn position_throttle_does_not_skip_a_pending_sweep() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn_for_sweep_test(&socket, &api);
    let o1 = partially_fill_order(&mut venue, &socket);
    api.expect_action("scheduleCancel");
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.replies(
        "orderStatus",
        vec![
            json!({"status":"order", "order":status}),
            canceled_untracked(900),
        ],
    );
    let position = json!({"assetPositions": [{"position": {"coin": "BTC", "szi": "0.001"}}]});
    let reads = api.route_count("clearinghouseState");
    api.replies("clearinghouseState", vec![json!("mock-429"), position]);
    let snapshots = api.route_count("openOrders");
    api.replies(
        "openOrders",
        vec![json!([{"coin":"BTC", "oid":900}]), json!([])],
    );
    socket.close();
    api.expect_action("cancel");
    api.expect_action("scheduleCancel");
    // Cancel on the throttled pass, then recheck the book after confirmation.
    assert_eq!(api.route_count("clearinghouseState") - reads, 2);
    assert_eq!(api.route_count("openOrders") - snapshots, 2);
    venue.check_health().unwrap();
}

fn canceled_untracked(oid: u64) -> Value {
    let mut row = update(cloid(999), oid, "canceled", "0.003", "0.003")["data"][0].clone();
    row["order"]["cloid"] = Value::Null;
    json!({"status":"order","order":row})
}

#[test]
fn idle_reconnect_sweeps_untracked_orders_and_requires_a_fresh_empty_book() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn_for_sweep_test(&socket, &api);
    api.expect_action("scheduleCancel");
    let snapshots = api.route_count("openOrders");
    api.replies(
        "openOrders",
        vec![json!([{"coin":"BTC", "oid":900}]), json!([])],
    );
    api.reply("orderStatus", canceled_untracked(900));
    socket.close();
    let cancel = api.expect_action("cancel");
    assert_eq!(cancel["action"]["cancels"], json!([{"a": 1, "o": 900}]));
    api.expect_action("scheduleCancel");
    assert_eq!(api.route_count("openOrders") - snapshots, 2);
    assert_eq!(api.route_count("orderStatus"), 1);
    assert_eq!(api.route_count("userFillsByTime"), 1);
    venue.check_health().unwrap();
}

#[test]
fn batched_offsetting_partial_cancels_invalidate_position_retry() {
    check_offsetting_cancels(true, "openOrders");
}

#[test]
fn queued_offsetting_partial_cancels_invalidate_successful_position() {
    check_offsetting_cancels(false, "openOrders");
}

#[test]
fn queued_offsetting_partial_cancels_invalidate_rearm() {
    check_offsetting_cancels(false, "exchange:scheduleCancel");
}

fn check_offsetting_cancels(retry: bool, route: &str) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn_live_venue_with_heartbeat(
        live_config(&socket, &api),
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits {
            reconnect: Duration::from_secs(2),
            settle: Duration::from_secs(3),
            poll: Duration::from_millis(350),
        },
        Duration::from_secs(10),
    )
    .unwrap();
    api.expect_action("scheduleCancel");
    let before = api.route_count(route);
    let hold = api.hold_route(route);
    api.replies(
        "clearinghouseState",
        if retry {
            vec![json!("mock-429"), json!({"assetPositions":[]})]
        } else {
            vec![json!({"assetPositions":[]})]
        },
    );
    socket.close();
    let deadline = Instant::now() + Duration::from_secs(3);
    while api.route_count(route) == before {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(2));
    }
    // Neither open IDs nor net inventory change across the whole frame.
    let mut batch = Vec::new();
    for (oid, side) in [(900, "B"), (901, "A")] {
        for (state, left) in [("open", "0.003"), ("canceled", "0.002")] {
            let mut row = update(cloid(oid), oid, state, "0.003", left)["data"][0].clone();
            row["order"]["side"] = json!(side);
            batch.push(row);
        }
    }
    socket.send_and_flush(json!({"channel":"orderUpdates","data":batch}));
    drop(hold);
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("did not place"), "{error}");
    assert_eq!(api.route_count("userFillsByTime"), 1);
    assert_eq!(
        api.route_count("exchange:scheduleCancel"),
        if route == "openOrders" { 1 } else { 2 }
    );
}

#[test]
fn accounted_partial_gtc_cancel_survives_late_opens_in_either_order() {
    for rest_first in [true, false] {
        let mut orders = orders();
        resting(&mut orders, "o1", 0.003, 77);
        let trade = fill_json(77, 1, "B", "0.001", false);
        events(&mut orders, fills(vec![trade.clone()]));
        let canceled = update(cloid(1), 77, "canceled", "0.003", "0.002");
        events(&mut orders, canceled.clone());
        assert_eq!(orders.position(), 100);
        assert!(!orders.has_open_orders());
        orders.lose_connection(NOW);
        for rest in [rest_first, !rest_first] {
            if rest {
                orders.observe_resting(77, NOW / 1_000_000);
            } else {
                events(&mut orders, update(cloid(1), 77, "open", "0.003", "0.003"));
            }
        }
        assert!(!orders.reconcile_resting(None));
        orders
            .settle(&json!({"status":"order","order":canceled["data"][0]}), NOW)
            .unwrap();
        assert!(orders.apply_fills(&[trade], NOW).unwrap().is_empty());
        assert_eq!(orders.position(), 100);
        orders.check_settled_fills(None).unwrap();
    }
}

#[test]
fn pending_rest_cancel_retries_even_when_local_placement_never_resolves() {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut venue = spawn_for_sweep_test(&socket, &api);
    api.expect_action("scheduleCancel");
    venue
        .submit(submit("prior", Side::Buy, 60_000., 0.001))
        .unwrap();
    socket.expect("order");
    api.replies(
        "openOrders",
        vec![json!([{"coin":"BTC","oid":900}]), json!([])],
    );
    api.reply("exchange:cancel", json!("mock-429"));
    let before = api.route_count("openOrders");
    socket.close();
    socket.expect("cancelByCloid");
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("prior"), "{error}");
    drop(venue);
    // First sighting, a protective retry and the fatal sweep.
    let sweeps = api.route_count("openOrders") - before;
    assert!(sweeps >= 3);
    // A timed-out discovery request might never reach the server.
    // The worker still has to cancel the retained ID on that pass.
    let cancels = api.route_count("exchange:cancel");
    assert!(cancels >= sweeps);
    for _ in 0..cancels {
        let cancel = api.expect_action("cancel");
        assert_eq!(cancel["action"]["cancels"], json!([{"a":1, "o":900}]));
    }
}

#[test]
fn an_earlier_rest_timestamp_widens_history_regardless_of_source_order() {
    for rest_first in [false, true] {
        let mut orders = orders();
        orders.lose_connection(NOW);
        for rest in [rest_first, !rest_first] {
            if rest {
                orders.observe_resting(900, 100);
            } else {
                events(
                    &mut orders,
                    update(cloid(999), 900, "open", "0.003", "0.003"),
                );
            }
            if !rest && !rest_first {
                assert_eq!(orders.begin_history_read(), Some(NOW / 1_000_000));
                orders.finish_history_read();
            }
        }
        assert!(orders.history_required());
        assert_eq!(orders.sweep_oids().collect::<Vec<_>>(), [900]);
        assert_eq!(orders.begin_history_read(), Some(100));
        orders.lose_connection(NOW + 10_000_000_000);
        assert_eq!(orders.begin_history_read(), Some(100));
    }
}

#[test]
fn empty_book_cannot_clear_an_unresolved_rest_order() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(250)).unwrap();
    api.expect_action("scheduleCancel");
    api.replies(
        "openOrders",
        vec![json!([{"coin":"BTC", "oid":900}]), json!([])],
    );
    // A failed cancel must not discard the observation. Status stays unknown.
    api.reply("exchange:cancel", json!("mock-429"));
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("untracked oid 900"), "{error}");
    assert!(api.route_count("orderStatus") > 1);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

#[test]
fn untracked_partial_cancellation_cannot_settle_from_lagging_fill_history() {
    let mut orders = orders();
    orders.lose_connection(NOW);
    orders.observe_resting(900, 100);
    events(
        &mut orders,
        update(cloid(999), 900, "canceled", "0.003", "0.002"),
    );
    // A socket cancellation overtook the next REST poll.
    assert_eq!(orders.begin_history_read(), Some(100));
    assert!(!orders.has_open_orders());
    assert!(
        orders
            .check_settled_fills(None)
            .unwrap_err()
            .to_string()
            .contains("oid 900")
    );
}

#[test]
fn idle_reconnect_checks_history_for_offsetting_rest_only_fills() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    api.expect_action("scheduleCancel");
    let placed = crate::worker::now_timestamp_ns() / 1_000_000 - 30_000;
    api.replies("openOrders", vec![json!([
        {"coin":"BTC","oid":900,"side":"B","origSz":"0.003","sz":"0.002","timestamp":placed},
        {"coin":"BTC","oid":901,"side":"A","origSz":"0.003","sz":"0.002","timestamp":placed}
    ]), json!([])]);
    api.reply(
        "exchange:cancel",
        json!({"status":"ok","response":{
            "type":"cancel","data":{"statuses":["success","success"]}
        }}),
    );
    let mut statuses = vec![canceled_untracked(900), canceled_untracked(901)];
    for status in &mut statuses {
        status["order"]["order"]["sz"] = json!("0.002");
    }
    statuses[1]["order"]["order"]["side"] = json!("A");
    api.replies("orderStatus", statuses);
    let mut missed = [
        fill_json(900, 2, "B", "0.001", false),
        fill_json(901, 3, "A", "0.001", false),
    ];
    for fill in &mut missed {
        fill["time"] = json!(placed + 1);
    }
    // Both orders end before the first successful history read.
    api.replies("userFillsByTime", vec![json!("mock-429"), json!(missed)]);
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("did not place"), "{error}");
    assert_eq!(api.route_count("orderStatus"), 2);
    let starts = api.fill_starts.lock().unwrap().clone();
    assert_eq!(starts.len(), 2);
    assert!(starts[0] <= placed);
    assert_eq!(starts[0], starts[1]);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

#[test]
fn persistent_position_rate_limit_still_stops_recovery() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(150)).unwrap();
    let reads = api.route_count("clearinghouseState");
    api.reply("clearinghouseState", json!("mock-429"));
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(
        error.contains("cannot confirm the Hyperliquid position"),
        "{error}"
    );
    assert!(error.contains("429"), "{error}");
    let attempts = api.route_count("clearinghouseState") - reads;
    assert!((2..=5).contains(&attempts), "{attempts} position reads");
}

/// A position the counted fills do not add up to means a fill went missing,
/// so recovery gives up, and the venue stops as it would on any fatal,
/// cancelling everything resting on the coin over REST.
#[test]
fn a_position_the_fills_do_not_explain_stops_the_venue() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(300));
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.02"}}]}),
    );
    api.reply(
        "openOrders",
        json!([{"coin": "BTC", "side": "B", "limitPx": "60000.0",
                                     "sz": "0.002", "oid": 77, "timestamp": 1, "origSz": "0.003"}]),
    );
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("position is 0.02"), "{error}");
    let cancel = api.expect_action("cancel");
    assert_eq!(cancel["action"]["cancels"], json!([{"a": 1, "o": 77}]));
    assert!(
        venue
            .submit(submit("o4", Side::Buy, 60_000.0, 0.001))
            .is_err()
    );
}

/// Two pipelined replaces queued back-to-back in the worker channel flush the
/// first modify before applying the second, so the second does not locally
/// reject its own unsent parent while in-flight capacity is available.
#[test]
fn back_to_back_pipelined_replaces_flush_parent_before_child() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, _o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(5));

    venue.replace(replace("o1", "o2", 60_001.0)).unwrap();
    venue.replace(replace("o2", "o3", 60_002.0)).unwrap();

    let m1 = socket.expect("batchModify");
    let m2 = socket.expect("batchModify");
    assert_eq!(action(&m1)["modifies"].as_array().unwrap().len(), 1);
    assert_eq!(action(&m2)["modifies"].as_array().unwrap().len(), 1);
    let m1_new_cloid = action(&m1)["modifies"][0]["order"]["c"].as_str().unwrap();
    let m2_old_cloid = action(&m2)["modifies"][0]["oid"].as_str().unwrap();
    assert_eq!(
        m1_new_cloid, m2_old_cloid,
        "second batchModify must chain off the first modify's cloid"
    );
}

/// A REST cancel sweep with more than `MAX_BATCH_SIZE` resting orders still
/// sends subsequent chunks even when an earlier chunk reports an error.
#[test]
fn rest_cancel_oids_attempts_remaining_chunks_after_chunk_error() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, o1) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(300));
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.02"}}]}),
    );
    let total = MAX_BATCH_SIZE + 5;
    let open: Vec<Value> = (1..=total as u64)
        .map(|oid| {
            json!({
                "coin": "BTC",
                "side": "B",
                "limitPx": "60000.0",
                "sz": "0.001",
                "oid": oid,
                "timestamp": 1,
                "origSz": "0.001"
            })
        })
        .collect();
    api.reply("openOrders", Value::Array(open));
    api.replies(
        "exchange:cancel",
        vec![
            json!({
                "status": "ok",
                "response": {
                    "type": "cancel",
                    "data": {"statuses": [{"error": "temporary venue error"}]}
                }
            }),
            json!({
                "status": "ok",
                "response": {
                    "type": "cancel",
                    "data": {"statuses": ["success"]}
                }
            }),
        ],
    );
    socket.close();
    let error = wait_unhealthy(&mut venue);
    // The newly observed IDs block recovery before the position check.
    assert!(error.contains("untracked oid 1,"), "{error}");
    assert!(error.contains(&format!("untracked oid {total}")), "{error}");
    let chunk1 = api.expect_action("cancel");
    let chunk2 = api.expect_action("cancel");
    assert_eq!(
        chunk1["action"]["cancels"].as_array().unwrap().len(),
        MAX_BATCH_SIZE
    );
    assert_eq!(chunk2["action"]["cancels"].as_array().unwrap().len(), 5);
}

/// A fill the strategy did not place stops the venue, which cancels its
/// orders over the socket it still has.
#[test]
fn a_fill_this_strategy_did_not_place_stops_the_venue() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(1));
    socket.send(fills(vec![fill_json(5, 9, "A", "0.5", true)]));
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("did not place"), "{error}");
    assert_eq!(
        action(&socket.expect("cancelByCloid"))["cancels"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

/// Requests the strategy sends together go out in as few actions as the
/// worker can batch them into, with no local pacing.
#[test]
fn a_burst_of_submits_goes_out_at_once_in_batches() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect("userFills");
    for index in 0..10 {
        venue
            .submit(submit(&format!("o{index}"), Side::Buy, 60_000.0, 0.001))
            .unwrap();
    }
    let mut sent = 0;
    let mut actions = 0;
    while sent < 10 {
        sent += action(&socket.expect("order"))["orders"]
            .as_array()
            .unwrap()
            .len();
        actions += 1;
    }
    assert_eq!(sent, 10);
    assert!(actions <= 10);
    // Dropping the venue cancels every order, acknowledged or not, at once.
    drop(venue);
    let cancel_all = socket.expect("cancelByCloid");
    assert_eq!(action(&cancel_all)["cancels"].as_array().unwrap().len(), 10);
}

/// Every request is timed, so the strategy writes its action record: those a
/// post carries when it is written to the socket, a modify under its new
/// order, and those nothing is sent for as soon as that is known.
#[test]
fn every_request_is_timed_sent_or_not() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    assert!(venue.defers_action_records_until_timing());
    socket.expect("userFills");
    venue
        .submit(submit("r1", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    let place = socket.expect("order");
    crate::worker::assert_timings(&mut venue, [("r1", true)]);
    socket.send(reply(&place, json!([{"resting": {"oid": 77}}])));
    wait_for_events(&mut venue, |events| {
        events.iter().any(|event| {
            matches!(event, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "r1")
        })
    });
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel("r1", Side::Buy),
            submit: submit("r2", Side::Buy, 60_001.0, 0.001),
        })
        .unwrap();
    socket.expect("batchModify");
    crate::worker::assert_timings(&mut venue, [("r2", true)]);

    // o1's placement goes out first, then its cancel goes out; its second
    // cancel adds nothing, and two requests are refused.
    venue
        .submit(submit("o1", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    socket.expect("order");
    venue.cancel(cancel("o1", Side::Buy)).unwrap();
    venue.cancel(cancel("o1", Side::Buy)).unwrap();
    venue
        .submit(submit("off-grid", Side::Buy, 60_000.5, 0.001))
        .unwrap();
    venue.cancel(cancel("unknown", Side::Buy)).unwrap();
    crate::worker::assert_timings(
        &mut venue,
        [
            ("o1", true),
            ("o1", true),
            ("o1", false),
            ("off-grid", false),
            ("unknown", false),
        ],
    );
}

/// Cancelling a queued unsent order when the in-flight post cap holds it back
/// emits `CancelAccepted` locally, transitions `OrderManager` cleanly to
/// `Canceled`, sends nothing on the wire for it, and times both requests.
#[test]
fn cancelling_unsent_order_at_in_flight_cap_skips_wire_and_updates_order_manager() {
    use crate::worker::wait_for_timings;
    use monte_actors::OrderIntent;
    use monte_execution::{CancelOrderIdentifier, OrderManager, OrderRequest, OrderStatus};

    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    socket.expect("userFills");

    // Fill MAX_POSTS_IN_FLIGHT without replying so the next submit stays queued.
    for n in 0..MAX_POSTS_IN_FLIGHT {
        venue
            .submit(submit(&format!("f{n}"), Side::Buy, 60_000.0, 0.001))
            .unwrap();
        socket.expect("order");
    }
    let _ = wait_for_timings(&mut venue, MAX_POSTS_IN_FLIGHT);

    let mut manager =
        OrderManager::new("s").with_cancel_identifier(CancelOrderIdentifier::InternalOrderId);
    let OrderRequest::Submit(req) = manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: "a1".into(),
                instrument: instrument(),
                side: Side::Buy,
                price: 60_000.0,
                quantity: 0.001,
                post_only: true,
            }],
            NOW,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected submit");
    };
    let id = req.internal_order_id.clone();
    venue.submit(req).unwrap();
    let OrderRequest::Cancel(c) = manager
        .apply_intents(
            [OrderIntent::CancelOrder {
                actor_id: "a1".into(),
                instrument: instrument(),
                internal_order_id: id.clone(),
            }],
            NOW + 1,
        )
        .unwrap()
        .remove(0)
    else {
        panic!("expected cancel");
    };
    assert_eq!(
        manager.live_order(&id).unwrap().status,
        OrderStatus::PendingSubmitAndCancel
    );
    venue.cancel(c).unwrap();

    let evs = wait_for_events(&mut venue, |evs| !evs.is_empty());
    assert!(
        matches!(
            evs.as_slice(),
            [OrderEvent::CancelAccepted { internal_order_id, .. }]
                if internal_order_id == &id
        ),
        "{evs:?}"
    );
    for event in evs {
        manager.apply_order_event(event).unwrap();
    }
    assert_eq!(
        manager.live_order(&id).unwrap().status,
        OrderStatus::Canceled
    );
    assert_eq!(
        wait_for_timings(&mut venue, 2),
        [(id.to_string(), false), (id.to_string(), false)]
    );
}

#[test]
fn dropping_the_venue_with_orders_open_cancels_them() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(1));
    drop(venue);
    socket.expect("cancelByCloid");
}

/// The live testnet accepts our signatures: an order far from the market
/// rests, and its cancel lands. Needs a funded testnet account's key in
/// `HYPERLIQUID_TESTNET_KEY`. Run with
/// `cargo test -p monte-venues -- --ignored hyperliquid_testnet`.
/// Set `MONTE_HL_DMS_REFUSAL_POLICY=strict` to require the dead-man switch.
#[test]
#[ignore = "trades on the Hyperliquid testnet"]
fn hyperliquid_testnet_takes_our_signed_orders_and_cancels() {
    let key = std::env::var("HYPERLIQUID_TESTNET_KEY").expect("HYPERLIQUID_TESTNET_KEY");
    let config = HyperliquidLiveConfig {
        instrument: instrument(),
        coin: "BTC".to_owned(),
        tick_size: 1.0,
        api_url: "https://api.hyperliquid-testnet.xyz".to_owned(),
        websocket_url: "wss://api.hyperliquid-testnet.xyz/ws".to_owned(),
        mainnet: false,
        private_key_hex: key.clone(),
        account: std::env::var("HYPERLIQUID_TESTNET_ACCOUNT").ok(),
        vault_address: None,
        leverage: Some(2),
        margin_mode: HyperliquidMarginMode::Cross,
        skip_dead_man_arm: false,
        dms_refusal_policy: None,
    };
    let mut venue = spawn_live_venue_with(
        config,
        HyperliquidSigner::new(&key, false).unwrap(),
        RecoveryLimits::default(),
    )
    .unwrap();
    // Far below the market, at the $10 minimum notional.
    venue
        .submit(submit("t1", Side::Buy, 20_000.0, 0.0006))
        .unwrap();
    let accepted = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]),
        "{accepted:?}"
    );
    venue.cancel(cancel("t1", Side::Buy)).unwrap();
    let cancelled = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(cancelled.as_slice(), [OrderEvent::CancelAccepted { .. }]),
        "{cancelled:?}"
    );
}

/// The live testnet takes our modifies: a replace cancels the old order and
/// rests the new one under the same cloid, and a replace of a new order whose
/// modify is unanswered still lands on it. Needs a funded testnet account's
/// key in `HYPERLIQUID_TESTNET_KEY`. Run with
/// `cargo test -p monte-venues -- --ignored hyperliquid_testnet_takes_our_modifies`.
/// Set `MONTE_HL_DMS_REFUSAL_POLICY=strict` to require the dead-man switch.
#[test]
#[ignore = "trades on the Hyperliquid testnet"]
fn hyperliquid_testnet_takes_our_modifies() {
    let key = std::env::var("HYPERLIQUID_TESTNET_KEY").expect("HYPERLIQUID_TESTNET_KEY");
    let config = HyperliquidLiveConfig {
        instrument: instrument(),
        coin: "BTC".to_owned(),
        tick_size: 1.0,
        api_url: "https://api.hyperliquid-testnet.xyz".to_owned(),
        websocket_url: "wss://api.hyperliquid-testnet.xyz/ws".to_owned(),
        mainnet: false,
        private_key_hex: key.clone(),
        account: std::env::var("HYPERLIQUID_TESTNET_ACCOUNT").ok(),
        vault_address: None,
        leverage: Some(2),
        margin_mode: HyperliquidMarginMode::Cross,
        skip_dead_man_arm: false,
        dms_refusal_policy: None,
    };
    let mut venue = spawn_live_venue_with(
        config,
        HyperliquidSigner::new(&key, false).unwrap(),
        RecoveryLimits::default(),
    )
    .unwrap();
    let has = |events: &[OrderEvent], kind: &str, id: &str| {
        events.iter().any(|event| {
            let name = match event {
                OrderEvent::Accepted { .. } => "accepted",
                OrderEvent::CancelAccepted { .. } => "canceled",
                OrderEvent::Rejected { .. } => "rejected",
                _ => "other",
            };
            name == kind && event.internal_order_id().as_str() == id
        })
    };
    let replace = |old: &str, new: &str, price: f64| ReplaceOrderRequest {
        cancel: cancel(old, Side::Buy),
        submit: submit(new, Side::Buy, price, 0.0006),
    };

    // Far below the market, at the $10 minimum notional.
    venue
        .submit(submit("m1", Side::Buy, 20_000.0, 0.0006))
        .unwrap();
    wait_for_events(&mut venue, |events| has(events, "accepted", "m1"));
    venue.replace(replace("m1", "m2", 20_001.0)).unwrap();
    wait_for_events(&mut venue, |events| {
        has(events, "accepted", "m2") && has(events, "canceled", "m1")
    });

    // Both modifies must be accepted, whichever runs first.
    venue.replace(replace("m2", "m3", 20_002.0)).unwrap();
    venue.replace(replace("m3", "m4", 20_003.0)).unwrap();
    let restored = |events: &[OrderEvent]| {
        events.iter().any(|event| {
            matches!(
                event, OrderEvent::CancelRejected {
                    internal_order_id, reason: RejectReason::ModifyOvertaken, ..
                } if internal_order_id.as_str() == "m3"
            )
        })
    };
    let pipelined = wait_for_events(&mut venue, |events| {
        has(events, "canceled", "m2")
            && has(events, "accepted", "m3")
            && has(events, "accepted", "m4")
            && (has(events, "canceled", "m3") || restored(events))
    });
    let last = if restored(&pipelined) { "m3" } else { "m4" };
    venue.cancel(cancel(last, Side::Buy)).unwrap();
    wait_for_events(&mut venue, |events| has(events, "canceled", last));
}

/// Live HIP-4 outcome smoke test: places a far-from-mid GTC post-only Buy,
/// replaces it via `batchModify`, cancels it, and (optionally, when
/// `HYPERLIQUID_LIVE_FILL_BUY_PX` and `HYPERLIQUID_LIVE_FILL_SELL_PX` are set)
/// crosses shares and sells them back via IOC to verify fills and
/// `spotClearinghouseState` balance updates.
///
/// Env vars:
/// - `HYPERLIQUID_LIVE_KEY`: funded account private key (required)
/// - `HYPERLIQUID_LIVE_COIN`: e.g. `#719740` (required)
/// - `HYPERLIQUID_LIVE_INSTRUMENT`: e.g. `HYPERLIQUID.OUTCOME.71974_YES` (required)
/// - `MONTE_HL_DMS_REFUSAL_POLICY`: defaults to `warn`. Use `strict` to require
///   the dead-man switch or `off` to skip it entirely.
/// - `HYPERLIQUID_LIVE_MAINNET`: `"true"` for mainnet, otherwise testnet
/// - `HYPERLIQUID_LIVE_ACCOUNT`: optional master account address if using API wallet
/// - `HYPERLIQUID_LIVE_FILL_BUY_PX` / `HYPERLIQUID_LIVE_FILL_SELL_PX`: optional IOC round-trip prices
/// - `HYPERLIQUID_LIVE_FILL_QTY`: optional whole-share IOC quantity (defaults to the smallest whole share count meeting Hyperliquid's 1 USDC minimum at both prices)
#[test]
#[ignore = "trades HIP-4 outcomes on live Hyperliquid"]
fn hyperliquid_live_hip4_outcome_orders_modifies_and_cancels() {
    let key = std::env::var("HYPERLIQUID_LIVE_KEY").expect("HYPERLIQUID_LIVE_KEY");
    let coin = std::env::var("HYPERLIQUID_LIVE_COIN").expect("HYPERLIQUID_LIVE_COIN");
    let inst = InstrumentId::from(
        std::env::var("HYPERLIQUID_LIVE_INSTRUMENT").expect("HYPERLIQUID_LIVE_INSTRUMENT"),
    );
    let mainnet = std::env::var("HYPERLIQUID_LIVE_MAINNET")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    let (api_url, ws_url) = if mainnet {
        (
            "https://api.hyperliquid.xyz",
            "wss://api.hyperliquid.xyz/ws",
        )
    } else {
        (
            "https://api.hyperliquid-testnet.xyz",
            "wss://api.hyperliquid-testnet.xyz/ws",
        )
    };
    let account = std::env::var("HYPERLIQUID_LIVE_ACCOUNT").ok();
    let signer = HyperliquidSigner::new(&key, mainnet).unwrap();
    let balance_addr = account.clone().unwrap_or_else(|| signer.address_hex());
    let balance_reader = crate::wallet_balances::BalanceReader::new(
        crate::wallet_balances::BalanceSource::Hyperliquid {
            info_url: format!("{api_url}/info"),
            coin: coin.clone(),
        },
        balance_addr,
        None,
    )
    .unwrap();
    let balances_before = balance_reader.read().unwrap();
    println!("HIP-4 wallet balances before: {balances_before:?}");

    let config = HyperliquidLiveConfig {
        instrument: inst.clone(),
        coin: coin.clone(),
        tick_size: 0.001,
        api_url: api_url.to_owned(),
        websocket_url: ws_url.to_owned(),
        mainnet,
        private_key_hex: key,
        account,
        vault_address: None,
        leverage: None,
        margin_mode: HyperliquidMarginMode::Cross,
        skip_dead_man_arm: false,
        dms_refusal_policy: None,
    };
    let mut venue = spawn_live_venue_with(config, signer, RecoveryLimits::default()).unwrap();

    let mk_submit =
        |id: &str, side: Side, price: f64, qty: f64, tif: TimeInForce, post_only: bool| {
            let mut req = submit(id, side, price, qty);
            req.instrument = inst.clone();
            req.time_in_force = tif;
            req.post_only = post_only;
            req
        };
    let mk_cancel = |id: &str, side: Side| {
        let mut req = cancel(id, side);
        req.instrument = inst.clone();
        req
    };
    let has = |events: &[OrderEvent], kind: &str, id: &str| {
        events.iter().any(|event| {
            let name = match event {
                OrderEvent::Accepted { .. } => "accepted",
                OrderEvent::CancelAccepted { .. } => "canceled",
                OrderEvent::Filled { .. } => "filled",
                OrderEvent::Expired { .. } => "expired",
                OrderEvent::Rejected { .. } => "rejected",
                _ => "other",
            };
            name == kind && event.internal_order_id().as_str() == id
        })
    };

    // 1. Place far-from-mid GTC post-only Buy (100 shares @ 0.011 = $1.10, above $1 min value).
    venue
        .submit(mk_submit(
            "h1",
            Side::Buy,
            0.011,
            100.0,
            TimeInForce::Gtc,
            true,
        ))
        .unwrap();
    let ev1 = wait_for_events(&mut venue, |events| !events.is_empty());
    println!("h1 events: {ev1:?}");
    assert!(has(&ev1, "accepted", "h1"), "expected h1 accepted: {ev1:?}");

    // 2. Replace (batchModify) h1 -> h2 @ 0.012.
    venue
        .replace(ReplaceOrderRequest {
            cancel: mk_cancel("h1", Side::Buy),
            submit: mk_submit("h2", Side::Buy, 0.012, 100.0, TimeInForce::Gtc, true),
        })
        .unwrap();
    let ev2 = wait_for_events(&mut venue, |events| {
        has(events, "accepted", "h2") && has(events, "canceled", "h1")
    });
    println!("h1->h2 modify events: {ev2:?}");

    // 3. Cancel h2.
    venue.cancel(mk_cancel("h2", Side::Buy)).unwrap();
    let ev3 = wait_for_events(&mut venue, |events| has(events, "canceled", "h2"));
    println!("h2 cancel events: {ev3:?}");

    // 4. Optional IOC Buy + Sell round-trip.
    if let (Ok(buy_px), Ok(sell_px)) = (
        std::env::var("HYPERLIQUID_LIVE_FILL_BUY_PX"),
        std::env::var("HYPERLIQUID_LIVE_FILL_SELL_PX"),
    ) {
        let buy_px: f64 = buy_px.parse().expect("HYPERLIQUID_LIVE_FILL_BUY_PX");
        let sell_px: f64 = sell_px.parse().expect("HYPERLIQUID_LIVE_FILL_SELL_PX");
        let min_px = buy_px.min(sell_px);
        let default_qty = (1.0 / min_px).ceil().max(1.0);
        let fill_qty: f64 = std::env::var("HYPERLIQUID_LIVE_FILL_QTY")
            .ok()
            .map(|s| s.parse().expect("HYPERLIQUID_LIVE_FILL_QTY"))
            .unwrap_or(default_qty);
        venue
            .submit(mk_submit(
                "hb",
                Side::Buy,
                buy_px,
                fill_qty,
                TimeInForce::Ioc,
                false,
            ))
            .unwrap();
        let ev_buy = wait_for_events(&mut venue, |events| {
            has(events, "filled", "hb")
                || has(events, "expired", "hb")
                || has(events, "rejected", "hb")
        });
        println!("hb IOC buy events: {ev_buy:?}");
        assert!(has(&ev_buy, "filled", "hb"), "expected hb fill: {ev_buy:?}");

        let balances_mid = balance_reader.read().unwrap();
        println!("HIP-4 wallet balances after buy: {balances_mid:?}");

        venue
            .submit(mk_submit(
                "hs",
                Side::Sell,
                sell_px,
                fill_qty,
                TimeInForce::Ioc,
                false,
            ))
            .unwrap();
        let ev_sell = wait_for_events(&mut venue, |events| {
            has(events, "filled", "hs")
                || has(events, "expired", "hs")
                || has(events, "rejected", "hs")
        });
        println!("hs IOC sell events: {ev_sell:?}");
        assert!(
            has(&ev_sell, "filled", "hs"),
            "expected hs fill: {ev_sell:?}"
        );

        let balances_after = balance_reader.read().unwrap();
        println!("HIP-4 wallet balances after sell: {balances_after:?}");
    }

    assert!(venue.check_health().is_ok());
}

/// The live testnet recovers our signer's address from our signature: an
/// order signed by a fresh key that holds no account comes back naming the
/// address the exchange recovered, which must be the key's. A wrong hash or
/// signature recovers some other address. No funds needed. Run with
/// `cargo test -p monte-venues -- --ignored hyperliquid_testnet_recovers`.
#[test]
#[ignore = "calls the Hyperliquid testnet"]
fn hyperliquid_testnet_recovers_our_signer_from_our_signature() {
    use sha3::{Digest, Keccak256};
    let seed = format!("{:?}{:?}", Instant::now(), thread::current().id());
    let key = format!("0x{}", hex::encode(Keccak256::digest(seed.as_bytes())));
    let signer = HyperliquidSigner::new(&key, false).unwrap();
    let address = signer.address_hex();
    let mut orders = HyperliquidOrders::new(
        instrument(),
        OrderUnits::new(0, "BTC", 5),
        signer,
        &address,
        NOW,
    );
    let now = crate::worker::now_timestamp_ns();
    let order = super::wire::Wire::Map(vec![
        ("type", super::wire::Wire::str("order")),
        (
            "orders",
            super::wire::Wire::Array(vec![super::wire::Wire::Map(vec![
                ("a", super::wire::Wire::UInt(0)),
                ("b", super::wire::Wire::Bool(true)),
                ("p", super::wire::Wire::str("20000")),
                ("s", super::wire::Wire::str("0.001")),
                ("r", super::wire::Wire::Bool(false)),
                (
                    "t",
                    super::wire::Wire::Map(vec![(
                        "limit",
                        super::wire::Wire::Map(vec![("tif", super::wire::Wire::str("Alo"))]),
                    )]),
                ),
                ("c", super::wire::Wire::Str(cloid_text(cloid(1)))),
            ])]),
        ),
        ("grouping", super::wire::Wire::str("na")),
    ]);
    let fast_cancel = super::wire::Wire::Map(vec![
        ("type", super::wire::Wire::str("cancelByCloid")),
        (
            "cancels",
            super::wire::Wire::Array(vec![super::wire::Wire::Map(vec![
                ("asset", super::wire::Wire::UInt(0)),
                ("cloid", super::wire::Wire::Str(cloid_text(cloid(1)))),
            ])]),
        ),
        ("f", super::wire::Wire::Bool(true)),
    ]);
    let client = reqwest::blocking::Client::new();
    for action in [order, fast_cancel] {
        let body = orders.exchange_body(action, now).unwrap();
        let reply: Value = client
            .post("https://api.hyperliquid-testnet.xyz/exchange")
            .header("content-type", "application/json")
            .body(body)
            .send()
            .unwrap()
            .json()
            .unwrap();
        println!("{reply}");
        assert_eq!(reply["status"], "err", "{reply}");
        let message = reply["response"].as_str().unwrap().to_ascii_lowercase();
        assert!(
            message.contains(&address),
            "expected {address} in {message}"
        );
    }
}

#[test]
fn schedule_cancel_action_wire_format_and_signing() {
    let arm = schedule_cancel_action(Some(1_700_000_030_000));
    assert_eq!(
        arm.to_json(),
        r#"{"type":"scheduleCancel","time":1700000030000}"#
    );
    let disarm = schedule_cancel_action(None);
    assert_eq!(disarm.to_json(), r#"{"type":"scheduleCancel"}"#);

    let mut signer = HyperliquidSigner::new(KEY, true).unwrap();
    let signed_arm = signer.sign(arm, 1_700_000_000_000).unwrap();
    let signed_disarm = signer.sign(disarm, 1_700_000_000_001).unwrap();
    assert_ne!(signed_arm.signature, signed_disarm.signature);
}

#[test]
fn dead_man_switch_arms_at_startup_refreshes_on_heartbeat_and_disarms_on_clean_shutdown() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let venue = spawn_live_venue_with_heartbeat(
        live_config(&socket, &api),
        signer,
        TEST_RECOVERY_LIMITS,
        TEST_HEARTBEAT,
    )
    .unwrap();

    // 1. Startup must arm scheduleCancel with a future timestamp (>= now + 5s).
    let armed = api.expect_action("scheduleCancel");
    let armed_time = armed["action"]["time"]
        .as_u64()
        .expect("startup scheduleCancel must include time");
    let now_ms = crate::worker::now_timestamp_ns() / 1_000_000;
    assert!(
        armed_time >= now_ms + 5_000,
        "armed_time {armed_time} should be at least 5s in the future relative to {now_ms}"
    );

    // 2. Heartbeat must refresh scheduleCancel with a newer timestamp.
    let refreshed = api.expect_action("scheduleCancel");
    let refreshed_time = refreshed["action"]["time"]
        .as_u64()
        .expect("refresh scheduleCancel must include time");
    assert!(
        refreshed_time >= armed_time,
        "refreshed time {refreshed_time} should advance from {armed_time}"
    );

    // 3. Clean shutdown (no open orders) must disarm by omitting `time`.
    drop(venue);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut disarmed = false;
    while Instant::now() < deadline {
        let left = deadline.saturating_duration_since(Instant::now());
        if let Ok(body) = api.actions.recv_timeout(left)
            && body["action"]["type"] == "scheduleCancel"
            && body["action"].get("time").is_none()
        {
            disarmed = true;
            break;
        }
    }
    assert!(disarmed, "clean shutdown must disarm scheduleCancel");
}

#[test]
fn dead_man_switch_startup_arm_failure_aborts_startup() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply(
        "exchange:scheduleCancel",
        json!({"status": "err", "response": "scheduleCancel rejected"}),
    );
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let err = spawn_live_venue_with(
        live_config(&socket, &api),
        signer,
        RecoveryLimits::default(),
    )
    .err()
    .expect("startup must fail when arming scheduleCancel fails");
    assert!(
        err.message().contains("dead-man switch"),
        "unexpected error: {}",
        err.message()
    );
}

#[test]
fn dead_man_switch_volume_gate_disables_switch_without_aborting_startup() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply(
        "exchange:scheduleCancel",
        json!({
            "status": "err",
            "response": "Cannot set scheduled cancel time until enough volume traded. Required: $1000000."
        }),
    );
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let mut config = warn_config(&socket, &api);
    // Keep this refusal independent of the sticky request budget test.
    config.account = Some(format!("0x{:040x}", 1));
    let mut venue = spawn_live_venue_with_heartbeat(
        config,
        signer,
        RecoveryLimits::default(),
        Duration::from_millis(60),
    )
    .unwrap();

    // Consume the single startup attempt.
    let _attempt = api.expect_action("scheduleCancel");
    // Wait across a couple of heartbeat intervals; no refresh should be sent.
    thread::sleep(Duration::from_millis(160));
    assert!(venue.check_health().is_ok());
    drop(venue);

    assert_eq!(
        api.route_count("exchange:scheduleCancel"),
        1,
        "volume-gated account must not send periodic refreshes or shutdown disarm"
    );
}

#[test]
fn warn_policy_sticky_refusal_never_re_attempts_the_arm() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply(
        "exchange:scheduleCancel",
        json!({
            "status": "err",
            "response": "Too many cumulative requests sent (10001 > 10000) for cumulative volume traded $0.00. Place taker orders to free up 1 request per USDC traded."
        }),
    );
    let venue = spawn_live_venue_with_heartbeat(
        warn_config(&socket, &api),
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits::default(),
        Duration::from_millis(60),
    )
    .unwrap();
    // The first refusal is remembered for this account and network.
    let _attempt = api.expect_action("scheduleCancel");
    thread::sleep(Duration::from_millis(140)); // across heartbeats: no refreshes
    drop(venue);
    // A later session build in the same process: the refusal is sticky, the
    // arm is not re-attempted, the session still opens and stays healthy.
    let socket2 = MockSocket::start();
    let mut venue2 = spawn_live_venue_with_heartbeat(
        warn_config(&socket2, &api),
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits::default(),
        Duration::from_millis(60),
    )
    .unwrap();
    thread::sleep(Duration::from_millis(140));
    assert!(venue2.check_health().is_ok());
    drop(venue2);
    assert_eq!(
        api.route_count("exchange:scheduleCancel"),
        1,
        "sticky refusal must not re-attempt the arm on later session builds"
    );

    // Neither another account nor another network inherits this refusal.
    // Strict also retries even when Warn would skip the arm.
    for (account, mainnet, policy) in [
        (Some(format!("0x{:040x}", 2)), true, DmsRefusalPolicy::Warn),
        (None, false, DmsRefusalPolicy::Warn),
        (None, true, DmsRefusalPolicy::Strict),
    ] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let mut config = live_config(&socket, &api);
        config.account = account;
        config.mainnet = mainnet;
        config.dms_refusal_policy = Some(policy);
        let venue = spawn_live_venue_with(
            config,
            HyperliquidSigner::new(KEY, mainnet).unwrap(),
            RecoveryLimits::default(),
        )
        .unwrap();
        assert!(api.expect_action("scheduleCancel")["action"]["time"].is_number());
        drop(venue);
    }
}

#[test]
fn warn_policy_rejects_malformed_or_unrelated_refusals() {
    for reply in [
        json!({"response": "Too many cumulative requests"}),
        json!({"status": "err", "response": {"detail": "enough volume traded"}}),
        json!({"status": "err", "response": "invalid signature"}),
    ] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        api.reply("exchange:scheduleCancel", reply);
        let mut config = warn_config(&socket, &api);
        config.account = Some(format!("0x{:040x}", 3));
        let err = spawn(config, Duration::from_secs(1))
            .err()
            .expect("startup must fail closed");
        assert!(
            err.message().contains("dead-man switch"),
            "{}",
            err.message()
        );
    }
}

#[test]
fn skip_dead_man_arm_bypasses_strict_for_one_session() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut config = live_config(&socket, &api);
    config.skip_dead_man_arm = true;
    drop(spawn(config, Duration::from_secs(1)).unwrap());
    assert_eq!(api.route_count("exchange:scheduleCancel"), 0);
}

#[test]
fn off_policy_skips_startup_heartbeat_and_shutdown_schedule_cancel() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut config = live_config(&socket, &api);
    config.dms_refusal_policy = Some(DmsRefusalPolicy::Off);
    let mut venue = spawn_live_venue_with_heartbeat(
        config,
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits::default(),
        Duration::from_millis(60),
    )
    .unwrap();
    thread::sleep(Duration::from_millis(160));
    assert!(venue.check_health().is_ok());
    drop(venue);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 0);
}

#[test]
fn dead_man_switch_resolves_environment_unless_pinned() {
    // Isolate environment changes from other venue workers in this test process.
    const CASE: &str = "MONTE_TEST_DMS_CASE";
    let Ok(case) = std::env::var(CASE) else {
        for (case, value) in [
            ("unset", None),
            ("unknown", Some("typo")),
            ("strict", Some("strict")),
            ("off", Some("off")),
            ("warn", Some("warn")),
            ("pinned", Some("warn")),
        ] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .arg("--exact")
                .arg(thread::current().name().unwrap())
                .env(CASE, case)
                .env_remove("MONTE_HL_DMS_REFUSAL_POLICY");
            if let Some(value) = value {
                child.env("MONTE_HL_DMS_REFUSAL_POLICY", value);
            }
            assert!(child.status().unwrap().success(), "policy case {case}");
        }
        return;
    };

    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply(
        "exchange:scheduleCancel",
        json!({"status": "err", "response": "Too many cumulative requests"}),
    );
    let mut config = live_config(&socket, &api);
    config.dms_refusal_policy = (case == "pinned").then_some(DmsRefusalPolicy::Strict);
    let result = spawn(config, Duration::from_secs(1));
    let attempts = if case == "off" { 0 } else { 1 };
    assert_eq!(api.route_count("exchange:scheduleCancel"), attempts);
    assert_eq!(
        result.is_ok(),
        matches!(case.as_str(), "unset" | "warn" | "off")
    );
}

#[test]
fn strict_policy_fails_startup_on_a_volume_gate_refusal() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply(
        "exchange:scheduleCancel",
        json!({
            "status": "err",
            "response": "Cannot set scheduled cancel time until enough volume traded. Required: $1000000."
        }),
    );
    let config = live_config(&socket, &api);
    let err = spawn_live_venue_with(
        config,
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits::default(),
    )
    .err()
    .expect("strict policy must fail startup on a refused arm");
    assert!(
        err.message().contains("dead-man switch"),
        "unexpected error: {}",
        err.message()
    );
}

#[test]
fn dead_man_switch_refresh_failure_triggers_recovery_and_rearms() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    // 1st call (startup arm): ok; 2nd call (heartbeat refresh): err; 3rd call (recovery re-arm): ok.
    api.replies(
        "exchange:scheduleCancel",
        vec![
            json!({"status": "ok", "response": {"type": "default"}}),
            json!({"status": "err", "response": "transient scheduleCancel failure"}),
            json!({"status": "ok", "response": {"type": "default"}}),
        ],
    );
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let mut venue = spawn_live_venue_with_heartbeat(
        live_config(&socket, &api),
        signer,
        TEST_RECOVERY_LIMITS,
        TEST_HEARTBEAT,
    )
    .unwrap();

    // Startup arm, then failed refresh, then recovery re-arm on a new socket.
    let _startup = api.expect_action("scheduleCancel");
    let _failed_refresh = api.expect_action("scheduleCancel");
    let rearmed = api.expect_action("scheduleCancel");
    assert!(
        rearmed["action"]["time"].as_u64().is_some(),
        "recovery must re-arm scheduleCancel with a future time"
    );
    assert!(
        socket.connections.lock().unwrap().len() >= 2,
        "failed refresh must trigger reconnect recovery on a new socket"
    );
    // Venue should still be healthy after recovery.
    assert!(venue.check_health().is_ok());
    drop(venue);
}

#[test]
fn dead_man_switch_refresh_failure_and_rearm_failure_is_fatal() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    // Startup arm succeeds; every subsequent scheduleCancel fails.
    api.replies(
        "exchange:scheduleCancel",
        vec![
            json!({"status": "ok", "response": {"type": "default"}}),
            json!({"status": "err", "response": "daily trigger limit reached"}),
        ],
    );
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let mut venue = spawn_live_venue_with_heartbeat(
        live_config(&socket, &api),
        signer,
        TEST_RECOVERY_LIMITS,
        TEST_HEARTBEAT,
    )
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut fatal_err = None;
    while Instant::now() < deadline {
        match venue.check_health() {
            Ok(()) => thread::sleep(Duration::from_millis(20)),
            Err(err) => {
                fatal_err = Some(err);
                break;
            }
        }
    }
    let err =
        fatal_err.expect("venue must stop fatally when recovery cannot re-arm scheduleCancel");
    assert!(
        err.message().contains("dead-man switch"),
        "unexpected fatal error: {}",
        err.message()
    );
}

fn armed_venue_with_open_order(
    socket: &MockSocket,
    api: &MockApi,
    oid: u64,
) -> crate::worker::WorkerVenue {
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let mut venue =
        spawn_live_venue_with(live_config(socket, api), signer, TEST_RECOVERY_LIMITS).unwrap();

    api.expect_action("scheduleCancel");
    venue
        .submit(submit("open1", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    let post = socket.expect("order");
    socket.send(reply(&post, json!([{"resting": {"oid": oid}}])));
    wait_for_events(&mut venue, |events| {
        events.iter().any(|e| {
            matches!(e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "open1")
        })
    });
    venue
}

#[track_caller]
fn assert_switch_stays_armed(api: &MockApi) {
    while let Ok(body) = api.actions.try_recv() {
        if body["action"]["type"] == "scheduleCancel" {
            assert!(
                body["action"].get("time").is_some(),
                "must not disarm scheduleCancel after a failed shutdown sweep: {body}"
            );
        }
    }
}

#[test]
fn dead_man_switch_not_disarmed_when_shutdown_sweep_fails() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let venue = armed_venue_with_open_order(&socket, &api, 7001);
    let open_orders_before = api.route_count("openOrders");

    // Make the REST sweep fail (openOrders returns a non-array error payload).
    api.reply("openOrders", json!({"error": "rest unavailable"}));

    // WorkerVenue::drop synchronously joins the worker thread.
    drop(venue);
    assert!(
        api.route_count("openOrders") > open_orders_before,
        "shutdown sweep must have queried openOrders"
    );
    assert_switch_stays_armed(&api);
}

#[test]
fn dead_man_switch_not_disarmed_when_cancel_oids_returns_per_order_error() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let venue = armed_venue_with_open_order(&socket, &api, 7002);
    // REST openOrders still sees the order, and /exchange cancel returns top-level
    // status "ok" with a per-order error entry.
    api.reply("openOrders", json!([{"coin": "BTC", "oid": 7002}]));
    api.reply(
        "exchange:cancel",
        json!({"status": "ok", "response": {"type": "cancel", "data": {"statuses": [{"error": "rate limit exceeded"}]}}}),
    );

    drop(venue);
    assert!(
        api.route_count("exchange:cancel") >= 1,
        "shutdown REST sweep must have attempted cancel_oids"
    );
    assert_switch_stays_armed(&api);
}

#[test]
fn dead_man_switch_fatal_disarms_only_after_clean_sweep() {
    // 1. Fatal error with clean REST sweep disarms scheduleCancel.
    {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let signer = HyperliquidSigner::new(KEY, true).unwrap();
        let mut venue = spawn_live_venue_with(
            live_config(&socket, &api),
            signer,
            RecoveryLimits::default(),
        )
        .unwrap();
        let _armed = api.expect_action("scheduleCancel");

        // Trigger a fatal parse error (invalid JSON) on the socket.
        socket.send(json!("not-an-object"));
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && venue.check_health().is_ok() {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(venue.check_health().is_err());
        drop(venue);

        let mut disarmed = false;
        while let Ok(body) = api.actions.try_recv() {
            if body["action"]["type"] == "scheduleCancel" && body["action"].get("time").is_none() {
                disarmed = true;
            }
        }
        assert!(
            disarmed,
            "fatal with clean REST sweep must disarm scheduleCancel"
        );
    }

    // 2. Fatal error with failing REST sweep keeps scheduleCancel armed.
    {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let signer = HyperliquidSigner::new(KEY, true).unwrap();
        let mut venue = spawn_live_venue_with(
            live_config(&socket, &api),
            signer,
            RecoveryLimits::default(),
        )
        .unwrap();
        let _armed = api.expect_action("scheduleCancel");
        api.reply("openOrders", json!({"error": "rest down"}));

        socket.send(json!("not-an-object"));
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && venue.check_health().is_ok() {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(venue.check_health().is_err());
        drop(venue);

        while let Ok(body) = api.actions.try_recv() {
            if body["action"]["type"] == "scheduleCancel" {
                assert!(
                    body["action"].get("time").is_some(),
                    "fatal with failed REST sweep must not disarm scheduleCancel: {body}"
                );
            }
        }
    }
}

/// Quotes queued while `recover()` is awaiting the dead-man switch re-arm REST
/// reply must be refused locally as `NotSent` and never sent on the new socket,
/// while a fresh post-recovery quote still succeeds.
#[test]
fn submits_queued_during_dead_man_rearm_are_refused_and_fresh_quote_succeeds() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let mut venue =
        spawn_live_venue_with(live_config(&socket, &api), signer, TEST_RECOVERY_LIMITS).unwrap();

    // Wait for startup scheduleCancel arm to complete.
    let _startup = api.expect_action("scheduleCancel");

    // Hold the reconnect scheduleCancel reply, then drop the socket so the
    // worker runs reconnect + settle + first drain and blocks in scheduleCancel.
    let hold = api.hold_route("exchange:scheduleCancel");
    socket.close();
    let _rearm = api.expect_action("scheduleCancel");

    // Queue a two-sided stale quote while recovery is awaiting the re-arm reply.
    venue
        .submit(submit("bid_stale", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    venue
        .submit(submit("ask_stale", Side::Sell, 60_010.0, 0.001))
        .unwrap();
    drop(hold);

    // Both stale legs must be refused locally with no send timestamps.
    let events = wait_for_events(&mut venue, |events| events.len() >= 2);
    for id in ["bid_stale", "ask_stale"] {
        assert!(
            events.iter().any(|event| matches!(
                event,
                OrderEvent::Rejected { internal_order_id, reason, .. }
                    if internal_order_id.as_str() == id
                        && matches!(reason, RejectReason::Reconnecting(text) if text.contains("reconnecting"))
            )),
            "expected Reconnecting(reconnecting) for {id}, got {events:?}"
        );
    }
    let mut timings = crate::worker::wait_for_timings(&mut venue, 2);
    timings.sort();
    assert_eq!(
        timings,
        [
            ("ask_stale".to_owned(), false),
            ("bid_stale".to_owned(), false),
        ]
    );
    assert!(
        socket
            .try_expect("order", Duration::from_millis(50))
            .is_none(),
        "stale quotes queued during dead-man re-arm must not be sent"
    );

    // A fresh quote submitted after recovery completes must still go out and be accepted.
    venue
        .submit(submit("bid_fresh", Side::Buy, 59_990.0, 0.001))
        .unwrap();
    let post = socket.expect("order");
    let orders = action(&post)["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 1, "expected only the fresh order: {post}");
    assert_eq!(orders[0]["p"], "59990");
    let post_id = post["id"].as_u64().unwrap();
    socket.send(json!({
        "channel": "post",
        "data": {
            "id": post_id,
            "response": {
                "type": "action",
                "payload": {
                    "status": "ok",
                    "response": {
                        "type": "order",
                        "data": {"statuses": [{"resting": {"oid": 8001}}]}
                    }
                }
            }
        }
    }));
    let accepted = wait_for_events(&mut venue, |events| {
        events.iter().any(|e| {
            matches!(
                e,
                OrderEvent::Accepted { internal_order_id, .. }
                    if internal_order_id.as_str() == "bid_fresh"
            )
        })
    });
    assert!(!accepted.is_empty());
    assert!(venue.check_health().is_ok());
}

/// A replacement queued while `recover()` is awaiting the dead-man switch
/// re-arm reply must be refused as `Reconnecting("Hyperliquid is reconnecting")`
/// rather than reaching normal modify validation (`OrderNotLive`).
#[test]
fn replace_queued_during_dead_man_rearm_is_refused_as_not_sent() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let signer = HyperliquidSigner::new(KEY, true).unwrap();
    let mut venue =
        spawn_live_venue_with(live_config(&socket, &api), signer, TEST_RECOVERY_LIMITS).unwrap();

    let _startup = api.expect_action("scheduleCancel");
    let hold = api.hold_route("exchange:scheduleCancel");
    socket.close();
    let _rearm = api.expect_action("scheduleCancel");

    venue
        .replace(replace("absent_parent", "child_stale", 60_005.0))
        .unwrap();
    drop(hold);

    let events = wait_for_events(&mut venue, |events| {
        events.iter().any(|event| {
            matches!(
                event,
                OrderEvent::Rejected { internal_order_id, .. }
                    if internal_order_id.as_str() == "child_stale"
            )
        })
    });
    assert!(
        events.iter().any(|event| matches!(
            event,
            OrderEvent::Rejected { internal_order_id, reason, .. }
                if internal_order_id.as_str() == "child_stale"
                    && matches!(reason, RejectReason::Reconnecting(text) if text.contains("reconnecting"))
        )),
        "expected Reconnecting(reconnecting) for child_stale, got {events:?}"
    );
    assert_eq!(
        crate::worker::wait_for_timings(&mut venue, 1),
        [("child_stale".to_owned(), false)]
    );
    assert!(
        socket
            .try_expect("batchModify", Duration::from_millis(50))
            .is_none(),
        "stale replace queued during dead-man re-arm must not send batchModify"
    );
    assert!(venue.check_health().is_ok());
}

fn hip4_outcome_meta() -> Value {
    json!({
        "outcomes": [{
            "outcome": 71338,
            "name": "Recurring",
            "description": "class:priceBinary|underlying:BTC|expiry:20261215-0600|targetPrice:47448|period:1d",
            "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
            "quoteToken": "USDC"
        }]
    })
}

fn hip4_live_config(socket: &MockSocket, api: &MockApi) -> HyperliquidLiveConfig {
    HyperliquidLiveConfig {
        instrument: InstrumentId::from("HYPERLIQUID.OUTCOME.71338_YES"),
        coin: "#713380".to_owned(),
        tick_size: 0.001,
        api_url: api.url.clone(),
        websocket_url: socket.url.clone(),
        mainnet: true,
        private_key_hex: KEY.to_owned(),
        account: None,
        vault_address: None,
        leverage: None,
        margin_mode: HyperliquidMarginMode::Cross,
        skip_dead_man_arm: false,
        dms_refusal_policy: Some(DmsRefusalPolicy::Strict),
    }
}

#[test]
fn hip4_outcome_live_venue_starts_submits_fills_recovers_and_shuts_down() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("outcomeMeta", hip4_outcome_meta());
    // Intentionally omit "#713380" from allMids: thin/one-sided outcomes must
    // still start without needing a mid price.
    api.reply("allMids", json!({"BTC": "60000.0"}));
    api.replies(
        "openOrders",
        vec![
            json!([{"coin": "#713380", "side": "B", "limitPx": "0.40", "sz": "3",
                    "oid": 8801u64, "timestamp": 1, "origSz": "3"}]),
            json!([]),
        ],
    );
    api.reply(
        "spotClearinghouseState",
        json!({
            "balances": [
                {"coin": "USDC", "total": "1000"},
                {"coin": "+713380", "total": "10"}
            ]
        }),
    );
    let outcome_inst = InstrumentId::from("HYPERLIQUID.OUTCOME.71338_YES");
    let mut venue = spawn(hip4_live_config(&socket, &api), Duration::from_secs(1)).unwrap();

    // Startup cancelled resting #713380 order using HIP-4 asset ID 100_713_380,
    // skipped updateLeverage and allMids, and read spotClearinghouseState.
    let startup_cancel = api.expect_action("cancel");
    assert_eq!(
        startup_cancel["action"]["cancels"],
        json!([{"a": 100_713_380, "o": 8801u64}])
    );
    assert_eq!(api.route_count("exchange:updateLeverage"), 0);
    assert_eq!(api.route_count("allMids"), 0);
    assert_eq!(api.route_count("spotClearinghouseState"), 1);
    for kind in ["orderUpdates", "userFills"] {
        let subscribe = socket.expect(kind);
        assert_eq!(subscribe["subscription"]["user"], ACCOUNT);
    }

    // Local validation rejects prices outside (0, 1) and fractional shares.
    let mut bad_px = submit("bad_px", Side::Buy, 1.0, 5.0);
    bad_px.instrument = outcome_inst.clone();
    venue.submit(bad_px).unwrap();
    let mut bad_sz = submit("bad_sz", Side::Buy, 0.45, 1.5);
    bad_sz.instrument = outcome_inst.clone();
    venue.submit(bad_sz).unwrap();
    let rejects = wait_for_events(&mut venue, |events| events.len() >= 2);
    assert!(
        matches!(
            &rejects[0],
            OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidPrice(_), .. }
                if internal_order_id.as_str() == "bad_px"
        ),
        "{rejects:?}"
    );
    assert!(
        matches!(
            &rejects[1],
            OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidSize(_), .. }
                if internal_order_id.as_str() == "bad_sz"
        ),
        "{rejects:?}"
    );

    // Valid Buy order goes out with HIP-4 asset ID 100_713_380 and fills (+5 -> 15 shares).
    let mut buy = submit("o1", Side::Buy, 0.451, 5.0);
    buy.instrument = outcome_inst.clone();
    venue.submit(buy).unwrap();
    let post = socket.expect("order");
    assert_eq!(action(&post)["orders"][0]["a"], 100_713_380);
    assert_eq!(action(&post)["orders"][0]["p"], "0.451");
    assert_eq!(action(&post)["orders"][0]["s"], "5");
    let cloid1 = action(&post)["orders"][0]["c"].as_str().unwrap().to_owned();
    socket.send(reply(&post, json!([{"resting": {"oid": 9001}}])));
    socket.send(fills(vec![json!({
        "coin": "#713380",
        "px": "0.451",
        "sz": "5",
        "side": "B",
        "time": 1_700_000_000_000u64,
        "oid": 9001,
        "tid": 7001,
        "fee": "0.0",
        "crossed": false,
        "liquidation": null
    })]));
    socket.send(json!({
        "channel": "orderUpdates",
        "data": [{
            "order": {
                "coin": "#713380", "side": "B", "limitPx": "0.451",
                "sz": "0", "origSz": "5", "oid": 9001, "cloid": cloid1,
                "timestamp": 1_700_000_000_000u64
            },
            "status": "filled",
            "statusTimestamp": 1_700_000_000_001u64
        }]
    }));
    let events = wait_for_events(&mut venue, |events| {
        events
            .iter()
            .any(|e| matches!(e, OrderEvent::Filled { .. }))
    });
    assert!(events.iter().any(|e| matches!(
        e,
        OrderEvent::Filled { internal_order_id, price, quantity, fee_quote, side, .. }
            if internal_order_id.as_str() == "o1"
                && *price == 0.451
                && *quantity == 5.0
                && *fee_quote == 0.0
                && *side == Side::Buy
    )));

    // Sell order rests, modifies via batchModify with asset 100_713_380, then fills (-3 -> 12 shares).
    let mut sell = submit("o2", Side::Sell, 0.52, 3.0);
    sell.instrument = outcome_inst.clone();
    venue.submit(sell).unwrap();
    let sell_post = socket.expect("order");
    let cloid2 = action(&sell_post)["orders"][0]["c"]
        .as_str()
        .unwrap()
        .to_owned();
    socket.send(reply(&sell_post, json!([{"resting": {"oid": 9002}}])));
    wait_for_events(&mut venue, |events| {
        events.iter().any(|e| matches!(
            e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o2"
        ))
    });

    let mut cancel_old = cancel("o2", Side::Sell);
    cancel_old.instrument = outcome_inst.clone();
    let mut sell_new = submit("o3", Side::Sell, 0.515, 3.0);
    sell_new.instrument = outcome_inst.clone();
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_old,
            submit: sell_new,
        })
        .unwrap();
    let modify = socket.expect("batchModify");
    assert_eq!(action(&modify)["modifies"][0]["oid"], cloid2);
    assert_eq!(action(&modify)["modifies"][0]["order"]["a"], 100_713_380);
    assert_eq!(action(&modify)["modifies"][0]["order"]["p"], "0.515");
    let cloid3 = action(&modify)["modifies"][0]["order"]["c"]
        .as_str()
        .unwrap()
        .to_owned();
    socket.send(reply(&modify, json!([{"resting": {"oid": 9003}}])));
    socket.send(json!({
        "channel": "orderUpdates",
        "data": [{
            "order": {
                "coin": "#713380", "side": "A", "limitPx": "0.52",
                "sz": "3", "origSz": "3", "oid": 9002, "cloid": cloid2,
                "timestamp": 1_700_000_000_099u64
            },
            "status": "canceled",
            "statusTimestamp": 1_700_000_000_100u64
        }]
    }));
    socket.send(fills(vec![json!({
        "coin": "#713380", "px": "0.515", "sz": "3", "side": "A",
        "time": 1_700_000_000_100u64, "oid": 9003, "tid": 7002,
        "fee": "0.00108", "crossed": false, "liquidation": null
    })]));
    socket.send(json!({
        "channel": "orderUpdates",
        "data": [{
            "order": {
                "coin": "#713380", "side": "A", "limitPx": "0.515",
                "sz": "0", "origSz": "3", "oid": 9003, "cloid": cloid3,
                "timestamp": 1_700_000_000_100u64
            },
            "status": "filled",
            "statusTimestamp": 1_700_000_000_101u64
        }]
    }));
    wait_for_events(&mut venue, |events| {
        events.iter().any(|e| {
            matches!(
                e, OrderEvent::Filled { internal_order_id, quantity, side, .. }
                    if internal_order_id.as_str() == "o3" && *quantity == 3.0 && *side == Side::Sell
            )
        })
    });

    // Leave one order open across a disconnect to test HIP-4 reconnect cancel,
    // orderStatus settlement, and spotClearinghouseState (+713380 == 12) check.
    let mut resting = submit("o4", Side::Buy, 0.44, 4.0);
    resting.instrument = outcome_inst.clone();
    venue.submit(resting).unwrap();
    let rest_post = socket.expect("order");
    let cloid4 = action(&rest_post)["orders"][0]["c"]
        .as_str()
        .unwrap()
        .to_owned();
    socket.send(reply(&rest_post, json!([{"resting": {"oid": 9004}}])));
    wait_for_events(&mut venue, |events| {
        events.iter().any(|e| matches!(
            e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o4"
        ))
    });

    api.reply(
        "orderStatus",
        json!({
            "status": "order",
            "order": {
                "order": {
                    "coin": "#713380", "side": "B", "limitPx": "0.44",
                    "sz": "4", "origSz": "4", "oid": 9004, "cloid": cloid4,
                    "timestamp": 1_700_000_000_200u64
                },
                "status": "canceled",
                "statusTimestamp": 1_700_000_000_201u64
            }
        }),
    );
    api.reply(
        "spotClearinghouseState",
        json!({
            "balances": [
                {"coin": "USDC", "total": "999.29"},
                {"coin": "+713380", "total": "12"}
            ]
        }),
    );
    socket.close();
    for kind in ["orderUpdates", "userFills"] {
        let _ = socket.expect(kind);
    }
    let rec_cancel = socket.expect("cancelByCloid");
    assert_eq!(action(&rec_cancel)["cancels"][0]["asset"], 100_713_380);
    assert_eq!(action(&rec_cancel)["cancels"][0]["cloid"], cloid4);
    wait_for_events(&mut venue, |events| {
        events.iter().any(|e| matches!(
            e, OrderEvent::Expired { internal_order_id, .. } if internal_order_id.as_str() == "o4"
        ))
    });
    assert!(venue.check_health().is_ok());

    // Place a final order after recovery completes and verify graceful shutdown
    // cancels it via cancelByCloid.
    let mut final_post = None;
    let mut final_id = String::new();
    for index in 5..10 {
        final_id = format!("o{index}");
        let mut final_order = submit(&final_id, Side::Buy, 0.43, 2.0);
        final_order.instrument = outcome_inst.clone();
        venue.submit(final_order).unwrap();
        final_post = socket.try_expect("order", Duration::from_millis(500));
        if final_post.is_some() {
            break;
        }
    }
    let final_post = final_post.expect("post-recovery order should reach socket");
    assert!(api.route_count("spotClearinghouseState") >= 2);
    let cloid5 = action(&final_post)["orders"][0]["c"]
        .as_str()
        .unwrap()
        .to_owned();
    socket.send(reply(&final_post, json!([{"resting": {"oid": 9005}}])));
    wait_for_events(&mut venue, |events| {
        events.iter().any(|e| matches!(
            e, OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == final_id
        ))
    });
    let shutdown_handle = std::thread::spawn(move || {
        drop(venue);
    });
    let shutdown_cancel = socket.expect("cancelByCloid");
    assert_eq!(action(&shutdown_cancel)["cancels"][0]["asset"], 100_713_380);
    assert_eq!(action(&shutdown_cancel)["cancels"][0]["cloid"], cloid5);
    shutdown_handle.join().unwrap();
}

#[test]
fn hip4_outcome_startup_refusals_and_recovery_position_mismatch() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("outcomeMeta", hip4_outcome_meta());
    api.reply(
        "spotClearinghouseState",
        json!({"balances": [{"coin": "USDC", "total": "1000"}, {"coin": "+713380", "total": "10"}]}),
    );
    // Refuses leverage on an outcome.
    let mut with_lev = hip4_live_config(&socket, &api);
    with_lev.leverage = Some(2);
    assert!(
        spawn(with_lev, Duration::from_secs(1))
            .err()
            .expect("expected startup error")
            .to_string()
            .contains("takes no leverage")
    );
    // Refuses missing leverage on a perp.
    let mut perp_no_lev = live_config(&socket, &api);
    perp_no_lev.leverage = None;
    assert!(
        spawn(perp_no_lev, Duration::from_secs(1))
            .err()
            .expect("expected startup error")
            .to_string()
            .contains("requires leverage")
    );
    // Refuses foreign resting order (e.g. complementary side #713381).
    api.reply(
        "openOrders",
        json!([{"coin": "#713381", "side": "B", "limitPx": "0.55", "sz": "2",
                "oid": 8802u64, "timestamp": 1, "origSz": "2"}]),
    );
    assert!(
        spawn(hip4_live_config(&socket, &api), Duration::from_secs(1))
            .err()
            .expect("expected startup error")
            .to_string()
            .contains("#713381")
    );
    // Refuses non-USDC outcome quote token.
    api.reply("openOrders", json!([]));
    api.reply(
        "outcomeMeta",
        json!({
            "outcomes": [{
                "outcome": 71338,
                "name": "Recurring",
                "description": "class:priceBinary|underlying:BTC|expiry:20261215-0600|targetPrice:47448|period:1d",
                "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
                "quoteToken": "USDH"
            }]
        }),
    );
    assert!(
        spawn(hip4_live_config(&socket, &api), Duration::from_secs(1))
            .err()
            .expect("expected startup error")
            .to_string()
            .contains("not USDC")
    );

    // Recovery stops fatally when spotClearinghouseState share balance mismatches
    // (for example if an outcome auto-settled while disconnected).
    api.reply("outcomeMeta", hip4_outcome_meta());
    let mut venue = spawn(hip4_live_config(&socket, &api), Duration::from_millis(100)).unwrap();
    for kind in ["orderUpdates", "userFills"] {
        let _ = socket.expect(kind);
    }
    api.reply(
        "spotClearinghouseState",
        json!({"balances": [{"coin": "USDC", "total": "1010"}]}),
    );
    socket.close();
    for kind in ["orderUpdates", "userFills"] {
        let _ = socket.expect(kind);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Err(err) = venue.check_health() {
            assert!(
                err.to_string().contains("position"),
                "expected position mismatch fatal error, got {err}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "venue did not stop fatally on position mismatch"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn invalidation_requires_the_whole_fresh_batch_and_rechecks_evidence() {
    for conflict in ["none", "accepted", "fill", "sweep"] {
        let mut book = orders();
        for id in ["one", "two"] {
            book.submit(&submit(id, Side::Buy, 60_000.0, 0.003), NOW)
                .unwrap();
        }
        let placement = posts(&mut book).remove(0);
        let payload = &placement["request"]["payload"];
        assert_eq!(payload["expiresAfter"], NOW / 1_000_000 + 10_000);
        assert!(book.lose_connection(NOW).is_empty());
        let mut unknown = std::collections::HashSet::from([cloid_text(cloid(1))]);
        assert!(book.take_invalidations(&unknown, None).is_empty());
        unknown.insert(cloid_text(cloid(2)));
        let batches = book.take_invalidations(&unknown, None);
        assert_eq!(batches.len(), 1);
        let (nonce, keys) = &batches[0];
        assert_eq!(payload["nonce"], *nonce);
        assert_eq!(keys, &[cloid(1), cloid(2)]);
        assert!(book.take_invalidations(&unknown, None).is_empty());
        match conflict {
            "accepted" => {
                events(&mut book, update(cloid(1), 77, "open", "0.003", "0.003"));
            }
            "fill" => {
                events(
                    &mut book,
                    fills(vec![fill_json(77, 1, "B", "0.001", false)]),
                );
            }
            "sweep" => book.observe_resting(77, NOW / 1_000_000),
            _ => {}
        }
        book.record_invalidation(keys.clone());
        let released = book.release_invalidations(NOW, None);
        assert_eq!(released.len(), if conflict == "none" { 2 } else { 0 });
        assert_eq!(book.has_open_orders(), conflict != "none");
    }
}

#[test]
fn invalidation_waits_for_an_unrelated_sweep_before_and_after_noop() {
    let mut book = orders();
    resting(&mut book, "prior", 0.003, 77);
    resting(&mut book, "later", 0.003, 78);
    for n in 0..6 {
        book.submit(
            &submit(&format!("lost{n}"), Side::Buy, 60_000.0, 0.003),
            NOW,
        )
        .unwrap();
    }
    let batch = posts(&mut book);
    assert_eq!(batch.len(), 1);
    book.lose_connection(NOW);
    let unknown = (3..=8).map(|n| cloid_text(cloid(n))).collect();

    book.observe_resting(77, NOW / 1_000_000);
    assert!(book.take_invalidations(&unknown, None).is_empty());
    events(
        &mut book,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    let mut ready = book.take_invalidations(&unknown, None);
    assert_eq!(ready.len(), 1);
    let (nonce, keys) = ready.pop().unwrap();
    assert_eq!(batch[0]["request"]["payload"]["nonce"], nonce);
    assert_eq!(keys.len(), 6);

    book.observe_resting(78, NOW / 1_000_000);
    book.record_invalidation(keys);
    assert!(book.release_invalidations(NOW, None).is_empty());
    events(
        &mut book,
        update(cloid(2), 78, "canceled", "0.003", "0.003"),
    );
    assert!(book.take_invalidations(&unknown, None).is_empty());
    let rejected = book.release_invalidations(NOW, None);
    assert_eq!(rejected.len(), 6);
    assert!(rejected.iter().all(|event| matches!(
        event,
        OrderEvent::Rejected {
            reason: RejectReason::Reconnecting(_),
            ..
        }
    )));
    assert!(book.release_invalidations(NOW, None).is_empty());
    assert!(!book.has_open_orders());
}

#[test]
fn invalidation_exempts_only_the_observed_ids_covered_by_modify_history() {
    let mut book = unanswered_requotes();
    book.submit(&submit("lost", Side::Sell, 60_100., 0.003), NOW)
        .unwrap();
    let post = posts(&mut book).remove(0);
    let unknown = [action(&post)["orders"][0]["c"].as_str().unwrap().to_owned()]
        .into_iter()
        .collect();
    book.lose_connection(NOW);
    book.observe_resting(80, NOW / 1_000_000);
    let mut open = canceled_untracked(80);
    open["order"]["status"] = json!("open");
    book.settle(&open, NOW).unwrap();
    assert!(book.unexpected_oids().next().is_none());
    let history = Value::Array((78..=81).map(|oid| requote_row(oid, "canceled")).collect());
    let plan = book.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert!(plan.confirmed_by("BTC", &[]));
    assert!(book.take_invalidations(&unknown, None).is_empty());
    let ready = book.take_invalidations(&unknown, Some(&plan));
    assert_eq!(ready.len(), 1);
    book.record_invalidation(ready[0].1.clone());
    book.observe_resting(900, NOW / 1_000_000);
    assert!(book.release_invalidations(NOW, Some(&plan)).is_empty());
    book.settle(&canceled_untracked(900), NOW).unwrap();
    assert_eq!(book.release_invalidations(NOW, Some(&plan)).len(), 1);
    assert_eq!(plan.projected_position(&book), Some(0));
    assert!(!book.reconcile_resting(Some(&plan)));
    book.check_settled_fills(Some(&plan)).unwrap();
}

#[test]
fn invalidation_survives_a_fill_parked_at_disconnect() {
    let mut book = orders();
    for id in ["filled", "lost"] {
        book.submit(&submit(id, Side::Buy, 60_000.0, 0.003), NOW)
            .unwrap();
        assert_eq!(posts(&mut book).len(), 1);
    }
    events(
        &mut book,
        fills(vec![fill_json(77, 1, "B", "0.003", false)]),
    );
    book.lose_connection(NOW);
    let unknown = [cloid_text(cloid(2))].into_iter().collect();
    assert!(book.take_invalidations(&unknown, None).is_empty());
    events(&mut book, update(cloid(1), 77, "filled", "0.003", "0"));
    let ready = book.take_invalidations(&unknown, None);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].1, vec![cloid(2)]);
    book.record_invalidation(ready[0].1.clone());
    assert_eq!(book.release_invalidations(NOW, None).len(), 1);
    assert!(!book.has_open_orders());
}

#[test]
fn invalidation_of_a_modify_needs_history_and_excludes_unwritten_posts() {
    let mut book = orders();
    resting(&mut book, "parent", 0.003, 77);
    book.replace(&replace("parent", "child", 60_100.0), NOW)
        .unwrap();
    let modify = posts(&mut book).remove(0);
    let payload = &modify["request"]["payload"];
    assert!(payload["expiresAfter"].is_null());
    book.submit(&submit("local", Side::Buy, 60_000.0, 0.003), NOW)
        .unwrap();
    assert_eq!(book.take_posts(NOW).unwrap().len(), 1);
    assert_eq!(book.lose_connection(NOW).len(), 1);
    events(
        &mut book,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    // `orderStatus` never asks about the child, so it cannot rule it out.
    let unknown = [cloid_text(cloid(1))].into_iter().collect();
    assert!(book.take_invalidations(&unknown, None).is_empty());

    let plan = book.stage_history(&json!([]), NOW, &mut vec![]).unwrap();
    let missing = book.missing_from_history(&plan);
    assert_eq!(missing, [cloid_text(cloid(2))].into_iter().collect());
    let ready = book.take_invalidations(&missing, Some(&plan));
    assert_eq!(ready.len(), 1);
    assert_eq!(payload["nonce"], ready[0].0);
    assert!(book.take_invalidations(&missing, Some(&plan)).is_empty());
    book.record_invalidation(ready[0].1.clone());
    let released = book.release_invalidations(NOW, Some(&plan));
    assert!(matches!(released.as_slice(), [OrderEvent::Rejected {
        internal_order_id, reason: RejectReason::Reconnecting(_), ..
    }] if internal_order_id.as_str() == "child"));
    assert!(!book.has_open_orders());
}

#[test]
fn modify_invalidation_waits_for_unbound_updates_and_fills() {
    for evidence in ["update", "fill"] {
        for before_noop in [true, false] {
            let mut book = orders();
            resting(&mut book, "parent", 0.003, 77);
            book.replace(&replace("parent", "child", 60_100.0), NOW)
                .unwrap();
            posts(&mut book);
            book.lose_connection(NOW);
            events(
                &mut book,
                update(cloid(1), 77, "canceled", "0.003", "0.003"),
            );
            let missing = [cloid_text(cloid(2))].into_iter().collect();
            let mut ready = Vec::new();
            if !before_noop {
                ready = book.take_invalidations(&missing, None);
                assert_eq!(ready.len(), 1);
            }
            // The venue names the child's oid before history lists it.
            events(
                &mut book,
                if evidence == "update" {
                    update(cloid(1), 78, "open", "0.003", "0.003")
                } else {
                    fills(vec![fill_json(78, 1, "B", "0.001", false)])
                },
            );
            if before_noop {
                assert!(book.take_invalidations(&missing, None).is_empty());
            } else {
                book.record_invalidation(ready.remove(0).1);
                assert!(book.release_invalidations(NOW, None).is_empty());
            }
            assert!(book.has_open_orders(), "{evidence} {before_noop}");
        }
    }
}

/// Two unanswered modifies ask for the same price and size, and history
/// lists one order. Invalidating the other's nonce says which one it was.
#[test]
fn invalidation_resolves_identical_modifies_when_one_never_arrived() {
    let mut book = orders();
    resting(&mut book, "a", 0.003, 77);
    for (old, new, price) in [
        ("a", "b", 60_001.),
        ("b", "c", 60_002.),
        ("c", "d", 60_001.),
    ] {
        book.replace(&replace(old, new, price), NOW).unwrap();
        posts(&mut book);
    }
    book.lose_connection(NOW);
    events(
        &mut book,
        update(cloid(1), 77, "canceled", "0.003", "0.003"),
    );
    let history = json!([requote_row(78, "canceled"), requote_row(79, "canceled")]);
    let plan = book.stage_history(&history, NOW, &mut vec![]).unwrap();
    let missing = book.missing_from_history(&plan);
    assert_eq!(
        missing,
        [cloid_text(cloid(2)), cloid_text(cloid(4))]
            .into_iter()
            .collect()
    );
    let ready = book.take_invalidations(&missing, Some(&plan));
    assert_eq!(ready.len(), 2);
    // Only the last modify's nonce was still unused.
    book.record_invalidation(vec![cloid(4)]);
    assert_eq!(book.release_invalidations(NOW, Some(&plan)).len(), 1);
    book.settle_history(&history, NOW).unwrap();
    assert!(!book.has_open_orders());
}

#[test]
fn lost_modify_recovers_only_after_its_nonce_is_invalidated() {
    for case in ["success", "used nonce", "failed history"] {
        let socket = MockSocket::missing_order();
        let api = MockApi::start();
        let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(600)).unwrap();
        api.expect_action("scheduleCancel");
        venue
            .submit(submit("parent", Side::Buy, 60_000.0, 0.003))
            .unwrap();
        let first = socket.expect("order");
        let wire = action(&first)["orders"][0]["c"].clone();
        socket.send(reply(&first, json!([{"resting":{"oid":77}}])));
        wait_for_events(&mut venue, |ev| !ev.is_empty());
        venue.replace(replace("parent", "child", 60_001.)).unwrap();
        let modify = socket.expect("batchModify");
        let mut terminal = update(cloid(1), 77, "canceled", "0.003", "0.003")["data"][0].clone();
        terminal["order"]["cloid"] = wire;
        api.reply("orderStatus", json!({"status":"order","order":terminal}));
        if case == "failed history" {
            api.replies("historicalOrders", vec![]);
        } else {
            api.reply("historicalOrders", json!([]));
        }
        api.reply(
            "exchange:noop",
            if case == "used nonce" {
                json!({"status":"err","response":"nonce already used"})
            } else {
                json!({"status":"ok","response":{"type":"default"}})
            },
        );
        socket.close();
        socket.expect("cancelByCloid");
        if case == "success" {
            let noop = api.expect_action("noop");
            assert_eq!(noop["nonce"], modify["request"]["payload"]["nonce"]);
            api.expect_action("scheduleCancel");
            let recovered = wait_for_events(&mut venue, |events| events.len() >= 2);
            assert!(
                recovered
                    .iter()
                    .any(|event| matches!(event, OrderEvent::Rejected {
                internal_order_id, reason: RejectReason::Reconnecting(_), ..
            } if internal_order_id.as_str() == "child"))
            );
            assert!(
                recovered
                    .iter()
                    .any(|event| matches!(event, OrderEvent::CancelAccepted {
                internal_order_id, ..
            } if internal_order_id.as_str() == "parent"))
            );
            venue.check_health().unwrap();
        } else {
            assert!(wait_unhealthy(&mut venue).contains("child"), "{case}");
        }
        assert_eq!(
            api.route_count("exchange:noop"),
            usize::from(case != "failed history"),
            "{case}"
        );
    }
}

#[test]
fn placement_invalidation_requires_explicit_success_and_reconciliation() {
    for case in [
        "success",
        "duplicate",
        "missing",
        "malformed",
        "mainnet_success",
        "failed_fills",
        "retry_fills",
    ] {
        let socket = MockSocket::missing_order();
        let api = MockApi::start();
        let mut config = live_config(&socket, &api);
        config.mainnet = case == "mainnet_success";
        let mut venue = spawn(config, Duration::from_millis(600)).unwrap();
        api.expect_action("scheduleCancel");
        let positions = api.route_count("clearinghouseState");
        let books = api.route_count("openOrders");
        match case {
            "duplicate" => api.reply(
                "exchange:noop",
                json!({"status":"err","response":"nonce already used"}),
            ),
            "missing" => {}
            "malformed" => api.reply("exchange:noop", json!({"status":"ok","response":{}})),
            _ => api.reply(
                "exchange:noop",
                json!({"status":"ok","response":{"type":"default"}}),
            ),
        }
        if case == "failed_fills" {
            api.replies("userFillsByTime", vec![]);
        } else if case == "retry_fills" {
            api.replies("userFillsByTime", vec![json!("mock-429"), json!([])]);
        }
        venue
            .submit(submit("lost", Side::Buy, 60_000.0, 0.001))
            .unwrap();
        let post = socket.expect("order");
        let payload = &post["request"]["payload"];
        assert!(payload["expiresAfter"].is_u64());
        socket.close();
        let cancel = socket.expect("cancelByCloid");
        assert!(cancel["request"]["payload"]["expiresAfter"].is_null());
        let noop = api.expect_action("noop");
        assert_eq!(noop["nonce"], payload["nonce"]);
        assert!(noop["expiresAfter"].is_null());
        if matches!(case, "success" | "mainnet_success" | "retry_fills") {
            api.expect_action("scheduleCancel");
            let events = wait_for_events(&mut venue, |events| !events.is_empty());
            assert!(matches!(
                events.as_slice(),
                [OrderEvent::Rejected {
                    reason: RejectReason::Reconnecting(_),
                    ..
                }]
            ));
            assert!(api.route_count("userFillsByTime") > 0);
            assert!(api.route_count("clearinghouseState") > positions);
            assert!(api.route_count("openOrders") > books);
            venue.check_health().unwrap();
        } else {
            assert!(wait_unhealthy(&mut venue).contains("lost"), "{case}");
            assert!(venue.poll().is_empty());
            assert_eq!(api.route_count("clearinghouseState"), positions);
        }
        assert_eq!(api.route_count("exchange:noop"), 1);
    }
}

#[test]
fn invalidation_queries_a_rest_only_order_before_projecting_position() {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut config = live_config(&socket, &api);
    config.mainnet = false;
    let mut venue = spawn(config, Duration::from_secs(3)).unwrap();
    api.expect_action("scheduleCancel");
    venue
        .submit(submit("lost", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    socket.expect("order");
    api.reply(
        "exchange:noop",
        json!({"status":"ok","response":{"type":"default"}}),
    );
    api.reply("orderStatus:900", canceled_untracked(900));
    api.replies(
        "openOrders",
        vec![json!([{"coin":"BTC","oid":900}]), json!([])],
    );
    // A sweep discovers an unrelated venue ID while the noop is in flight.
    // Neither the socket nor subsequent open-order snapshots mention it again.
    let hold = api.hold_route("exchange:noop");
    socket.close();
    socket.expect("cancelByCloid");
    api.expect_action("noop");
    assert_eq!(
        api.expect_action("cancel")["action"]["cancels"][0]["o"],
        900
    );
    drop(hold);
    api.expect_action("scheduleCancel");
    let recovered = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(
        recovered.as_slice(),
        [OrderEvent::Rejected {
            reason: RejectReason::Reconnecting(_),
            ..
        }]
    ));
    assert_eq!(api.route_count("exchange:noop"), 1);
    assert_eq!(api.route_count("orderStatus:900"), 1);
    venue.check_health().unwrap();
}

#[test]
fn unknown_placement_stops_recovery_even_with_flat_position() {
    unresolved_placement(false);
}

#[test]
fn failed_reads_keep_the_placement_reserved_and_retry_visible_orders() {
    unresolved_placement(true);
}

fn unresolved_placement(failed_reads: bool) {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(300)).unwrap();
    api.expect_action("scheduleCancel");
    let positions = api.route_count("clearinghouseState");
    venue
        .submit(submit("prior", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    let post = socket.expect("order");
    let wire = action(&post)["orders"][0]["c"].as_str().unwrap();
    if failed_reads {
        api.replies("orderStatus", vec![]);
        api.replies("userFillsByTime", vec![]);
        api.reply(
            "openOrders",
            json!([{"coin":"BTC", "oid":900, "cloid":wire}]),
        );
    }
    socket.close();
    assert_eq!(
        action(&socket.expect("cancelByCloid"))["cancels"][0]["cloid"],
        wire
    );
    if failed_reads {
        let retry = api.expect_action("cancel");
        assert_eq!(retry["action"]["cancels"][0]["o"], 900);
    }
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains(wire) && error.contains("prior"), "{error}");
    assert!(venue.poll().is_empty());
    assert!(api.route_count("orderStatus") > 0);
    assert!(api.route_count("userFillsByTime") > 0);
    assert_eq!(api.route_count("clearinghouseState"), positions);
    assert!(
        venue
            .submit(submit("fresh", Side::Buy, 59_999.0, 0.001))
            .is_err()
    );
    assert!(
        socket
            .try_expect("order", Duration::from_millis(100))
            .is_none()
    );
    drop(venue);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

/// An order visible only in the fourth REST snapshot must be cancelled
/// before the fourth history read, even without a WebSocket update.
#[test]
fn late_resting_order_is_cancelled_between_history_reads() {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut venue = spawn_live_venue_with_heartbeat(
        live_config(&socket, &api),
        HyperliquidSigner::new(KEY, true).unwrap(),
        TEST_RECOVERY_LIMITS,
        TEST_HEARTBEAT,
    )
    .unwrap();
    venue
        .submit(submit("prior", Side::Buy, 60_000.0, 0.001))
        .unwrap();
    socket.expect("order");
    api.replies(
        "openOrders",
        vec![
            json!([]),
            json!([]),
            json!([]),
            json!([{"coin":"BTC", "oid":900}]),
            json!([]),
        ],
    );
    let reads = api.route_count("userFillsByTime");
    let hold = api.hold_route("exchange:cancel");
    socket.close();
    socket.expect("cancelByCloid");
    let retry = api.expect_action("cancel");
    assert_eq!(retry["action"]["cancels"][0]["o"], 900);
    assert!(api.route_count("userFillsByTime") - reads < 4);
    drop(hold);
    // REST requests do not keep the recovery WebSocket alive.
    socket.expect("ping");
}

#[test]
fn recovery_resumes_after_repeated_prices_and_lost_modify_replies() {
    for case in ["unfilled", "partial", "full", "conflict", "wrong position"] {
        recover_repeated_prices(case);
    }
}

#[test]
fn invalidation_and_terminal_modifies_recover_together() {
    // The trade can block the initial noop or arrive on the fill read after it.
    recover_repeated_prices("parked before noop");
    recover_repeated_prices("parked after noop");
}

fn recover_repeated_prices(case: &str) {
    let lost = matches!(case, "parked before noop" | "parked after noop");
    let traded = case != "unfilled";
    let full = case == "full";
    let failure = matches!(case, "conflict" | "wrong position");
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut config = live_config(&socket, &api);
    config.mainnet = !lost;
    let mut venue = spawn(
        config,
        if failure {
            Duration::from_millis(300)
        } else {
            Duration::from_secs(2)
        },
    )
    .unwrap();
    api.expect_action("scheduleCancel");
    venue
        .submit(submit("a", Side::Buy, 60_000., 0.003))
        .unwrap();
    let first = socket.expect("order");
    let wire = &action(&first)["orders"][0]["c"];
    socket.send(reply(&first, json!([{"resting":{"oid":77}}])));
    wait_for_events(&mut venue, |ev| !ev.is_empty());
    for (old, new, price) in [
        ("a", "b", 60_001.),
        ("b", "c", 60_002.),
        ("c", "d", 60_001.),
        ("d", "e", 60_002.),
    ] {
        venue.replace(replace(old, new, price)).unwrap();
        socket.expect("batchModify");
    }
    let mut terminal = update(cloid(1), 77, "canceled", "0.003", "0.003")["data"][0].clone();
    terminal["order"]["cloid"] = wire.clone();
    api.reply("orderStatus:77", json!({"status":"order","order":terminal}));
    if lost {
        venue
            .submit(submit("lost", Side::Sell, 60_100., 0.003))
            .unwrap();
        socket.expect("order");
        api.reply(
            "exchange:noop",
            json!({"status":"ok","response":{"type":"default"}}),
        );
    }
    let mut history = Vec::new();
    for oid in (78..=81).rev() {
        for status in ["canceled", "open"] {
            let mut row = requote_row(oid, status);
            row["order"]["cloid"] = wire.clone();
            if traded && oid == 80 && status == "canceled" {
                row["order"]["sz"] = json!(if full { "0" } else { "0.002" });
                if full {
                    row["status"] = json!("filled");
                }
            }
            history.push(row);
        }
    }
    api.reply("historicalOrders", json!(history));
    if traded {
        let size = if full { "0.003" } else { "0.001" };
        let mut trade = fill_json(80, 91, "B", size, false);
        api.reply("userFillsByTime", json!([trade, trade]));
        if case == "parked before noop" {
            socket.send_and_flush(fills(vec![trade.clone()]));
        }
        if case == "conflict" {
            trade["fee"] = json!("0.1");
            socket.send(fills(vec![trade]));
        }
        if case != "wrong position" {
            api.reply(
                "clearinghouseState",
                json!({"assetPositions":[{"position":{"coin":"BTC","szi":size}}]}),
            );
        }
    }
    let checks = ["userFillsByTime", "openOrders", "clearinghouseState"];
    let before = checks.map(|route| api.route_count(route));
    socket.close();
    socket.expect("cancelByCloid");
    if failure {
        let error = wait_unhealthy(&mut venue);
        assert!(
            error.contains(if case == "conflict" {
                "inconsistent"
            } else {
                "position"
            }),
            "{error}"
        );
        assert!(
            !venue
                .poll()
                .iter()
                .any(|event| matches!(event, OrderEvent::GroupFill { .. }))
        );
        return;
    }
    api.expect_action("scheduleCancel");
    if case == "parked before noop" {
        assert!(api.route_count("historicalOrders") >= 2);
    } else {
        assert_eq!(api.route_count("historicalOrders"), 1);
    }
    assert_eq!(api.route_count("exchange:noop"), usize::from(lost));
    for (route, count) in checks.into_iter().zip(before) {
        assert!(api.route_count(route) > count, "missing {route}");
    }
    // Group events commit after the re-arm reply and final socket drain.
    let expected = 5 + usize::from(traded) + usize::from(lost);
    let recovered = wait_for_events(&mut venue, |events| events.len() >= expected);
    assert_eq!(recovered.len(), expected);
    if lost {
        assert!(
            recovered
                .iter()
                .any(|event| matches!(event, OrderEvent::Rejected {
            internal_order_id, reason: RejectReason::Reconnecting(_), ..
        } if internal_order_id.as_str() == "lost"))
        );
    }
    assert_eq!(
        recovered
            .iter()
            .filter(|event| matches!(event, OrderEvent::GroupFill { .. }))
            .count(),
        usize::from(traded)
    );
    // Submits during the final recovery drain can still be refused.
    for i in 0..4 {
        venue
            .submit(submit(&format!("fresh{i}"), Side::Buy, 59_998., 0.003))
            .unwrap();
        if socket
            .try_expect("order", Duration::from_millis(100))
            .is_some()
        {
            venue.check_health().unwrap();
            return;
        }
    }
    panic!("no fresh quote after recovery");
}

#[test]
fn unanswered_modify_with_empty_history_blocks_fresh_orders() {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(300)).unwrap();
    venue
        .submit(submit("parent", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let first = socket.expect("order");
    let wire = action(&first)["orders"][0]["c"].as_str().unwrap();
    socket.send(reply(&first, json!([{"resting":{"oid":77}}])));
    wait_for_events(&mut venue, |ev| !ev.is_empty());
    // Give the child a distinct submission time in milliseconds.
    thread::sleep(Duration::from_millis(5));
    venue.replace(replace("parent", "child", 60_001.)).unwrap();
    let modify = socket.expect("batchModify");
    assert_eq!(action(&modify)["modifies"][0]["order"]["c"], wire);
    let mut terminal = update(cloid(1), 77, "canceled", "0.003", "0.003")["data"][0].clone();
    terminal["order"]["cloid"] = json!(wire);
    api.reply("orderStatus", json!({"status":"order","order":terminal}));
    api.reply("historicalOrders", json!([]));
    socket.close();
    socket.expect("cancelByCloid");
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains(wire) && error.contains("child"), "{error}");
    let polls = api.route_count("historicalOrders");
    // 10, 20, 40, 80, then at most the remaining 150 ms.
    assert!((2..=6).contains(&polls), "{polls} history reads");
    let starts = api.fill_starts.lock().unwrap().clone();
    assert_eq!(starts.len(), polls);
    assert!(starts[1] > starts[0], "{starts:?}");
    assert!(starts[1..].iter().all(|&start| start == starts[1]));
    assert!(
        !venue
            .poll()
            .iter()
            .any(|e| matches!(e, OrderEvent::Rejected { .. }))
    );
    assert!(
        venue
            .submit(submit("fresh", Side::Buy, 59_999.0, 0.003))
            .is_err()
    );
}

/// Pause the REST sweep while the socket queues order updates. REST still
/// reports an empty book when the worker resumes.
fn hold_recovery_snapshot<'a>(socket: &MockSocket, api: &'a MockApi) -> RouteHold<'a> {
    api.expect_action("scheduleCancel");
    api.reply(
        "clearinghouseState",
        json!({"assetPositions":[{"position":{"coin":"BTC","szi":"0.001"}}]}),
    );
    let reads = api.route_count("openOrders");
    let hold = api.hold_route("openOrders");
    socket.close();
    socket.expect("cancelByCloid");
    let deadline = Instant::now() + Duration::from_secs(3);
    while api.route_count("openOrders") == reads {
        assert!(Instant::now() < deadline, "no recovery sweep");
        thread::sleep(Duration::from_millis(2));
    }
    hold
}

#[test]
fn recovery_reads_the_open_queued_after_the_last_cancel() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (venue, key) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    let hold = hold_recovery_snapshot(&socket, &api);
    socket.send(update(key, 77, "canceled", "0.003", "0.002"));
    socket.send(update(cloid(999), 900, "open", "0.003", "0.003"));
    thread::sleep(Duration::from_millis(100));
    drop(hold);
    // Do not skip past an early scheduleCancel by filtering for cancels.
    let first = api.actions.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(first["action"]["type"], "cancel");
    assert_eq!(first["action"]["cancels"][0]["o"], 900);
    drop(venue);
}

#[test]
fn recovery_retries_history_for_offsetting_untracked_fills() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, key) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    api.reply("userFillsByTime", json!("mock-429"));
    let hold = hold_recovery_snapshot(&socket, &api);
    let mut late = update(cloid(999), 900, "open", "0.003", "0.003");
    let rows = late["data"].as_array_mut().unwrap();
    rows.push(update(cloid(998), 901, "open", "0.003", "0.003")["data"][0].clone());
    rows[1]["order"]["side"] = json!("A");
    // Both untracked orders filled 0.001 before their remaining size was cancelled.
    let terminal = rows
        .iter()
        .cloned()
        .map(|mut row| {
            row["status"] = json!("canceled");
            row["order"]["sz"] = json!("0.002");
            json!({"status":"order", "order":row})
        })
        .collect();
    api.replies("orderStatus", terminal);
    rows.push(update(key, 77, "canceled", "0.003", "0.002")["data"][0].clone());
    let mut missed = [
        fill_json(900, 2, "B", "0.001", false),
        fill_json(901, 3, "A", "0.001", false),
    ];
    for fill in &mut missed {
        fill["time"] = json!(crate::worker::now_timestamp_ns() / 1_000_000);
    }
    api.reply("userFillsByTime", json!(missed));
    socket.send(late);
    thread::sleep(Duration::from_millis(100));
    drop(hold);
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("did not place"), "{error}");
    let starts = api.fill_starts.lock().unwrap().clone();
    assert_eq!(starts.len(), 2);
    assert_eq!(starts[0], starts[1]);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

#[test]
fn recovery_requires_fill_history_even_after_the_last_cancel() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, key) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(300));
    let terminal = update(key, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status":"order", "order":terminal}));
    api.reply("userFillsByTime", json!("mock-429"));
    let positions = api.route_count("clearinghouseState");
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("could not verify fill history"), "{error}");
    assert!(api.route_count("userFillsByTime") > 1);
    assert_eq!(api.route_count("clearinghouseState"), positions);
}

#[test]
fn recovery_applies_late_open_and_counts_a_repeated_fill_once() {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(3)).unwrap();
    api.expect_action("scheduleCancel");
    venue
        .submit(submit("prior", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let post = socket.expect("order");
    let wire = action(&post)["orders"][0]["c"].as_str().unwrap();
    let key = Cloid::from_str_radix(&wire[2..], 16).unwrap();
    socket.close();
    socket.expect("cancelByCloid");
    socket.send(update(key, 77, "open", "0.003", "0.003"));
    let accepted = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(accepted.as_slice(), [OrderEvent::Accepted { .. }]));
    let fill = fill_json(77, 1, "B", "0.001", false);
    socket.send(fills(vec![fill.clone()]));
    let filled = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(filled.as_slice(), [OrderEvent::Filled { .. }]));
    let reads = api.route_count("userFillsByTime");
    api.reply("userFillsByTime", json!([fill]));
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"position": {"coin": "BTC", "szi": "0.001"}}]}),
    );
    let terminal = update(key, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status":"order","order":terminal}));
    api.expect_action("scheduleCancel");
    assert!(api.route_count("userFillsByTime") > reads);
    assert!(matches!(
        venue.poll().as_slice(),
        [OrderEvent::Expired { .. }]
    ));
    assert!(venue.check_health().is_ok());
}

#[test]
fn a_failed_final_open_orders_read_blocks_recovery_after_terminal_status() {
    assert_invalid_final_snapshot(vec![]);
    assert_invalid_final_snapshot(vec![json!([{"oid": 900}])]);
}

fn assert_invalid_final_snapshot(replies: Vec<Value>) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, key) = trading_with_a_partial_fill(&socket, &api, Duration::from_millis(300));
    let status = update(key, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "userFillsByTime",
        json!([fill_json(77, 1, "B", "0.001", false)]),
    );
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"position": {"coin": "BTC", "szi": "0.001"}}]}),
    );
    api.replies("openOrders", replies);
    socket.close();
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("openOrders"), "{error}");
    assert!(
        venue
            .submit(submit("fresh", Side::Buy, 59_999.0, 0.003))
            .is_err()
    );
}

#[test]
fn restart_reconciles_a_late_order_after_shutdown_or_fatal_error() {
    for fatal in [false, true] {
        let socket = MockSocket::missing_order();
        let api = MockApi::start();
        let start = || spawn(live_config(&socket, &api), Duration::from_secs(2));
        let mut venue = start().unwrap();
        venue
            .submit(submit("sent", Side::Buy, 60_000.0, 0.001))
            .unwrap();
        let order = socket.expect("order");
        let wire = action(&order)["orders"][0]["c"].as_str().unwrap();
        if fatal {
            socket.send(json!({"channel":"error","data":"failure"}));
            wait_unhealthy(&mut venue);
        }
        drop(venue);
        assert_eq!(api.route_count("exchange:scheduleCancel"), 1);

        // The first snapshot after restart is empty. The previous order
        // appears only after the new session subscribes.
        let reads = api.route_count("openOrders");
        let positions = api.route_count("clearinghouseState");
        api.replies(
            "openOrders",
            vec![
                json!([]),
                json!([{"coin":"BTC","oid":900,"cloid":wire}]),
                json!([]),
            ],
        );
        api.reply(
            "clearinghouseState",
            json!({"assetPositions":[{"position":{"coin":"BTC","szi":"0.001"}}]}),
        );
        let mut restarted = start().unwrap();
        let cancel = api.expect_action("cancel");
        assert_eq!(cancel["action"]["cancels"], json!([{"a":1,"o":900}]));
        assert_eq!(api.route_count("openOrders"), reads + 3);
        assert_eq!(api.route_count("clearinghouseState"), positions + 1);
        // With no new trades, recovery must agree with the nonzero baseline.
        api.expect_action("scheduleCancel");
        socket.close();
        api.expect_action("scheduleCancel");
        assert!(restarted.check_health().is_ok());
        drop(restarted);
    }
}

#[test]
fn a_bad_open_order_does_not_strand_other_orders_during_shutdown() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
    api.reply(
        "openOrders",
        json!([
            {"coin":"BTC"}, {"coin":"ETH","oid":101}, {"coin":"BTC","oid":900}
        ]),
    );
    drop(venue);
    let sweep = api.expect_action("cancel");
    assert_eq!(sweep["action"]["cancels"], json!([{"a":1, "o":900}]));
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

#[test]
fn a_per_order_error_does_not_skip_later_cancel_batches_on_reconnect() {
    let socket = MockSocket::with_cancel_error(Some("rate limited"));
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(300)).unwrap();
    for i in 0..=MAX_BATCH_SIZE {
        venue
            .submit(submit(&format!("order{i}"), Side::Buy, 60_000.0, 0.001))
            .unwrap();
    }
    let mut sent = Vec::new();
    while sent.len() <= MAX_BATCH_SIZE {
        let post = socket.expect("order");
        for order in action(&post)["orders"].as_array().unwrap() {
            sent.push(order["c"].clone());
        }
    }
    socket.close();
    let first = socket.expect("cancelByCloid");
    let second = socket.expect("cancelByCloid");
    assert_eq!(
        action(&first)["cancels"].as_array().unwrap().len(),
        MAX_BATCH_SIZE
    );
    assert_eq!(action(&second)["cancels"][0]["cloid"], sent[MAX_BATCH_SIZE]);
    assert!(wait_unhealthy(&mut venue).contains("rate limited"));
}

#[test]
fn a_failed_flush_only_keeps_attempted_placements_and_modify_versions() {
    for writes in 0..=2 {
        let mut book = orders();
        resting(&mut book, "parent", 0.003, 77);
        book.replace(&replace("parent", "child", 60_001.), NOW)
            .unwrap();
        book.submit(&submit("new", Side::Buy, 60_000., 0.001), NOW)
            .unwrap();
        let batch = book.take_posts(NOW).unwrap();
        assert_eq!(batch.len(), 2);
        // Zero attempts models a signing failure. Otherwise the last
        // attempted post failed, and must be treated as possibly delivered.
        for post in &batch[..writes] {
            book.mark_sending(post.id);
        }
        let rejected = book.lose_connection(NOW);
        assert_eq!(rejected.len(), 2 - writes);
        assert!(rejected.iter().all(|event| matches!(
            event,
            OrderEvent::Rejected {
                reason: RejectReason::NotSent(_),
                ..
            }
        )));
        assert_eq!(
            book.open_orders(),
            vec![cloid(1), cloid(2), cloid(3)][..writes + 1]
        );
        assert_eq!(book.has_unresolved_transmission(), writes != 0);
    }
}

#[test]
fn startup_requires_a_fresh_empty_book_and_a_readable_position() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let start = || spawn(live_config(&socket, &api), Duration::from_secs(2));
    for invalid in [
        json!({"error":"unavailable"}),
        json!([{"coin":"BTC"}]),
        json!([{"coin":"BTC","oid":900}]),
    ] {
        api.replies("openOrders", vec![json!([]), invalid]);
        assert!(start().is_err());
    }
    assert_eq!(api.route_count("clearinghouseState"), 0);
    api.reply("openOrders", json!([]));
    api.replies("clearinghouseState", vec![]);
    assert!(start().is_err());
    assert_eq!(api.route_count("exchange:scheduleCancel"), 0);
}

#[test]
fn previous_session_open_after_startup_blocks_quotes_until_reconciled() {
    let socket = MockSocket::missing_order();
    let api = MockApi::start();
    let start = || spawn(live_config(&socket, &api), Duration::from_secs(3)).unwrap();
    let mut prior = start();
    prior
        .submit(submit("prior", Side::Buy, 60_000., 0.003))
        .unwrap();
    let post = socket.expect("order");
    let wire = action(&post)["orders"][0]["c"].as_str().unwrap();
    let key = Cloid::from_str_radix(&wire[2..], 16).unwrap();
    drop(prior);
    let mut venue = start();
    let reads = api.route_count("openOrders");
    let positions = api.route_count("clearinghouseState");
    // Even if REST does not list the order, the socket supplies its oid.
    socket.send(update(key, 77, "open", "0.003", "0.003"));
    let cancel = api.expect_action("cancel");
    assert_eq!(cancel["action"]["cancels"], json!([{"a":1,"o":77}]));
    venue
        .submit(submit("blocked", Side::Buy, 59_999., 0.003))
        .unwrap();
    let rejected = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(matches!(rejected.as_slice(), [OrderEvent::Rejected {
        internal_order_id, reason: RejectReason::Reconnecting(_), ..
    }] if internal_order_id.as_str() == "blocked"));
    assert!(
        socket
            .try_expect("order", Duration::from_millis(50))
            .is_none()
    );
    let canceled = update(key, 77, "canceled", "0.003", "0.003")["data"][0].clone();
    api.reply("orderStatus", json!({"status":"order","order":canceled}));
    api.expect_action("scheduleCancel");
    assert!(api.route_count("openOrders") > reads);
    assert!(api.route_count("clearinghouseState") > positions);
    assert!(venue.poll().is_empty());
    // A quote offered during the final drain can still be refused locally.
    let fresh = (0..4)
        .find_map(|i| {
            venue
                .submit(submit(&format!("fresh{i}"), Side::Buy, 59_998., 0.003))
                .unwrap();
            socket.try_expect("order", Duration::from_millis(100))
        })
        .expect("no new order after terminal status and account checks");
    assert_eq!(action(&fresh)["orders"][0]["p"], "59998");
    assert!(venue.check_health().is_ok());
}

#[test]
fn untracked_open_without_cloid_cannot_be_cleared_by_empty_snapshots() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_millis(300)).unwrap();
    let mut open = update(cloid(1), 905, "open", "0.003", "0.003");
    open["data"][0]["order"]["cloid"] = Value::Null;
    socket.send(open);
    let cancel = api.expect_action("cancel");
    assert_eq!(cancel["action"]["cancels"][0]["o"], 905);
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("untracked oid 905"), "{error}");
    assert!(
        venue
            .submit(submit("fresh", Side::Buy, 59_999., 0.003))
            .is_err()
    );
    drop(venue);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

#[test]
fn shutdown_disarms_only_after_confirming_the_book_is_empty() {
    for (confirmation, disarm) in [
        (json!([{"coin":"BTC","oid":77}]), false),
        (json!({"error":"read failed"}), false),
        (json!([]), true),
    ] {
        let socket = MockSocket::missing_order();
        let api = MockApi::start();
        let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(2));
        api.expect_action("scheduleCancel");
        let reads = api.route_count("openOrders");
        api.replies(
            "openOrders",
            vec![json!([{"coin":"BTC","oid":77}]), confirmation],
        );
        api.reply(
            "exchange:cancel",
            json!({"status":"ok","response":{"type":"cancel","data":{"statuses":[
                {"error":"Order was never placed, already canceled, or filled."}
            ]}}}),
        );
        drop(venue);
        assert_eq!(api.route_count("openOrders"), reads + 2);
        assert_eq!(api.route_count("exchange:cancel"), 1);
        assert_eq!(
            api.route_count("exchange:scheduleCancel"),
            if disarm { 2 } else { 1 }
        );
        if disarm {
            assert!(
                api.expect_action("scheduleCancel")["action"]
                    .get("time")
                    .is_none()
            );
        }
    }
}

#[test]
fn shutdown_checks_the_account_even_without_local_orders() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let venue = spawn(live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    api.reply("openOrders", json!([{"coin":"BTC","oid":77}]));
    drop(venue);
    assert_eq!(api.route_count("exchange:cancel"), 1);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

// Builder-deployed (HIP-3) dexes.

use super::{
    BuilderDexRefusal, PerpDexEntry, PerpMeta, SpotMeta, check_builder_dex_perp,
    check_builder_dex_perp_for_margin,
};
use std::collections::BTreeMap;

/// `perpDexs` as the venue lists it: the main dex first, as `null`.
fn perp_dexes() -> Vec<Option<PerpDexEntry>> {
    serde_json::from_value(json!([null, {"name": "xyz"}, {"name": "io"}])).unwrap()
}

fn builder_spot() -> SpotMeta {
    serde_json::from_value(json!({
        "universe": [{"name": "PURR/USDC", "tokens": [1, 0], "index": 0}],
        "tokens": [{"name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0},
                   {"name": "PURR", "szDecimals": 0, "weiDecimals": 5, "index": 1}],
    }))
    .unwrap()
}

/// The `xyz` dex's `meta`: `xyz:ANT` at index 2, then the perps the
/// startup checks refuse, each for one reason.
fn xyz_meta() -> Value {
    json!({"universe": [
        {"szDecimals": 3, "name": "xyz:TSLA", "maxLeverage": 10, "growthMode": "enabled"},
        {"szDecimals": 4, "name": "xyz:GOLD", "maxLeverage": 20, "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:ANT", "maxLeverage": 10, "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:BB", "maxLeverage": 10, "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:QNT", "maxLeverage": 10, "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:CVX", "maxLeverage": 10, "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:SKHY", "maxLeverage": 10, "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:SOXL", "maxLeverage": 10, "onlyIsolated": true,
         "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:OLD", "maxLeverage": 3, "marginMode": "strictIsolated",
         "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:NCR", "maxLeverage": 3, "marginMode": "noCross",
         "growthMode": "enabled"},
        {"szDecimals": 2, "name": "xyz:MSTR", "maxLeverage": 10},
        {"szDecimals": 2, "name": "xyz:SLOW", "maxLeverage": 10, "growthMode": "disabled"},
        {"szDecimals": 2, "name": "xyz:GONE", "maxLeverage": 10, "onlyIsolated": true,
         "isDelisted": true, "growthMode": "enabled"},
    ], "collateralToken": 0})
}

fn builder_perps() -> BTreeMap<String, PerpMeta> {
    let main = json!({"universe": [
        {"szDecimals": 4, "name": "ETH", "maxLeverage": 25},
        {"szDecimals": 5, "name": "BTC", "maxLeverage": 40},
        // The builder-dex checks are not the main dex's: this one trades.
        {"szDecimals": 0, "name": "BB", "maxLeverage": 5, "onlyIsolated": true},
    ], "collateralToken": 0});
    let io = json!({"universe": [
        {"szDecimals": 2, "name": "io:SKHX", "maxLeverage": 10},
        {"szDecimals": 2, "name": "io:ANTH", "maxLeverage": 10},
        {"szDecimals": 2, "name": "io:SNDK", "maxLeverage": 10},
        {"szDecimals": 2, "name": "io:NBIS", "maxLeverage": 10},
        {"szDecimals": 2, "name": "io:DRAM", "maxLeverage": 10},
        {"szDecimals": 3, "name": "io:NVDA", "maxLeverage": 10, "growthMode": "enabled"},
    ], "collateralToken": 0});
    // A dex `perpDexs` does not list, and one under the main dex's place.
    let abc = json!({"universe": [{"szDecimals": 2, "name": "abc:TSLA", "maxLeverage": 10}],
                     "collateralToken": 0});
    [("", main), ("xyz", xyz_meta()), ("io", io), ("abc", abc)]
        .into_iter()
        .map(|(dex, meta)| (dex.to_owned(), serde_json::from_value(meta).unwrap()))
        .collect()
}

/// A config for `coin` under the instrument ID its definition gives it.
fn coin_config(coin: &str) -> HyperliquidLiveConfig {
    let coins = [coin.to_owned()];
    let instrument = super::resolve(&coins, &builder_spot(), &builder_perps(), None)
        .map(|definitions| definitions[0].instrument.clone())
        .unwrap_or_else(|_| format!("HYPERLIQUID.{coin}"));
    HyperliquidLiveConfig {
        instrument: InstrumentId::from(instrument.as_str()),
        coin: coin.to_owned(),
        tick_size: 0.01,
        api_url: String::new(),
        websocket_url: String::new(),
        mainnet: true,
        private_key_hex: KEY.to_owned(),
        account: None,
        vault_address: None,
        leverage: Some(3),
        margin_mode: HyperliquidMarginMode::Cross,
        skip_dead_man_arm: false,
        dms_refusal_policy: None,
    }
}

fn listed(coin: &str, guards: HyperliquidListingGuards) -> Result<super::live::ListedPerp, String> {
    listed_under(coin, guards, HyperliquidMarginMode::Cross)
}

fn listed_under(
    coin: &str,
    guards: HyperliquidListingGuards,
    margin_mode: HyperliquidMarginMode,
) -> Result<super::live::ListedPerp, String> {
    let config = HyperliquidLiveConfig {
        margin_mode,
        ..coin_config(coin)
    };
    order_units(
        &config,
        guards,
        &builder_spot(),
        &builder_perps(),
        &perp_dexes(),
    )
}

/// Invariant 1: a builder-dex perp signs `100_000 + k * 10_000 + index`, `k`
/// its dex's place in `perpDexs`; a main-dex perp still signs its index.
#[test]
fn builder_dex_asset_ids_count_from_the_dexs_place_in_perp_dexs() {
    let guards = HyperliquidListingGuards::default();
    let ant = listed("xyz:ANT", guards).unwrap();
    assert_eq!(ant.units, OrderUnits::new(110_002, "xyz:ANT", 2));
    assert_eq!(ant.growth_mode, Some(true));
    let nvda = listed("io:NVDA", guards).unwrap();
    assert_eq!(nvda.units, OrderUnits::new(120_005, "io:NVDA", 3));
    let btc = listed("BTC", guards).unwrap();
    assert_eq!(btc.units, OrderUnits::new(1, "BTC", 5));
    assert_eq!(btc.growth_mode, None);
    assert_eq!(
        coin_config("xyz:ANT").instrument.as_str(),
        "HYPERLIQUID.XYZ.ANTUSDCP"
    );
    assert_eq!(
        coin_config("io:NVDA").instrument.as_str(),
        "HYPERLIQUID.IO.NVDAUSDCP"
    );
}

/// Invariant 1, on the wire: the order signs `a` = 110002, with the size
/// and price written to `xyz:ANT`'s 2 size decimals, and the signature
/// covers the asset ID.
#[test]
fn a_builder_dex_order_signs_its_asset_id_and_units() {
    let ant = InstrumentId::from("HYPERLIQUID.XYZ.ANTUSDCP");
    let signed = |asset: u32| {
        let mut orders = HyperliquidOrders::new(
            ant.clone(),
            OrderUnits::new(asset, "xyz:ANT", 2),
            HyperliquidSigner::new(KEY, true).unwrap(),
            ACCOUNT,
            NOW,
        );
        let mut request = submit("o1", Side::Buy, 123.45, 1.5);
        request.instrument = ant.clone();
        orders.submit(&request, NOW).unwrap();
        posts(&mut orders).remove(0)
    };
    let post = signed(110_002);
    let order = &action(&post)["orders"][0];
    assert_eq!(order["a"], 110_002);
    assert_eq!(order["p"], "123.45");
    assert_eq!(order["s"], "1.5");
    // The same order under the dex-local index signs differently.
    let local = signed(2);
    assert_eq!(action(&local)["orders"][0]["a"], 2);
    assert_eq!(
        post["request"]["payload"]["nonce"],
        local["request"]["payload"]["nonce"]
    );
    assert_ne!(
        post["request"]["payload"]["signature"],
        local["request"]["payload"]["signature"]
    );
    // Off `xyz:ANT`'s grid: three size decimals, five significant figures.
    let mut orders = HyperliquidOrders::new(
        ant.clone(),
        OrderUnits::new(110_002, "xyz:ANT", 2),
        HyperliquidSigner::new(KEY, true).unwrap(),
        ACCOUNT,
        NOW,
    );
    for (price, quantity) in [(123.45, 1.555), (123.456, 1.5)] {
        let mut request = submit("o2", Side::Buy, price, quantity);
        request.instrument = ant.clone();
        assert!(
            orders.submit(&request, NOW).is_err(),
            "{price} x {quantity}"
        );
    }
}

/// Invariant 2: each refused builder-dex perp is refused at startup, for its
/// own reason, before any order; the main dex is not checked.
#[test]
fn startup_refuses_builder_dex_perps_it_cannot_trade_safely() {
    let off = HyperliquidListingGuards::default();
    let growth = HyperliquidListingGuards {
        require_growth_mode: true,
    };
    let coin = |name: &str| name.to_owned();
    let cases = [
        (
            "xyz:BB",
            off,
            BuilderDexRefusal::TickerCollision {
                coin: coin("xyz:BB"),
            },
        ),
        (
            "xyz:QNT",
            off,
            BuilderDexRefusal::TickerCollision {
                coin: coin("xyz:QNT"),
            },
        ),
        (
            "xyz:CVX",
            off,
            BuilderDexRefusal::TickerCollision {
                coin: coin("xyz:CVX"),
            },
        ),
        (
            "xyz:SKHY",
            off,
            BuilderDexRefusal::TickerCollision {
                coin: coin("xyz:SKHY"),
            },
        ),
        (
            "io:ANTH",
            off,
            BuilderDexRefusal::NotOneToOne {
                coin: coin("io:ANTH"),
            },
        ),
        (
            "xyz:SOXL",
            off,
            BuilderDexRefusal::IsolatedOnly {
                coin: coin("xyz:SOXL"),
            },
        ),
        (
            "xyz:OLD",
            off,
            BuilderDexRefusal::NoCrossMargin {
                coin: coin("xyz:OLD"),
                margin_mode: coin("strictIsolated"),
            },
        ),
        (
            "xyz:NCR",
            off,
            BuilderDexRefusal::NoCrossMargin {
                coin: coin("xyz:NCR"),
                margin_mode: coin("noCross"),
            },
        ),
        (
            "xyz:MSTR",
            growth,
            BuilderDexRefusal::GrowthModeOff {
                coin: coin("xyz:MSTR"),
                growth_mode: None,
            },
        ),
        (
            "xyz:SLOW",
            growth,
            BuilderDexRefusal::GrowthModeOff {
                coin: coin("xyz:SLOW"),
                growth_mode: Some(coin("disabled")),
            },
        ),
        (
            "abc:TSLA",
            off,
            BuilderDexRefusal::UnknownDex { dex: coin("abc") },
        ),
    ];
    for (name, guards, refusal) in cases {
        let error = listed(name, guards).unwrap_err();
        assert_eq!(error, refusal.to_string(), "{name}");
    }
    // A name `perpDexs` puts where only the main dex may be.
    let misplaced: Vec<Option<PerpDexEntry>> =
        serde_json::from_value(json!([{"name": "xyz"}])).unwrap();
    let error = order_units(
        &coin_config("xyz:ANT"),
        off,
        &builder_spot(),
        &builder_perps(),
        &misplaced,
    )
    .unwrap_err();
    assert_eq!(
        error,
        BuilderDexRefusal::NotABuilderPosition {
            dex: coin("xyz"),
            position: 0
        }
        .to_string()
    );
    // What the checks let through.
    assert_eq!(listed("xyz:MSTR", off).unwrap().growth_mode, Some(false));
    assert_eq!(listed("xyz:ANT", growth).unwrap().units.asset, 110_002);
    assert_eq!(
        listed("BB", growth).unwrap().units,
        OrderUnits::new(2, "BB", 0)
    );
    // The checks read the asset alone.
    let soxl = &builder_perps()["xyz"].universe[7];
    assert_eq!(
        check_builder_dex_perp(soxl, false),
        Err(BuilderDexRefusal::IsolatedOnly {
            coin: coin("xyz:SOXL")
        })
    );
    assert!(!soxl.cross_margin());
}

/// A builder-dex perp starts with every dex-scoped request naming its dex:
/// `allMids`, `openOrders` and `clearinghouseState` for the main dex are
/// answered here as nothing startup can use, so any request that left the
/// dex out stops startup. Resting orders are cancelled, and leverage set,
/// under the builder-dex asset ID, which the first order signs too.
#[test]
fn a_builder_dex_perp_starts_with_every_request_for_its_dex() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("perpDexs", json!([null, {"name": "xyz"}, {"name": "io"}]));
    api.reply("meta@xyz", xyz_meta());
    api.reply(
        "allMids@xyz",
        json!({"xyz:ANT": "123.45", "xyz:TSLA": "250.1"}),
    );
    let resting = json!([{"coin": "xyz:ANT", "side": "B", "limitPx": "120.0", "sz": "1",
                          "oid": 9, "timestamp": 1, "origSz": "1"}]);
    api.replies("openOrders@xyz", vec![resting, json!([])]);
    api.reply(
        "clearinghouseState@xyz",
        json!({"assetPositions": [{"position": {"coin": "xyz:ANT", "szi": "0.5"}}]}),
    );
    api.reply("openOrders", json!("the main dex's"));
    api.reply("clearinghouseState", json!("the main dex's"));

    let mut config = live_config(&socket, &api);
    config.coin = "xyz:ANT".to_owned();
    config.instrument = InstrumentId::from("HYPERLIQUID.XYZ.ANTUSDCP");
    config.tick_size = 0.01;
    // Under required growth mode, a perp not in it never starts.
    let mut mstr = config.clone();
    mstr.coin = "xyz:MSTR".to_owned();
    mstr.instrument = InstrumentId::from("HYPERLIQUID.XYZ.MSTRUSDCP");
    let error = spawn_live_venue_with_guards(
        mstr,
        HyperliquidListingGuards {
            require_growth_mode: true,
        },
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits::default(),
    )
    .err()
    .unwrap()
    .to_string();
    assert!(error.contains("require_growth_mode"), "{error}");

    let mut venue = spawn(config, Duration::from_secs(1)).unwrap();
    let cancel = api.expect_action("cancel");
    assert_eq!(cancel["action"]["cancels"], json!([{"a": 110_002, "o": 9}]));
    let leverage = api.expect_action("updateLeverage");
    assert_eq!(
        leverage["action"],
        json!({"type": "updateLeverage", "asset": 110_002, "isCross": true, "leverage": 5})
    );
    let mut request = submit("o1", Side::Sell, 124.0, 0.5);
    request.instrument = InstrumentId::from("HYPERLIQUID.XYZ.ANTUSDCP");
    request.reduce_only = true;
    venue.submit(request).unwrap();
    let post = socket.expect("order");
    assert_eq!(action(&post)["orders"][0]["a"], 110_002);
    assert_eq!(action(&post)["orders"][0]["s"], "0.5");
    assert_eq!(action(&post)["orders"][0]["r"], true);
}

/// A HIP-4 outcome holds shares, not a position: a reduce-only order is
/// refused here, and the ordinary order after it is the first the venue sees.
#[test]
fn a_reduce_only_outcome_order_is_refused_before_it_is_signed() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("outcomeMeta", hip4_outcome_meta());
    api.reply(
        "spotClearinghouseState",
        json!({"balances": [{"coin": "USDC", "total": "1000"}, {"coin": "+713380", "total": "10"}]}),
    );
    let config = hip4_live_config(&socket, &api);
    let outcome = config.instrument.clone();
    let order = |id: &str, quantity, reduce_only| SubmitOrderRequest {
        instrument: outcome.clone(),
        reduce_only,
        ..submit(id, Side::Sell, 0.52, quantity)
    };
    let mut venue = spawn(config, Duration::from_secs(1)).unwrap();
    venue.submit(order("reduce", 3.0, true)).unwrap();
    venue.submit(order("plain", 4.0, false)).unwrap();
    let post = socket.expect("order");
    let sent = action(&post)["orders"].as_array().unwrap().clone();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["s"], "4");
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidOrder(text), .. }]
                if internal_order_id.as_str() == "reduce"
                    && text.starts_with("reduce_only unsupported on venue")
        ),
        "{events:?}"
    );

    // The order state refuses one too, whatever let it through.
    let mut orders = HyperliquidOrders::new(
        outcome.clone(),
        OrderUnits::new_outcome(100_713_380, "#713380"),
        HyperliquidSigner::new(KEY, true).unwrap(),
        ACCOUNT,
        NOW,
    );
    let refused = |result: Result<(), RejectReason>| {
        assert!(
            matches!(&result, Err(RejectReason::InvalidOrder(text)) if text.contains("needs a perp")),
            "{result:?}"
        );
    };
    refused(orders.submit(&order("reduce", 3.0, true), NOW));
    assert!(!orders.has_queued());
    orders.submit(&order("o1", 3.0, false), NOW).unwrap();
    assert_eq!(posts(&mut orders).len(), 1);
    refused(orders.replace(
        &ReplaceOrderRequest {
            cancel: cancel("o1", Side::Sell),
            submit: order("o2", 3.0, true),
        },
        NOW,
    ));
    assert!(!orders.has_queued());
    // The refused modify left its parent as it was.
    assert_eq!(
        orders.cancel(&cancel("o1", Side::Sell)),
        CancelAction::Queued
    );
}

/// On main-dex and builder-dex perps, each order says whether it may only
/// reduce the position, whatever its time in force and its batch.
#[test]
fn a_perp_order_carries_its_own_reduce_only_flag() {
    for (name, units) in [
        ("HYPERLIQUID.BTCUSDCP", OrderUnits::new(0, "BTC", 5)),
        (
            "HYPERLIQUID.XYZ.ANTUSDCP",
            OrderUnits::new(110_002, "xyz:ANT", 2),
        ),
        (
            "HYPERLIQUID.XYZ.TSLAUSDCP",
            OrderUnits::new(110_000, "xyz:TSLA", 3),
        ),
    ] {
        let asset = units.asset;
        let mut orders = HyperliquidOrders::new(
            InstrumentId::from(name),
            units,
            HyperliquidSigner::new(KEY, true).unwrap(),
            ACCOUNT,
            NOW,
        );
        let order = |id: &str, tif: &str, reduce_only| SubmitOrderRequest {
            instrument: InstrumentId::from(name),
            order_type: if tif == "Ioc" {
                OrderType::Ioc
            } else {
                OrderType::Limit
            },
            time_in_force: if tif == "Ioc" {
                TimeInForce::Ioc
            } else {
                TimeInForce::Gtc
            },
            post_only: tif == "Alo",
            reduce_only,
            ..submit(id, Side::Sell, 120.0, 1.0)
        };
        let tifs = ["Alo", "Gtc", "Ioc"];
        for tif in tifs {
            for reduce_only in [true, false] {
                let id = format!("{tif}-{reduce_only}");
                orders.submit(&order(&id, tif, reduce_only), NOW).unwrap();
            }
        }
        let posts = posts(&mut orders);
        assert_eq!(posts.len(), tifs.len(), "{name}");
        for (n, (post, tif)) in posts.iter().zip(tifs).enumerate() {
            let wire = |n, reduce_only: bool| {
                json!({"a": asset, "b": false, "p": "120", "s": "1", "r": reduce_only,
                       "t": {"limit": {"tif": tif}}, "c": cloid_text(cloid(n))})
            };
            let first = 2 * n as u64 + 1;
            assert_eq!(
                action(post)["orders"],
                json!([wire(first, true), wire(first + 1, false)]),
                "{name}"
            );
        }
    }
}

/// A `batchModify` entry is a whole new order, so it carries the new order's
/// flag, whatever the old order's, also when modifies are pipelined.
#[test]
fn a_modify_carries_the_new_orders_reduce_only_flag() {
    for flags in [
        [true, true, true],
        [true, false, true],
        [false, true, false],
        [false, false, false],
    ] {
        let mut orders = orders();
        let mut request = submit("o1", Side::Buy, 60_000.0, 0.003);
        request.reduce_only = flags[0];
        orders.submit(&request, NOW).unwrap();
        let place = posts(&mut orders).remove(0);
        assert_eq!(action(&place)["orders"][0]["r"], flags[0], "{flags:?}");
        events(
            &mut orders,
            reply(&place, json!([{"resting": {"oid": 77}}])),
        );
        for (old, new, reduce_only) in [("o1", "o2", flags[1]), ("o2", "o3", flags[2])] {
            let mut modify = replace(old, new, 60_001.0);
            modify.submit.reduce_only = reduce_only;
            orders.replace(&modify, NOW).unwrap();
            let post = posts(&mut orders).remove(0);
            assert_eq!(action(&post)["type"], "batchModify");
            let entry = &action(&post)["modifies"][0];
            assert_eq!(entry["order"]["r"], reduce_only, "{flags:?} {new}");
        }
    }
}

// Isolated margin, and subaccounts and vaults (`vault_address`).

/// Isolated margin opens the builder-dex perps that take no cross margin,
/// and no other: what refuses a perp for another reason still does.
#[test]
fn isolated_margin_admits_the_perps_that_take_no_cross_margin() {
    use HyperliquidMarginMode::{Cross, Isolated};
    let off = HyperliquidListingGuards::default();
    let growth = HyperliquidListingGuards {
        require_growth_mode: true,
    };
    // `onlyIsolated`, `strictIsolated`, `noCross`.
    for (coin, asset) in [
        ("xyz:SOXL", 110_007),
        ("xyz:OLD", 110_008),
        ("xyz:NCR", 110_009),
    ] {
        for guards in [off, growth] {
            let error = listed_under(coin, guards, Cross).unwrap_err();
            assert!(error.contains("margin_mode is cross"), "{coin}: {error}");
            let listed = listed_under(coin, guards, Isolated).unwrap();
            assert_eq!(listed.units, OrderUnits::new(asset, coin, 2));
        }
    }
    // A perp that takes either, on a builder dex or the main one.
    for coin in ["xyz:ANT", "io:NVDA", "BTC", "BB"] {
        assert_eq!(
            listed_under(coin, growth, Isolated).unwrap().units,
            listed_under(coin, growth, Cross).unwrap().units,
        );
    }
    let coin = |name: &str| name.to_owned();
    for (name, guards, refusal) in [
        (
            "xyz:BB",
            off,
            BuilderDexRefusal::TickerCollision {
                coin: coin("xyz:BB"),
            },
        ),
        (
            "xyz:SKHY",
            off,
            BuilderDexRefusal::TickerCollision {
                coin: coin("xyz:SKHY"),
            },
        ),
        (
            "io:ANTH",
            off,
            BuilderDexRefusal::NotOneToOne {
                coin: coin("io:ANTH"),
            },
        ),
        (
            "xyz:MSTR",
            growth,
            BuilderDexRefusal::GrowthModeOff {
                coin: coin("xyz:MSTR"),
                growth_mode: None,
            },
        ),
        (
            "xyz:SLOW",
            growth,
            BuilderDexRefusal::GrowthModeOff {
                coin: coin("xyz:SLOW"),
                growth_mode: Some(coin("disabled")),
            },
        ),
        (
            "abc:TSLA",
            off,
            BuilderDexRefusal::UnknownDex { dex: coin("abc") },
        ),
    ] {
        let error = listed_under(name, guards, Isolated).unwrap_err();
        assert_eq!(error, refusal.to_string(), "{name}");
    }
    let error = listed_under("xyz:GONE", off, Isolated).unwrap_err();
    assert!(error.contains("is delisted"), "{error}");
    let config = HyperliquidLiveConfig {
        leverage: Some(4),
        margin_mode: Isolated,
        ..coin_config("xyz:OLD")
    };
    let error = order_units(
        &config,
        off,
        &builder_spot(),
        &builder_perps(),
        &perp_dexes(),
    )
    .unwrap_err();
    assert!(error.contains("3x maximum"), "{error}");

    // The check without a margin mode is the one for cross.
    for asset in &builder_perps()["xyz"].universe {
        for require_growth_mode in [false, true] {
            assert_eq!(
                check_builder_dex_perp(asset, require_growth_mode),
                check_builder_dex_perp_for_margin(asset, require_growth_mode, Cross),
            );
        }
        assert_eq!(asset.supports_margin_mode(Cross), asset.cross_margin());
        assert!(asset.supports_margin_mode(Isolated));
    }
}

/// Startup sets isolated margin with the leverage, before any order, on a
/// perp that takes no other and on one that does.
#[test]
fn an_isolated_session_sets_isolated_leverage() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("perpDexs", json!([null, {"name": "xyz"}, {"name": "io"}]));
    api.reply("meta@xyz", xyz_meta());
    api.reply("allMids@xyz", json!({"xyz:SOXL": "45.67"}));
    api.reply("openOrders@xyz", json!([]));
    api.reply("clearinghouseState@xyz", json!({"assetPositions": []}));
    let mut config = live_config(&socket, &api);
    config.coin = "xyz:SOXL".to_owned();
    config.instrument = InstrumentId::from("HYPERLIQUID.XYZ.SOXLUSDCP");
    config.tick_size = 0.01;
    let error = spawn(config.clone(), Duration::from_secs(1)).err().unwrap();
    assert!(
        error.message().contains("onlyIsolated"),
        "{}",
        error.message()
    );
    assert_eq!(api.route_count("exchange:updateLeverage"), 0);

    config.margin_mode = HyperliquidMarginMode::Isolated;
    let mut venue = spawn(config, Duration::from_secs(1)).unwrap();
    assert_eq!(
        api.expect_action("updateLeverage")["action"],
        json!({"type": "updateLeverage", "asset": 110_007, "isCross": false, "leverage": 5})
    );
    let mut request = submit("o1", Side::Buy, 45.5, 1.0);
    request.instrument = InstrumentId::from("HYPERLIQUID.XYZ.SOXLUSDCP");
    venue.submit(request).unwrap();
    assert_eq!(action(&socket.expect("order"))["orders"][0]["a"], 110_007);
    drop(venue);

    let socket = MockSocket::start();
    let mut config = live_config(&socket, &api);
    config.margin_mode = HyperliquidMarginMode::Isolated;
    let _venue = spawn(config, Duration::from_secs(1)).unwrap();
    assert_eq!(
        api.expect_action("updateLeverage")["action"],
        json!({"type": "updateLeverage", "asset": 1, "isCross": false, "leverage": 5})
    );
}

/// A HIP-4 outcome is fully collateralized: isolated margin is a config
/// error, refused before anything is signed.
#[test]
fn a_hip4_outcome_refuses_isolated_margin() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("outcomeMeta", hip4_outcome_meta());
    let mut config = hip4_live_config(&socket, &api);
    config.margin_mode = HyperliquidMarginMode::Isolated;
    let error = spawn(config, Duration::from_secs(1)).err().unwrap();
    assert!(
        error.message().contains("takes no isolated margin"),
        "{}",
        error.message()
    );
    assert!(api.actions.try_recv().is_err());
}

/// The account `KEY` is an API wallet of, and a subaccount of that account.
const MASTER: &str = "0x00000000000000000000000000000000000000aa";
const SUBACCOUNT: &str = "0xabcdef0123456789abcdef0123456789abcdef01";

/// Trade the subaccount, named in mixed case as wallets show an address.
fn subaccount_config(socket: &MockSocket, api: &MockApi) -> HyperliquidLiveConfig {
    HyperliquidLiveConfig {
        account: Some(MASTER.to_owned()),
        vault_address: Some("0xABCDEF0123456789abcdef0123456789ABCDEF01".to_owned()),
        ..live_config(socket, api)
    }
}

/// `value` with the keys of each map back in the order they were signed in,
/// which parsing the request lost.
fn in_signed_order(value: &Value) -> super::wire::Wire {
    use super::wire::Wire;
    const KEYS: [&str; 23] = [
        "type", "asset", "isCross", "leverage", "time", "orders", "cancels", "modifies",
        "grouping", "oid", "order", "a", "b", "p", "s", "r", "t", "o", "c", "cloid", "limit",
        "tif", "f",
    ];
    match value {
        Value::Null => Wire::Nil,
        Value::Bool(value) => Wire::Bool(*value),
        Value::Number(value) => Wire::UInt(value.as_u64().unwrap()),
        Value::String(value) => Wire::str(value.as_str()),
        Value::Array(items) => Wire::Array(items.iter().map(in_signed_order).collect()),
        Value::Object(map) => {
            let entries: Vec<_> = KEYS
                .iter()
                .filter_map(|key| map.get(*key).map(|value| (*key, in_signed_order(value))))
                .collect();
            assert_eq!(
                entries.len(),
                map.len(),
                "a key this does not order: {value}"
            );
            Wire::Map(entries)
        }
    }
}

/// Check a request as the exchange does: hash what it carries, its
/// `vaultAddress` included, and recover the address that signed it, which
/// must be `KEY`'s. The address must be the subaccount's.
fn assert_signed_for_the_subaccount(request: &Value) {
    use crate::evm::abi::keccak_signature;
    use crate::evm::eip712::{Eip712Domain, struct_hash, typed_data_digest};
    use crate::evm::hex::{address_hex, parse_address, parse_hash32};
    use secp256k1::ecdsa::{RecoverableSignature, RecoveryId};
    use secp256k1::{Message, SECP256K1};
    use sha3::{Digest, Keccak256};

    assert_eq!(request["vaultAddress"], SUBACCOUNT, "{request}");
    let vault = parse_address(request["vaultAddress"].as_str().unwrap()).unwrap();
    let connection_id = super::signing::action_hash(
        &in_signed_order(&request["action"]),
        request["nonce"].as_u64().unwrap(),
        Some(&vault),
        request["expiresAfter"].as_u64(),
    );
    let domain = Eip712Domain {
        name: "Exchange".to_owned(),
        version: "1".to_owned(),
        chain_id: 1337,
        verifying_contract: [0; 20],
    };
    let agent = struct_hash(
        "Agent(string source,bytes32 connectionId)",
        &[keccak_signature("a"), connection_id],
    );
    let digest = typed_data_digest(&domain.separator(), &agent);
    let signature = &request["signature"];
    let word = |field: &str| parse_hash32(signature[field].as_str().unwrap()).unwrap();
    let recovery_id = RecoveryId::try_from(signature["v"].as_i64().unwrap() as i32 - 27).unwrap();
    let signature =
        RecoverableSignature::from_compact(&[word("r"), word("s")].concat(), recovery_id).unwrap();
    let key = SECP256K1
        .recover_ecdsa(Message::from_digest(digest), &signature)
        .unwrap();
    let hash = Keccak256::digest(&key.serialize_uncompressed()[1..]);
    let signer: [u8; 20] = hash[12..].try_into().unwrap();
    assert_eq!(address_hex(&signer), ACCOUNT, "{request}");
}

/// A session for a subaccount: every action, over REST and the socket alike,
/// is signed for it by the master's API wallet, and every subscription and
/// account read names it, also when a lost connection is recovered.
#[test]
fn a_subaccount_session_signs_for_it_and_reads_only_it() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let rests = json!([{"coin": "BTC", "side": "B", "limitPx": "59000.0", "sz": "0.01",
                        "oid": 9, "timestamp": 1, "origSz": "0.01"}]);
    api.replies("openOrders", vec![rests, json!([])]);
    let (mut venue, o1) = trading_under(
        subaccount_config(&socket, &api),
        &socket,
        Duration::from_secs(5),
    );

    // Lose the connection with the rest of `o1` open; it is cancelled.
    let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
    api.reply("orderStatus", json!({"status": "order", "order": status}));
    api.reply(
        "userFillsByTime",
        json!([fill_json(77, 1, "B", "0.001", false)]),
    );
    api.reply(
        "clearinghouseState",
        json!({"assetPositions": [{"type": "oneWay", "position": {"coin": "BTC", "szi": "0.001"}}]}),
    );
    socket.close();
    for kind in ["orderUpdates", "userFills"] {
        assert_eq!(socket.expect(kind)["subscription"]["user"], SUBACCOUNT);
    }
    assert_signed_for_the_subaccount(&socket.expect("cancelByCloid")["request"]["payload"]);
    wait_for_events(&mut venue, |events| {
        events
            .iter()
            .any(|event| matches!(event, OrderEvent::Expired { .. }))
    });
    // Startup armed the dead-man switch, and recovery arms it again.
    let deadline = Instant::now() + Duration::from_secs(5);
    while api.route_count("exchange:scheduleCancel") < 2 {
        assert!(
            Instant::now() < deadline,
            "recovery did not re-arm the dead-man switch"
        );
        thread::sleep(Duration::from_millis(2));
    }
    drop(venue);

    let actions: Vec<Value> = api.actions.try_iter().collect();
    let kinds: BTreeSet<&str> = actions
        .iter()
        .map(|request| request["action"]["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        BTreeSet::from(["cancel", "scheduleCancel", "updateLeverage"])
    );
    actions.iter().for_each(assert_signed_for_the_subaccount);

    let users = api.users.lock().unwrap().clone();
    let read_for = |user: &str| -> BTreeSet<String> {
        users
            .iter()
            .filter(|(_, named)| named == user)
            .map(|(route, _)| route.clone())
            .collect()
    };
    assert_eq!(read_for(SUBACCOUNT).len(), users.len(), "{users:?}");
    for route in [
        "openOrders",
        "clearinghouseState",
        "userRateLimit",
        "orderStatus",
        "userFillsByTime",
    ] {
        assert!(read_for(SUBACCOUNT).contains(route), "{route} was not read");
    }
}

/// Each kind of socket post is signed for the subaccount, and the heartbeat's
/// `scheduleCancel` is too.
#[test]
fn a_subaccounts_orders_modifies_cancels_and_heartbeats_are_signed_for_it() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn_live_venue_with_heartbeat(
        subaccount_config(&socket, &api),
        HyperliquidSigner::new(KEY, true).unwrap(),
        RecoveryLimits::default(),
        Duration::from_millis(200),
    )
    .unwrap();
    for kind in ["orderUpdates", "userFills"] {
        assert_eq!(socket.expect(kind)["subscription"]["user"], SUBACCOUNT);
    }
    // Startup's, then the first heartbeat's.
    for _ in 0..2 {
        assert_signed_for_the_subaccount(&api.expect_action("scheduleCancel"));
    }
    let accepted = |venue: &mut crate::worker::WorkerVenue, id: &str| {
        wait_for_events(venue, |events| {
            events.iter().any(|event| {
                matches!(event, OrderEvent::Accepted { .. })
                    && event.internal_order_id().as_str() == id
            })
        });
    };
    venue
        .submit(submit("o1", Side::Buy, 60_000.0, 0.003))
        .unwrap();
    let order = socket.expect("order");
    assert_signed_for_the_subaccount(&order["request"]["payload"]);
    socket.send(reply(&order, json!([{"resting": {"oid": 77}}])));
    accepted(&mut venue, "o1");
    venue.replace(replace("o1", "o2", 60_001.0)).unwrap();
    let modify = socket.expect("batchModify");
    assert_signed_for_the_subaccount(&modify["request"]["payload"]);
    socket.send(reply(&modify, json!([{"resting": {"oid": 78}}])));
    accepted(&mut venue, "o2");
    venue.cancel(cancel("o2", Side::Buy)).unwrap();
    let cancel = socket.expect("cancelByCloid");
    assert_signed_for_the_subaccount(&cancel["request"]["payload"]);
}

/// The liquidation that stops the venue is the subaccount's: a fill against
/// the master account's is a fill like any other.
#[test]
fn a_subaccount_session_stops_on_its_own_liquidation() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, _) = trading_under(
        subaccount_config(&socket, &api),
        &socket,
        Duration::from_secs(1),
    );
    let liquidation = |tid: u64, user: &str| {
        let mut fill = fill_json(77, tid, "B", "0.001", false);
        fill["liquidation"] = json!({"liquidatedUser": user, "markPx": "1", "method": "market"});
        json!({"channel": "userFills", "data": {"user": SUBACCOUNT, "fills": [fill]}})
    };
    socket.send(liquidation(2, MASTER));
    let filled = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(filled.as_slice(), [OrderEvent::Filled { .. }]),
        "{filled:?}"
    );
    assert!(venue.check_health().is_ok());
    socket.send(liquidation(3, SUBACCOUNT));
    let error = wait_unhealthy(&mut venue);
    assert!(error.contains("liquidated the account"), "{error}");
}

/// A refused dead-man switch is remembered for the subaccount, not for the
/// master account its key also signs for.
#[test]
fn a_subaccounts_dead_man_switch_refusal_is_its_own() {
    let subaccount = format!("0x{:040x}", 0x5b);
    let attempts = |account: &str, vault_address: Option<&str>| {
        let socket = MockSocket::start();
        let api = MockApi::start();
        api.reply(
            "exchange:scheduleCancel",
            json!({"status": "err", "response": "Too many cumulative requests"}),
        );
        let mut config = warn_config(&socket, &api);
        config.account = Some(account.to_owned());
        config.vault_address = vault_address.map(str::to_owned);
        drop(spawn(config, Duration::from_secs(1)).unwrap());
        api.route_count("exchange:scheduleCancel")
    };
    let master = format!("0x{:040x}", 0x5a);
    assert_eq!(attempts(&master, Some(&subaccount)), 1);
    assert_eq!(attempts(&master, Some(&subaccount)), 0);
    assert_eq!(attempts(&master, None), 1);
}

/// A `vault_address` that is no address stops startup before any request.
#[test]
fn a_bad_vault_address_is_refused_before_any_request() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    for vault_address in [
        "",
        "abcdef0123456789abcdef0123456789abcdef01",
        "0xabcdef",
        "0x0000000000000000000000000000000000000000",
    ] {
        let mut config = live_config(&socket, &api);
        config.vault_address = Some(vault_address.to_owned());
        let error = spawn(config, Duration::from_secs(1)).err().unwrap();
        assert!(
            error
                .message()
                .contains("invalid Hyperliquid vault_address"),
            "{vault_address:?}: {}",
            error.message()
        );
    }
    assert!(api.route_counts.lock().unwrap().is_empty());
}

// Order priority fees (`priority_fee_rate`).

/// An order as sent `Alo`, `Gtc` or `Ioc`, offering `rate`.
fn paying(id: &str, tif: &str, rate: Option<u64>) -> SubmitOrderRequest {
    let ioc = tif == "Ioc";
    SubmitOrderRequest {
        order_type: if ioc {
            OrderType::Ioc
        } else {
            OrderType::Limit
        },
        time_in_force: if ioc {
            TimeInForce::Ioc
        } else {
            TimeInForce::Gtc
        },
        post_only: tif == "Alo",
        priority_fee_rate: rate,
        ..submit(id, Side::Buy, 60_000.0, 0.003)
    }
}

/// Each post's time in force, grouping and cloids.
fn placements(posts: &[Value]) -> Vec<(String, Value, Vec<String>)> {
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    posts
        .iter()
        .map(|post| {
            let action = action(post);
            assert_eq!(action["type"], "order");
            let orders = action["orders"].as_array().unwrap();
            let tif = &orders[0]["t"]["limit"]["tif"];
            assert!(
                orders
                    .iter()
                    .all(|order| order["t"]["limit"]["tif"] == *tif)
            );
            let cloids = orders.iter().map(|order| text(&order["c"])).collect();
            (text(tif), action["grouping"].clone(), cloids)
        })
        .collect()
}

fn cloids(sequences: impl IntoIterator<Item = u64>) -> Vec<String> {
    sequences
        .into_iter()
        .map(|n| cloid_text(cloid(n)))
        .collect()
}

/// The whole request the adapter posts for an order that pays a priority fee,
/// signature included, is the one Hyperliquid's own SDK sends for it.
#[test]
fn a_priority_fee_order_is_posted_as_the_hyperliquid_sdk_posts_it() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../tests/vectors/hyperliquid_priority_fees.json"
    ))
    .unwrap();
    let mut matched = 0;
    for vector in vectors["actions"].as_array().unwrap() {
        // Signing with `expiresAfter` has vectors of its own in `signing`.
        if !vector["expires_after"].is_null() {
            continue;
        }
        let name = vector["name"].as_str().unwrap();
        let vault = vector["vault_address"]
            .as_str()
            .map(|vault| parse_vault_address(vault).unwrap());
        let mut orders = HyperliquidOrders::new(
            instrument(),
            OrderUnits::new(0, "BTC", 5),
            HyperliquidSigner::new(KEY, true).unwrap().with_vault(vault),
            ACCOUNT,
            NOW,
        );
        for (n, order) in vector["orders"].as_array().unwrap().iter().enumerate() {
            let number = |key: &str| order[key].as_str().unwrap().parse::<f64>().unwrap();
            let request = SubmitOrderRequest {
                side: if order["b"] == true {
                    Side::Buy
                } else {
                    Side::Sell
                },
                price: number("p"),
                quantity: number("s"),
                reduce_only: order["r"].as_bool().unwrap(),
                ..paying(
                    &format!("o{n}"),
                    order["t"]["limit"]["tif"].as_str().unwrap(),
                    vector["priority_fee_rate"].as_u64(),
                )
            };
            orders.submit(&request, NOW).unwrap();
        }
        let posts = orders.take_posts(NOW).unwrap();
        assert_eq!(posts.len(), 1, "{name}");
        // The adapter bounds a placement's life, which the vectors do not. The
        // posted action, signed without a bound, is the SDK's request to the
        // byte, and signed with one it is the post.
        let posted: Value = serde_json::from_str(&posts[0].text).unwrap();
        let action = in_signed_order(&posted["request"]["payload"]["action"]);
        let request = |expires| {
            let mut signer = HyperliquidSigner::new(KEY, true).unwrap().with_vault(vault);
            let signed = signer.sign_fresh(action.clone(), NOW / 1_000_000, expires);
            let mut text = String::new();
            signed.unwrap().write_payload_json(&mut text);
            text
        };
        assert_eq!(
            request(None),
            vector["mainnet_request"].as_str().unwrap(),
            "{name}"
        );
        assert_eq!(
            posts[0].text,
            format!(
                r#"{{"method":"post","id":1,"request":{{"type":"action","payload":{}}}}}"#,
                request(Some(NOW / 1_000_000 + 10_000))
            ),
            "{name}"
        );
        matched += 1;
    }
    assert_eq!(matched, 5);
}

/// An action has one grouping for all its orders, so orders queued together
/// share one only at the same time in force and rate, and a rate of zero is
/// none. Within a time in force the rate queued first goes first.
#[test]
fn orders_paying_different_priority_fees_go_in_different_actions() {
    let mut orders = orders();
    for (n, (tif, rate)) in [
        ("Ioc", Some(80_000)),
        ("Ioc", None),
        ("Alo", Some(12_345)),
        ("Ioc", Some(10_000)),
        ("Gtc", None),
        ("Ioc", Some(80_000)),
        ("Alo", None),
        ("Ioc", Some(0)),
        ("Alo", Some(12_345)),
        ("Gtc", Some(0)),
    ]
    .into_iter()
    .enumerate()
    {
        orders
            .submit(&paying(&format!("o{n}"), tif, rate), NOW)
            .unwrap();
    }
    let posts = posts(&mut orders);
    let want = [
        ("Alo", json!({"p": 12_345}), cloids([3, 9])),
        ("Alo", json!("na"), cloids([7])),
        ("Gtc", json!("na"), cloids([5, 10])),
        ("Ioc", json!({"p": 80_000}), cloids([1, 6])),
        ("Ioc", json!("na"), cloids([2, 8])),
        ("Ioc", json!({"p": 10_000}), cloids([4])),
    ]
    .map(|(tif, grouping, cloids)| (tif.to_owned(), grouping, cloids));
    assert_eq!(placements(&posts), want);
    assert!(!orders.has_queued());
}

/// Whatever rates are queued, and however few posts may be in flight, every
/// order goes out exactly once, in actions of at most [`MAX_BATCH_SIZE`] that
/// each pay one rate; what does not fit waits.
#[test]
fn priority_fees_keep_to_the_batch_and_in_flight_limits() {
    for free in [1, 2, 3, MAX_POSTS_IN_FLIGHT] {
        let mut orders = orders();
        let mut fillers = Vec::new();
        for n in 0..MAX_POSTS_IN_FLIGHT - free {
            orders
                .submit(&paying(&format!("f{n}"), "Ioc", None), NOW)
                .unwrap();
            fillers.extend(posts(&mut orders));
        }
        let first = fillers.len() as u64 + 1;
        let rates = [Some(1), Some(2), None];
        let total = 3 * MAX_BATCH_SIZE + 30;
        for n in 0..total {
            let order = paying(&format!("o{n}"), "Ioc", rates[n % 3]);
            orders.submit(&order, NOW).unwrap();
        }
        let mut seen = Vec::new();
        let mut answered = 0;
        while orders.has_queued() {
            let sent = posts(&mut orders);
            assert!((1..=free).contains(&sent.len()), "{free}: {}", sent.len());
            for ((_, grouping, cloids), post) in placements(&sent).into_iter().zip(&sent) {
                assert!(cloids.len() <= MAX_BATCH_SIZE);
                for text in cloids {
                    let n = (0..total as u64)
                        .find(|n| cloid_text(cloid(first + n)) == text)
                        .unwrap();
                    let rate = rates[n as usize % 3];
                    let want = rate.map_or(json!("na"), |rate| json!({"p": rate}));
                    assert_eq!(grouping, want, "{free} {n}");
                    seen.push(n);
                }
                // Answered, the post frees its place.
                let count = action(post)["orders"].as_array().unwrap().len();
                let missed = "Order could not immediately match against any resting orders.";
                events(
                    &mut orders,
                    reply(post, json!(vec![json!({"error": missed}); count])),
                );
                answered += 1;
            }
        }
        // Two actions a rate: 60 orders each.
        assert_eq!(answered, 6, "{free}");
        seen.sort_unstable();
        assert_eq!(seen, (0..total as u64).collect::<Vec<_>>(), "{free}");
    }
}

/// An order the venue would not take a priority fee on is refused before it
/// is queued, and leaves nothing behind: its ID can still be used.
#[test]
fn an_order_that_may_not_pay_a_priority_fee_is_never_queued() {
    let perp = orders;
    let outcome = || {
        HyperliquidOrders::new(
            InstrumentId::from("HYPERLIQUID.OUTCOME.71338_YES"),
            OrderUnits::new_outcome(100_713_380, "#713380"),
            HyperliquidSigner::new(KEY, true).unwrap(),
            ACCOUNT,
            NOW,
        )
    };
    let on_outcome = |tif: &str| SubmitOrderRequest {
        instrument: InstrumentId::from("HYPERLIQUID.OUTCOME.71338_YES"),
        price: 0.52,
        quantity: 3.0,
        ..paying("o1", tif, Some(1))
    };
    let reducing = SubmitOrderRequest {
        reduce_only: true,
        ..paying("o1", "Alo", Some(1))
    };
    for (mut orders, order, why) in [
        (
            perp(),
            paying("o1", "Gtc", Some(1)),
            "must be an IOC or post-only",
        ),
        (perp(), reducing, "both post-only and reduce_only"),
        (
            perp(),
            paying("o1", "Ioc", Some(100_000_001)),
            "over the maximum",
        ),
        (outcome(), on_outcome("Ioc"), "HIP-4 outcome"),
        (outcome(), on_outcome("Alo"), "HIP-4 outcome"),
    ] {
        let refused = orders.submit(&order, NOW);
        assert!(
            matches!(&refused, Err(RejectReason::InvalidOrder(text)) if text.contains(why)),
            "{why}: {refused:?}"
        );
        assert!(!orders.has_queued() && !orders.has_open_orders(), "{why}");
        let free = SubmitOrderRequest {
            priority_fee_rate: None,
            ..order
        };
        orders.submit(&free, NOW).unwrap();
        assert_eq!(placements(&posts(&mut orders))[0].1, "na", "{why}");
    }
}

/// `batchModify` has nowhere to pay a priority fee: a modify that offers one
/// is refused and leaves its parent as it was. The parent may have paid one
/// itself, and its modify then pays none.
#[test]
fn a_modify_pays_no_priority_fee() {
    let mut orders = orders();
    orders
        .submit(&paying("o1", "Alo", Some(12_345)), NOW)
        .unwrap();
    let place = posts(&mut orders).remove(0);
    assert_eq!(action(&place)["grouping"], json!({"p": 12_345}));
    events(
        &mut orders,
        reply(&place, json!([{"resting": {"oid": 77}}])),
    );

    let mut modify = replace("o1", "o2", 60_001.0);
    modify.submit.priority_fee_rate = Some(1);
    let refused = orders.replace(&modify, NOW);
    assert!(
        matches!(&refused, Err(RejectReason::InvalidOrder(text))
            if text.contains("modify cannot pay priority_fee_rate 1")),
        "{refused:?}"
    );
    assert!(!orders.has_queued());

    // The parent can still be modified, by the child just refused.
    modify.submit.priority_fee_rate = Some(0);
    orders.replace(&modify, NOW).unwrap();
    let post = posts(&mut orders).remove(0);
    assert_eq!(action(&post)["type"], "batchModify");
    assert!(action(&post)["grouping"].is_null());
    assert_eq!(action(&post)["modifies"][0]["order"]["p"], "60001");
}

/// A node writes the priority fee an IOC paid as `priorityGas` in its own
/// fills file. Should a fill here ever carry it, it reads as any other: the
/// fee stays the trading fee, on the socket and in recovery alike.
#[test]
fn a_fill_with_priority_gas_reads_as_any_other() {
    let filled = |priority_gas: Option<Value>, raw: bool| {
        let mut orders = orders();
        orders
            .submit(&paying("o1", "Ioc", Some(80_000)), NOW)
            .unwrap();
        let place = posts(&mut orders).remove(0);
        events(
            &mut orders,
            reply(
                &place,
                json!([{"filled": {"totalSz": "0.003", "avgPx": "60000", "oid": 77}}]),
            ),
        );
        let mut fill = fill_json(77, 1, "B", "0.003", true);
        if let Some(gas) = priority_gas {
            fill["priorityGas"] = gas;
        }
        let message = json!({"channel": "userFills", "data": {"user": ACCOUNT, "fills": [fill]}});
        let events = if raw {
            orders.on_text(&message.to_string(), NOW).unwrap()
        } else {
            venue_events(&mut orders, message)
        };
        assert_eq!(orders.position(), 300);
        events
            .into_iter()
            .map(|event| event.event)
            .collect::<Vec<_>>()
    };
    for raw in [false, true] {
        let plain = filled(None, raw);
        assert!(
            matches!(plain.as_slice(), [OrderEvent::Filled { fee_quote, .. }] if *fee_quote == -0.0012),
            "{plain:?}"
        );
        for gas in [
            json!("0.00123"),
            json!(123_000),
            json!(null),
            json!({"token": "HYPE"}),
        ] {
            assert_eq!(filled(Some(gas.clone()), raw), plain, "{gas}");
        }
    }
}

/// Through the live venue: an order on a perp carries its priority fee, and
/// one on a HIP-4 outcome is refused before it reaches the worker.
#[test]
fn the_live_venue_sends_a_priority_fee_on_a_perp_and_none_on_an_outcome() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    venue.submit(paying("fast", "Ioc", Some(80_000))).unwrap();
    let post = socket.expect("order");
    assert_eq!(action(&post)["grouping"], json!({"p": 80_000}));
    drop(venue);

    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("outcomeMeta", hip4_outcome_meta());
    api.reply(
        "spotClearinghouseState",
        json!({"balances": [{"coin": "USDC", "total": "1000"}, {"coin": "+713380", "total": "10"}]}),
    );
    let config = hip4_live_config(&socket, &api);
    let instrument = config.instrument.clone();
    let mut venue = spawn(config, Duration::from_secs(1)).unwrap();
    for (id, rate) in [("fast", Some(80_000)), ("plain", None)] {
        venue
            .submit(SubmitOrderRequest {
                instrument: instrument.clone(),
                price: 0.52,
                quantity: 3.0,
                ..paying(id, "Ioc", rate)
            })
            .unwrap();
    }
    let post = socket.expect("order");
    assert_eq!(action(&post)["grouping"], "na");
    assert_eq!(action(&post)["orders"].as_array().unwrap().len(), 1);
    let events = wait_for_events(&mut venue, |events| !events.is_empty());
    assert!(
        matches!(
            events.as_slice(),
            [OrderEvent::Rejected { internal_order_id, reason: RejectReason::InvalidOrder(text), .. }]
                if internal_order_id.as_str() == "fast"
                    && text.starts_with("priority_fee_rate unsupported on venue")
        ),
        "{events:?}"
    );
}

/// The preflight queries ask the info API about the account named, and fail
/// on an answer they do not know.
#[tokio::test]
async fn preflight_queries_read_the_account_they_name() {
    use super::{
        HyperliquidDelegatorSummary, HyperliquidUserAbstraction, fetch_delegator_summary,
        fetch_user_abstraction,
    };
    let api = MockApi::start();
    let info_url = format!("{}/info", api.url);
    let http = reqwest::Client::new();
    api.reply("userAbstraction", json!("unifiedAccount"));
    api.reply(
        "delegatorSummary",
        json!({"delegated": "12.5", "undelegated": "3.25", "totalPendingWithdrawal": "0.0", "nPendingWithdrawals": 0}),
    );
    assert_eq!(
        fetch_user_abstraction(&http, &info_url, ACCOUNT).await,
        Ok(HyperliquidUserAbstraction::UnifiedAccount)
    );
    assert_eq!(
        fetch_delegator_summary(&http, &info_url, ACCOUNT).await,
        Ok(HyperliquidDelegatorSummary {
            delegated: 12.5,
            undelegated: 3.25,
            total_pending_withdrawal: 0.0,
            n_pending_withdrawals: 0,
        })
    );
    let asked = |route: &str| (route.to_owned(), ACCOUNT.to_owned());
    assert_eq!(
        *api.users.lock().unwrap(),
        BTreeSet::from([asked("userAbstraction"), asked("delegatorSummary")])
    );

    api.reply("userAbstraction", json!("somethingNew"));
    api.reply("delegatorSummary", json!({"delegated": "12.5"}));
    let error = fetch_user_abstraction(&http, &info_url, ACCOUNT)
        .await
        .unwrap_err();
    assert!(error.contains("bad Hyperliquid info response"), "{error}");
    let error = fetch_delegator_summary(&http, &info_url, ACCOUNT)
        .await
        .unwrap_err();
    assert!(error.contains("bad Hyperliquid info response"), "{error}");
    // No request goes out for what is no address.
    let before = api.route_count("userAbstraction");
    assert!(
        fetch_user_abstraction(&http, &info_url, "0x12")
            .await
            .is_err()
    );
    assert_eq!(api.route_count("userAbstraction"), before);
}

#[test]
fn generated_recovery_history() {
    for schedule in crate::recovery::generated::schedules() {
        let mut tracker = orders();
        resting(&mut tracker, "a", 0.003, 77);
        tracker.lose_connection(NOW);
        let canceled = update(cloid(1), 77, "canceled", "0.003", "0.001");
        schedule.replay("a", 0.001, true, |page| {
            if page.reconnect {
                tracker.lose_connection(NOW);
            }
            let trades: Vec<_> = page
                .trades()
                .map(|id| fill_json(77, id, "B", "0.001", false))
                .collect();
            let mut events = tracker.apply_fills(&trades, NOW).unwrap();
            for () in page.cancellations() {
                events.extend(
                    tracker
                        .settle(&json!({"status":"order","order":canceled["data"][0]}), NOW)
                        .unwrap(),
                );
            }
            (
                events.into_iter().map(|e| e.event).collect(),
                !tracker.has_open_orders(),
            )
        });
        assert_eq!(tracker.position(), 200);
        tracker.check_settled_fills(None).unwrap();
    }
}

#[test]
fn generated_counterexample_partial_before_group_binding() {
    replay_ambiguous_partial(true);
}

#[test]
fn generated_counterexample_partial_after_group_commit() {
    replay_ambiguous_partial(false);
}

fn replay_ambiguous_partial(before: bool) {
    let mut orders = unanswered_requotes();
    let trade = fill_json(80, 91, "B", "0.001", false);
    let mut history = Value::Array((78..=81).map(|oid| requote_row(oid, "canceled")).collect());
    history[2]["order"]["sz"] = json!("0.002");
    let mut row = history[2].clone();
    row["order"]["cloid"] = Value::Null;
    if before {
        orders.observe_resting(80, NOW / 1_000_000);
        events(
            &mut orders,
            json!({"channel":"orderUpdates","data":[row.clone()]}),
        );
    }
    orders.begin_history_read();
    orders
        .apply_fills(std::slice::from_ref(&trade), NOW)
        .unwrap();
    orders.finish_history_read();
    let plan = orders.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert_eq!(plan.projected_position(&orders), Some(100));
    assert!(plan.confirmed_by("BTC", std::slice::from_ref(&trade)));
    assert!(!orders.reconcile_resting(Some(&plan)));
    orders.check_settled_fills(Some(&plan)).unwrap();
    if before {
        // A discarded projection must leave the original evidence intact.
        assert!(orders.check_settled_fills(None).is_err());
    }
    let _ = orders.commit_groups(plan, NOW);
    orders.finish_recovery();
    assert_eq!(orders.position(), 100);
    orders.lose_connection(NOW + 1_000_000);
    orders.observe_resting(80, NOW / 1_000_000);
    assert!(!orders.reconcile_resting(None));
    assert!(orders.sweep_oids().next().is_none());
    orders.begin_history_read();
    orders
        .settle(&json!({"status":"order","order":row}), NOW)
        .unwrap();
    assert!(orders.apply_fills(&[trade], NOW).unwrap().is_empty());
    orders.finish_history_read();
    orders.check_settled_fills(None).unwrap();
    assert_eq!(orders.position(), 100);
}

#[test]
fn group_projection_cannot_erase_conflicting_terminal_quantities() {
    check_conflicting_terminal(false, true);
    check_conflicting_terminal(false, false);
}

#[test]
fn staged_group_cannot_ignore_a_late_conflicting_terminal() {
    check_conflicting_terminal(true, true);
    check_conflicting_terminal(true, false);
}

fn check_conflicting_terminal(late: bool, seen_resting: bool) {
    let mut orders = unanswered_requotes();
    if seen_resting {
        orders.observe_resting(80, NOW / 1_000_000);
    }
    let mut row = requote_row(80, "canceled");
    row["order"]["cloid"] = Value::Null;
    row["order"]["sz"] = json!("0.002");
    let update = json!({"channel":"orderUpdates","data":[row]});
    if !late {
        events(&mut orders, update.clone());
    }
    let history = Value::Array((78..=81).map(|oid| requote_row(oid, "canceled")).collect());
    let plan = orders.stage_history(&history, NOW, &mut vec![]).unwrap();
    assert!(!orders.reconcile_resting(Some(&plan)));
    if late {
        events(&mut orders, update);
    }
    let error = orders.check_settled_fills(Some(&plan)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("conflicting Hyperliquid terminal sizes")
    );
    assert_eq!(orders.position(), 0);
    assert_eq!(orders.open_orders().len(), 4);
}

#[test]
fn stalled_status_and_position_reads_keep_sweeping() {
    for route in ["orderStatus", "clearinghouseState"] {
        let socket = MockSocket::start();
        let api = MockApi::start();
        let mut venue = spawn_for_sweep_test(&socket, &api);
        let o1 = partially_fill_order(&mut venue, &socket);
        api.expect_action("scheduleCancel");
        let status = update(o1, 77, "canceled", "0.003", "0.002")["data"][0].clone();
        api.replies(
            "orderStatus",
            vec![
                json!({"status":"order", "order":status}),
                canceled_untracked(900),
            ],
        );
        api.reply(
            "clearinghouseState",
            json!({
                "assetPositions": [{"position": {"coin": "BTC", "szi": "0.001"}}]
            }),
        );
        api.replies(
            "openOrders",
            vec![json!([{"coin":"BTC","oid":900}]), json!([])],
        );
        api.replies(
            "exchange:cancel",
            vec![
                json!("mock-429"),
                json!({
                    "status":"ok","response":{"type":"cancel","data":{"statuses":["success"]}}
                }),
            ],
        );
        let before = api.route_count(route);
        let hold = api.hold_route(route);
        socket.close();
        socket.expect("cancelByCloid");
        for _ in 0..2 {
            let cancel = api.expect_action("cancel");
            assert_eq!(cancel["action"]["cancels"], json!([{"a":1,"o":900}]));
            assert_eq!(api.route_count(route), before + 1);
        }
        drop(hold);
        api.expect_action("scheduleCancel");
        venue.check_health().unwrap();
    }
}

#[test]
fn sweep_widening_in_flight_history_requires_another_read() {
    let mut orders = orders();
    orders.lose_connection(NOW);
    orders.observe_resting(900, 200);
    assert_eq!(orders.begin_history_read(), Some(200));
    orders.observe_resting(900, 100);
    orders.finish_history_read();
    assert!(orders.history_required());
    assert_eq!(orders.begin_history_read(), Some(100));
    orders.finish_history_read();
    assert!(!orders.history_required());
}

#[test]
fn shutdown_interrupts_recovery_reads_and_sweeps_before_the_reply() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (mut venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(10));
    api.expect_action("scheduleCancel");
    let hold = api.hold_route("orderStatus");
    socket.close();
    socket.expect("cancelByCloid");
    let deadline = Instant::now() + Duration::from_secs(3);
    while api.route_count("orderStatus") == 0 {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(2));
    }
    venue
        .submit(submit("stale", Side::Buy, 60_000., 0.001))
        .unwrap();
    let reads = api.route_count("openOrders");
    crate::live_session::drop_during_recovery(venue);
    assert!(api.route_count("openOrders") > reads);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
    assert!(
        socket
            .try_expect("order", Duration::from_millis(20))
            .is_none()
    );
    drop(hold);
}

#[test]
fn shutdown_during_rearm_does_not_race_a_disarm() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let venue = spawn(live_config(&socket, &api), Duration::from_secs(10)).unwrap();
    api.expect_action("scheduleCancel");
    let hold = api.hold_route("exchange:scheduleCancel");
    socket.close();
    api.expect_action("scheduleCancel");
    let reads = api.route_count("openOrders");
    crate::live_session::drop_during_recovery(venue);
    assert!(api.route_count("openOrders") > reads);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 2);
    drop(hold);
}

#[test]
fn shutdown_interrupts_reconnect_before_subscription_completes() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(10));
    api.expect_action("scheduleCancel");
    socket.hold_replies();
    socket.close();
    socket.expect("orderUpdates");
    let reads = api.route_count("openOrders");
    api.replies(
        "openOrders",
        vec![json!([{"coin":"BTC","oid":77}]), json!([])],
    );
    crate::live_session::drop_during_recovery(venue);
    socket.release_replies();
    assert_eq!(api.expect_action("cancel")["action"]["cancels"][0]["o"], 77);
    assert_eq!(api.route_count("openOrders"), reads + 2);
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

#[test]
fn shutdown_sweeps_an_open_seen_only_during_the_handshake() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let (venue, _) = trading_with_a_partial_fill(&socket, &api, Duration::from_secs(10));
    api.expect_action("scheduleCancel");
    let mut open = update(cloid(1), 905, "open", "0.003", "0.003");
    open["data"][0]["order"]["cloid"] = Value::Null;
    socket
        .hold_replies
        .send(Hold::CancelAfterUpdate(open))
        .unwrap();
    socket.close();
    // The cancel request proves the worker read the update that preceded
    // the last subscription acknowledgment. REST never lists that order.
    socket.expect("cancelByCloid");
    crate::live_session::drop_during_recovery(venue);
    socket.release_replies();
    let cancel = api.expect_action("cancel");
    assert!(
        cancel["action"]["cancels"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["o"] == 905)
    );
    assert_eq!(api.route_count("exchange:scheduleCancel"), 1);
}

/// Exercise both arrival orders with an isolated funded testnet signer.
/// The immediate-or-cancel buy may fill on testnet but cannot rest.
#[test]
#[ignore = "submits BTC immediate-or-cancel orders to Hyperliquid testnet"]
fn hyperliquid_testnet_placement_invalidation_race() {
    let key = std::env::var("HYPERLIQUID_TESTNET_KEY").expect("HYPERLIQUID_TESTNET_KEY");
    let signer = HyperliquidSigner::new(&key, false).unwrap();
    let account =
        std::env::var("HYPERLIQUID_TESTNET_ACCOUNT").unwrap_or_else(|_| signer.address_hex());
    let client = reqwest::blocking::Client::new();
    // The testnet universe has different asset indices from mainnet.
    let meta: Value = client
        .post("https://api.hyperliquid-testnet.xyz/info")
        .json(&json!({"type": "meta"}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    let (asset, btc) = meta["universe"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .find(|(_, listing)| listing["name"] == "BTC" && listing["isDelisted"] != true)
        .expect("active BTC perp on testnet");
    let decimals = btc["szDecimals"].as_u64().unwrap();
    let mut book = HyperliquidOrders::new(
        instrument(),
        OrderUnits::new(
            asset.try_into().unwrap(),
            "BTC",
            decimals.try_into().unwrap(),
        ),
        signer,
        &account,
        crate::worker::now_timestamp_ns(),
    );
    let exchange = |body: &Value| -> Value {
        client
            .post("https://api.hyperliquid-testnet.xyz/exchange")
            .json(body)
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap()
    };
    for noop_first in [true, false] {
        let now = crate::worker::now_timestamp_ns();
        let mut order = submit(
            if noop_first { "first" } else { "second" },
            Side::Buy,
            20_000.0,
            0.0006,
        );
        order.time_in_force = TimeInForce::Ioc;
        order.post_only = false;
        order.timestamp = now;
        book.submit(&order, now).unwrap();
        let post = book.take_posts(now).unwrap().remove(0);
        let envelope: Value = serde_json::from_str(&post.text).unwrap();
        let placement = &envelope["request"]["payload"];
        let nonce = placement["nonce"].as_u64().unwrap();
        let noop: Value = serde_json::from_str(&book.noop_body(nonce).unwrap()).unwrap();
        let (winner, loser) = if noop_first {
            (&noop, placement)
        } else {
            (placement, &noop)
        };
        let accepted = exchange(winner);
        assert_eq!(accepted["status"], "ok", "{accepted}");
        if noop_first {
            assert_eq!(accepted["response"], json!({"type":"default"}));
        } else {
            assert_eq!(accepted["response"]["type"], "order", "{accepted}");
            let status = &accepted["response"]["data"]["statuses"][0];
            assert!(
                status["filled"].is_object()
                    || status["error"].as_str().is_some_and(|error| {
                        error.starts_with(
                            "Order could not immediately match against any resting orders",
                        )
                    }),
                "unexpected BTC order outcome: {accepted}"
            );
        }
        let refused = exchange(loser);
        assert_eq!(refused["status"], "err", "{refused}");
        let reason = refused["response"].as_str().unwrap().to_ascii_lowercase();
        assert!(
            reason.contains("nonce") && reason.contains(&nonce.to_string()),
            "{refused}"
        );
    }
}

#[test]
fn invalid_fill_cannot_consume_terminal_capacity_or_trade_identity() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.001"),
    );
    let mut bad = fill_json(77, 9, "B", "0.002", false);
    bad["fee"] = json!("NaN");
    for fill in [bad, fill_json(77, 9, "B", "0.003", false)] {
        assert!(orders.on_message(&fills(vec![fill]), NOW).is_err());
        assert_eq!(orders.position(), 0);
        assert!(orders.has_open_orders());
    }
    let settled = events(
        &mut orders,
        fills(vec![fill_json(77, 9, "B", "0.002", false)]),
    );
    assert!(matches!(
        &settled[..],
        [OrderEvent::Filled { .. }, OrderEvent::Expired { .. }]
    ));
    assert!(!orders.has_open_orders());
}

#[test]
fn repeated_terminal_reports_cannot_lower_the_execution_total() {
    let mut orders = orders();
    resting(&mut orders, "o1", 0.003, 77);
    events(
        &mut orders,
        update(cloid(1), 77, "canceled", "0.003", "0.001"),
    );
    assert!(
        orders
            .on_message(&update(cloid(1), 77, "canceled", "0.003", "0.003"), NOW)
            .is_err()
    );
    assert!(orders.has_open_orders());
}

// --- Live funding ---

fn funding_row(time: u64, coin: &str, usdc: &str) -> Value {
    json!({"time": time, "coin": coin, "usdc": usdc, "szi": "1", "fundingRate": "0"})
}

fn user_fundings(is_snapshot: bool, rows: Vec<Value>) -> Value {
    let mut message = json!({"channel": "userFundings",
        "data": {"user": ACCOUNT, "fundings": rows}});
    // The venue leaves it out of hourly payments.
    if is_snapshot {
        message["data"]["isSnapshot"] = json!(true);
    }
    message
}

fn funding_payment(quote: f64, time_ms: u64) -> FundingPayment {
    FundingPayment {
        instrument: instrument(),
        quote,
        timestamp: time_ms * 1_000_000,
    }
}

fn wait_for_funding(venue: &mut impl ExecutionVenue, count: usize) -> Vec<FundingPayment> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut payments = Vec::new();
    while payments.len() < count && Instant::now() < deadline {
        payments.extend(venue.poll_funding());
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(payments.len(), count, "got {payments:?}");
    payments
}

fn assert_no_funding(venue: &mut impl ExecutionVenue) {
    thread::sleep(Duration::from_millis(50));
    assert!(venue.poll_funding().is_empty());
}

fn expect_subscriptions(socket: &MockSocket, funding: bool) {
    let mut kinds = vec!["orderUpdates", "userFills"];
    if funding {
        kinds.push("userFundings");
    }
    for kind in kinds {
        assert_eq!(socket.expect(kind)["subscription"]["user"], ACCOUNT);
    }
}

fn live_funding() -> (MockSocket, MockApi, crate::worker::WorkerVenue) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    let venue = spawn(live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    expect_subscriptions(&socket, true);
    // API must stay alive while the venue runs.
    (socket, api, venue)
}

#[test]
fn new_funding_payments_are_reported_once_with_their_sign() {
    let (socket, _api, mut venue) = live_funding();
    socket.send(user_fundings(true, vec![]));
    socket.send(user_fundings(
        false,
        vec![
            funding_row(1_000, "BTC", "-0.25"),
            funding_row(2_000, "BTC", "0.5"),
            funding_row(2_000, "BTC", "0.5"),
        ],
    ));
    assert_eq!(
        wait_for_funding(&mut venue, 2),
        vec![funding_payment(-0.25, 1_000), funding_payment(0.5, 2_000)]
    );
    assert_no_funding(&mut venue);
}

fn check_first_funding_snapshot_is_history(before_reply: bool) {
    let socket = MockSocket::start();
    let api = MockApi::start();
    if before_reply {
        socket.send_before_subscription_reply(
            "userFundings",
            user_fundings(true, vec![funding_row(1_000, "BTC", "9")]),
        );
    }
    let mut venue = spawn(live_config(&socket, &api), Duration::from_secs(2)).unwrap();
    expect_subscriptions(&socket, true);
    if before_reply {
        assert_no_funding(&mut venue);
        socket.close();
        assert_eq!(
            socket.expect("userFundings")["subscription"]["user"],
            ACCOUNT
        );
        socket.send(user_fundings(
            true,
            vec![
                funding_row(1_000, "BTC", "9"),
                funding_row(2_000, "BTC", "0.5"),
            ],
        ));
    } else {
        socket.send(user_fundings(true, vec![funding_row(1_000, "BTC", "9")]));
        assert_no_funding(&mut venue);
        socket.send(user_fundings(false, vec![funding_row(2_000, "BTC", "0.5")]));
    }
    assert_eq!(
        wait_for_funding(&mut venue, 1),
        vec![funding_payment(0.5, 2_000)]
    );
    assert_no_funding(&mut venue);
}

#[test]
fn first_funding_snapshot_is_history_before_and_after_subscription_reply() {
    check_first_funding_snapshot_is_history(true);
    check_first_funding_snapshot_is_history(false);
}

#[test]
fn other_coins_are_not_reported_as_funding() {
    let (socket, _api, mut venue) = live_funding();
    socket.send(user_fundings(
        true,
        vec![
            funding_row(1_000, "BTC", "9"),
            funding_row(1_500, "ETH", "8"),
        ],
    ));
    assert_no_funding(&mut venue);
    socket.send(user_fundings(
        false,
        vec![
            funding_row(2_000, "ETH", "-1"),
            funding_row(3_000, "BTC", "0.5"),
        ],
    ));
    assert_eq!(
        wait_for_funding(&mut venue, 1),
        vec![funding_payment(0.5, 3_000)]
    );
    assert_no_funding(&mut venue);
}

#[test]
fn malformed_funding_is_skipped_without_stopping_the_session() {
    let (socket, _api, mut venue) = live_funding();
    socket.send(user_fundings(true, vec![]));
    socket.send(user_fundings(
        false,
        vec![
            funding_row(1_000, "BTC", "not-a-number"),
            json!({"time": "bad", "coin": "BTC", "usdc": "1"}),
            json!({"coin": "BTC", "usdc": "1"}),
            json!({"time": 1_500, "usdc": "1"}),
        ],
    ));
    assert_no_funding(&mut venue);
    venue.check_health().unwrap();
    partially_fill_order(&mut venue, &socket);
    socket.send(user_fundings(
        false,
        vec![funding_row(2_000, "BTC", "-0.25")],
    ));
    assert_eq!(
        wait_for_funding(&mut venue, 1),
        vec![funding_payment(-0.25, 2_000)]
    );
    assert_no_funding(&mut venue);
}

#[test]
fn a_funding_payment_missed_while_disconnected_is_counted_once_after_reconnect() {
    let (socket, _api, mut venue) = live_funding();
    socket.send(user_fundings(true, vec![funding_row(1_000, "BTC", "9")]));
    socket.send(user_fundings(false, vec![funding_row(2_000, "BTC", "0.5")]));
    assert_eq!(
        wait_for_funding(&mut venue, 1),
        vec![funding_payment(0.5, 2_000)]
    );
    assert_no_funding(&mut venue);

    socket.close();
    assert_eq!(
        socket.expect("userFundings")["subscription"]["user"],
        ACCOUNT
    );
    socket.send(user_fundings(
        true,
        vec![
            funding_row(1_000, "BTC", "9"),
            funding_row(2_000, "BTC", "0.5"),
            funding_row(3_000, "BTC", "-0.25"),
        ],
    ));
    assert_eq!(
        wait_for_funding(&mut venue, 1),
        vec![funding_payment(-0.25, 3_000)]
    );
    assert_no_funding(&mut venue);
}

#[test]
fn a_payment_missed_before_the_first_funding_snapshot_is_counted() {
    let (socket, _api, mut venue) = live_funding();
    // The connection drops before the first snapshot arrives.
    socket.close();
    assert_eq!(
        socket.expect("userFundings")["subscription"]["user"],
        ACCOUNT
    );
    let missed = crate::worker::now_timestamp_ns() / 1_000_000;
    let snapshot = user_fundings(
        true,
        vec![
            funding_row(1_000, "BTC", "9"),
            funding_row(missed, "BTC", "0.5"),
        ],
    );
    socket.send(snapshot.clone());
    socket.send(snapshot);
    assert_eq!(
        wait_for_funding(&mut venue, 1),
        vec![funding_payment(0.5, missed)]
    );
    assert_no_funding(&mut venue);
}

#[test]
fn hip4_outcome_does_not_subscribe_to_funding() {
    let socket = MockSocket::start();
    let api = MockApi::start();
    api.reply("outcomeMeta", hip4_outcome_meta());
    api.reply("allMids", json!({"BTC": "60000.0"}));
    api.reply("openOrders", json!([]));
    api.reply(
        "spotClearinghouseState",
        json!({"balances": [
            {"coin": "USDC", "total": "1000"},
            {"coin": "+713380", "total": "10"}
        ]}),
    );
    let _venue = spawn(hip4_live_config(&socket, &api), Duration::from_secs(1)).unwrap();
    for kind in ["orderUpdates", "userFills"] {
        assert_eq!(socket.expect(kind)["subscription"]["user"], ACCOUNT);
    }
    assert!(
        socket
            .try_expect("userFundings", Duration::from_millis(100))
            .is_none()
    );
}
