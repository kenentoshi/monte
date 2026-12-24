//! What the pacing asks of the order state: which cancels go first, one cancel
//! an order, how long they waited, and which opening to give up.

use super::*;

const LONGEST: Duration = Duration::from_millis(50);

/// The orders of `rows` (id, side, price, `reduceOnly`), written and accepted
/// by nobody yet: enough to cancel.
fn resting(rows: &[(&str, Side, f64, bool)]) -> Harness {
    let mut h = Harness::new();
    let now = h.now();
    for &(id, side, price, reduce_only) in rows {
        let order = SubmitOrderRequest {
            side,
            price,
            reduce_only,
            ..request(id)
        };
        h.orders.submit(order, now);
    }
    while h.orders.build_submit(true, now).is_some() {}
    assert!(h.orders.take_events().is_empty(), "refused");
    h
}

impl Harness {
    fn cancel_ids(&mut self, ids: &[&str]) {
        let now = self.now();
        for id in ids {
            self.orders.cancel(&InternalOrderId::from(*id), now);
        }
    }

    /// The cancels as they leave one by one, each `ms` after the last.
    pub(super) fn cancels_leave(&mut self, ms: u64) -> Vec<String> {
        let mut ids = Vec::new();
        while self.orders.ready_cancels() > 0 {
            let frame = self.orders.build_cancel(1, self.now()).unwrap();
            ids.extend(frame.ids.iter().map(|id| id.as_str().to_owned()));
            self.mono_ms += ms;
        }
        ids
    }
}

/// T-32: a cancel a protective IOC waits for, of an order that reduces the
/// position, leaves before every other; then those of openings, the best priced
/// of each side first, whatever order they were asked for in.
#[test]
fn cancels_are_ranked_reducing_first_then_nearest_the_touch() {
    let rows = [
        ("bid-3", Side::Buy, 997.0, false),
        ("bid-1", Side::Buy, 999.0, false),
        ("ask-2", Side::Sell, 1002.0, false),
        ("close-far", Side::Sell, 1009.0, true),
        ("bid-2", Side::Buy, 998.0, false),
        ("ask-1", Side::Sell, 1001.0, false),
        ("close-near", Side::Sell, 1001.0, true),
    ];
    let asked: Vec<_> = rows.iter().map(|row| row.0).collect();
    let mut h = resting(&rows);
    h.cancel_ids(&asked);
    h.orders.rank_cancels();
    let ranked = [
        "close-far",
        "close-near",
        "bid-1",
        "ask-1",
        "bid-2",
        "ask-2",
        "bid-3",
    ];
    assert_eq!(h.cancels_leave(0), ranked);

    // Long, an ordinary ask closes too: it is what a protective sell awaits.
    let mut h = resting(&rows);
    h.orders.position_steps = 2;
    h.cancel_ids(&asked);
    h.orders.rank_cancels();
    let ranked = [
        "ask-2",
        "close-far",
        "ask-1",
        "close-near",
        "bid-1",
        "bid-2",
        "bid-3",
    ];
    assert_eq!(h.cancels_leave(0), ranked);

    // Unranked, as without reserves, they leave as they were asked for.
    let mut h = resting(&rows);
    h.cancel_ids(&asked);
    assert_eq!(h.cancels_leave(0), asked);
}

/// T-32: however often an order's cancel is asked for, while it is queued,
/// ranked, sent, or taken by Bitget, one is queued and one is sent.
#[test]
fn a_repeated_cancel_is_queued_once() {
    let mut h = resting(&[
        ("a", Side::Buy, 999.0, false),
        ("b", Side::Buy, 998.0, false),
    ]);
    h.cancel_ids(&["a", "b", "a", "a", "b"]);
    h.orders.rank_cancels();
    h.cancel_ids(&["b", "a"]);
    assert_eq!(h.orders.ready_cancels(), 2);
    let frame = h.orders.build_cancel(20, h.now()).unwrap();
    assert_eq!(frame.ids.len(), 2);
    let sent: Value = serde_json::from_str(&frame.text).unwrap();
    assert_eq!(sent["args"].as_array().unwrap().len(), 2);
    h.cancel_ids(&["a", "b"]);
    assert_eq!(h.orders.ready_cancels(), 0, "in flight");
    h.orders
        .on_text(&answer(&sent, "0").to_string(), h.now())
        .unwrap();
    h.cancel_ids(&["a", "b"]);
    assert_eq!(h.orders.ready_cancels(), 0, "taken by Bitget");
    assert!(!h.orders.has_queued_work());
    assert_eq!(h.orders.pacing.cancel_queue_wait(), Some((0, 0, 2)));
}

/// T-32: a cancel's `cancel_queue_wait` runs from the strategy asking to its
/// frame being taken.
#[test]
fn each_cancel_is_timed_from_queued_to_written() {
    let mut h = resting(&[
        ("a", Side::Buy, 999.0, false),
        ("b", Side::Buy, 998.0, false),
        ("c", Side::Buy, 997.0, false),
    ]);
    h.cancel_ids(&["a", "b", "c"]);
    h.mono_ms += 5;
    assert_eq!(h.cancels_leave(40), ["a", "b", "c"]);
    assert_eq!(h.orders.pacing.cancel_queue_wait(), Some((85, 85, 3)));
    let summary = h.orders.pacing.sum_up().unwrap();
    assert!(summary.contains("cancel_queue_wait_ms_p99=85 cancel_queue_wait_ms_max=85"));
}

/// Only an opening is ever given up, the oldest first and as never sent; a
/// reducing placement queued before it stays.
#[test]
fn the_oldest_opening_is_dropped_and_a_reducing_one_never() {
    let mut h = Harness::new();
    let reduce = SubmitOrderRequest {
        reduce_only: true,
        ..request("reduce")
    };
    h.orders.submit(reduce, h.now());
    assert_eq!(h.orders.oldest_opening_ms(), None);
    h.orders.drop_oldest_opening(LONGEST, h.now());
    assert!(h.orders.take_events().is_empty());
    for id in ["first", "second"] {
        h.mono_ms += 7;
        h.orders.submit(request(id), h.now());
    }
    for (id, queued_ms) in [("first", 1_007), ("second", 1_014)] {
        assert_eq!(h.orders.oldest_opening_ms(), Some(queued_ms));
        h.orders.drop_oldest_opening(LONGEST, h.now());
        let events = h.orders.take_events();
        let [event] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert_eq!(event.event.internal_order_id().as_str(), id);
        let OrderEvent::Rejected { reason, .. } = &event.event else {
            panic!("{event:?}");
        };
        assert_eq!(reason.code(), "local_pacer_dropped");
        assert!(reason.message().contains("50 ms"), "{reason}");
    }
    assert_eq!(h.orders.oldest_opening_ms(), None);
    assert_eq!(h.orders.pacing.dropped_openings, 2);
    assert_eq!(h.orders.next_placement_reduces(), Some(true));
}
