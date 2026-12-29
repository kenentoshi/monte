//! The order state behind a session with several connections: what goes out on
//! which, and what losing or doubting one leaves of the orders on it.

use super::*;
use crate::bitget::orders::{LaneConnError, SubmitRoute, TradeLane};
use TradeLane::{Primary, Urgent};
use std::collections::VecDeque;

pub(super) const ANY: SubmitRoute = SubmitRoute::Ordinary {
    allow_opening: true,
};
const TOWARD_ZERO: SubmitRoute = SubmitRoute::Ordinary {
    allow_opening: false,
};

impl Harness {
    /// The next placement `route` takes: which order it is, and its frame.
    pub(super) fn place_on(&mut self, route: SubmitRoute) -> Option<(String, Value)> {
        let frame = self.orders.build_submit_on(route, self.now())?;
        let text = serde_json::from_str(&frame.text).unwrap();
        Some((frame.ids[0].as_str().to_owned(), text))
    }

    /// The ready cancels as one frame, to be written on `lane`.
    pub(super) fn cancel_on(&mut self, lane: TradeLane) -> Option<Value> {
        let ready = self.orders.ready_cancels();
        let frame = (ready > 0).then(|| self.orders.build_cancel_on(lane, ready, self.now()))?;
        frame.map(|frame| serde_json::from_str(&frame.text).unwrap())
    }

    pub(super) fn lose(&mut self, lane: TradeLane) {
        self.orders.lose_lane(lane, self.now());
    }

    /// `lane` has been silent for a second and a half.
    fn suspect(&mut self, lane: TradeLane) {
        self.orders.suspect_lane(lane, 1_500, self.now());
    }

    /// Write the cancel queued again on the primary connection; its answer is
    /// the next step's.
    fn send_cancel_again(&mut self) {
        let again = self.cancel_on(Primary);
        self.sent.push(again.expect("a cancel queued again"));
    }

    pub(super) fn due(&mut self) -> Vec<String> {
        self.orders.take_due_reads(self.now(), 100)
    }
}

/// Long one step: of the placements that are not reduce-only the one that
/// sells goes first, wherever it is queued, then the oldest; a reduce-only one
/// is never taken with them, nor any of them with it.
#[test]
fn each_connection_takes_its_own_placements_in_order() {
    let mut h = Harness::new();
    h.orders.position_steps = 1;
    let queued = [
        ("open1", Side::Buy, false),
        ("reduce1", Side::Sell, true),
        ("sell", Side::Sell, false),
        ("reduce2", Side::Buy, true),
        ("open2", Side::Buy, false),
    ];
    for (id, side, reduce_only) in queued {
        let order = SubmitOrderRequest {
            side,
            reduce_only,
            ..request(id)
        };
        h.orders.submit(order, h.now());
    }
    let mut take = |route| Some(h.place_on(route)?.0);
    assert_eq!(take(TOWARD_ZERO).as_deref(), Some("sell"));
    assert_eq!(take(TOWARD_ZERO), None);
    assert_eq!(take(ANY).as_deref(), Some("open1"));
    let urgent = SubmitRoute::ReduceOnly(Urgent);
    assert_eq!(take(urgent).as_deref(), Some("reduce1"));
    // The urgent connection down, the other one takes them.
    let fallback = SubmitRoute::ReduceOnly(Primary);
    assert_eq!(take(fallback).as_deref(), Some("reduce2"));
    assert_eq!(take(urgent), None);
    assert_eq!(take(ANY).as_deref(), Some("open2"));
    assert_eq!(take(ANY), None);
    let on = |lane| h.orders.in_flight_on(lane);
    assert_eq!((on(Primary), on(Urgent)), (4, 1));
    assert_eq!(h.orders.primary_places_in_flight(), 3);
}

/// A cancel sent again after its connection was lost is refused as unknown,
/// the first having been taken: the order's own end answers the strategy, not
/// a fill that never was.
#[test]
fn a_cancel_sent_again_is_not_refused_as_filled() {
    let mut h = Harness::new();
    h.run("gtc; ack = accepted; cancel");
    h.cancel_on(Urgent).unwrap();
    h.lose(Urgent);
    h.send_cancel_again();
    h.run("refuse 25204; is PendingCancel; due; order cancelled 0 1 = cancelled; ended");
    // Lost without having been taken, it goes on until it is.
    h.run("gtc; ack = accepted; cancel");
    h.cancel_on(Urgent).unwrap();
    h.lose(Urgent);
    h.send_cancel_again();
    h.run("ack; order cancelled 0 1 = cancelled; ended");
    // One never lost is refused as before.
    h.run("gtc; ack = accepted; cancel; refuse 25204 = uncancelled OrderAlreadyFilled");
}

/// Also when the one sent again first overtakes its placement: what it was
/// sent for is not forgotten while it waits.
#[test]
fn a_cancel_sent_again_keeps_saying_so_until_the_order_ends() {
    let mut h = Harness::new();
    h.run("gtc");
    let (_, place) = h.place_on(ANY).unwrap();
    h.run("cancel");
    h.cancel_on(Urgent).unwrap();
    h.lose(Urgent);
    h.send_cancel_again();
    h.run("refuse 25204; idle");
    assert_eq!(h.orders.early_cancel_overtakes, 1);
    h.recv(&answer(&place, "0")).unwrap();
    h.send_cancel_again();
    h.run("refuse 25204; is PendingCancel; due; order cancelled 0 1 = cancelled; ended");
}

/// Nor when it overtakes the placement twice. The first one falls silent with
/// its connection and is sent again; the placement and both then arrive, the
/// second to be refused while it still counts as early, and a third sent for
/// that once it no longer does.
#[test]
fn a_cancel_overtaking_its_placement_twice_is_not_refused_as_filled() {
    let mut h = Harness::new();
    h.run("gtc");
    let (_, place) = h.place_on(ANY).unwrap();
    h.run("cancel");
    h.cancel_on(Urgent).unwrap();
    h.suspect(Urgent);
    let second = h.cancel_on(Primary).unwrap();
    h.recv(&answer(&place, "0")).unwrap();
    h.recv(&answer(&second, "25204")).unwrap();
    h.send_cancel_again();
    h.run("refuse 25204; is PendingCancel; due; order cancelled 0 1 = cancelled; ended");
    let events: Vec<_> = h.events.iter().map(|(_, event)| event.as_str()).collect();
    assert_eq!(events, ["accepted", "cancelled"]);
}

/// An error of a connection itself is told to whoever holds the connections,
/// and is a session's with just one to recover from.
#[test]
fn a_connection_error_is_its_callers_to_act_on() {
    let mut h = Harness::new();
    let error = json!({"event": "error", "code": 30014, "msg": "expired"}).to_string();
    let got = h.orders.on_lane_text(&error, h.now()).unwrap();
    let want = LaneConnError {
        code: "30014".to_owned(),
        msg: "expired".to_owned(),
    };
    assert_eq!((got, h.orders.needs_recovery.take()), (Some(want), None));
    h.orders.on_text(&error, h.now()).unwrap();
    let why = h.orders.needs_recovery.take().unwrap();
    assert_eq!(why, "Bitget websocket error 30014: expired");
}

/// What finding either connection silent does to what is in flight on both:
/// each kind of request, late or not. Only cancels on the urgent one go again;
/// placements stay in flight wherever they are, those not late unread; and
/// nothing in flight then raises the alarm twice.
#[test]
fn a_silent_connection_is_doubted_once_for_all_in_flight() {
    for lane in [Primary, Urgent] {
        for on in [Primary, Urgent] {
            for kind in ["place", "cancel", "batch"] {
                for is_late in [false, true] {
                    let case = format!("{lane} silent, {kind} on {on}, late {is_late}");
                    let mut h = Harness::new();
                    let count = if kind == "batch" { 2 } else { 1 };
                    if kind == "place" {
                        let order = SubmitOrderRequest {
                            reduce_only: on == Urgent,
                            ..request("a")
                        };
                        h.orders.submit(order, h.now());
                        let route = match on {
                            Primary => ANY,
                            Urgent => SubmitRoute::ReduceOnly(Urgent),
                        };
                        h.place_on(route).unwrap();
                    } else {
                        let ids = (0..count).map(|_| {
                            h.run("gtc; ack = accepted");
                            h.id.clone()
                        });
                        let ids: Vec<_> = ids.collect();
                        ids.iter().for_each(|id| h.cancel(id));
                        h.cancel_on(on).unwrap();
                    }
                    let sent = h.mono_ms;
                    assert_eq!(h.orders.unanswered_since(on), Some(sent), "{case}");
                    h.mono_ms += if is_late { 1_500 } else { 1_499 };
                    h.suspect(lane);
                    let hit = on == lane;
                    let goes_again = hit && lane == Urgent && kind != "place";
                    let want = if hit { None } else { Some(sent) };
                    assert_eq!(h.orders.unanswered_since(on), want, "{case}");
                    let left = usize::from(!goes_again);
                    assert_eq!(h.orders.in_flight_on(on), left, "{case}");
                    let again = if goes_again { count } else { 0 };
                    assert_eq!(h.orders.ready_cancels(), again, "{case}");
                    let read = if hit && is_late { count } else { 0 };
                    assert_eq!(h.due().len(), read, "{case}");
                    assert!(h.orders.needs_recovery.is_none(), "{case}");
                }
            }
        }
    }
}

/// Of ten late placements the four oldest are read back, whether their
/// connection is only silent or lost, and the rest once each is five seconds
/// old, unless a push has told of it by then.
#[test]
fn only_the_oldest_placements_are_read_back_at_once() {
    for is_lost in [false, true] {
        let mut h = Harness::new();
        for n in 0..10 {
            h.orders.submit(request(&format!("o{n}")), h.now());
            h.place_on(ANY).unwrap();
            h.mono_ms += 1;
        }
        h.mono_ms += 1_500;
        if is_lost {
            h.lose(Primary);
        } else {
            h.suspect(Primary);
        }
        let cloids = h.orders.active.clone();
        assert_eq!(h.due(), cloids[..4], "lost {is_lost}");
        for told in &cloids[4..7] {
            let live = push("order", order(told, "live", "0", 0)).to_string();
            h.orders.on_text(&live, h.now()).unwrap();
        }
        h.tick(1_000);
        assert_eq!(h.due(), [""; 0], "lost {is_lost}");
        h.tick(2_500);
        assert_eq!(h.due(), cloids[7..], "lost {is_lost}");
        // Neither is ever placed again.
        assert!(h.place_on(ANY).is_none());
        assert!(h.orders.has_unconfirmed_placement());
    }
}

/// Bitget, as far as one order goes, behind two connections: what is on its
/// way to it and back on each, and its pushes on a third.
#[derive(Default)]
struct Exchange {
    /// Frames written and not yet arrived, by connection.
    sent: [VecDeque<Value>; 2],
    answers: [VecDeque<Value>; 2],
    pushes: VecDeque<Value>,
    is_placed: bool,
    is_resting: bool,
    is_filled_in_part: bool,
}

impl Exchange {
    fn order(&self, cloid: &str) -> Option<Value> {
        let status = if self.is_resting { "live" } else { "cancelled" };
        let filled = if self.is_filled_in_part { "0.01" } else { "0" };
        let at = if self.is_resting { 1 } else { 9 };
        self.is_placed.then(|| order(cloid, status, filled, at))
    }

    /// The next frame on `lane` arrives.
    fn arrive(&mut self, lane: usize, fills: bool) {
        let Some(frame) = self.sent[lane].pop_front() else {
            return;
        };
        let cloid = frame["args"][0]["clientOid"].as_str().unwrap();
        let mut code = "0";
        if frame["topic"] == "place-order" {
            assert!(!self.is_placed, "placed twice");
            (self.is_placed, self.is_resting) = (true, true);
            self.pushes
                .push_back(push("order", order(cloid, "live", "0", 0)));
            if fills {
                self.is_filled_in_part = true;
                self.pushes
                    .push_back(push("fill", fill(cloid, "x", "0.01", "0.001")));
            }
        } else if self.is_resting {
            self.is_resting = false;
            let row = self.order(cloid).unwrap();
            self.pushes.push_back(push("order", row));
        } else {
            code = "25204";
        }
        self.answers[lane].push_back(answer(&frame, code));
    }
}

/// What the strategy and the position end up with after `steps`, each a frame,
/// an answer, or a push coming through, or something befalling a connection.
fn trade_through(
    tif: &str,
    fills: bool,
    cancel_at: usize,
    steps: &[(u8, usize)],
) -> (Vec<String>, i128, usize) {
    let lanes = [Primary, Urgent];
    let mut h = Harness::new();
    let mut exchange = Exchange::default();
    let mut placements = 0;
    let mut is_down = [false; 2];
    h.run(tif);
    let settling = (0..60).flat_map(|_| {
        let through = [
            (0, 0),
            (0, 1),
            (1, 0),
            (1, 1),
            (2, 0),
            (8, 0),
            (8, 1),
            (9, 0),
        ];
        through.into_iter().chain([(0, 1), (1, 1), (2, 0), (2, 0)])
    });
    let steps = steps.iter().copied().chain(settling);
    for (at, (step, lane)) in steps.enumerate() {
        if at == cancel_at {
            h.run("cancel = *");
        }
        // What waits is written before anything more is read.
        if !is_down[0]
            && let Some((_, frame)) = h.place_on(ANY)
        {
            placements += 1;
            exchange.sent[0].push_back(frame);
        }
        let target = usize::from(!is_down[1]);
        if let Some(frame) = h.cancel_on(lanes[target]) {
            exchange.sent[target].push_back(frame);
        }
        match step {
            0 => exchange.arrive(lane, fills),
            1 => {
                if let Some(answer) = exchange.answers[lane].pop_front() {
                    h.recv(&answer).unwrap();
                }
            }
            2 => {
                if let Some(push) = exchange.pushes.pop_front() {
                    h.recv(&push).unwrap();
                }
            }
            3 => h.suspect(lanes[lane]),
            // Lost, with everything on its way there or only the answers.
            4 | 5 if !is_down[1 - lane] => {
                while step == 5 && !exchange.sent[lane].is_empty() {
                    exchange.arrive(lane, fills);
                }
                exchange.sent[lane].clear();
                exchange.answers[lane].clear();
                is_down[lane] = true;
                h.lose(lanes[lane]);
            }
            8 => is_down[lane] = false,
            9 => {
                h.tick(1_000);
                h.settle(Ok::<_, String>(())).unwrap();
            }
            _ => h.tick(100),
        }
        let recovers = h.orders.needs_recovery.take().is_some();
        if recovers {
            exchange.is_resting = false;
            exchange.sent = Default::default();
            exchange.answers = Default::default();
            exchange.pushes.clear();
            h.orders.clear_on_disconnect(h.now()).unwrap();
        }
        if recovers || !h.due().is_empty() {
            if exchange.is_filled_in_part {
                h.booked = vec![fill(&h.cloid, "x", "0.01", "0.001")];
            }
            let row = exchange.order(&h.cloid);
            h.read(row, recovers).unwrap();
        }
    }
    if placements > 0 && !exchange.is_placed {
        // Written and lost on its way: nothing Bitget says can settle it.
        assert!(h.orders.has_unconfirmed_placement() && !h.orders.ledger.settled());
    } else {
        h.run("ended");
    }
    let events = h.events.iter().map(|(_, event)| event.clone());
    let mut events: Vec<String> = events.collect();
    // A placement's answer and its first push may come in either order.
    events.sort();
    (events, h.orders.position_steps, placements)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_048))]
    /// Whatever befalls the two connections, and in whatever order requests,
    /// answers, and pushes come through, an order that reached Bitget comes to
    /// what it would have come to undisturbed: placed once, ended once, its
    /// cancel never taken for a fill, and the position the same. One that never
    /// did stays undecided, for recovery to end on.
    #[test]
    fn troubled_connections_change_nothing_an_order_comes_to(
        tif in prop_oneof![Just("gtc"), Just("post_only")],
        fills in any::<bool>(),
        cancel_at in 0_usize..16,
        steps in proptest::collection::vec((0_u8..9, 0_usize..2), 0..24),
    ) {
        let troubled = trade_through(tif, fills, cancel_at, &steps);
        let undisturbed = trade_through(tif, fills, 16, &[]);
        let (events, position, placements) = &troubled;
        let is_unsent = *placements == 0;
        if is_unsent {
            // Cancelled before it was written.
            prop_assert_eq!(events, &["cancelled"]);
        } else if events.is_empty() {
            prop_assert!(steps.iter().any(|(step, _)| *step == 4));
            prop_assert_eq!((*position, *placements), (0, 1));
        } else {
            prop_assert_eq!(&troubled, &undisturbed);
        }
    }
}
