//! A modify through its states, driven into a real order manager. After every
//! step the fills booked and what is left to fill add up to the order's total,
//! and at the end each internal order has ended once.

use super::lanes::ANY;
use super::*;
use crate::bitget::live::pacer::RequestClass;
use crate::bitget::orders::TradeLane::{Primary, Urgent};
use monte_core::queue_position::QueueQuality;
use monte_execution::OrderStatus;
use std::collections::VecDeque;

/// An order and those its modifies ask for, named `A`, `B`, and so on.
struct Chain {
    h: Harness,
    side: Side,
    ids: Vec<InternalOrderId>,
    /// The price and total size each has, or would have, at Bitget.
    terms: Vec<(String, f64)>,
    /// The one the `clientOid` stands for, as far as the manager was told.
    owner: usize,
    /// `modify-order` frames written, by request ID.
    modifies: Vec<String>,
}

fn near(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9
}

impl Chain {
    /// An order resting whole.
    fn new(tif: &str, side: Side, price: &str, qty: f64) -> Self {
        let mut h = Harness::new();
        h.manager
            .track_queue_on(InstrumentId::from(INSTRUMENT), 0.01);
        h.place(tif, side, price.parse().unwrap(), qty);
        let ids = vec![h.id.clone()];
        let mut chain = Self {
            h,
            side,
            ids,
            terms: vec![(price.to_owned(), qty)],
            owner: 0,
            modifies: Vec::new(),
        };
        chain.run("send; ack = *; was live 0 0 = *; is Resting");
        chain
    }

    fn buy(price: &str, qty: f64) -> Self {
        Self::new("post_only", Side::Buy, price, qty)
    }

    fn name(&self, id: &InternalOrderId) -> char {
        let at = self.ids.iter().position(|own| own == id).unwrap();
        (b'A' + at as u8) as char
    }

    fn filled(&self) -> f64 {
        let filled = |id| self.h.manager.live_order(id).unwrap().filled_quantity;
        self.ids.iter().map(filled).sum()
    }

    fn modify(&mut self, price: &str, quantity: f64) {
        let total = self.filled() + quantity;
        let before = self.h.id.clone();
        self.h.request(OrderIntent::ModifyLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side: self.side,
            price: price.parse().unwrap(),
            quantity,
        });
        if self.h.id != before {
            self.ids.push(self.h.id.clone());
            self.terms.push((price.to_owned(), total));
        }
    }

    /// What the step before led to, from the event at `before` on. The time an
    /// `AmendCapacity` carries is given in milliseconds after [`T`].
    fn told(&self, before: usize) -> String {
        let events = self.h.events.iter().zip(&self.h.venue_times).skip(before);
        let told = events.map(|((id, text), venue_ts)| {
            let text = format!("{} {text}", self.name(id));
            match venue_ts.filter(|_| text.contains("capacity")) {
                Some(at) => format!("{text} at {}", at / 1_000_000 - T),
                None => text,
            }
        });
        told.collect::<Vec<_>>().join(", ")
    }

    /// The fills booked and what the manager has left to fill are the total of
    /// the order the `clientOid` stands for, and the position is the fills.
    fn check(&mut self, before: usize, step: &str) {
        for (id, text) in &self.h.events[before..] {
            if text == "accepted" {
                self.owner = self.ids.iter().position(|own| own == id).unwrap();
            }
        }
        let filled = self.filled();
        let owner = self.h.manager.live_order(&self.ids[self.owner]).unwrap();
        if owner.is_open() {
            let (sum, total) = (filled + owner.remaining_quantity, self.terms[self.owner].1);
            assert!(near(sum, total), "{step}: {sum} of {total}");
        }
        let sign = if self.side == Side::Buy { 1.0 } else { -1.0 };
        let position = self.h.orders.position_steps as f64 * 0.01 * sign;
        assert!(
            near(filled, position),
            "{step}: {filled} filled, {position} held"
        );
    }

    /// As [`Harness::run`], each event named by its order, with these steps
    /// besides: `modify PRICE QTY`; `was` or `now STATUS FILLED AT`, a pushed
    /// row with the terms of the order the newest modify replaces, or of the
    /// one it asks for; `read was` or `read now`, and `recovery`, the same over
    /// REST; `fill ID PRICE QTY`; `cancel A`, which only the adapter is told;
    /// `lose primary` or `urgent`; and `parent`, after which the steps are
    /// about the order the newest modify replaces.
    fn run(&mut self, script: &str) -> &mut Self {
        let steps = script.split(['\n', ';']).map(str::trim);
        for line in steps.filter(|line| !line.is_empty()) {
            let before = self.h.events.len();
            let (step, want) = line.split_once(" = ").unwrap_or((line, ""));
            let (step, changes) = step.split_at(step.find('{').unwrap_or(step.len()));
            let words: Vec<_> = step.split_whitespace().collect();
            let now = self.terms.len() - 1;
            let row = |verb: &str, of: &str, state: &[&str]| {
                let (price, qty) = &self.terms[if of == "was" { now.max(1) - 1 } else { now }];
                let terms = json!({"price": price, "qty": format!("{qty:.2}")});
                let changes = serde_json::from_str(changes).unwrap_or(json!({}));
                format!("{verb} {} {}", state.join(" "), merge(terms, &changes))
            };
            let own = match words.as_slice() {
                ["modify", price, qty] => {
                    self.modify(price, qty.parse().unwrap());
                    self.h.settle(Ok::<_, String>(())).unwrap();
                    None
                }
                [of @ ("was" | "now"), state @ ..] => Some(row("order", of, state)),
                [
                    verb @ ("read" | "recovery"),
                    of @ ("was" | "now"),
                    state @ ..,
                ] => Some(row(verb, of, state)),
                [verb @ ("fill" | "books"), id, price, qty] => {
                    let side = self.side.as_str().to_ascii_lowercase();
                    let changes = json!({"execPrice": price, "side": side});
                    Some(format!("{verb} {id} {qty} 0.01 {changes}"))
                }
                ["cancel", name] => {
                    let at = usize::from(name.as_bytes()[0] - b'A');
                    let now = self.h.now();
                    self.h.orders.cancel(&self.ids[at], now);
                    self.h.settle(Ok::<_, String>(())).unwrap();
                    None
                }
                ["lose", lane] => {
                    let lane = if *lane == "primary" { Primary } else { Urgent };
                    self.h.lose(lane);
                    self.h.settle(Ok::<_, String>(())).unwrap();
                    None
                }
                ["parent"] => {
                    self.h.id = self.ids[now.max(1) - 1].clone();
                    None
                }
                ["recovers"] => {
                    self.h.run(step);
                    None
                }
                _ => Some(format!("{step} {changes}")),
            };
            if let Some(own) = own {
                self.h.run(&format!("{own} = *"));
            }
            for frame in &self.h.sent {
                let id = frame["id"].as_str().unwrap();
                if frame["topic"] == "modify-order" && !self.modifies.iter().any(|own| own == id) {
                    self.modifies.push(id.to_owned());
                }
            }
            self.check(before, line);
            let told = self.told(before);
            assert!(want == "*" || told == want, "{line}: {told}");
        }
        self
    }

    /// Every order ended once, and `filled` was filled of them.
    fn done(&mut self, filled: f64) {
        self.run("ended");
        assert!(near(self.filled(), filled), "{} filled", self.filled());
        for id in &self.ids {
            let events = self.h.events.iter().filter(|(of, _)| of == id);
            let endings = events.filter(|(_, text)| {
                let word = text.split(' ').next().unwrap();
                ["cancelled", "expired", "rejected"].contains(&word)
            });
            let status = self.h.manager.live_order(id).unwrap().status;
            let count = endings.count() + usize::from(status == OrderStatus::Filled);
            assert_eq!(count, 1, "{}: {:?}", self.name(id), self.h.events);
        }
        // Kept a while for late pushes, then forgotten under every name.
        self.h.tick(u64::from(u32::MAX));
        assert!(self.h.orders.by_internal.is_empty());
    }

    /// The frame `send` writes, not yet answered.
    fn written(&mut self) -> Value {
        self.run("send");
        self.h.sent.pop().unwrap()
    }
}

/// Every order `0..n` can come in.
fn orders_of(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![Vec::new()];
    }
    let insert = |order: Vec<usize>| {
        (0..n).map(move |at| {
            let mut order = order.clone();
            order.insert(at, n - 1);
            order
        })
    };
    orders_of(n - 1).into_iter().flat_map(insert).collect()
}

/// `qty` is the total, what was filled before included.
#[test]
fn a_modify_names_the_order_its_total_and_its_price() {
    let mut c = Chain::buy("1000", 2.0);
    c.run("fill e1 1000 0.5 = *; modify 1000.5 1");
    let frame = c.written();
    assert_eq!(
        frame,
        json!({"op": "trade", "id": frame["id"], "category": "usdt-futures", "topic": "modify-order",
               "args": [{"symbol": SYMBOL, "clientOid": c.h.cloid, "qty": "1.5",
                         "price": "1000.5", "autoCancel": "no"}]})
    );
    // Neither is sent again, nor anything else of it.
    c.run("idle");
}

/// T-20: a fill at a price the old order could not pay comes before the row
/// that shows the new one, on either side: the modify applied first.
#[test]
fn a_fill_only_the_new_price_allows_applies_the_modify_first() {
    Chain::buy("100000", 0.02)
        .run(
            "modify 100015 0.02; send; ack
            fill e1 100010 0.01 = A cancelled, B accepted, B capacity 0.02, \
                B Buy 0.01 at 100010 fee 0.01 Passive part
            now partially_filled 0.01 5 = B capacity 0.01 at 5
            now partially_filled 0.01 6
            fill e2 100015 0.01 = B Buy 0.01 at 100015 fee 0.01 Passive whole
            now filled 0.02 7",
        )
        .done(0.02);
    Chain::new("gtc", Side::Sell, "100015", 0.02)
        .run(
            "modify 100000 0.02; send
            fill e1 100005 0.02 = A cancelled, B accepted, B capacity 0.02, \
                B Sell 0.02 at 100005 fee 0.01 Passive whole
            now filled 0.02 7; ack",
        )
        .done(0.02);
}

/// As above for a fill of more than the old order had left.
#[test]
fn a_fill_only_the_new_size_allows_applies_the_modify_first() {
    Chain::buy("1000", 0.02)
        .run(
            "fill e0 1000 0.01 = *; modify 1000 0.04; send; ack
            fill e1 1000 0.03 = A cancelled, B accepted, B capacity 0.04, \
                B Buy 0.03 at 1000 fee 0.01 Passive part
            cancel; send; ack; now cancelled 0.04 9 = B cancelled",
        )
        .done(0.04);
}

/// A fill neither order allows says the position is not what is counted.
#[test]
fn a_fill_neither_order_allows_is_fatal() {
    for (price, qty) in [("1000.03", "0.01"), ("1000", "0.03")] {
        let mut c = Chain::buy("1000", 0.02);
        c.run("modify 1000.01 0.02; send; ack");
        let changes = json!({"execPrice": price});
        let row = merge(fill(&c.h.cloid, "e1", qty, "0.01"), &changes);
        let (text, now) = (push("fill", row).to_string(), c.h.now());
        let error = c.h.orders.on_text(&text, now).unwrap_err();
        assert_eq!(error.fatal_kind(), FatalKind::PositionMismatch, "{error}");
    }
}

/// T-21: 2.0 to 1.5 with nothing filled when written, and 0.8 filled on the
/// way: 0.7 is left, taken off once.
#[test]
fn a_fill_on_the_way_is_taken_off_the_new_total_once() {
    let mut c = Chain::buy("1000", 2.0);
    c.run(
        "modify 1000 1.5; send; ack
        fill e1 1000 0.8 = A Buy 0.8 at 1000 fee 0.01 Passive part
        now partially_filled 0.8 5 = A cancelled, B accepted, B capacity 0.7 at 5",
    );
    let child = c.h.manager.live_order(&c.ids[1]).unwrap();
    assert!(near(child.remaining_quantity, 0.7) && child.filled_quantity == 0.0);
    // Seen again, and the fill repeated, nothing changes.
    c.run(
        "now partially_filled 0.8 5; fill e1 1000 0.8
        fill e2 1000 0.7 = B Buy 0.7 at 1000 fee 0.01 Passive whole
        now filled 1.5 6",
    )
    .done(1.5);
}

/// A fill from before the modify that comes after it is the new order's.
#[test]
fn a_fill_at_the_old_price_after_the_modify_is_the_new_orders() {
    Chain::buy("1000", 2.0)
        .run(
            "modify 1000.5 1.5; send; ack
            now partially_filled 0.8 5 = A cancelled, B accepted, B capacity 1.5 at 5
            fill e1 1000 0.8 = B Buy 0.8 at 1000 fee 0.01 Passive part
            fill e1 1000 0.8
            cancel; send; ack; now cancelled 0.8 9 = B cancelled",
        )
        .done(0.8);
}

/// T-22: partial fills move `updatedTime` on and leave the price: they refuse
/// nothing, however many are seen, pushed or read once.
#[test]
fn a_newer_time_at_the_old_price_refuses_nothing() {
    Chain::buy("1000", 2.0)
        .run(
            "modify 1001 2; send; ack
            fill e1 1000 0.5 = A Buy 0.5 at 1000 fee 0.01 Passive part
            was partially_filled 0.5 5
            fill e2 1000 0.25 = A Buy 0.25 at 1000 fee 0.01 Passive part
            was partially_filled 0.75 6
            tick 2000; due; was partially_filled 0.75 7
            read was partially_filled 0.75 8; was partially_filled 0.75 9
            now partially_filled 0.75 10 = A cancelled, B accepted, B capacity 1.25 at 10
            cancel; send; ack; now cancelled 0.75 11 = B cancelled",
        )
        .done(0.75);
}

/// Two reads begun after the answer, half a second apart, refuse it; reads
/// closer together, or begun before the answer, do not.
#[test]
fn two_reads_apart_after_the_answer_refuse_a_modify() {
    for (tif, why) in [("post_only", "PostOnlyWouldCross"), ("gtc", "VenueError")] {
        let mut c = Chain::new(tif, Side::Buy, "1000", 0.02);
        c.run(
            "modify 1001 0.02; send; ack
            tick 1900; quiet; tick 100; due; read was live 0 1
            tick 100; quiet; tick 300; quiet; tick 100; due",
        );
        c.run(&format!(
            "read was live 0 1 = A uncancelled BatchRolledBack, B rejected {why}
            parent; is Resting; cancel; send; ack; was cancelled 0 5 = A cancelled"
        ))
        .done(0.0);
    }
    // Unanswered for 5 s. A read begun before that time is up counts for
    // nothing: the request may still arrive.
    Chain::buy("1000", 0.02)
        .run(
            "modify 1001 0.02; send; lose primary; due; read was live 0 1
            tick 4900; quiet; tick 100; due; read was live 0 1
            tick 500; due; read was live 0 1 = A uncancelled BatchRolledBack, B rejected NotSent
            parent; cancel; send; ack; was cancelled 0 5 = A cancelled",
        )
        .done(0.0);
    // The answer comes while the order is read: that read is from before it.
    Chain::buy("1000", 0.02).run(
        "modify 1001 0.02; send; tick 5000; due; ack; read was live 0 1
            tick 500; due; read was live 0 1
            tick 500; due; read was live 0 1 = *; parent; is Resting",
    );
}

/// T-23, cancelled first: whatever order the answers and the rows come in, the
/// old order is cancelled and the new one refused.
#[test]
fn a_cancel_before_the_modify_leaves_no_new_order() {
    for named in ["cancel", "cancel A"] {
        for terms in ["was", "bare"] {
            for order in orders_of(3) {
                let mut c = Chain::buy("1000", 0.02);
                c.run("modify 1001 0.02");
                let modify = c.written();
                c.run(named);
                let cancel = c.written();
                assert_eq!(cancel["topic"], "cancel-order");
                for step in order {
                    match step {
                        0 => c.answer(&modify, "25204"),
                        1 => c.answer(&cancel, "0"),
                        _ => c.ends(terms, "was cancelled 0 9"),
                    }
                }
                c.settle();
                assert_eq!(c.told(1), "A cancelled, B rejected ReplacedOrderGone");
                c.done(0.0);
            }
        }
    }
}

/// T-23, modified first: the new order is accepted and cancelled.
#[test]
fn a_cancel_after_the_modify_cancels_the_new_order() {
    for (named, ending) in [("cancel", "cancelled"), ("cancel A", "expired")] {
        for terms in ["now", "bare"] {
            for order in orders_of(4) {
                let mut c = Chain::buy("1000", 0.02);
                c.run("modify 1001 0.02");
                let modify = c.written();
                c.run(named);
                let cancel = c.written();
                for step in order {
                    match step {
                        0 => c.answer(&modify, "0"),
                        1 => {
                            c.run("now live 0 5 = *");
                        }
                        2 => c.answer(&cancel, "0"),
                        _ => c.ends(terms, "now cancelled 0 9"),
                    }
                }
                c.settle();
                let told = c.told(1);
                let start = "A cancelled, B accepted, B capacity 0.02 at ";
                assert!(told.starts_with(start) && told.ends_with(&format!(", B {ending}")));
                c.done(0.0);
            }
        }
    }
}

/// T-23, filled whole before the modify, or after it.
#[test]
fn a_filled_order_settles_both_orders_of_its_modify() {
    for (applied, row, price) in [(false, "was", "1000"), (true, "now", "1000.5")] {
        for terms in [row, "bare"] {
            for order in orders_of(4) {
                let mut c = Chain::buy("1000", 0.02);
                c.run("modify 1001 0.02");
                let modify = c.written();
                c.run("cancel");
                let cancel = c.written();
                let fill = format!("fill e1 {price} 0.02 = *");
                for step in order {
                    match step {
                        0 => c.answer(&modify, if applied { "0" } else { "25204" }),
                        1 => c.answer(&cancel, "25204"),
                        2 => {
                            c.run(&fill);
                        }
                        _ => c.ends(terms, &format!("{row} filled 0.02 9")),
                    }
                }
                c.settle();
                let filled = c.h.manager.live_order(&c.ids[usize::from(applied)]);
                assert_eq!(filled.unwrap().status, OrderStatus::Filled, "{}", c.told(1));
                c.done(0.02);
            }
        }
    }
}

impl Chain {
    fn answer(&mut self, frame: &Value, code: &str) {
        let before = self.h.events.len();
        self.h.recv(&answer(frame, code)).unwrap();
        self.check(before, code);
    }

    /// The ending `row` is pushed; or, for `bare`, one without price and size,
    /// which is not believed: REST is asked, and gives `row`.
    fn ends(&mut self, terms: &str, row: &str) {
        if terms != "bare" {
            self.run(&format!("{row} = *"));
            return;
        }
        let before = self.h.events.len();
        self.run(&format!(r#"{row} {{"price": "", "qty": null}} = *"#));
        // Once the modify is settled its price says nothing more.
        if self.h.orders.has_open_orders() && !self.h.due().is_empty() {
            assert_eq!(self.told(before), "");
            self.run(&format!("read {row} = *"));
        }
    }

    /// What REST has of the order leaves nothing new.
    fn settle(&mut self) {
        let before = self.h.events.len();
        self.h.tick(1_000);
        let written = self.h.flush();
        assert!(written.is_empty(), "{written:?}");
        assert_eq!(self.told(before), "");
    }
}

/// T-24: an answer said twice, or after the row, changes nothing, and one to
/// an earlier modify does not pass for the later one's.
#[test]
fn an_answer_counts_for_its_own_request_only_and_once() {
    let mut c = Chain::buy("1000", 0.02);
    c.run("modify 1001 0.02");
    let first = c.written();
    let accepted = "A cancelled, B accepted, B capacity 0.02 at 5";
    c.run(&format!("now live 0 5 = {accepted}; modify 1002 0.02"));
    let second = c.written();
    let before = c.h.events.len();
    // Were the second taken for answered it would be read back after 2 s, and
    // were it taken for refused its parent would rest.
    c.answer(&first, "0");
    c.run("tick 2100; quiet");
    c.answer(&first, "40017");
    assert_eq!(c.told(before), "");
    c.answer(&second, "0");
    c.answer(&second, "0");
    c.answer(&json!({"id": "999", "args": second["args"].clone()}), "0");
    assert_eq!(c.told(before), "");
    c.run("now live 0 6 = B cancelled, C accepted, C capacity 0.02 at 6");
    c.answer(&second, "0");
    c.answer(&second, "40017");
    c.run("cancel; send; ack; now cancelled 0 7 = C cancelled")
        .done(0.0);
}

/// T-25: refused, the old order rests on; a fill from meanwhile is its own,
/// and it can be modified and cancelled again.
#[test]
fn a_refused_modify_leaves_the_old_order_as_it_was() {
    for (code, why) in [("40017", "InvalidOrder"), ("429", "RateLimited")] {
        let mut c = Chain::buy("1000", 2.0);
        c.run("modify 1001 1.5; send");
        c.run(&format!(
            "refuse {code} = A uncancelled BatchRolledBack, B rejected {why}
            fill e1 1000 0.5 = A Buy 0.5 at 1000 fee 0.01 Passive part
            parent; is Resting; was partially_filled 0.5 6
            cancel; send; ack; was cancelled 0.5 7 = A cancelled"
        ))
        .done(0.5);
    }
}

/// Bitget has the terms of a modify held refused: the session recovers.
#[test]
fn a_refused_modify_seen_applied_recovers() {
    Chain::buy("1000", 0.02).run(
        "modify 1001 0.02; send; refuse 40017 = *
        now live 0 5; recovers",
    );
    // An older row is no such sign.
    Chain::buy("1000", 0.02).run(
        "modify 1001 0.02; send; was live 0 9; refuse 40017 = *
        now live 0 5; idle",
    );
}

/// T-26: the connection is lost before the answer or after it. The modify is
/// not sent again, and nothing goes on its side until Bitget's state is read.
#[test]
fn a_modify_lost_with_its_connection_is_read_back_and_never_sent_again() {
    for answered in [false, true] {
        for applied in [false, true] {
            let mut c = Chain::buy("1000", 0.02);
            c.run("modify 1001 0.02; send");
            if answered {
                c.run("ack");
            }
            c.run("lose primary");
            c.h.sent.clear();
            c.other(Side::Buy, "rejected NotSent");
            c.other(Side::Sell, "");
            c.run("idle; tick 1000; due");
            let told = if applied {
                c.run("read now live 0 5 = A cancelled, B accepted, B capacity 0.02 at 5");
                "now cancelled 0 9 = B cancelled"
            } else {
                // Not yet: one read refuses nothing.
                c.run("read was live 0 1");
                c.other(Side::Buy, "rejected NotSent");
                c.run("tick 5000; due; read was live 0 1 = *; tick 500");
                if c.h.manager.live_order(&c.ids[1]).unwrap().is_open() {
                    c.run("due; read was live 0 1 = *");
                }
                c.run("parent; is Resting");
                "was cancelled 0 9 = A cancelled"
            };
            c.other(Side::Buy, "");
            c.run("cancel; send; ack").run(told);
            assert_eq!(c.modifies.len(), 1);
            c.done(0.0);
        }
    }
}

/// T-26 for the one connection of `Single`: its sweep cancels the order, which
/// tells what it was.
#[test]
fn a_modify_lost_with_the_only_connection_is_settled_by_the_sweep() {
    for answer in ["", "ack"] {
        let lost = format!("modify 1001 0.02; send; {answer}; lost; idle");
        Chain::buy("1000", 0.02)
            .run(&lost)
            .run("recovery was cancelled 0 9 = A cancelled, B rejected ReplacedOrderGone")
            .done(0.0);
        Chain::buy("1000", 0.02)
            .run(&lost)
            .run(
                "recovery now cancelled 0 9 = \
                    A cancelled, B accepted, B capacity 0.02 at 9, B expired",
            )
            .done(0.0);
    }
    // Not written yet, it never is.
    Chain::buy("1000", 0.02).run(
        "modify 1001 0.02; lost = A uncancelled BatchRolledBack, B rejected NotSent
        idle; parent; is Resting",
    );
}

impl Chain {
    /// Another order on `side`, written if `want` is nothing, and withdrawn.
    fn other(&mut self, side: Side, want: &str) {
        let (id, cloid) = (self.h.id.clone(), self.h.cloid.clone());
        let before = self.h.events.len();
        let price = if side == Side::Buy { 999.0 } else { 1002.0 };
        let now = self.h.now();
        let order = SubmitOrderRequest {
            side,
            price,
            ..request(&format!("other{before}{side:?}{}", self.h.mono_ms))
        };
        self.h.orders.submit(order, now);
        let events = self.h.orders.take_events();
        let told: Vec<_> = events.iter().map(|event| brief(&event.event)).collect();
        assert_eq!(told.join(", "), want, "{side:?}");
        if want.is_empty() {
            let written = self.h.flush();
            assert_eq!(written.len(), 1);
            assert_eq!(written[0]["topic"], "place-order");
            self.h
                .orders
                .on_text(&answer(&written[0], "40017").to_string(), now)
                .unwrap();
            self.h.orders.take_events();
        }
        (self.h.id, self.h.cloid) = (id, cloid);
    }
}

/// T-27: as much is filled as the modify asked for in all. Not written yet, it
/// is not; on its way, the order's state decides. The new order never rests
/// with nothing to fill, and what the old one has left goes.
#[test]
fn a_modify_with_nothing_left_to_fill_makes_no_new_order() {
    for filled in ["1.5", "1.75"] {
        let steps = filled.parse().unwrap();
        // Not written yet.
        let mut c = Chain::buy("1000", 2.0);
        c.run(&format!(
            "modify 1000 1.5
            fill e1 1000 {filled} = A Buy {filled} at 1000 fee 0.01 Passive part, \
                B rejected ReplacedOrderGone"
        ));
        assert_eq!(c.written()["topic"], "cancel-order");
        c.run(&format!("was cancelled {filled} 9 = A cancelled"));
        c.done(steps);
        // Refused, for whatever reason: only the order's state tells.
        for code in ["0", "40017", "25204"] {
            let mut c = Chain::buy("1000", 2.0);
            c.run(&format!(
                "modify 1000 1.5; send
                fill e1 1000 {filled} = A Buy {filled} at 1000 fee 0.01 Passive part"
            ));
            let step = if code == "0" { "ack" } else { "refuse" };
            c.run(&format!(
                "{step} {code}; due; read was partially_filled {filled} 5"
            ));
            c.run("tick 5000; due");
            c.run(&format!(
                "read was partially_filled {filled} 5 = *; tick 500"
            ));
            if c.h.manager.live_order(&c.ids[1]).unwrap().is_open() {
                c.run(&format!("due; read was partially_filled {filled} 5 = *"));
            }
            assert!(
                c.told(1).ends_with("B rejected ReplacedOrderGone"),
                "{}",
                c.told(1)
            );
            assert_eq!(c.written()["topic"], "cancel-order");
            c.run(&format!("was cancelled {filled} 9 = A cancelled"));
            c.done(steps);
        }
    }
    // It applied, and was full at once.
    Chain::buy("1000", 2.0)
        .run(
            "modify 1000 1.5; send; ack; fill e1 1000 1.5 = *
            now filled 1.5 5 = A cancelled, B rejected ReplacedOrderGone",
        )
        .done(1.5);
    Chain::buy("1000", 2.0)
        .run(
            "modify 1000 1.5; send; ack; fill e1 1000 1 = *
            now filled 1.5 5 = A cancelled, B accepted, B capacity 0.5 at 5
            fill e2 1000 0.5 = B Buy 0.5 at 1000 fee 0.01 Passive whole",
        )
        .done(1.5);
}

/// One that moves the price away from the other side would make a late fill at
/// the old price one the new order could not have: the order is cancelled.
#[test]
fn a_price_moved_away_cancels_the_order_instead() {
    for (side, price) in [(Side::Buy, "999.99"), (Side::Sell, "1000.01")] {
        let mut c = Chain::new("post_only", side, "1000", 0.02);
        c.run(&format!(
            "modify {price} 0.02 = B rejected ReplacedOrderGone"
        ));
        assert_eq!(c.written()["topic"], "cancel-order");
        c.run("was cancelled 0 9 = A cancelled").done(0.0);
    }
}

#[test]
fn a_modify_bitget_cannot_take_is_refused_here() {
    let mut c = Chain::buy("1000", 0.02);
    c.run("modify 1000.005 0.02 = A uncancelled BatchRolledBack, B rejected InvalidPrice; idle");
    let mut c = Chain::buy("1000", 0.02);
    c.run("modify 1001 0.015 = A uncancelled BatchRolledBack, B rejected InvalidSize; idle");
    let mut c = Chain::buy("1000", 0.02);
    c.run("modify 1000 0.02 = A uncancelled BatchRolledBack, B rejected BatchRolledBack; idle");
}

/// Held back by our own rate limit, a modify waits from when it was asked for,
/// however long its order has rested, and one given up leaves that order as it
/// was. A placement queued behind it has a wait of its own.
#[test]
fn a_queued_modify_given_up_leaves_its_order_resting() {
    let mut c = Chain::buy("1000", 0.02);
    c.run("tick 60000; modify 1001 0.02");
    let asked = c.h.mono_ms;
    c.h.mono_ms += 7;
    c.h.orders.submit(request("other"), c.h.now());
    assert_eq!(c.h.orders.oldest_opening_ms(), Some(asked));
    c.h.mono_ms += 43;
    let before = c.h.events.len();
    c.give_up();
    assert_eq!(
        c.told(before),
        "A uncancelled BatchRolledBack, B rejected LocalPacerDropped"
    );
    assert!(!c.h.orders.by_internal.contains_key(&c.ids[1]));
    let parent = c.h.manager.live_order(&c.ids[0]).unwrap();
    assert_eq!(parent.status, OrderStatus::Resting);
    assert_eq!((parent.price, parent.remaining_quantity), (1000.0, 0.02));

    assert_eq!(c.h.orders.oldest_opening_ms(), Some(asked + 7));
    c.h.orders
        .drop_oldest_opening(Duration::from_millis(50), c.h.now());
    let events = c.h.orders.take_events();
    let told: Vec<_> = events.iter().map(|event| brief(&event.event)).collect();
    assert_eq!(told, ["rejected LocalPacerDropped"]);
    assert_eq!(events[0].event.internal_order_id().as_str(), "other");
    assert_eq!(c.h.orders.oldest_opening_ms(), None);
    assert_eq!(c.h.orders.pacing.dropped_openings, 2);

    // It fills, is modified again, and is cancelled like any other.
    c.run(
        "idle; fill e1 1000 0.01 = A Buy 0.01 at 1000 fee 0.01 Passive part
        parent; modify 1001 0.01; send; ack
        now partially_filled 0.01 5 = A cancelled, C accepted, C capacity 0.01 at 5
        cancel; send; ack; now cancelled 0.01 9 = C cancelled",
    )
    .done(0.01);
}

/// One that brings the position to zero is never given up.
#[test]
fn a_queued_modify_that_reduces_is_never_given_up() {
    let mut c = Chain::buy("1000", 0.02);
    c.run("modify 1001 0.02");
    c.h.orders.position_steps = -2;
    c.h.mono_ms += 60_000;
    assert_eq!(c.h.orders.next_class(), Some(RequestClass::Reduce));
    assert_eq!(c.h.orders.oldest_opening_ms(), None);
    let before = c.h.events.len();
    c.give_up();
    assert_eq!(c.told(before), "");
    c.h.orders.position_steps = 0;
    assert_eq!(c.h.orders.next_class(), Some(RequestClass::OpenReprice));
    assert_eq!(c.written()["topic"], "modify-order");
}

impl Chain {
    fn give_up(&mut self) {
        let waited = Duration::from_millis(50);
        self.h.orders.drop_oldest_opening(waited, self.h.now());
        self.h.settle(Ok::<_, String>(())).unwrap();
    }
}

/// Queued cancels are ranked by the price a modify gave, not the one the order
/// was placed at.
#[test]
fn a_modified_order_is_ranked_by_its_new_price() {
    let mut c = Chain::buy("1000", 0.02);
    c.run("modify 1002 0.02; send; ack; now live 0 5 = *");
    let between = SubmitOrderRequest {
        price: 1001.0,
        ..request("between")
    };
    let now = c.h.now();
    c.h.orders.submit(between, now);
    assert_eq!(c.h.flush().len(), 1);
    c.h.orders.cancel(&InternalOrderId::from("between"), now);
    c.h.orders.cancel(&c.ids[1], now);
    c.h.orders.rank_cancels();
    assert_eq!(c.h.cancels_leave(0), [c.ids[1].as_str(), "between"]);
}

/// T-62: only the first row with the new price and size dates the modify, by
/// its own `updatedTime`, whether pushed or read, and once.
#[test]
fn the_first_row_with_the_new_terms_dates_the_modify() {
    let accepted = "A cancelled, B accepted, B capacity 0.02";
    let modify = "modify 1001 0.02; send; ack; was live 0 3; was live 0 4";
    Chain::buy("1000", 0.02).run(modify).run(&format!(
        "now live 0 5 = {accepted} at 5; now live 0 5; now live 0 6; was live 0 7"
    ));
    // Read first: what is pushed later changes nothing.
    Chain::buy("1000", 0.02).run(modify).run(&format!(
        "tick 2000; due; read now live 0 5 = {accepted} at 5; now live 0 5; now live 0 8"
    ));
    // A row without the time dates nothing; the next with one does.
    Chain::buy("1000", 0.02).run(modify).run(&format!(
        r#"tick 2000; due; read now live 0 5 {{"updatedTime": null}} = {accepted}
        was live 0 6; now live 0 7 = B capacity 0.02 at 7; now live 0 8"#
    ));
    // Nor does the fill that told of it.
    Chain::buy("1000", 0.02).run(modify).run(&format!(
        "fill e1 1000.5 0.01 = {accepted}, B Buy 0.01 at 1000.5 fee 0.01 Passive part
        now partially_filled 0.01 9 = B capacity 0.01 at 9; now partially_filled 0.01 10"
    ));
}

/// T-62 in the manager's queue estimate: the time reaches the tracker, the
/// answer and the fill alone do not.
#[test]
fn the_queue_estimate_waits_for_the_row_that_dates_the_modify() {
    let mut c = Chain::buy("1000", 0.02);
    let instrument = InstrumentId::from(INSTRUMENT);
    let root = c.ids[0].clone();
    let quality = |c: &Chain| {
        let tracker = c.h.manager.queue_tracker(&instrument).unwrap();
        tracker.quality(&root)
    };
    c.run("modify 1001 0.02; send; ack; was live 0 3");
    assert_eq!(quality(&c), Some(QueueQuality::AwaitingBook));
    c.run("fill e1 1000.5 0.01 = *");
    assert_eq!(quality(&c), Some(QueueQuality::AwaitingBook));
    c.run("now partially_filled 0.01 5 = *; cancel; send; ack; now cancelled 0.01 9 = *");
    assert_eq!(quality(&c), None);
}

/// T-29: a modify on the primary connection and a cancel on the urgent one.
/// The cancel is answered first, or the rows come first, or the primary one is
/// lost and the urgent one is not: each comes to what one connection gives.
#[test]
fn two_connections_settle_a_modify_as_one_does() {
    let told = |split: bool, applied: bool, steps: &[usize]| {
        let mut c = Chain::buy("1000", 0.02);
        c.run("modify 1001 0.02");
        let (id, modify) = c.h.place_on(ANY).unwrap();
        assert_eq!(id, c.ids[1].as_str());
        c.run("cancel");
        let lane = if split { Urgent } else { Primary };
        let cancel = c.h.cancel_on(lane).unwrap();
        for step in steps {
            match step {
                0 => c.answer(&modify, if applied { "0" } else { "25204" }),
                1 => c.answer(&cancel, "0"),
                2 if applied => {
                    c.run("now cancelled 0 9 = *");
                }
                2 => {
                    c.run("was cancelled 0 9 = *");
                }
                _ => {
                    c.run("lose primary; idle");
                }
            }
        }
        c.settle();
        c.done(0.0);
        c.told(1)
    };
    for applied in [false, true] {
        let single = told(false, applied, &[0, 1, 2]);
        for steps in orders_of(3) {
            assert_eq!(told(true, applied, &steps), single);
        }
        for steps in [[1, 3, 2], [3, 1, 2], [3, 2, 1], [1, 2, 3]] {
            assert_eq!(told(true, applied, &steps), single);
        }
    }
}

/// Bitget as far as one order and its modifies go: what is on its way there and
/// back, by connection, and its pushes, orders and fills apart.
#[derive(Default)]
struct Venue {
    sent: [VecDeque<Value>; 2],
    answers: [VecDeque<Value>; 2],
    rows: VecDeque<Value>,
    fills: VecDeque<Value>,
    booked: Vec<Value>,
    cloid: String,
    status: &'static str,
    price: String,
    total: f64,
    filled: f64,
    /// Its `updatedTime`, after [`T`].
    clock: u64,
    /// The request IDs of the modifies that came, and which applied.
    came: Vec<String>,
    applied: Vec<bool>,
    /// The number of modifies written.
    written: Vec<String>,
}

impl Venue {
    fn is_open(&self) -> bool {
        ["live", "partially_filled"].contains(&self.status)
    }

    fn row(&self) -> Value {
        let filled = format!("{:.2}", self.filled);
        let row = order(&self.cloid, self.status, &filled, self.clock);
        merge(
            row,
            &json!({"price": self.price, "qty": format!("{:.2}", self.total)}),
        )
    }

    fn changed(&mut self) {
        self.clock += 1;
        self.rows.push_back(push("order", self.row()));
    }

    fn trade(&mut self, steps: usize) {
        let left = ((self.total - self.filled) * 100.0).round() as usize;
        if !self.is_open() || left == 0 {
            return;
        }
        let steps = steps.min(left);
        self.filled += steps as f64 * 0.01;
        self.status = if steps == left {
            "filled"
        } else {
            "partially_filled"
        };
        let id = format!("x{}", self.booked.len());
        let row = fill(
            &self.cloid,
            &id,
            &format!("{:.2}", steps as f64 * 0.01),
            "0.001",
        );
        let row = merge(row, &json!({"execPrice": self.price}));
        self.booked.push(row.clone());
        self.fills.push_back(push("fill", row));
        self.changed();
    }

    /// The next frame on `lane` comes. A modify applies, or, by `how`, is
    /// answered and would cross, is refused, or fails unknown.
    fn arrive(&mut self, lane: usize, how: usize) {
        let Some(frame) = self.sent[lane].pop_front() else {
            return;
        };
        let args = &frame["args"][0];
        let code = if frame["topic"] == "modify-order" {
            let id = frame["id"].as_str().unwrap().to_owned();
            assert!(!self.came.contains(&id), "a modify sent twice");
            self.came.push(id.clone());
            let at = self.written.iter().position(|own| *own == id).unwrap();
            let total: f64 = args["qty"].as_str().unwrap().parse().unwrap();
            assert_eq!(args["autoCancel"], "no");
            if !self.is_open() {
                "25204"
            } else if total <= self.filled + 1e-9 || how == 2 {
                "40017"
            } else if how == 3 {
                "40010"
            } else if how == 1 {
                "0"
            } else {
                self.applied[at] = true;
                self.price = args["price"].as_str().unwrap().to_owned();
                self.total = total;
                self.changed();
                "0"
            }
        } else if self.is_open() {
            self.status = "cancelled";
            self.changed();
            "0"
        } else {
            "25204"
        };
        self.answers[lane].push_back(answer(&frame, code));
    }
}

/// What came of an order: which of its modifies applied, and how much was
/// filled.
#[derive(Debug, PartialEq)]
struct Outcome {
    applied: Vec<bool>,
    filled: String,
}

/// Trade an order and its modifies through `steps`, each a frame, an answer, a
/// push or a read coming through, a trade, or a connection lost, over two
/// connections or one. `asks` says after which steps the strategy modifies.
fn modify_through(
    split: bool,
    in_order: bool,
    asks: &[(usize, usize, usize)],
    cancel_at: usize,
    steps: &[(u8, usize)],
) -> Outcome {
    let mut c = Chain::buy("1000", 0.04);
    let mut venue = Venue {
        cloid: c.h.cloid.clone(),
        status: "live",
        price: "1000".to_owned(),
        total: 0.04,
        ..Venue::default()
    };
    let mut reading: Option<(Value, Vec<Value>)> = None;
    let mut is_down = [false; 2];
    let mut written = VecDeque::new();
    let calm = [
        (0, 0),
        (0, 4),
        (1, 0),
        (1, 1),
        (2, 0),
        (3, 0),
        (4, 0),
        (9, 0),
        (9, 1),
        (8, 0),
    ];
    let settling = (0..80).flat_map(|_| calm);
    let asked_by = asks.iter().map(|ask| ask.0).max().unwrap_or(0);
    let cancel_at = cancel_at.max(asked_by) + 1;
    for (at, (step, lane)) in steps.iter().copied().chain(settling).enumerate() {
        let before = c.h.events.len();
        for (_, ticks, qty) in asks.iter().filter(|ask| ask.0 == at) {
            let newest = c.terms.last().unwrap().0.parse::<f64>().unwrap();
            let price = format!("{:.2}", newest + *ticks as f64 * 0.01);
            c.modify(&price, *qty as f64 * 0.01);
        }
        // Again until taken: the manager cancels no new order while its filled
        // parent makes it look as if it never comes.
        if at >= cancel_at {
            for id in c.ids.clone() {
                c.h.cancel(&id);
            }
        }
        if !is_down[0]
            && let Some((id, frame)) = c.h.place_on(ANY)
        {
            assert_eq!(frame["topic"], "modify-order");
            assert_eq!(id, c.ids.last().unwrap().as_str());
            venue.written.push(frame["id"].as_str().unwrap().to_owned());
            venue.applied.push(false);
            c.modifies.push(id);
            venue.sent[0].push_back(frame);
            written.push_back(0);
        }
        let urgent = usize::from(split && !is_down[1]);
        if (urgent == 1 || !is_down[0])
            && let Some(frame) = c.h.cancel_on([Primary, Urgent][urgent])
        {
            venue.sent[urgent].push_back(frame);
            written.push_back(urgent);
        }
        match step {
            0 if in_order => {
                if let Some(lane) = written.pop_front() {
                    venue.arrive(lane, 0);
                }
            }
            0 => venue.arrive(lane / 4, lane % 4),
            1 => {
                if let Some(answer) = venue.answers[lane % 2].pop_front() {
                    c.h.recv(&answer).unwrap();
                }
            }
            2 => {
                if let Some(row) = venue.rows.pop_front() {
                    c.h.recv(&row).unwrap();
                }
            }
            3 => {
                if let Some(row) = venue.fills.pop_front() {
                    c.h.recv(&row).unwrap();
                }
            }
            4 => {
                if let Some((row, booked)) = reading.take() {
                    c.h.booked = booked;
                    c.h.read(Some(row), false).unwrap();
                }
            }
            5 => venue.trade(1 + lane % 3),
            // A push that never comes: only a read tells.
            6 if lane % 2 == 0 => drop(venue.rows.pop_front()),
            6 => drop(venue.fills.pop_front()),
            // Lost, with what was on its way there, or only the answers.
            7 if split && !is_down[1 - lane % 2] => {
                let lost = lane % 2;
                while lane >= 4 && !venue.sent[lost].is_empty() {
                    venue.arrive(lost, 0);
                }
                venue.sent[lost].clear();
                venue.answers[lost].clear();
                is_down[lost] = true;
                c.h.lose([Primary, Urgent][lost]);
            }
            8 => is_down = [false; 2],
            9 => c.h.tick([1_000, 300][lane % 2]),
            _ => {}
        }
        c.h.settle(Ok::<_, String>(())).unwrap();
        if reading.is_none() && !c.h.due().is_empty() {
            reading = Some((venue.row(), venue.booked.clone()));
        }
        assert_eq!(c.h.orders.needs_recovery, None, "{:?}", c.h.events);
        c.check(before, &format!("step {at}: {step} {lane}"));
    }
    c.done(venue.filled);
    // The modifies written, by the order each asked for.
    let applied = |id: &InternalOrderId| {
        let at = c.modifies.iter().position(|own| own == id.as_str());
        at.is_some_and(|at| venue.applied[at])
    };
    let was_accepted = |id: &InternalOrderId| {
        let mut events = c.h.events.iter();
        events.any(|(of, text)| of == id && text == "accepted")
    };
    let applied: Vec<bool> = c.ids.iter().map(applied).collect();
    for ((id, terms), &applied) in c.ids.iter().zip(&c.terms).zip(&applied).skip(1) {
        // One that applied and is filled whole may have been told of only then,
        // which makes no new order.
        let is_full = venue.filled + 1e-9 >= terms.1;
        let is_accepted = was_accepted(id);
        assert!(
            is_accepted == applied || (applied && is_full),
            "{:?}",
            c.h.events
        );
    }
    let filled = format!("{:.2}", venue.filled);
    Outcome { applied, filled }
}

/// 4,096 cases, or as many as `PROPTEST_CASES` asks for: `with_cases` alone
/// would pass over it.
fn cases() -> ProptestConfig {
    let asked = std::env::var("PROPTEST_CASES").ok();
    ProptestConfig::with_cases(asked.map_or(4_096, |cases| cases.parse().unwrap()))
}

proptest! {
    #![proptest_config(cases())]
    /// T-23 and T-29 in every interleaving: whatever comes of the requests, and
    /// in whatever order answers, rows, fills and reads come through, over one
    /// connection or two and with either lost, both orders of each modify end
    /// once, as Bitget has it, no modify is sent twice, and every fill counts
    /// once.
    #[test]
    fn a_modify_comes_to_what_bitget_made_of_it(
        split in any::<bool>(),
        asks in proptest::collection::vec((0_usize..20, 0_usize..3, 1_usize..7), 1..4),
        cancel_at in 0_usize..40,
        steps in proptest::collection::vec((0_u8..10, 0_usize..8), 0..40),
    ) {
        modify_through(split, false, &asks, cancel_at, &steps);
    }

    /// T-29: with requests that come to Bitget as they were written, two
    /// connections give what one does.
    #[test]
    fn two_connections_give_what_one_does(
        asks in proptest::collection::vec((0_usize..20, 0_usize..3, 1_usize..7), 1..4),
        cancel_at in 0_usize..40,
        steps in proptest::collection::vec((0_u8..6, 0_usize..8), 0..40),
    ) {
        let one = modify_through(false, true, &asks, cancel_at, &steps);
        let two = modify_through(true, true, &asks, cancel_at, &steps);
        prop_assert_eq!(one, two);
    }
}
