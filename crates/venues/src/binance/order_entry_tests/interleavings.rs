//! A USD-M order that the session sweeps while the order manager cancels or
//! modifies it and it fills, in every order in which the requests, their
//! answers, and the user data stream can arrive. A real order manager takes
//! each event: one it refuses would end the live loop.

use super::*;
use crate::binance::orders::BinanceOrders;
use monte_actors::OrderIntent;
use monte_execution::OrderManager;
use std::collections::{HashSet, VecDeque};

const NOW: u64 = 1_700_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The order manager asks to cancel the newest order, or to modify it.
    Cancel,
    Modify,
    /// The session takes the oldest request of the order manager.
    Take,
    SweepWs,
    SweepRest,
    /// Binance handles the request at this place among those sent.
    Handle(usize),
    /// The answer at this place among those given reaches the session.
    Answer(usize),
    /// So does the next event of the user data stream.
    Stream,
    Fill,
}

/// What may still happen, and what Binance refuses.
#[derive(Clone, Copy, Debug)]
struct Case {
    cancels: u8,
    modifies: u8,
    ws_sweeps: u8,
    rest_sweeps: u8,
    /// How much one fill takes, of the 10 steps the order is for.
    fill: Option<u64>,
    /// Refuse the first request of this method.
    refuses: Option<&'static str>,
}

#[derive(Debug)]
struct Booked {
    cloid: String,
    total: u64,
    filled: u64,
    open: bool,
}

struct World {
    left: Case,
    manager: OrderManager,
    orders: BinanceOrders,
    newest: InternalOrderId,
    asked: VecDeque<OrderRequest>,
    sent: Vec<Value>,
    answers: Vec<Value>,
    stream: VecDeque<Value>,
    book: Option<Booked>,
    events: Vec<String>,
}

fn qty(steps: u64) -> String {
    format!("0.{steps:03}")
}

fn steps(qty: &Value) -> u64 {
    (qty.as_str().unwrap().parse::<f64>().unwrap() * 1_000.0).round() as u64
}

impl World {
    /// A bid for 10 steps, sent and not handled yet.
    fn new(case: Case) -> Self {
        let mut world = Self {
            left: case,
            manager: OrderManager::new("test"),
            orders: order_state(Category::Perp).0,
            newest: InternalOrderId::from(""),
            asked: VecDeque::new(),
            sent: Vec::new(),
            answers: Vec::new(),
            stream: VecDeque::new(),
            book: None,
            events: Vec::new(),
        };
        world.ask(OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("BINANCE.BTCUSDTP"),
            side: Side::Buy,
            // Above the 80010 that `perp_update` fills at.
            price: 80_020.0,
            quantity: 0.010,
            post_only: true,
        });
        world.take();
        world
    }

    fn ask(&mut self, intent: OrderIntent) {
        for request in self.manager.apply_intents([intent], NOW).unwrap() {
            match &request {
                OrderRequest::Submit(submit) => self.newest = submit.internal_order_id.clone(),
                OrderRequest::Replace(replace) => {
                    self.newest = replace.submit.internal_order_id.clone();
                }
                OrderRequest::Cancel(_) => {}
            }
            self.asked.push_back(request);
        }
    }

    fn tell(&mut self, events: Vec<VenueEvent>) {
        for line in summary(&events) {
            self.events.push(line);
        }
        for event in events {
            if let Err(error) = self.manager.apply_order_event(event.event) {
                panic!(
                    "the order manager refused the last of {:?}: {error:?}",
                    self.events
                );
            }
        }
    }

    fn send(&mut self, payload: &str) {
        self.sent.push(serde_json::from_str(payload).unwrap());
    }

    fn take(&mut self) {
        let request = self.asked.pop_front().unwrap();
        let prepared = match &request {
            OrderRequest::Submit(submit) => self.orders.prepare_submit(submit, NOW, NOW),
            OrderRequest::Replace(replace) => self.orders.prepare_replace(replace, NOW, NOW),
            OrderRequest::Cancel(cancel) => {
                self.orders
                    .prepare_cancel(&cancel.internal_order_id, NOW, NOW)
            }
        };
        match prepared {
            Ok(request) => self.send(&request.payload),
            Err(events) => self.tell(events),
        }
    }

    fn sweep(&mut self) {
        for id in self.orders.unswept() {
            if let Some(request) = self.orders.prepare_sweep(&id, NOW) {
                assert!(request.internal_order_ids.is_empty());
                self.send(&request.payload);
            }
        }
    }

    fn push(&mut self, kind: &str, status: &str, last: u64) {
        let book = self.book.as_ref().unwrap();
        self.stream.push_back(perp_update(
            &book.cloid,
            kind,
            status,
            &qty(last),
            &qty(book.filled),
            &qty(book.total),
            if last > 0 { 9 } else { 0 },
        ));
    }

    /// Take the order off the book if it is there.
    fn pull(&mut self) -> bool {
        let Some(book) = self.book.as_mut().filter(|book| book.open) else {
            return false;
        };
        book.open = false;
        self.push("CANCELED", "CANCELED", 0);
        true
    }

    fn handle(&mut self, request: &Value) -> Value {
        let method = request["method"].as_str().unwrap();
        let params = &request["params"];
        let refuse = |status: u64, code: i64| json!({"id": request["id"], "status": status, "error": {"code": code, "msg": "no"}});
        if self.left.refuses == Some(method) {
            self.left.refuses = None;
            return match method {
                "order.cancel" => refuse(429, -1003),
                _ => refuse(400, -4014),
            };
        }
        let status = match method {
            "order.place" => {
                self.book = Some(Booked {
                    cloid: params["newClientOrderId"].as_str().unwrap().to_owned(),
                    total: steps(&params["quantity"]),
                    filled: 0,
                    open: true,
                });
                self.push("NEW", "NEW", 0);
                "NEW"
            }
            "order.cancel" => {
                if !self.pull() {
                    return refuse(400, -2011);
                }
                "CANCELED"
            }
            "order.modify" => {
                let Some(book) = self.book.as_mut().filter(|book| book.open) else {
                    return refuse(400, -2013);
                };
                book.total = steps(&params["quantity"]);
                self.push("AMENDMENT", "NEW", 0);
                "NEW"
            }
            other => panic!("{other}"),
        };
        let book = self.book.as_ref().unwrap();
        json!({"id": request["id"], "status": 200, "result": {
            "orderId": 500, "origQty": qty(book.total), "executedQty": qty(book.filled),
            "status": status, "updateTime": NOW
        }})
    }

    fn step(&mut self, step: Step) {
        match step {
            Step::Cancel => {
                self.left.cancels -= 1;
                self.ask(OrderIntent::CancelOrder {
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from("BINANCE.BTCUSDTP"),
                    internal_order_id: self.newest.clone(),
                });
            }
            Step::Modify => {
                self.left.modifies -= 1;
                self.ask(OrderIntent::ModifyLimit {
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from("BINANCE.BTCUSDTP"),
                    side: Side::Buy,
                    price: 80_030.0,
                    quantity: 0.010,
                });
            }
            Step::Take => self.take(),
            Step::SweepWs => {
                self.left.ws_sweeps -= 1;
                self.sweep();
            }
            Step::SweepRest => {
                self.left.rest_sweeps -= 1;
                self.pull();
            }
            Step::Handle(at) => {
                let request = self.sent.remove(at);
                let answer = self.handle(&request);
                self.answers.push(answer);
            }
            Step::Answer(at) => {
                let answer = self.answers.remove(at);
                let events = self.orders.on_ws_reply(&answer, NOW).unwrap();
                self.tell(events);
                for request in self.orders.drain_deferred_cancels(NOW) {
                    self.send(&request.payload);
                }
            }
            Step::Stream => {
                let event = self.stream.pop_front().unwrap();
                let events = self.orders.on_perp_stream_event(&event, NOW).unwrap();
                self.tell(events);
            }
            Step::Fill => {
                let last = self.left.fill.take().unwrap();
                let book = self.book.as_mut().unwrap();
                book.filled += last;
                book.open = book.filled < book.total;
                let status = if book.open {
                    "PARTIALLY_FILLED"
                } else {
                    "FILLED"
                };
                self.push("TRADE", status, last);
            }
        }
        assert_eq!(self.orders.needs_recovery, None);
    }

    fn possible(&self) -> Vec<Step> {
        let mut steps = Vec::new();
        let open = self
            .manager
            .live_order(&self.newest)
            .is_some_and(|order| order.is_open());
        let on_book = self.book.as_ref().is_some_and(|book| book.open);
        for (step, is_possible) in [
            (Step::Cancel, self.left.cancels > 0 && open),
            (Step::Modify, self.left.modifies > 0 && open),
            (Step::Take, !self.asked.is_empty()),
            (
                Step::SweepWs,
                self.left.ws_sweeps > 0 && !self.orders.unswept().is_empty(),
            ),
            (Step::SweepRest, self.left.rest_sweeps > 0 && on_book),
            (Step::Stream, !self.stream.is_empty()),
            (Step::Fill, self.left.fill.is_some() && on_book),
        ] {
            if is_possible {
                steps.push(step);
            }
        }
        steps.extend((0..self.sent.len()).map(Step::Handle));
        steps.extend((0..self.answers.len()).map(Step::Answer));
        steps
    }

    /// Everything that decides what can happen next.
    fn fingerprint(&self) -> String {
        fn sorted(lines: impl Iterator<Item = String>) -> Vec<String> {
            let mut lines: Vec<_> = lines.collect();
            lines.sort();
            lines
        }
        let orders = &self.orders;
        format!(
            "{:?}",
            (
                (self.left, self.manager.orders(), &self.newest, &self.asked),
                (&self.sent, &self.answers, &self.stream, &self.book),
                sorted(orders.orders.values().map(|order| format!("{order:?}"))),
                sorted(orders.inflight.iter().map(|entry| format!("{entry:?}"))),
                sorted(orders.by_cloid.iter().map(|entry| format!("{entry:?}"))),
                sorted(orders.by_oid.iter().map(|entry| format!("{entry:?}"))),
                &orders.seen_trades,
            )
        )
    }

    /// Sweep on until the order is gone: both sides must agree that it is.
    fn finish(&mut self) {
        for _ in 0..4 {
            while let Some(step) = self.possible().into_iter().find(|step| {
                matches!(
                    step,
                    Step::Take | Step::Stream | Step::Handle(_) | Step::Answer(_)
                )
            }) {
                self.step(step);
            }
            self.sweep();
        }
        assert!(
            self.sent.is_empty() && !self.orders.has_open_orders(),
            "still open"
        );
        assert!(
            !self.manager.has_open_orders(),
            "{:?}",
            self.manager.orders()
        );
        assert!(self.book.as_ref().is_none_or(|book| !book.open));
    }
}

/// Prints the steps that led to a panic.
struct Path<'a>(&'a Case, &'a [Step]);

impl Drop for Path<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{:?}: {:?}", self.0, self.1);
        }
    }
}

/// Run every sequence of steps from the start, each state once, and return how
/// many there are.
fn explore(case: Case) -> usize {
    let mut seen = HashSet::new();
    let mut paths = vec![Vec::new()];
    while let Some(path) = paths.pop() {
        let _path = Path(&case, &path);
        let mut world = World::new(case);
        for step in &path {
            world.step(*step);
        }
        if !seen.insert(world.fingerprint()) {
            continue;
        }
        for step in world.possible() {
            let mut next = path.clone();
            next.push(step);
            paths.push(next);
        }
        world.finish();
    }
    seen.len()
}

#[test]
fn every_interleaving_of_a_sweep_and_the_order_managers_requests_is_accepted() {
    let mut states = 0;
    for (cancels, modifies) in [(0, 0), (1, 0), (0, 1)] {
        let refusals = match (cancels, modifies) {
            (0, 0) => vec![None, Some("order.place"), Some("order.cancel")],
            (_, 0) => vec![None, Some("order.cancel")],
            _ => vec![None, Some("order.cancel"), Some("order.modify")],
        };
        for (ws_sweeps, rest_sweeps) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
            for fill in [None, Some(3), Some(10)] {
                for refuses in &refusals {
                    states += explore(Case {
                        cancels,
                        modifies,
                        ws_sweeps,
                        rest_sweeps,
                        fill,
                        refuses: *refuses,
                    });
                }
            }
        }
    }
    eprintln!("{states} states");
}
