//! The live gate of a USD-M session, end to end: the dead-man switch, the
//! commission check, the rate limits, and the market's rules. Every time of
//! the switch is a tenth of the default: 3 s of countdown, renewed each
//! second, no opening below 2 s, and our own cancel-all below 1 s.

use super::*;
use crate::binance::live::BinanceLiveGate;
use crate::binance::{DmsTiming, FEE_TOLERANCE_BPS, FeeRates};
use crate::bitget::DcpLease;
use monte_actors::OrderIntent;
use monte_execution::{ExecutionError, OrderManager};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const PERP: &str = "BINANCE.BTCUSDTP";
const COUNTDOWN: &str = "POST /fapi/v1/countdownCancelAll 3000";
const STOP: &str = "POST /fapi/v1/countdownCancelAll 0";
const CANCEL_ALL: &str = "DELETE /fapi/v1/allOpenOrders";
const OPEN_ORDERS: &str = "GET /fapi/v1/openOrders";

struct Gated {
    fake: FakeBinance,
    config: BinanceLiveConfig,
    engine_lease: Arc<DcpLease>,
    lock_dir: PathBuf,
}

impl Drop for Gated {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.lock_dir);
    }
}

impl Gated {
    fn new() -> Self {
        Self::scaled_down(10)
    }

    /// With every time of the switch divided by `divisor`, and an engine whose
    /// loop is always heard from and lets the switch be stopped.
    fn scaled_down(divisor: u32) -> Self {
        let lease = DcpLease::new(Duration::MAX);
        lease.permit_disarm();
        Self::with_engine(divisor, lease)
    }

    fn with_engine(divisor: u32, engine_lease: DcpLease) -> Self {
        let engine_lease = Arc::new(engine_lease);
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let lock_dir = std::env::temp_dir().join(format!(
            "monte-gate-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&lock_dir).unwrap();
        let fake = FakeBinance::start(Category::Perp);
        let config = BinanceLiveConfig {
            live_gate: Some(BinanceLiveGate {
                fees: FeeRates::new(2.0, 4.0, FEE_TOLERANCE_BPS).unwrap(),
                dms: DmsTiming::default().scaled_down(divisor),
                lock_dir: lock_dir.clone(),
                lock_account: "424242".into(),
                account_probe_url: Some(fake.rest_url.clone()),
                rules_refresh: Duration::from_millis(240),
                engine_lease: Arc::clone(&engine_lease),
            }),
            ..fake.config(Category::Perp)
        };
        Self {
            fake,
            config,
            engine_lease,
            lock_dir,
        }
    }

    fn start(&self) -> Result<WorkerVenue, ExecutionError> {
        let limits = RecoveryLimits {
            poll: Duration::from_millis(50),
            ..RecoveryLimits::default()
        };
        spawn_live_venue_with(self.config.clone(), limits).map(|(venue, _)| venue)
    }

    fn refuses_to_start(&self) -> String {
        self.start()
            .err()
            .expect("should refuse to start")
            .message()
            .to_owned()
    }

    fn set(&self, change: impl FnOnce(&mut FakeState)) {
        change(&mut self.fake.state.lock().unwrap());
    }

    fn log(&self) -> Vec<(Instant, String)> {
        self.fake.state.lock().unwrap().log.clone()
    }

    fn count(&self, entry: &str) -> usize {
        self.log().iter().filter(|(_, e)| e == entry).count()
    }

    fn last(&self, entry: &str) -> Instant {
        let log = self.log();
        log.iter().rfind(|(_, e)| e == entry).unwrap().0
    }

    fn open_cloids(&self) -> Vec<String> {
        let state = self.fake.state.lock().unwrap();
        let cloids = state.open_orders.iter().map(|o| o.client_order_id.clone());
        cloids.collect()
    }

    /// Fill `quantity` of the only open order, as maker at 80000.
    fn fill(&self, quantity: &str, commission: &str, asset: &str) {
        let cloid = self.open_cloids()[0].clone();
        let mut state = self.fake.state.lock().unwrap();
        state.next_tid += 1;
        let trade = state.next_tid;
        let order = state.all_orders[&cloid].clone();
        drop(state);
        self.fake.push_event(json!({
            "e": "ORDER_TRADE_UPDATE", "E": 1_700_000_005_000u64,
            "o": {"s": "BTCUSDT", "c": cloid, "i": order.order_id, "x": "TRADE",
                  "X": "PARTIALLY_FILLED", "l": quantity, "L": "80000", "z": quantity,
                  "n": commission, "N": asset, "m": true, "t": trade,
                  "T": 1_700_000_005_000u64}
        }));
    }
}

/// The order `next_place_lost` kept from the book rests after all, still
/// without an answer.
fn lost_place_lands(s: &mut FakeState) {
    let params = s.lost_place.take().unwrap();
    let order = FakeOrder {
        order_id: 77,
        client_order_id: params["newClientOrderId"].as_str().unwrap().into(),
        symbol: "BTCUSDT".into(),
        side: "BUY".into(),
        price: "80000".into(),
        qty: "0.01".into(),
        executed_qty: "0".into(),
        status: "NEW".into(),
        post_only: true,
    };
    s.all_orders
        .insert(order.client_order_id.clone(), order.clone());
    s.open_orders.push(order);
}

/// The live loop's side of a session: a real order manager that makes the
/// requests and takes every event. An event it refuses would end the loop.
struct Engine {
    manager: OrderManager,
    venue: WorkerVenue,
    events: Vec<OrderEvent>,
}

impl Engine {
    fn start(gated: &Gated) -> Self {
        Self {
            manager: OrderManager::new("test"),
            venue: gated.start().unwrap(),
            events: Vec::new(),
        }
    }

    /// Send what `intent` asks for, and return the order it makes, if any.
    fn act(&mut self, intent: OrderIntent) -> Option<InternalOrderId> {
        let requests = self.manager.apply_intents([intent], 1).unwrap();
        let mut made = None;
        for request in requests {
            match request {
                OrderRequest::Submit(request) => {
                    made = Some(request.internal_order_id.clone());
                    self.venue.submit(request).unwrap();
                }
                OrderRequest::Replace(request) => {
                    made = Some(request.submit.internal_order_id.clone());
                    self.venue.replace(request).unwrap();
                }
                OrderRequest::Cancel(request) => self.venue.cancel(request).unwrap(),
            }
        }
        made
    }

    fn quote(&mut self, actor: &str) -> InternalOrderId {
        self.act(OrderIntent::SubmitLimit {
            actor_id: ActorId::from(actor),
            instrument: InstrumentId::from(PERP),
            side: Side::Buy,
            price: 80_000.0,
            quantity: 0.010,
            post_only: true,
        })
        .unwrap()
    }

    fn requote(&mut self, actor: &str, price: f64) -> Option<InternalOrderId> {
        self.act(OrderIntent::ModifyLimit {
            actor_id: ActorId::from(actor),
            instrument: InstrumentId::from(PERP),
            side: Side::Buy,
            price,
            quantity: 0.010,
        })
    }

    fn cancel(&mut self, actor: &str) {
        self.act(OrderIntent::Cancel {
            actor_id: ActorId::from(actor),
            instrument: InstrumentId::from(PERP),
            side: Side::Buy,
        });
    }

    fn pump(&mut self) {
        self.venue.check_health().unwrap();
        for event in self.venue.poll() {
            let shown = format!("{event:?}");
            if let Err(error) = self.manager.apply_order_event(event.clone()) {
                panic!("the order manager refused {shown}: {error:?}");
            }
            self.events.push(event);
        }
    }

    fn pump_until(&mut self, what: &str, mut done: impl FnMut(&Self) -> bool) {
        wait_until(what, Duration::from_secs(10), || {
            self.pump();
            done(self)
        });
    }

    /// The names of the events of `id`, in order.
    fn story(&self, id: &InternalOrderId) -> Vec<&'static str> {
        let of_id = self.events.iter().filter(|e| e.internal_order_id() == id);
        of_id
            .map(|event| match event {
                OrderEvent::Accepted { .. } => "accepted",
                OrderEvent::CancelAccepted { .. } => "cancelled",
                OrderEvent::CancelRejected { .. } => "cancel refused",
                OrderEvent::Expired { .. } => "expired",
                OrderEvent::Rejected { .. } => "rejected",
                other => panic!("{other:?}"),
            })
            .collect()
    }

    /// Nothing is left open on either side, and it stays so.
    fn all_ended(&mut self, gated: &Gated) {
        self.pump_until("every order ended", |engine| {
            !engine.manager.has_open_orders()
        });
        std::thread::sleep(Duration::from_millis(100));
        self.pump();
        assert!(!self.manager.has_open_orders());
        assert_eq!(gated.open_cloids(), Vec::<String>::new());
    }
}

fn wait_until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn opening(id: &str) -> SubmitOrderRequest {
    submit(id, PERP, Side::Buy, 80000.0, 0.010, true)
}

fn hedge(id: &str) -> SubmitOrderRequest {
    SubmitOrderRequest {
        order_type: OrderType::Ioc,
        time_in_force: TimeInForce::Ioc,
        ..submit(id, PERP, Side::Buy, 80000.0, 0.010, false)
    }
}

fn reducing(id: &str) -> SubmitOrderRequest {
    SubmitOrderRequest {
        reduce_only: true,
        ..submit(id, PERP, Side::Sell, 80000.0, 0.010, true)
    }
}

/// What became of `request`: `None` if it was accepted, or why it was not.
fn outcome(venue: &mut WorkerVenue, request: SubmitOrderRequest) -> Option<RejectReason> {
    let id = request.internal_order_id.clone();
    venue.submit(request).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        for event in venue.poll() {
            match event {
                OrderEvent::Accepted {
                    internal_order_id, ..
                } if internal_order_id == id => return None,
                OrderEvent::Rejected {
                    internal_order_id,
                    reason,
                    ..
                } if internal_order_id == id => return Some(reason),
                _ => {}
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("no answer for {id:?}");
}

fn accepted(venue: &mut WorkerVenue, request: SubmitOrderRequest) {
    let id = request.internal_order_id.clone();
    assert_eq!(outcome(venue, request), None, "{id:?}");
}

/// Assert that `request` was held back here as a failure to send, for a reason
/// that says `why`.
fn held_back(gated: &Gated, venue: &mut WorkerVenue, request: SubmitOrderRequest, why: &str) {
    let placed = gated.count("order.place");
    match outcome(venue, request) {
        Some(RejectReason::NotSent(text)) => assert!(text.contains(why), "{text}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(gated.count("order.place"), placed, "it was sent");
}

/// Assert that `request` was held back here over a rate limit that should
/// pass, for a reason that says `why`.
fn no_room(gated: &Gated, venue: &mut WorkerVenue, request: SubmitOrderRequest, why: &str) {
    let placed = gated.count("order.place");
    match outcome(venue, request) {
        Some(RejectReason::NoFreeSlot(text)) => {
            assert!(text.starts_with("binance_rate_limit: "), "{text}");
            assert!(text.contains(why), "{text}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(gated.count("order.place"), placed, "it was sent");
}

fn fatal_error(venue: &mut WorkerVenue) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Err(error) = venue.check_health() {
            return error.message().to_owned();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("the session did not stop");
}

// --- Startup refusals (T-45, T-56) ---

/// Commissions above the configured ones, or unknown, refuse startup before
/// anything about the account is changed.
#[test]
fn startup_refuses_commissions_above_the_configured_or_unknown() {
    for (maker, taker, starts) in [
        ("0.0002", "0.0004", true),
        ("-0.0001", "0.0003", true),
        ("0.00021", "0.00041", true), // At the tolerance of 0.1 bps.
        ("0.00022", "0.0004", false),
        ("0.0002", "0.00042", false),
    ] {
        let gated = Gated::new();
        gated.set(|s| s.commission = (maker.into(), taker.into()));
        if starts {
            drop(gated.start().unwrap());
            continue;
        }
        let refused = gated.refuses_to_start();
        assert!(refused.contains("above the configured"), "{refused}");
        assert_eq!(changes(&gated), Vec::<String>::new());
    }

    let gated = Gated::new();
    gated.set(|s| s.commission_refused = true);
    let refused = gated.refuses_to_start();
    assert!(refused.contains("commissionRate"), "{refused}");
    assert_eq!(changes(&gated), Vec::<String>::new());
}

/// Everything sent that is not a read.
fn changes(gated: &Gated) -> Vec<String> {
    let log = gated.log().into_iter().map(|(_, entry)| entry);
    log.filter(|entry| !entry.starts_with("GET ")).collect()
}

#[test]
fn startup_refuses_a_portfolio_margin_account_and_a_papi_endpoint() {
    for retail in [false, true] {
        let gated = Gated::new();
        gated.set(|s| {
            s.portfolio_margin = !retail;
            s.portfolio_margin_retail = retail;
        });
        let refused = gated.refuses_to_start();
        assert!(refused.contains("/papi"), "{refused}");
        assert_eq!(changes(&gated), Vec::<String>::new());
    }

    // Refused with the gate off as well, before anything is sent.
    for gate in [true, false] {
        let mut gated = Gated::new();
        gated.config.rest_url = format!("{}/papi/v1", gated.fake.rest_url);
        if !gate {
            gated.config.live_gate = None;
        }
        let refused = gated.refuses_to_start();
        assert!(refused.contains("/papi"), "{refused}");
        assert!(gated.log().is_empty(), "{:?}", gated.log());
    }
}

#[test]
fn a_second_instance_on_the_same_market_refuses_to_start() {
    let gated = Gated::new();
    let first = gated.start().unwrap();
    let sent = gated.count("POST /fapi/v1/leverage");
    let refused = gated.refuses_to_start();
    assert!(
        refused.contains("another instance already trades"),
        "{refused}"
    );
    assert_eq!(gated.count("POST /fapi/v1/leverage"), sent);
    drop(first);
    drop(gated.start().unwrap());
}

// --- The dead-man switch (T-48) ---

/// The switch is armed after the book is cleared, and a session that cannot
/// arm it does not start.
#[test]
fn no_session_starts_without_the_switch_armed_on_a_cleared_book() {
    let gated = Gated::new();
    let resting = |s: &mut FakeState| {
        s.open_orders.push(FakeOrder {
            order_id: 7,
            client_order_id: "old_1".into(),
            symbol: "BTCUSDT".into(),
            side: "BUY".into(),
            price: "50000".into(),
            qty: "0.010".into(),
            executed_qty: "0".into(),
            status: "NEW".into(),
            post_only: true,
        });
        s.countdown_refused = Some("503 Service Unavailable");
    };
    gated.set(resting);
    let refused = gated.refuses_to_start();
    assert!(
        refused.contains("cannot arm the dead-man switch"),
        "{refused}"
    );
    assert_eq!(gated.count("order.place"), 0);

    gated.set(|s| {
        resting(s);
        s.countdown_refused = None;
        s.log.clear();
    });
    let mut venue = gated.start().unwrap();
    accepted(&mut venue, opening("p1"));
    let log: Vec<String> = gated.log().into_iter().map(|(_, entry)| entry).collect();
    let at = |entry: &str| log.iter().position(|e| e == entry).unwrap();
    let armed = at(COUNTDOWN);
    assert!(
        at(CANCEL_ALL) < armed && armed < at("order.place"),
        "{log:?}"
    );
    let checked = log[at(CANCEL_ALL)..armed].iter().any(|e| e == OPEN_ORDERS);
    assert!(
        checked,
        "the book was not read after the cancel-all: {log:?}"
    );
}

/// The whole of a lease that is not renewed: opening stops, then our own
/// cancel-all, both on time; the term runs out; and the switch is armed again
/// only once orders, fills, and position were read.
#[test]
fn a_lease_not_renewed_stops_opening_then_sweeps_then_reconciles() {
    let gated = Gated::new();
    let mut venue = gated.start().unwrap();
    accepted(&mut venue, opening("p1"));
    gated.set(|s| s.countdown_refused = Some("503 Service Unavailable"));
    let armed = gated.last(COUNTDOWN);
    let swept = gated.count(CANCEL_ALL);

    wait_until("the renewal is overdue", Duration::from_secs(3), || {
        armed.elapsed() > Duration::from_millis(1_250)
    });
    held_back(&gated, &mut venue, opening("p2"), "renewal is overdue");
    accepted(&mut venue, hedge("h1"));
    accepted(&mut venue, reducing("r1"));
    assert_eq!(gated.count(CANCEL_ALL), swept, "swept too early");

    wait_until("the orders are swept", Duration::from_secs(3), || {
        gated.count(CANCEL_ALL) > swept
    });
    let at = armed.elapsed();
    let (from, to) = (Duration::from_millis(1_990), Duration::from_millis(2_900));
    assert!(
        at > from && at < to,
        "swept {at:?} after the switch was armed"
    );
    wait_until("the book is empty", Duration::from_secs(1), || {
        gated.open_cloids().is_empty()
    });

    // It ran out: nothing is sent, and the switch is not armed, until the
    // session has read where it stands.
    let expired = armed + Duration::from_secs(3);
    let reads = [
        OPEN_ORDERS,
        "GET /fapi/v1/userTrades",
        "GET /fapi/v2/account",
    ];
    gated.set(|s| s.countdown_refused = None);
    let renewals = gated.count(COUNTDOWN);
    if Instant::now() < expired - Duration::from_millis(200) {
        // A renewal that still makes it keeps the lease; make it miss again.
        gated.set(|s| s.countdown_refused = Some("503 Service Unavailable"));
        wait_until("the switch ran out", Duration::from_secs(3), || {
            Instant::now() > expired
        });
        gated.set(|s| s.countdown_refused = None);
    }
    wait_until("the switch is armed again", Duration::from_secs(5), || {
        gated.count(COUNTDOWN) > renewals && gated.last(COUNTDOWN) > expired
    });
    let log = gated.log();
    let rearmed = log
        .iter()
        .position(|(at, entry)| *at > expired && entry == COUNTDOWN)
        .unwrap();
    for read in reads {
        let seen = log[..rearmed]
            .iter()
            .any(|(at, e)| *at > expired && e == read);
        assert!(seen, "armed again without {read}");
    }
    wait_until("orders go out again", Duration::from_secs(3), || {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = format!("again{}", NEXT.fetch_add(1, Ordering::Relaxed));
        outcome(&mut venue, opening(&id)).is_none()
    });
}

/// With REST refusing the cancel-all, the orders go over the WebSocket API.
#[test]
fn a_sweep_rest_refuses_goes_over_the_websocket() {
    let gated = Gated::new();
    let mut venue = gated.start().unwrap();
    accepted(&mut venue, opening("p1"));
    gated.set(|s| {
        s.countdown_refused = Some("503 Service Unavailable");
        s.cancel_all_refused = true;
    });
    wait_until("the order is cancelled", Duration::from_secs(4), || {
        gated.open_cloids().is_empty()
    });
    assert!(gated.count("order.cancel") >= 1);
    gated.set(|s| s.cancel_all_refused = false);
}

/// Orders the session takes down by itself, over either way, end as expired:
/// the order manager asked to cancel none of them, whether it holds one as
/// resting or still waits for its answer. Those it cancels end as cancelled.
#[test]
fn the_order_manager_takes_every_end_of_a_sweep_and_of_a_cancel() {
    for over_websocket in [true, false] {
        let gated = Gated::new();
        let mut engine = Engine::start(&gated);
        let resting = ["Quoter:a", "Quoter:b"].map(|actor| engine.quote(actor));
        let asked = engine.quote("Quoter:c");
        engine.pump_until("the orders rest", |engine| engine.events.len() == 3);
        gated.set(|s| s.next_place_lost = true);
        let unanswered = engine.quote("Quoter:d");
        wait_until("it is sent", Duration::from_secs(2), || {
            gated.fake.state.lock().unwrap().lost_place.is_some()
        });
        gated.set(|s| {
            lost_place_lands(s);
            s.countdown_refused = Some("503 Service Unavailable");
            s.cancel_all_refused = over_websocket;
        });
        engine.cancel("Quoter:c");
        engine.all_ended(&gated);
        for id in &resting {
            assert_eq!(engine.story(id), ["accepted", "expired"]);
        }
        assert_eq!(engine.story(&unanswered), ["expired"]);
        assert_eq!(engine.story(&asked), ["accepted", "cancelled"]);
        let cancels = if over_websocket { 4 } else { 1 };
        assert_eq!(gated.count("order.cancel"), cancels);

        // The session goes on, and so does the order manager.
        gated.set(|s| {
            s.countdown_refused = None;
            s.cancel_all_refused = false;
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let id = engine.quote("Quoter:a");
            engine.pump_until("it is answered", |engine| !engine.story(&id).is_empty());
            if engine.story(&id) == ["accepted"] {
                break;
            }
            assert!(Instant::now() < deadline, "no order rests again");
            std::thread::sleep(Duration::from_millis(20));
        }
        engine.cancel("Quoter:a");
        engine.all_ended(&gated);
    }
}

/// The order manager cancels and modifies orders the session is sweeping, and
/// the answers come back either way round.
#[test]
fn a_cancel_that_meets_a_sweep_ends_the_order_once() {
    for sweep_answered_first in [true, false] {
        let gated = Gated::scaled_down(5);
        let mut engine = Engine::start(&gated);
        let ids = ["Quoter:a", "Quoter:b", "Quoter:c"].map(|actor| engine.quote(actor));
        engine.pump_until("the orders rest", |engine| engine.events.len() == 3);
        gated.set(|s| {
            s.countdown_refused = Some("503 Service Unavailable");
            s.cancel_all_refused = true;
            s.hold_cancel_answers = true;
        });
        let held = |count: usize| {
            wait_until("the cancels are sent", Duration::from_secs(8), || {
                gated.fake.state.lock().unwrap().held_answers.len() == count
            });
        };
        held(3);
        engine.cancel("Quoter:a");
        // Too late for a new order, so this only cancels the old one.
        let child = engine.requote("Quoter:b", 80_001.0).unwrap();
        held(5);
        gated.set(|s| {
            let mut answers = std::mem::take(&mut s.held_answers);
            if !sweep_answered_first {
                answers.reverse();
            }
            for answer in answers {
                s.ws_api_tx.as_ref().unwrap().send(answer).unwrap();
            }
            s.hold_cancel_answers = false;
        });
        engine.all_ended(&gated);
        let [a, b, c] = &ids;
        let asked: &[&str] = if sweep_answered_first {
            &["accepted", "cancelled"]
        } else {
            // Binance no longer knows the order when our cancel gets there.
            &["accepted", "cancel refused", "expired"]
        };
        assert_eq!(engine.story(a), asked);
        assert_eq!(engine.story(b), asked);
        assert_eq!(engine.story(&child), ["rejected"]);
        assert_eq!(engine.story(c), ["accepted", "expired"]);
    }
}

/// Binance fails on a cancel of our sweep, which may or may not have reached
/// the book. The session finds out by a recovery, though the switch is renewed
/// again by then and nothing else would ask, and the order ends once.
#[test]
fn a_sweep_answered_with_a_server_error_is_reconciled() {
    let gated = Gated::scaled_down(4);
    let mut engine = Engine::start(&gated);
    let id = engine.quote("Quoter:a");
    engine.pump_until("the order rests", |engine| {
        engine.story(&id) == ["accepted"]
    });
    gated.set(|s| {
        s.countdown_refused = Some("503 Service Unavailable");
        s.cancel_all_refused = true;
        s.hold_cancel_answers = true;
    });
    wait_until("the sweep is sent", Duration::from_secs(8), || {
        gated.fake.state.lock().unwrap().held_answers.len() == 1
    });
    let refused = gated.count("POST /fapi/v1/countdownCancelAll 7500");
    gated.set(|s| {
        s.countdown_refused = None;
        s.cancel_all_refused = false;
        s.hold_cancel_answers = false;
    });
    wait_until("the switch is renewed", Duration::from_secs(2), || {
        gated.count("POST /fapi/v1/countdownCancelAll 7500") > refused
    });
    std::thread::sleep(Duration::from_millis(300));
    engine.pump();
    assert_eq!(engine.story(&id), ["accepted"], "ended before the answer");

    // Only a recovery asks after an order by itself.
    let query = "GET /fapi/v1/order";
    let asked = gated.count(query);
    gated.set(|s| {
        let held: Value = serde_json::from_str(&s.held_answers.remove(0)).unwrap();
        let answer = json!({
            "id": held["id"], "status": 503,
            "error": {"code": -1008, "msg": "Request throttled by system-level protection."}
        });
        s.ws_api_tx
            .as_ref()
            .unwrap()
            .send(answer.to_string())
            .unwrap();
    });
    engine.all_ended(&gated);
    assert_eq!(engine.story(&id), ["accepted", "expired"]);
    assert!(gated.count(query) > asked, "no recovery ran");
    assert_eq!(gated.count("order.cancel"), 1);
}

// --- The engine's heartbeat ---

/// As long as the engine's loop is heard from, the switch is renewed over and
/// over and no order is held back.
#[test]
fn a_beating_engine_keeps_the_switch_renewed() {
    let gated = Gated::with_engine(10, DcpLease::new(Duration::from_secs(1)));
    let mut engine = Engine::start(&gated);
    let first = gated.count(COUNTDOWN);
    let swept = gated.count(CANCEL_ALL);
    let mut turn = 0u32;
    while gated.count(COUNTDOWN) < first + 4 {
        turn += 1;
        assert!(turn < 1_000, "not renewed");
        gated.engine_lease.touch(Instant::now());
        if turn % 2 == 1 {
            engine.quote("Quoter:a");
        } else {
            engine.cancel("Quoter:a");
        }
        std::thread::sleep(Duration::from_millis(60));
        engine.pump();
        let refused = engine
            .events
            .iter()
            .find(|event| matches!(event, OrderEvent::Rejected { .. }));
        assert_eq!(refused, None);
    }
    assert!(gated.count("order.place") > 10);
    assert_eq!(
        gated.count(CANCEL_ALL),
        swept,
        "swept under a healthy engine"
    );
}

/// The engine hangs while the session's thread lives on: the switch is renewed
/// no more, nothing that adds risk goes out, and the resting order is
/// cancelled before the countdown ends. Once the loop is back, so is the
/// session.
#[test]
fn a_silent_engine_stops_the_renewals_and_loses_its_orders() {
    let gated = Gated::with_engine(10, DcpLease::new(Duration::from_secs(1)));
    let mut venue = gated.start().unwrap();
    let silent = Instant::now();
    gated.engine_lease.touch(silent);
    accepted(&mut venue, opening("p1"));
    wait_until("the lease lapses", Duration::from_secs(3), || {
        !gated.engine_lease.is_valid(Instant::now())
    });
    held_back(&gated, &mut venue, opening("p2"), "engine's lease");
    held_back(&gated, &mut venue, hedge("h1"), "engine's lease");
    accepted(&mut venue, reducing("r1"));
    let ended = wait_for_events(&mut venue, 2);
    assert!(
        matches!(
            ended[..],
            [OrderEvent::Expired { .. }, OrderEvent::Expired { .. }]
        ),
        "{ended:?}"
    );
    assert!(gated.open_cloids().is_empty());
    // The last renewal went out within the lease's second and runs 3 s; our own
    // cancel-all comes 1 s before that ends.
    let log = gated.log();
    let swept = log
        .iter()
        .find(|(at, entry)| *at > silent && entry == CANCEL_ALL);
    let swept = swept.unwrap().0 - silent;
    assert!(
        swept > Duration::from_millis(1_900) && swept < Duration::from_millis(3_900),
        "swept after {swept:?}"
    );

    // The switch has run out by now, and the session has recovered, but it does
    // not arm it for an engine that is still silent.
    std::thread::sleep(Duration::from_millis(5_500).saturating_sub(silent.elapsed()));
    let renewed = gated.last(COUNTDOWN).saturating_duration_since(silent);
    assert!(
        renewed < Duration::from_millis(1_500),
        "renewed after {renewed:?}"
    );
    venue.check_health().unwrap();
    held_back(&gated, &mut venue, opening("p3"), "engine's lease");

    let count = gated.count(COUNTDOWN);
    wait_until("the switch is armed again", Duration::from_secs(3), || {
        gated.engine_lease.touch(Instant::now());
        gated.count(COUNTDOWN) > count
    });
    std::thread::sleep(Duration::from_millis(50));
    accepted(&mut venue, opening("p4"));
}

/// The close still clears the book, but the switch keeps running unless the
/// lease permits stopping it: a takeover may not be done with the position.
#[test]
fn closing_stops_the_switch_only_if_the_engine_permits_it() {
    for revoked in [false, true] {
        let gated = Gated::with_engine(10, DcpLease::new(Duration::MAX));
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));
        if revoked {
            gated.engine_lease.permit_disarm();
            gated.engine_lease.revoke();
        }
        let closing = Instant::now();
        drop(venue);
        assert!(
            closing.elapsed() < Duration::from_millis(900),
            "waited for nothing"
        );
        assert_eq!(gated.count(STOP), 0);
        assert!(gated.open_cloids().is_empty());
    }
}

/// Orders go out and are modified without a break while the switch is renewed
/// again and again: a renewal that is merely due holds back nothing.
#[test]
fn healthy_renewals_hold_back_no_order() {
    const REFRESH: Duration = Duration::from_millis(2_500);
    let gated = Gated::scaled_down(4);
    let mut engine = Engine::start(&gated);
    let countdown = "POST /fapi/v1/countdownCancelAll 7500";
    let first = gated.count(countdown);
    let renewed = |gated: &Gated| gated.count(countdown) - first;
    engine.quote("Quoter:a");
    let mut turn = 0u32;
    while renewed(&gated) < 3 || gated.last(countdown).elapsed() < Duration::from_millis(300) {
        turn += 1;
        assert!(turn < 1_000, "not renewed");
        match turn % 4 {
            1 => {
                engine.quote("Quoter:b");
            }
            3 => engine.cancel("Quoter:b"),
            _ => {
                engine.requote("Quoter:a", 80_000.0 + f64::from(turn % 50));
            }
        }
        // Close together around the renewal, sparser between, to stay within
        // Binance's order limit.
        let age = gated.last(countdown).elapsed();
        let near = age + Duration::from_millis(50) >= REFRESH || age < Duration::from_millis(50);
        std::thread::sleep(Duration::from_millis(if near { 10 } else { 80 }));
        engine.pump();
        let refused = engine.events.iter().find(|event| {
            matches!(
                event,
                OrderEvent::Rejected { .. } | OrderEvent::CancelRejected { .. }
            )
        });
        assert_eq!(refused, None, "held back {age:?} after a renewal was sent");
    }
    assert!(gated.count("order.modify") > 20 && gated.count("order.place") > 10);
    engine.cancel("Quoter:a");
    engine.cancel("Quoter:b");
    engine.all_ended(&gated);
}

/// Another instance on the market ends the session for good: our own orders
/// are cancelled one by one, and the switch is left to its new owner.
#[test]
fn a_lost_lock_or_a_foreign_order_revokes_the_lease() {
    for foreign_order in [false, true] {
        let gated = Gated::new();
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));
        let swept = gated.count(CANCEL_ALL);
        if foreign_order {
            gated.fake.push_event(json!({
                "e": "ORDER_TRADE_UPDATE", "E": 1_700_000_005_000u64,
                "o": {"s": "BTCUSDT", "c": "someone-else", "i": 99, "x": "NEW", "X": "NEW",
                      "l": "0", "L": "0", "z": "0", "m": false, "t": 0,
                      "T": 1_700_000_005_000u64}
            }));
        } else {
            std::fs::remove_dir_all(&gated.lock_dir).unwrap();
        }
        let error = fatal_error(&mut venue);
        assert!(error.contains("revoked"), "{error}");
        wait_until("our order is cancelled", Duration::from_secs(3), || {
            gated.open_cloids().is_empty()
        });
        let renewed = gated.count(COUNTDOWN);
        std::thread::sleep(Duration::from_millis(1_300));
        assert_eq!(gated.count(COUNTDOWN), renewed, "renewed another's switch");
        drop(venue);
        assert_eq!(gated.count(STOP), 0, "stopped another's switch");
        assert_eq!(gated.count(CANCEL_ALL), swept, "cancelled another's orders");
        assert_eq!(gated.count("DELETE /fapi/v1/order"), 1);
    }
}

/// While orders stay on the book the close keeps renewing and does not stop
/// the switch. If they never go, the switch is left to take them.
#[test]
fn closing_stops_the_switch_only_once_the_book_is_empty() {
    for goes in [true, false] {
        let gated = Gated::new();
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));
        gated.set(|s| s.cancel_all_ignored = true);
        let armed = gated.last(COUNTDOWN);
        wait_until("a renewal is due soon", Duration::from_secs(2), || {
            armed.elapsed() > Duration::from_millis(600)
        });
        let state = Arc::clone(&gated.fake.state);
        let let_go = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(600));
            if goes {
                state.lock().unwrap().cancel_all_ignored = false;
            }
        });
        let closing = Instant::now();
        drop(venue);
        let_go.join().unwrap();
        let log = gated.log();
        let renewed = log.iter().any(|(at, e)| *at > closing && e == COUNTDOWN);
        assert!(renewed, "not renewed while closing");
        if goes {
            assert_eq!(log.last().unwrap().1, STOP, "{log:?}");
            let stopped = log.last().unwrap().0;
            assert!(stopped - closing > Duration::from_millis(590));
            assert_eq!(log[log.len() - 2].1, OPEN_ORDERS);
        } else {
            assert_eq!(gated.count(STOP), 0, "stopped with an order open");
        }
    }
}

/// An order Binance never answered may still arrive. It counts as unknown
/// until that is no longer possible, and is cancelled if it does.
#[test]
fn closing_waits_out_an_order_whose_fate_is_unknown() {
    for arrives in [true, false] {
        let gated = Gated::new();
        let mut venue = gated.start().unwrap();
        gated.set(|s| s.next_place_lost = true);
        venue.submit(opening("p1")).unwrap();
        wait_until("the order is sent", Duration::from_secs(2), || {
            gated.fake.state.lock().unwrap().lost_place.is_some()
        });
        let sent = Instant::now();
        let state = Arc::clone(&gated.fake.state);
        let arrival = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(250));
            if arrives {
                lost_place_lands(&mut state.lock().unwrap());
            }
        });
        drop(venue);
        arrival.join().unwrap();
        assert!(gated.open_cloids().is_empty());
        assert_eq!(gated.count(STOP), 1);
        let waited = gated.last(STOP) - sent;
        // 600 ms is when an order can no longer arrive.
        let least = Duration::from_millis(if arrives { 250 } else { 590 });
        assert!(waited >= least, "stopped after {waited:?}");
    }
}

// --- Commissions and rules while trading (T-45) ---

#[test]
fn fills_that_cost_more_than_configured_stop_opening_but_not_reducing() {
    let gated = Gated::new();
    let mut venue = gated.start().unwrap();
    accepted(&mut venue, opening("p1"));

    // 80 USDT at the configured 2 bps.
    gated.fill("0.001", "0.016", "USDT");
    let filled = wait_for_events(&mut venue, 1);
    assert!(
        matches!(filled[..], [OrderEvent::Filled { .. }]),
        "{filled:?}"
    );
    accepted(&mut venue, opening("p2"));

    // At 5 bps.
    gated.set(|s| s.open_orders.truncate(1));
    gated.fill("0.002", "0.040", "USDT");
    wait_for_events(&mut venue, 1);
    held_back(&gated, &mut venue, opening("p3"), "commission check");
    held_back(&gated, &mut venue, hedge("h1"), "commission check");
    accepted(&mut venue, reducing("r1"));
    venue.cancel(cancel("p1", PERP, Side::Buy)).unwrap();
    wait_until("the cancel is sent", Duration::from_secs(2), || {
        gated.count("order.cancel") == 1
    });
}

/// A commission in BNB counts at BNB's price when it was paid.
#[test]
fn a_commission_in_a_third_asset_is_priced_before_it_is_judged() {
    for (close, dear) in [(Some("800"), false), (Some("2000"), true), (None, true)] {
        let gated = Gated::new();
        gated.set(|s| s.bnb_close = close.map(str::to_owned));
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));
        // 0.016 USDT, 2 bps of 80 USDT, with BNB at 800.
        gated.fill("0.001", "0.00002", "BNB");
        wait_for_events(&mut venue, 1);
        wait_until("the price is read", Duration::from_secs(3), || {
            gated.count("GET /fapi/v1/klines") >= 1
        });
        std::thread::sleep(Duration::from_millis(100));
        if dear {
            held_back(&gated, &mut venue, opening("p2"), "commission check");
            accepted(&mut venue, reducing("r1"));
        } else {
            accepted(&mut venue, opening("p2"));
        }
    }
}

/// Orders are checked against the rules as they are now, and nothing is
/// opened while they cannot be read.
#[test]
fn changed_rules_are_taken_over_and_unreadable_ones_stop_opening() {
    let gated = Gated::new();
    let mut venue = gated.start().unwrap();
    accepted(&mut venue, opening("p1")); // 800 USDT.

    gated.set(|s| s.perp_min_notional = "1000".into());
    std::thread::sleep(Duration::from_millis(600));
    match outcome(&mut venue, opening("p2")) {
        Some(RejectReason::BelowMinimumValue(_)) => {}
        other => panic!("{other:?}"),
    }
    gated.set(|s| s.perp_min_notional = "100".into());
    std::thread::sleep(Duration::from_millis(600));
    accepted(&mut venue, opening("p3"));

    gated.set(|s| s.exchange_info_refused = Some(("503 Service Unavailable", -1001)));
    std::thread::sleep(Duration::from_millis(600));
    held_back(&gated, &mut venue, opening("p4"), "market rules");
    held_back(&gated, &mut venue, hedge("h1"), "market rules");
    accepted(&mut venue, reducing("r1"));
    gated.set(|s| s.exchange_info_refused = None);
    std::thread::sleep(Duration::from_millis(600));
    accepted(&mut venue, opening("p5"));
}

/// Rules that cannot be read over Binance's rate limit hold openings back as
/// orders that found no room, and openings resume by themselves once the rules
/// can be read again. Reducing goes on.
#[test]
fn a_rate_limit_on_the_rules_holds_openings_back_until_it_passes() {
    for refusal in [
        ("429 Too Many Requests\r\nRetry-After: 1", 0),
        ("418 I'm a teapot\r\nRetry-After: 1", 0),
        ("400 Bad Request", -1003),
    ] {
        let mut gated = Gated::new();
        gated.config.live_gate.as_mut().unwrap().rules_refresh = Duration::from_millis(600);
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));

        let reads = gated.count("GET /fapi/v1/exchangeInfo");
        gated.set(|s| s.exchange_info_refused = Some(refusal));
        wait_until("two reads are refused", Duration::from_secs(3), || {
            gated.count("GET /fapi/v1/exchangeInfo") > reads + 2
        });
        no_room(&gated, &mut venue, opening("p2"), "market rules");
        no_room(&gated, &mut venue, hedge("h1"), "market rules");
        accepted(&mut venue, reducing("r1"));

        gated.set(|s| s.exchange_info_refused = None);
        std::thread::sleep(Duration::from_millis(1300));
        accepted(&mut venue, opening("p3"));
    }
}

/// A rate limit that lasts past its grace is a failure to send, whether it is
/// the rules that cannot be read or the account that stays held.
#[test]
fn a_rate_limit_past_its_grace_is_a_failure() {
    for (rules, why) in [(true, "market rules"), (false, "this account's requests")] {
        let mut gated = Gated::new();
        // Ten reads of the rules are the grace: 2 s.
        gated.config.live_gate.as_mut().unwrap().rules_refresh = Duration::from_millis(200);
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));

        if rules {
            // No `Retry-After` on a 400, so nothing but the rules holds back.
            gated.set(|s| s.exchange_info_refused = Some(("400 Bad Request", -1003)));
        } else {
            gated.set(|s| s.next_place_error = Some((-1015, "Too many new orders.".to_owned())));
            assert!(outcome(&mut venue, opening("p2")).is_some());
        }
        std::thread::sleep(Duration::from_millis(500));
        no_room(&gated, &mut venue, opening("p3"), "");
        std::thread::sleep(Duration::from_secs(2));
        held_back(
            &gated,
            &mut venue,
            opening("p4"),
            "persistent rate limit for ",
        );
        held_back(&gated, &mut venue, hedge("h1"), why);
        accepted(&mut venue, reducing("r1"));
    }
}

// --- Rate limits ---

/// A 429 or 418, over REST or the WebSocket API, stops new risk at once.
/// Reducing and cancelling go on, and a replace that is held back still
/// cancels the old order.
#[test]
fn a_rate_limit_refusal_stops_new_risk_only() {
    for refusal in [
        Some("429 Too Many Requests\r\nRetry-After: 30"),
        Some("418 I'm a teapot\r\nRetry-After: 30"),
        None,
    ] {
        let mut gated = Gated::new();
        // The holds stay well within their grace.
        gated.config.live_gate.as_mut().unwrap().rules_refresh = Duration::from_secs(60);
        let mut venue = gated.start().unwrap();
        accepted(&mut venue, opening("p1"));
        accepted(&mut venue, opening("p2"));
        if let Some(status) = refusal {
            // The next renewal is refused, and the one after goes through.
            let renewals = gated.count(COUNTDOWN);
            gated.set(|s| s.countdown_refused = Some(status));
            wait_until("a renewal is refused", Duration::from_secs(3), || {
                gated.count(COUNTDOWN) > renewals
            });
            gated.set(|s| s.countdown_refused = None);
            wait_until("a renewal goes through", Duration::from_secs(3), || {
                gated.count(COUNTDOWN) > renewals + 1
            });
        } else {
            let refused = (-1003, "Too many requests.".to_owned());
            gated.set(|s| s.next_place_error = Some(refused));
            assert!(outcome(&mut venue, opening("p3")).is_some());
        }
        std::thread::sleep(Duration::from_millis(50));

        no_room(&gated, &mut venue, opening("p4"), "rate-limited");
        no_room(&gated, &mut venue, hedge("h1"), "rate-limited");
        accepted(&mut venue, reducing("r1"));
        venue
            .replace(ReplaceOrderRequest {
                cancel: cancel("p1", PERP, Side::Buy),
                submit: opening("p5"),
            })
            .unwrap();
        venue.cancel(cancel("p2", PERP, Side::Buy)).unwrap();
        let events = wait_for_events(&mut venue, 3);
        let ended = |id: &str| {
            events.iter().any(|e| {
                matches!(e, OrderEvent::CancelAccepted { internal_order_id, .. }
                    if internal_order_id.as_str() == id)
            })
        };
        assert!(ended("p1") && ended("p2"), "{events:?}");
        assert!(
            events.iter().any(|e| matches!(
                e,
                OrderEvent::Rejected { internal_order_id, reason: RejectReason::NoFreeSlot(_), .. }
                    if internal_order_id.as_str() == "p5"
            )),
            "{events:?}"
        );
        assert_eq!(gated.count("order.modify"), 0);
        assert_eq!(gated.count("order.cancel"), 2);
    }
}

/// An order that would take more than its share of a window finds no room, a
/// reduce-only one included.
#[test]
fn an_order_past_its_share_of_the_limit_finds_no_room() {
    let gated = Gated::new();
    gated.set(|s| s.orders_per_hour = Some(20));
    let mut venue = gated.start().unwrap();
    for id in 0..16 {
        accepted(&mut venue, opening(&format!("p{id}")));
    }
    no_room(&gated, &mut venue, opening("p16"), "16 of 20 Orders");
    for id in 0..3 {
        accepted(&mut venue, reducing(&format!("r{id}")));
    }
    no_room(&gated, &mut venue, reducing("r3"), "19 of 20 Orders");
    accepted(&mut venue, hedge("h1"));
    no_room(&gated, &mut venue, hedge("h2"), "20 of 20 Orders");
}

// --- Reduce-only below the minimum notional (T-56) ---

/// An order worth 20 USDT where Binance asks for 100, new and as a modify:
/// only a reduce-only perp order with the exemption on goes out.
#[test]
fn only_an_exempt_reduce_only_perp_order_may_be_below_the_minimum_notional() {
    let below = |events: Vec<VenueEvent>| {
        matches!(
            events.last(),
            Some(VenueEvent {
                event: OrderEvent::Rejected {
                    reason: RejectReason::BelowMinimumValue(_),
                    ..
                },
                ..
            })
        )
    };
    for (category, reduce_only, exempt, goes) in [
        (Category::Perp, true, None, false), // The default.
        (Category::Perp, true, Some(false), false),
        (Category::Perp, true, Some(true), true),
        (Category::Perp, false, Some(true), false),
        (Category::Perp, false, Some(false), false),
        (Category::Spot, false, Some(true), false),
        (Category::Spot, false, Some(false), false),
    ] {
        let case = format!("{category:?} reduce_only={reduce_only} exempt={exempt:?}");
        let (mut orders, instrument) = order_state(category);
        if let Some(exempt) = exempt {
            orders.reduce_only_exempt = exempt;
        }
        let order = |id: &str, price, quantity| SubmitOrderRequest {
            reduce_only,
            ..submit(id, instrument, Side::Sell, price, quantity, true)
        };
        match orders.prepare_submit(&order("small", 20_000.0, 0.001), 1, 1_700_000_000_000) {
            Ok(_) => assert!(goes, "{case}"),
            Err(events) => assert!(!goes && below(events), "{case}"),
        }

        let sent = orders
            .prepare_submit(&order("old", 20_000.0, 0.010), 2, 1_700_000_000_001)
            .unwrap();
        let sent: Value = serde_json::from_str(&sent.payload).unwrap();
        let result = json!({"orderId": 500, "origQty": "0.010", "executedQty": "0",
                            "status": "NEW", "updateTime": 1_700_000_000_001u64});
        orders
            .on_ws_reply(
                &json!({"id": sent["id"], "status": 200, "result": result}),
                3,
            )
            .unwrap();
        let replace = ReplaceOrderRequest {
            cancel: cancel("old", instrument, Side::Sell),
            submit: order("new", 20_001.0, 0.001),
        };
        match orders.prepare_replace(&replace, 4, 1_700_000_000_002) {
            Ok(_) => assert!(goes, "modify: {case}"),
            Err(events) => assert!(!goes && below(events), "modify: {case}"),
        }
    }
}

/// The exemption reaches the session from its config.
#[test]
fn the_exemption_comes_from_the_config() {
    for exempt in [false, true] {
        let fake = FakeBinance::start(Category::Perp);
        let config = BinanceLiveConfig {
            reduce_only_exempt: exempt,
            ..fake.config(Category::Perp)
        };
        let (mut venue, _) = spawn_live_venue_with(config, RecoveryLimits::default()).unwrap();
        let small = SubmitOrderRequest {
            reduce_only: true,
            ..submit("r1", PERP, Side::Sell, 20_000.0, 0.001, true)
        };
        assert_eq!(outcome(&mut venue, small).is_none(), exempt);
    }
}

/// Without the gate a session sends exactly what it always did.
#[test]
fn a_session_without_the_gate_sends_nothing_new() {
    let fake = FakeBinance::start(Category::Perp);
    let (mut venue, _) =
        spawn_live_venue_with(fake.config(Category::Perp), RecoveryLimits::default()).unwrap();
    accepted(&mut venue, opening("p1"));
    drop(venue);
    let mut sent: Vec<String> = Vec::new();
    for (_, entry) in fake.state.lock().unwrap().log.iter() {
        if !sent.contains(entry) {
            sent.push(entry.clone());
        }
    }
    sent.sort();
    assert_eq!(
        sent,
        [
            CANCEL_ALL,
            "GET /fapi/v1/exchangeInfo",
            OPEN_ORDERS,
            "GET /fapi/v1/positionSide/dual",
            "GET /fapi/v1/time",
            "GET /fapi/v2/account",
            "POST /fapi/v1/leverage",
            "POST /fapi/v1/listenKey",
            "order.place",
        ]
    );
}
