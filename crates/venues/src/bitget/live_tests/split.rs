//! A session with three connections against the same fake venue: what each
//! carries, and what losing or doubting one costs.

use super::*;

const HOUR: Duration = Duration::from_secs(3_600);

/// A session that has traded once, which told its connections apart. Its
/// heartbeat is out of the way: every ping it sends asks a silent connection
/// whether it still works.
struct Split {
    fake: Fake,
    live: Live,
    push: usize,
    primary: usize,
    urgent: usize,
}

fn split(config: &mut Config, timing: &mut Timing) {
    config.private_ws_mode = BitgetPrivateWsMode::SplitThreeLane;
    (timing.ping, timing.dcp_refresh) = (HOUR, HOUR);
}

/// The error with which Bitget answers a login, or that it reports of a
/// connection on its own.
fn error(event: &str, code: &str) -> Value {
    json!({"event": event, "code": code, "msg": "as asked"})
}

impl Split {
    fn start(change: impl FnOnce(&mut Config, &mut Timing)) -> Self {
        Self::with(|config, timing, _| change(config, timing))
    }

    fn with(change: impl FnOnce(&mut Config, &mut Timing, &mut RecoveryLimits)) -> Self {
        let fake = Fake::start(|_| {});
        let live = Live::with(&fake, |config, timing, limits| {
            split(config, timing);
            change(config, timing, limits);
        });
        let mut live = live.unwrap();
        live.place("warm");
        live.cancel(&["warm"]);
        let sent_on = |name: &str| {
            let state = fake.state();
            let mut frames = state.frames.iter();
            frames.find(|(_, sent, _)| sent == name).unwrap().0
        };
        let (push, primary) = (sent_on("subscribe"), sent_on("place-order"));
        let urgent = sent_on("cancel-order");
        let mut conns = [push, primary, urgent];
        conns.sort_unstable();
        assert_eq!(conns, [1, 2, 3]);
        Self {
            fake,
            live,
            push,
            primary,
            urgent,
        }
    }

    fn submit(&mut self, id: &str, side: Side, reduce_only: bool) {
        let request = SubmitOrderRequest {
            side,
            reduce_only,
            ..submit_request(id, 1000.0)
        };
        self.live.venue.submit(request).unwrap();
    }

    /// Ask for a cancel without waiting for its answer.
    fn ask_cancel(&mut self, id: &str) {
        self.live
            .venue
            .cancel_all(vec![cancel_request(id)])
            .unwrap();
    }

    /// Hold a long position of one step.
    fn hold_long(&mut self) {
        self.live.place("long");
        self.fake.push(
            self.push,
            "fill",
            fill(&self.last_cloid(), "e-long", "0.01", "0.001"),
        );
        self.live
            .wait("long Buy 0.01 at 1000 fee 0.001 Passive part");
        self.fake.state().position =
            json!([{"symbol": SYMBOL, "posSide": "long", "total": "0.01"}]);
    }

    /// The `clientOid` of the order placed last.
    fn last_cloid(&self) -> String {
        let state = self.fake.state();
        let cloid = &state.orders.last().unwrap()["clientOid"];
        cloid.as_str().unwrap().to_owned()
    }

    fn sent(&self, conn: usize, name: &str) -> usize {
        self.fake.state().sent(conn, name)
    }

    /// The last request `name` on `conn`, and when it came.
    fn last(&self, conn: usize, name: &str) -> (Value, Instant) {
        let state = self.fake.state();
        let mut frames = state.frames.iter().zip(&state.frames_at).rev();
        let last = frames.find(|((on, sent, _), _)| *on == conn && sent == name);
        let ((_, _, frame), at) = last.unwrap();
        (frame.clone(), *at)
    }

    /// Place orders until one is taken, and say on which connection.
    fn place_once_back(&mut self, id: &str) -> usize {
        for n in 0.. {
            let id = format!("{id}{n}");
            self.submit(&id, Side::Buy, false);
            let accepted = format!("{id} accepted");
            // Not sent while its connection is down, or refused by a session
            // that is recovering (`live_session::reject_command_during_recovery`).
            let refused = ["NotSent", "Reconnecting"].map(|why| format!("{id} rejected {why}"));
            until("an answer", || {
                self.poll();
                self.saw(&accepted) || refused.iter().any(|refused| self.saw(refused))
            });
            if self.saw(&accepted) {
                break;
            }
            std::thread::sleep(ms(20));
        }
        let state = self.fake.state();
        let mut frames = state.frames.iter().rev();
        frames.find(|(_, name, _)| name == "place-order").unwrap().0
    }

    fn poll(&mut self) {
        let events = self.live.venue.poll();
        let text = |event: &OrderEvent| format!("{} {}", event.internal_order_id(), brief(event));
        self.live.seen.extend(events.iter().map(text));
    }

    fn saw(&self, event: &str) -> bool {
        self.live.seen.iter().any(|seen| seen == event)
    }

    /// Write a reduce-only order `r` on the urgent connection, unanswered, and
    /// lose that connection; the others trade on without recovering.
    fn lose_a_reduce_only_placement(&mut self) {
        let urgent = self.urgent;
        self.fake.state().mute.push((urgent, "place-order"));
        self.submit("r", Side::Sell, true);
        self.fake
            .wait("the order", |state| state.sent(urgent, "place-order") == 1);
        self.fake.close(urgent);
        self.fake.wait_conns(4);
        self.place_once_back("meanwhile");
        assert_eq!(self.recoveries(), 0);
    }

    /// How many reduce-only placements Bitget was sent.
    fn reduce_only_placements(&self) -> usize {
        let state = self.fake.state();
        let placed = state
            .frames
            .iter()
            .filter(|(_, name, _)| name == "place-order");
        placed
            .filter(|(_, _, frame)| frame["args"][0]["reduceOnly"] == "yes")
            .count()
    }

    /// How often the whole session recovered: only that cancels everything on
    /// the contract.
    fn recoveries(&self) -> usize {
        self.fake.state().called(CANCEL_ALL)
    }

    fn conns(&self) -> usize {
        self.fake.state().conns.len()
    }

    /// Healthy, with `conns` connections opened so far and never recovered.
    fn is_undisturbed(&mut self, conns: usize) {
        self.live.healthy();
        assert_eq!((self.conns(), self.recoveries()), (conns, 0));
    }
}

/// Cancels and reduce-only orders share a connection, the other orders have
/// one, and neither subscribes to anything; a shutdown cancels over the first.
#[test]
fn each_kind_of_request_has_a_connection_of_its_own() {
    let mut s = Split::start(|_, _| {});
    s.live.place("a");
    s.submit("reduce", Side::Sell, true);
    s.live.wait("reduce accepted");
    s.live.cancel(&["a", "reduce"]);
    s.live.place("b");
    s.live.place("c");
    s.is_undisturbed(3);
    drop(s.live);
    let state = s.fake.state();
    let sent = |conn| -> Vec<&str> {
        let frames = state.frames.iter().filter(|frame| frame.0 == conn);
        frames.map(|frame| frame.1.as_str()).collect()
    };
    assert_eq!(sent(s.push), ["login", "subscribe"]);
    let places = ["place-order"; 4];
    assert_eq!(sent(s.primary), [&["login"], &places[..]].concat());
    let urgent = ["login", "cancel-order", "place-order", "batch-cancel"];
    assert_eq!(sent(s.urgent), [&urgent[..], &["batch-cancel"]].concat());
    drop(state);
    s.fake
        .wait("every connection closed", |state| state.closed.len() == 3);
    assert!(s.fake.is_clear());
    let countdowns = s.fake.calls(COUNTDOWN);
    assert_eq!(countdowns.last(), Some(&json!({"countdown": "0"})));
}

/// With the dead-man switch not armed openings wait, as they do on one
/// connection, while an order that brings the position to zero goes on the
/// primary connection though it is not reduce-only.
#[test]
fn a_lapsed_lease_holds_back_openings_alone() {
    let lease = Arc::new(DcpLease::new(ms(1_000)));
    let mut s = Split::start(|config, _| {
        lease.touch(Instant::now());
        take_over(config, &lease);
    });
    lease.touch(Instant::now());
    s.hold_long();
    std::thread::sleep(ms(1_100));
    let placed = s.sent(s.primary, "place-order");
    s.submit("open", Side::Buy, false);
    s.submit("toward-zero", Side::Sell, false);
    s.live.wait("toward-zero accepted");
    std::thread::sleep(ms(100));
    assert_eq!(s.sent(s.primary, "place-order"), placed + 1);
    lease.touch(Instant::now());
    s.live.wait("open accepted");
    s.is_undisturbed(3);
}

/// Long one step, five sells that are not reduce-only while the primary
/// connection is down: were they sent on the other one they could take the
/// position through zero, and were they kept they would go out at an old
/// price. A reduce-only sell goes at once.
#[test]
fn without_the_primary_connection_only_reduce_only_orders_go() {
    let mut s = Split::start(|_, _| {});
    s.hold_long();
    let long = s.last_cloid();
    s.fake.state().mute.push((0, "login"));
    s.fake.close(s.primary);
    s.fake.wait_conns(4);
    let placed = s.sent(s.primary, "place-order");
    for n in 0..5 {
        s.submit(&format!("sell{n}"), Side::Sell, false);
    }
    s.submit("reduce", Side::Sell, true);
    for n in 0..5 {
        s.live.wait(&format!("sell{n} rejected NotSent"));
    }
    s.live.wait("reduce accepted");
    // The position turns, and changes nothing for what was refused.
    s.fake
        .push(s.push, "fill", fill(&long, "e2", "0.01", "0.001"));
    s.live.wait("long Buy 0.01 at 1000 fee 0.001 Passive whole");
    assert_eq!(s.sent(s.urgent, "place-order"), 1);
    s.fake.state().mute.clear();
    let back = s.place_once_back("later");
    assert!(back > 3, "{back}");
    // Once it was back it carried `later` alone.
    let refused_later = s.live.seen.iter().filter(|seen| seen.contains("later"));
    let refused_later = refused_later
        .filter(|seen| seen.contains("NotSent"))
        .count();
    assert_eq!(s.sent(s.primary, "place-order"), placed);
    assert_eq!(s.sent(back, "place-order"), 1, "{refused_later} refused");
    s.live.healthy();
    assert_eq!(s.recoveries(), 0);
}

/// The urgent connection takes a cancel and is lost before the answer: sent
/// again on the primary one it is refused, the order being gone. That is no
/// sign of a fill.
#[test]
fn a_cancel_taken_by_a_lost_connection_is_not_taken_for_a_fill() {
    let mut s = Split::start(|_, _| {});
    s.live.place("a");
    s.fake.state().mute.push((s.urgent, "cancel-order"));
    // The order's own end comes over neither REST nor a push for a while.
    s.fake.answer("trade/order-info", 0, "", Value::Null);
    s.ask_cancel("a");
    let urgent = s.urgent;
    s.fake.wait("the cancel", |state| {
        state.sent(urgent, "cancel-order") == 2
    });
    let cloid = s.last_cloid();
    s.fake.state().orders.last_mut().unwrap()["orderStatus"] = json!("cancelled");
    s.fake.close(s.urgent);
    let primary = s.primary;
    s.fake.wait("the cancel again", |state| {
        state.sent(primary, "cancel-order") == 1
    });
    std::thread::sleep(ms(100));
    s.poll();
    assert!(!s.live.seen.iter().any(|seen| seen.starts_with("a unc")));
    s.fake
        .push(s.push, "order", order(&cloid, "cancelled", "0", 500));
    s.live.wait("a cancelled");
    s.fake.wait_conns(4);
    s.is_undisturbed(4);
}

/// The exchange answers nothing on the primary connection for four seconds but
/// its pongs: that is asked once, for all five orders in flight, and nothing
/// is given up for it.
#[test]
fn a_slow_exchange_is_waited_for_and_asked_once() {
    let mut s = Split::start(|_, timing| timing.watchdog = TIMING.watchdog);
    s.fake.state().stalled.push((s.primary, "place-order"));
    let stalled = Instant::now();
    for n in 0..5 {
        s.submit(&format!("p{n}"), Side::Buy, false);
        std::thread::sleep(ms(200));
    }
    std::thread::sleep(ms(4_000).saturating_sub(stalled.elapsed()));
    s.fake.resume();
    for n in 0..5 {
        s.live.wait(&format!("p{n} accepted"));
    }
    assert_eq!(s.sent(s.primary, "ping"), 1);
    s.is_undisturbed(3);
}

/// Both connections go unanswered for four seconds, and a cancel is asked for
/// meanwhile: it goes out on the urgent one, and nothing is recovered from.
#[test]
fn a_slow_exchange_on_both_connections_is_waited_for() {
    let mut s = Split::start(|_, timing| timing.watchdog = TIMING.watchdog);
    s.live.place("a");
    for name in ["place-order", "cancel-order"] {
        s.fake.state().stalled.push((0, name));
    }
    let stalled = Instant::now();
    s.submit("p", Side::Buy, false);
    s.submit("r", Side::Sell, true);
    std::thread::sleep(ms(3_200));
    s.ask_cancel("a");
    std::thread::sleep(ms(4_000).saturating_sub(stalled.elapsed()));
    assert_eq!(s.sent(s.urgent, "cancel-order"), 2);
    assert_eq!(s.sent(s.primary, "cancel-order"), 0);
    s.fake.resume();
    s.live.wait("p accepted");
    s.live.wait("r accepted");
    s.live.wait("a cancelled");
    assert_eq!(s.sent(s.primary, "ping"), 1);
    assert_eq!(s.sent(s.urgent, "ping"), 1);
    s.is_undisturbed(3);
}

/// A reduce-only order refused two seconds after it was sent, the urgent
/// connection having been found silent and well in between, is just refused.
#[test]
fn a_late_refusal_on_a_doubted_connection_still_counts() {
    let mut s = Split::start(|_, timing| timing.watchdog = TIMING.watchdog);
    s.fake.state().mute.push((s.urgent, "place-order"));
    s.submit("r", Side::Sell, true);
    std::thread::sleep(ms(2_000));
    let (request, _) = s.last(s.urgent, "place-order");
    assert_eq!(s.sent(s.urgent, "ping"), 1);
    s.fake.send(s.urgent, &answer(&request, "43027"));
    s.live.wait("r rejected BelowMinimumValue");
    s.is_undisturbed(3);
}

/// The urgent connection takes a cancel and says nothing more, pings
/// included. With production's clocks and nothing else going on, the cancel
/// goes out on the primary one a second and a half later: not when the
/// watchdog's next second happens to end, which three sessions a third of one
/// apart would show. The dead connection is replaced a second after that.
#[test]
fn a_swallowed_cancel_goes_on_the_other_connection_after_a_second_and_a_half() {
    let waits = [0, 333, 667].map(|phase| {
        std::thread::spawn(move || {
            let mut s = Split::start(|_, timing| {
                *timing = Timing {
                    ping: HOUR,
                    dcp_refresh: HOUR,
                    ..TIMING
                };
            });
            s.live.place("a");
            s.fake.state().mute.push((s.urgent, "*"));
            std::thread::sleep(ms(phase));
            s.ask_cancel("a");
            s.live.wait("a cancelled");
            let sent = s.last(s.urgent, "cancel-order").1;
            let again = s.last(s.primary, "cancel-order").1;
            assert_eq!(s.sent(s.urgent, "ping"), 1);
            s.fake.wait_conns(4);
            let replaced = sent.elapsed();
            assert!(replaced > ms(2_400), "{replaced:?}");
            s.is_undisturbed(4);
            again - sent
        })
    });
    let waits = waits.map(|session| session.join().unwrap());
    // One of them may meet a busy machine.
    let (best, worst) = (waits.iter().min().unwrap(), waits.iter().max().unwrap());
    assert!(*best >= ms(1_490) && *best <= ms(1_550), "{waits:?}");
    assert!(*worst <= ms(1_750), "{waits:?}");
}

/// Forty orders in flight at once when the exchange stops for four seconds,
/// and `order-info` answers twenty reads a second: reading them all back would
/// have some refused three times running, and the session recover.
#[test]
fn a_silent_connection_full_of_orders_is_not_read_back_to_pieces() {
    let mut s = Split::start(|_, timing| timing.watchdog = TIMING.watchdog);
    {
        let mut state = s.fake.state();
        state.stalled.push((s.primary, "place-order"));
        state.order_infos_per_sec = Some(20);
    }
    let stalled = Instant::now();
    for n in 0..40 {
        s.submit(&format!("p{n}"), Side::Buy, false);
    }
    let primary = s.primary;
    s.fake.wait("the orders", |state| {
        state.sent(primary, "place-order") == 41
    });
    std::thread::sleep(ms(4_000).saturating_sub(stalled.elapsed()));
    let reads = s.fake.state().called("trade/order-info");
    assert!((1..=20).contains(&reads), "{reads} reads");
    s.fake.resume();
    for n in 0..40 {
        s.live.wait(&format!("p{n} accepted"));
    }
    std::thread::sleep(ms(500));
    assert_eq!(s.sent(s.primary, "ping"), 1);
    s.is_undisturbed(3);
}

/// Losing the primary connection with forty orders on it costs that connection
/// alone, though `order-info` answers just twenty reads a second: the pushes
/// tell of the orders, over a connection of their own.
#[test]
fn orders_on_a_lost_connection_are_not_read_back_to_pieces() {
    let mut s = Split::start(|_, _| {});
    {
        let mut state = s.fake.state();
        state.stalled.push((s.primary, "place-order"));
        state.order_infos_per_sec = Some(20);
    }
    for n in 0..40 {
        s.submit(&format!("p{n}"), Side::Buy, false);
    }
    let primary = s.primary;
    s.fake.wait("the orders", |state| {
        state.sent(primary, "place-order") == 41
    });
    s.fake.close(s.primary);
    s.fake.wait_conns(4);
    // Bitget had them all, and says so on the push connection alone.
    s.fake.resume();
    for n in 0..40 {
        s.live.wait(&format!("p{n} accepted"));
    }
    std::thread::sleep(ms(3_000));
    assert_eq!(s.sent(s.primary, "place-order"), 41);
    s.is_undisturbed(4);
}

/// A login refused because its timestamp expired on the way, or for its rate,
/// is tried again on that connection alone: the other two trade on.
#[test]
fn a_login_refused_in_passing_is_tried_again() {
    for code in ["30014", "30006"] {
        let mut s = Split::start(|_, _| {});
        s.live.place("a");
        let refusal = (0, "login", error("login", code));
        s.fake.state().scripted_ws.push(refusal);
        s.fake.close(s.primary);
        s.fake.wait_conns(4);
        s.live.cancel(&["a"]);
        let back = s.place_once_back("later");
        assert_eq!(back, 5, "{code}");
        for conn in [s.push, s.urgent] {
            assert_eq!(s.sent(conn, "login"), 1, "{code}");
        }
        let id = s.live.seen.last().unwrap().split(' ').next().unwrap();
        let id = id.to_owned();
        s.live.cancel(&[&id]);
        assert_eq!(s.sent(s.urgent, "cancel-order"), 3, "{code}");
        s.is_undisturbed(5);
    }
}

/// Bitget refuses the credentials, answering a login or on its own: the venue
/// stops at once, and leaves its snapshot. An expired timestamp said the same
/// way costs one connection.
#[test]
fn a_refusal_of_the_credentials_stops_the_venue() {
    for (code, is_permanent) in [
        ("30005", true),
        ("30011", true),
        ("30012", true),
        ("30013", true),
        ("30014", false),
        ("30015", true),
    ] {
        for at_login in [true, false] {
            let handle = Arc::new(OrderSnapshotHandle::default());
            let mut s = Split::start(|config, _| {
                config.order_snapshot = Some(Arc::clone(&handle));
            });
            if at_login {
                let refusal = (0, "login", error("login", code));
                s.fake.state().scripted_ws.push(refusal);
                s.fake.close(s.primary);
            } else {
                s.fake.send(s.primary, &error("error", code));
            }
            if !is_permanent {
                let conns = 4 + usize::from(at_login);
                s.fake.wait_conns(conns);
                s.place_once_back("later");
                s.is_undisturbed(conns);
                continue;
            }
            let fatal = s.live.fatal();
            assert_eq!(fatal.fatal_kind(), FatalKind::Other, "{code}");
            assert!(fatal.to_string().contains(code), "{fatal}");
            assert!(handle.read().is_some(), "{code}");
            assert_eq!(s.conns(), 3 + usize::from(at_login), "{code}");
        }
    }
}

/// At startup nothing trades yet: any login refused is a failed start.
#[test]
fn startup_fails_on_any_login_refused() {
    for code in ["30014", "30013"] {
        let fake = Fake::start(|state| {
            let refusal = (0, "login", error("login", code));
            state.scripted_ws.push(refusal);
        });
        let started = Live::start(&fake, split);
        let why = started.err().expect("a failed start");
        assert!(why.contains(code), "{why}");
        assert!(fake.state().conns.len() <= 3);
    }
}

/// An error Bitget reports of one connection, not of a request on it, costs
/// that connection; on the push one, the session.
#[test]
fn a_connection_error_costs_the_connection_it_came_on() {
    let mut s = Split::start(|_, _| {});
    let mut opened = 3;
    for conn in [s.primary, s.urgent] {
        s.fake.send(conn, &error("error", "30001"));
        opened += 1;
        s.fake.wait_conns(opened);
        s.place_once_back(&format!("after{conn}-"));
        s.is_undisturbed(opened);
    }
    s.fake.send(s.push, &error("error", "30001"));
    s.fake
        .wait("a recovery", |state| state.called(CANCEL_ALL) == 1);
    s.fake.wait_conns(opened + 3);
    s.place_once_back("recovered");
    s.live.healthy();
}

/// Three losses of a connection in a minute are its own trouble, a fourth is
/// the session's.
#[test]
fn a_connection_lost_again_and_again_recovers_the_session() {
    let mut s = Split::start(|_, _| {});
    let mut primary = s.primary;
    for lost in 0..3 {
        s.fake.close(primary);
        s.fake.wait_conns(4 + lost);
        primary = s.place_once_back(&format!("after{lost}-"));
        assert_eq!((primary, s.recoveries()), (4 + lost, 0));
    }
    s.fake.close(primary);
    s.fake
        .wait("a recovery", |state| state.called(CANCEL_ALL) == 1);
    s.fake.wait_conns(6 + 3);
    s.place_once_back("recovered");
    s.live.healthy();
}

/// A connection that cannot be replaced in its time, and one lost while the
/// other is still down, are for the session to recover from.
#[test]
fn trading_connections_that_stay_down_recover_the_session() {
    for both in [false, true] {
        let mut s = Split::start(|_, timing| {
            timing.lanes.connect = ms(200);
            timing.lanes.reconnect = if both { HOUR } else { ms(700) };
        });
        s.live.place("a");
        s.fake.state().mute.push((0, "login"));
        s.fake.close(s.primary);
        s.fake.wait_conns(4);
        assert_eq!(s.recoveries(), 0);
        if both {
            s.fake.close(s.urgent);
        } else {
            s.fake.wait_conns(5);
        }
        std::thread::sleep(ms(700));
        s.fake.state().mute.clear();
        s.live.wait("a expired");
        assert_eq!(s.recoveries(), 1);
        s.place_once_back("recovered");
        s.live.healthy();
    }
}

/// A reduce-only order written just before its connection is lost, which never
/// reached Bitget: it is not sent again, and that Bitget does not know it, also
/// after its five seconds, does not say it was never placed. Recovery ends on
/// its deadline, and the switch stays armed for an order that may yet rest.
#[test]
fn a_placement_lost_with_its_connection_is_never_sent_twice() {
    let mut s = Split::with(|_, _, limits| limits.settle = ms(6_000));
    s.lose_a_reduce_only_placement();
    s.fake
        .wait("a recovery", |state| state.called(CANCEL_ALL) == 1);
    s.live.fails("recovery deadline exceeded");
    assert_eq!(s.live.fatal().fatal_kind(), FatalKind::Transport);
    s.poll();
    let told = s.live.seen.iter().filter(|seen| seen.starts_with("r "));
    assert_eq!(told.collect::<Vec<_>>(), [""; 0]);
    assert_eq!(s.reduce_only_placements(), 1);
    let fake = s.fake;
    drop(s.live);
    let countdowns = fake.calls(COUNTDOWN);
    assert!(countdowns.iter().all(|call| call["countdown"] != "0"));
}

/// The same order, which Bitget says during that recovery it had after all and
/// has cancelled: recovery ends with all three connections new, having refused
/// what it was asked meanwhile, and they take orders again.
#[test]
fn a_lost_placement_found_cancelled_recovers_all_three_connections() {
    let mut s = Split::start(|_, _| {});
    s.lose_a_reduce_only_placement();
    s.fake
        .wait("a recovery", |state| state.called(CANCEL_ALL) == 1);
    s.submit("early", Side::Buy, false);
    s.live.wait("early rejected Reconnecting");
    let lost = {
        let state = s.fake.state();
        let mut frames = state.frames.iter();
        let placed = frames.find(|(_, _, frame)| frame["args"][0]["reduceOnly"] == "yes");
        placed.unwrap().2["args"][0]["clientOid"].clone()
    };
    let row = order(lost.as_str().unwrap(), "cancelled", "0", 1);
    s.fake.state().orders.push(row);
    s.live.wait("r expired");
    assert!(!s.saw("r rejected NotSent"));
    s.fake.wait_conns(7);
    // Not before recovery is over, which refuses all it is asked.
    s.place_once_back("recovered");
    assert_eq!(s.reduce_only_placements(), 1);
    s.submit("r2", Side::Sell, true);
    s.live.wait("r2 accepted");
    assert_eq!((s.conns(), s.recoveries()), (7, 1));
    s.live.healthy();
}

/// Recovery that loses one of its new connections, any of them, starts over:
/// it never ends with fewer than three.
#[test]
fn a_connection_lost_while_recovery_runs_starts_it_over() {
    let mut s = Split::start(|_, _| {});
    let off = json!([{"symbol": SYMBOL, "posSide": "long", "total": "0.01"}]);
    for _ in 0..20 {
        s.fake
            .answer("position/current-position", 200, "00000", off.clone());
    }
    s.fake.close(s.push);
    s.fake
        .wait("a recovery", |state| state.called(CANCEL_ALL) == 1);
    s.fake.wait_conns(6);
    let trading = {
        let state = s.fake.state();
        (4..=6).find(|conn| !state.subscribed.contains(conn))
    };
    s.fake.close(trading.unwrap());
    s.fake.wait_conns(9);
    s.place_once_back("recovered");
    assert_eq!((s.conns(), s.recoveries()), (9, 2));
    s.live.healthy();
}

/// A cancel overtakes its placement, on another connection: refused as
/// unknown, it waits for the placement and goes again.
#[test]
fn a_cancel_ahead_of_its_placement_waits_for_it() {
    for post_only in [false, true] {
        let mut s = Split::start(|_, _| {});
        s.fake.state().stalled.push((s.primary, "place-order"));
        let request = SubmitOrderRequest {
            post_only,
            ..submit_request("a", 1000.0)
        };
        s.live.venue.submit(request).unwrap();
        let (primary, urgent) = (s.primary, s.urgent);
        s.fake
            .wait("the order", |state| state.sent(primary, "place-order") == 2);
        s.ask_cancel("a");
        s.fake.wait("its cancel", |state| {
            state.sent(urgent, "cancel-order") == 2
        });
        std::thread::sleep(ms(50));
        s.fake.resume();
        s.live.wait("a cancelled");
        assert!(!s.live.seen.iter().any(|seen| seen.starts_with("a unc")));
        assert_eq!(s.sent(s.urgent, "cancel-order"), 3);
        s.is_undisturbed(3);
    }
}

/// The new push connection is taken into use as it opens, and the old one read
/// for two seconds more: a fill that comes there alone half a second later is
/// booked, one that comes on both is booked once, and its end costs nothing.
#[test]
fn the_old_push_connection_is_read_for_a_while_after_the_switch() {
    let mut s = Split::start(|_, timing| timing.rotate_after = ms(4_000));
    s.live.place("a");
    let cloid = s.last_cloid();
    s.fake
        .wait("the new one", |state| state.subscribed.len() == 2);
    let new = s.fake.state().subscribed[1];
    std::thread::sleep(ms(500));
    for conn in [s.push, new] {
        s.fake
            .push(conn, "fill", fill(&cloid, "e1", "0.01", "0.001"));
    }
    s.live.wait("a Buy 0.01 at 1000 fee 0.001 Passive part");
    s.fake
        .push(s.push, "fill", fill(&cloid, "e2", "0.01", "0.002"));
    s.live.wait("a Buy 0.01 at 1000 fee 0.002 Passive whole");
    s.fake.close(s.push);
    std::thread::sleep(ms(300));
    s.live.place("b");
    s.live.healthy();
    assert_eq!(s.recoveries(), 0);
}

/// Then the old one is closed, not having been lost.
#[test]
fn the_old_push_connection_is_closed_after_its_while() {
    let s = Split::start(|_, timing| timing.rotate_after = ms(4_000));
    s.fake
        .wait("the new one", |state| state.subscribed.len() == 2);
    let switched = Instant::now();
    let push = s.push;
    s.fake
        .wait("the old one closed", |state| state.closed.contains(&push));
    let read_for = switched.elapsed();
    assert!(read_for > ms(1_800) && read_for < ms(2_500), "{read_for:?}");
}

/// A trading connection is replaced once nothing is in flight on it, however
/// long its replacement has been waiting, and on its own: the others' orders
/// do not hold it up.
#[test]
fn a_trading_connection_is_replaced_once_its_own_requests_are_answered() {
    let mut s = Split::start(|_, timing| timing.rotate_after = ms(2_000));
    s.live.place("resting");
    std::thread::sleep(ms(1_000));
    s.fake.state().mute.push((s.primary, "place-order"));
    s.submit("held", Side::Buy, false);
    let logins = |state: &State| {
        let frames = state.frames.iter();
        frames.filter(|(_, name, _)| name == "login").count()
    };
    s.fake
        .wait("every new connection", |state| logins(state) == 6);
    std::thread::sleep(ms(300));
    // On the old one still, and the urgent one long moved.
    s.submit("also-held", Side::Buy, false);
    let primary = s.primary;
    s.fake
        .wait("the order", |state| state.sent(primary, "place-order") == 4);
    s.live.cancel(&["resting"]);
    let state = s.fake.state();
    let on = |name: &str| {
        let mut frames = state.frames.iter().rev();
        frames.find(|(_, sent, _)| sent == name).unwrap().0
    };
    assert!(on("cancel-order") > 3);
    let held: Vec<Value> = {
        let frames = state.frames.iter().filter(|frame| frame.0 == primary);
        let placed = frames.filter(|(_, name, _)| name == "place-order");
        placed.map(|(_, _, frame)| frame.clone()).skip(2).collect()
    };
    drop(state);
    for request in &held {
        s.fake.send(s.primary, &answer(request, "43027"));
    }
    s.live.wait("held rejected BelowMinimumValue");
    s.live.wait("also-held rejected BelowMinimumValue");
    s.live.place("next");
    let (conn, _, _) = s.fake.state().frames.last().unwrap().clone();
    assert!(conn > 3, "{conn}");
    s.live.healthy();
    assert_eq!(s.recoveries(), 0);
}

/// A replacement refused for its timestamp is tried again a while later, and
/// the connection in use trades on; refused for its credentials, it stops the
/// venue as any other login does.
#[test]
fn a_refused_replacement_leaves_the_connection_in_use_alone() {
    let mut s = Split::start(|_, timing| timing.rotate_after = ms(1_500));
    for _ in 0..3 {
        let refusal = (0, "login", error("login", "30014"));
        s.fake.state().scripted_ws.push(refusal);
    }
    let started = Instant::now();
    let mut n = 0;
    while started.elapsed() < ms(2_600) {
        let id = format!("x{n}");
        s.live.place(&id);
        s.live.cancel(&[&id]);
        n += 1;
        std::thread::sleep(ms(20));
    }
    assert!(s.fake.state().scripted_ws.is_empty());
    assert!(s.conns() >= 9, "{}", s.conns());
    let (conn, _, _) = s.fake.state().frames.last().unwrap().clone();
    assert!(conn > 3, "{conn}");
    s.live.healthy();
    assert_eq!(s.recoveries(), 0);

    let mut s = Split::start(|_, timing| timing.rotate_after = ms(500));
    let refusal = (0, "login", error("login", "30013"));
    s.fake.state().scripted_ws.push(refusal);
    assert_eq!(s.live.fatal().fatal_kind(), FatalKind::Other);
}

/// With the urgent connection down a shutdown cancels over the primary one.
#[test]
fn a_shutdown_cancels_over_the_connection_there_is() {
    let mut s = Split::start(|_, _| {});
    s.live.place("a");
    s.fake.state().mute.push((0, "login"));
    s.fake.close(s.urgent);
    s.fake.wait_conns(4);
    let started = Instant::now();
    drop(s.live);
    assert!(started.elapsed() < ms(1_500), "{:?}", started.elapsed());
    assert_eq!(s.fake.state().sent(s.primary, "cancel-order"), 1);
    assert!(s.fake.is_clear());
    // With both down the sweep over REST is all there is.
    let mut s = Split::start(|_, timing| timing.lanes.connect = HOUR);
    s.live.place("a");
    s.fake.state().mute.push((0, "login"));
    s.fake.close(s.primary);
    s.fake.wait_conns(4);
    s.fake.close(s.urgent);
    s.fake.wait_conns(5);
    drop(s.live);
    assert!(s.fake.is_clear());
}
