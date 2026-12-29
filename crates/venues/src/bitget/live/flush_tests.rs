//! What `Session::flush` writes and in how many writes, and what a write that
//! fails leaves behind: a real session whose requests go to a websocket server
//! that only keeps them.

use super::*;
use crate::bitget::live_tests::Fake;
use crate::bitget::order_tests::{INSTRUMENT, SYMBOL, brief, order, push};
use futures_util::StreamExt;
use monte_core::{ActorId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FatalKind, ReplaceOrderRequest, SubmitOrderRequest,
};
use std::os::fd::AsRawFd;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, accept_async};

/// The venue's side of the session's connection.
struct Venue(WebSocketStream<TcpStream>);

impl Venue {
    /// The next `count` requests, in brief: the topic, and how many orders it
    /// names or, for a placement, whether it only reduces.
    async fn requests(&mut self, count: usize) -> Vec<String> {
        let mut requests = Vec::new();
        while requests.len() < count {
            let next = tokio::time::timeout(Duration::from_secs(10), self.0.next()).await;
            let frame = next
                .expect("a request the test waits for")
                .unwrap()
                .unwrap();
            let frame: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            let (topic, args) = (frame["topic"].as_str().unwrap(), &frame["args"]);
            requests.push(match args[0]["reduceOnly"].as_str() {
                Some(reduces) => format!("{topic} {reduces}"),
                None => format!("{topic} {}", args.as_array().unwrap().len()),
            });
        }
        requests
    }

    /// The error or end the connection comes to, with nothing before it.
    async fn ends_silent(&mut self) {
        match self.0.next().await {
            None | Some(Err(WsError::Protocol(_) | WsError::Io(_))) => {}
            other => panic!("the venue was sent {other:?}"),
        }
    }
}

impl Session {
    fn writes(&self) -> usize {
        match self.transport.live.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => tcp.calls.writes,
            _ => unreachable!("a test's socket is plain"),
        }
    }

    /// Make every later write on the socket fail.
    fn break_writes(&self) {
        let MaybeTlsStream::Plain(tcp) = self.transport.live.socket.get_ref() else {
            unreachable!("a test's socket is plain");
        };
        let fd = tcp.get_ref().as_raw_fd();
        // SAFETY: a system call on a socket this session keeps open.
        assert_eq!(unsafe { libc::shutdown(fd, libc::SHUT_WR) }, 0);
    }

    fn submit(&mut self, id: &str, reduce_only: bool) {
        self.handle_command(WorkerCommand::Submit(Self::request(id, reduce_only)));
    }

    /// Ask for `id` to become `child`, a dollar higher.
    fn modify(&mut self, id: &str, child: &str) {
        let submit = SubmitOrderRequest {
            price: 1001.0,
            ..Self::request(child, false)
        };
        let cancel = CancelOrderRequest {
            timestamp: submit.timestamp,
            internal_order_id: InternalOrderId::from(id),
            venue_order_id: None,
            actor_id: submit.actor_id.clone(),
            instrument: submit.instrument.clone(),
            side: submit.side,
        };
        self.handle_command(WorkerCommand::Replace(ReplaceOrderRequest {
            cancel,
            submit,
        }));
    }

    fn request(id: &str, reduce_only: bool) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 1_000,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
            order_type: OrderType::Limit,
            price: 1000.0,
            quantity: 0.02,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
            reference_price: None,
            reduce_only,
            priority_fee_rate: None,
        }
    }

    fn submit_ioc(&mut self, id: &str) {
        self.handle_command(WorkerCommand::Submit(SubmitOrderRequest {
            time_in_force: TimeInForce::Ioc,
            post_only: false,
            ..Self::request(id, true)
        }));
    }

    /// Whether an answer is taken but not reported yet.
    fn owes_a_report(&mut self) -> bool {
        !self.orders.take_events().is_empty()
    }

    fn cancel(&mut self, id: &str) {
        self.orders.cancel(&InternalOrderId::from(id), self.now());
    }

    fn in_flight(&self) -> usize {
        self.orders.in_flight.len()
    }

    /// How many placements still wait to be written.
    fn unsent(&self) -> usize {
        let written = self.orders.written_orders().count();
        self.orders.open_orders().count() - written
    }
}

/// Run `test` on the session of a started venue, whose requests go to a
/// [`Venue`]; the worker venue, to read what the session reported.
fn with_session<F>(test: F) -> WorkerVenue
where
    F: AsyncFnOnce(&mut Session, Venue) + Send + 'static,
{
    with_session_on(|_| {}, test)
}

/// [`with_session`], with its config changed.
fn with_session_on<F>(change: impl FnOnce(&mut BitgetLiveConfig), test: F) -> WorkerVenue
where
    F: AsyncFnOnce(&mut Session, Venue) + Send + 'static,
{
    let fake = Fake::start(|_| {});
    let mut config = BitgetLiveConfig {
        instrument: InstrumentId::from(INSTRUMENT),
        symbol: SYMBOL.to_owned(),
        tick_size: 0.01,
        network: fake.network.clone(),
        credentials: BitgetCredentials::default(),
        leverage: 5,
        set_leverage_at_startup: false,
        dead_man_switch: false,
        batch_cancel_per_sec: 1_000,
        orders_per_second: None,
        class_reserve: None,
        open_max_wait: None,
        fail_fast_passives: false,
        stp_modes: BitgetStpModes::default(),
        private_ws_mode: BitgetPrivateWsMode::Single,
        dcp_lease: None,
        order_snapshot: None,
    };
    change(&mut config);
    let limits = RecoveryLimits {
        poll: Duration::from_millis(50),
        ..RecoveryLimits::default()
    };
    let (commands, received) = mpsc::channel(COMMAND_CAPACITY);
    let start = move |runtime: &tokio::runtime::Runtime, output| {
        let started = start(runtime, config, limits, TIMING, received, output);
        let (_, mut session): (_, Session) = started?;
        runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let accept = async { accept_async(listener.accept().await.unwrap().0).await };
            let (socket, venue) = tokio::join!(connect(&url), accept);
            session.transport.live.socket = socket?;
            test(&mut session, Venue(venue.unwrap())).await;
            Ok(((), async {}))
        })
    };
    // A test that panics drops its answer, which fails the start.
    let limit = Duration::from_secs(60);
    let started = spawn_session_with(VENUE, "bitget-oe", commands, limit, start);
    started.expect("the test on the worker thread").0
}

/// The events `venue` reported, as `<order> <brief>`.
fn events(venue: &mut WorkerVenue) -> Vec<String> {
    let events = venue.poll();
    let events = events.iter();
    events
        .map(|event| format!("{} {}", event.internal_order_id(), brief(event)))
        .collect()
}

/// Whatever is ready leaves in one write, cancels first, then the placement
/// that reduces the position, then the others as they came.
#[test]
fn requests_ready_together_leave_in_one_write_in_priority_order() {
    let mut venue = with_session(async |session, mut venue| {
        let before = session.writes();
        session.flush().await.unwrap();
        assert_eq!(session.writes(), before, "nothing to write");

        for id in ["a", "b", "c"] {
            session.submit(id, false);
        }
        session.flush().await.unwrap();
        assert_eq!(session.writes(), before + 1);
        assert_eq!(venue.requests(3).await, ["place-order no"; 3]);

        session.submit("open-1", false);
        session.submit("open-2", false);
        session.submit("reduce", true);
        session.cancel("a");
        session.cancel("b");
        session.flush().await.unwrap();
        assert_eq!(session.writes(), before + 2);
        let sent = venue.requests(4).await;
        let first = ["batch-cancel 2", "place-order yes"];
        assert_eq!(sent, [first, ["place-order no"; 2]].concat());
        assert_eq!((session.in_flight(), session.unsent()), (7, 0));
    });
    // Each placement is timed by when its frame was fed and the shared write
    // returned.
    let timed = crate::worker::wait_for_timings(&mut venue, 6);
    let ids: Vec<_> = timed.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["a", "b", "c", "reduce", "open-1", "open-2"]);
    assert!(timed.iter().all(|(_, sent)| *sent));
}

/// A longer queue leaves in batches of sixteen, all of it in one flush, up to
/// what may be in flight at once.
#[test]
fn a_long_queue_leaves_sixteen_frames_a_write() {
    with_session(async |session, mut venue| {
        for id in 0..70 {
            session.submit(&format!("o{id}"), false);
        }
        let before = session.writes();
        session.flush().await.unwrap();
        assert_eq!(session.writes(), before + 4);
        assert_eq!((session.in_flight(), session.unsent()), (MAX_IN_FLIGHT, 6));
        assert_eq!(venue.requests(MAX_IN_FLIGHT).await.len(), MAX_IN_FLIGHT);

        session.flush().await.unwrap();
        assert_eq!(session.writes(), before + 4, "the venue answered none");
        session.orders.in_flight.clear();
        session.flush().await.unwrap();
        assert_eq!(session.writes(), before + 5);
        assert_eq!((session.in_flight(), session.unsent()), (6, 0));
        assert_eq!(venue.requests(6).await.len(), 6);
    });
}

/// A failed write leaves its whole batch in doubt, in flight and not timed as
/// sent, and what was not taken yet queued. Recovery refuses the orders never
/// taken. Those in doubt it leaves undecided, also once Bitget has had its five
/// seconds to know them, and ends on its deadline.
#[test]
fn a_failed_write_leaves_its_batch_in_doubt_and_the_rest_unsent() {
    let mut venue = with_session(async |session, mut venue| {
        for id in 0..20 {
            session.submit(&format!("o{id}"), false);
        }
        session.break_writes();
        let end = session.flush().await.unwrap_err();
        assert!(matches!(end, SessionEnd::Disconnected(_)), "{end:?}");
        assert_eq!((session.in_flight(), session.unsent()), (16, 4));
        assert_eq!(session.orders.written_orders().count(), 16);
        assert!(session.orders.has_unconfirmed_placement());
        venue.ends_silent().await;

        session.limits.settle = Duration::from_secs(6);
        let end = session.recover("the write failed".to_owned()).await;
        let Err(SessionEnd::Fatal { error, .. }) = end else {
            panic!("recovery came to {end:?}");
        };
        assert_eq!(error.fatal_kind(), FatalKind::Transport);
        assert!(error.to_string().contains("recovery deadline exceeded"));
        assert_eq!((session.in_flight(), session.unsent()), (0, 0));
        assert_eq!(session.orders.written_orders().count(), 16);
        assert!(session.orders.has_unconfirmed_placement());
    });
    let mut timed = venue.poll_action_lifecycle_timestamps();
    let (in_doubt, unsent) = timed.split_at_mut(16);
    assert!(in_doubt.iter().all(|timed| {
        let timing = &timed.timing;
        timing.send_start_ts.is_some() && timing.send_done_ts.is_none()
    }));
    assert_eq!(unsent.len(), 4);
    assert!(unsent.iter().all(|t| t.timing.send_start_ts.is_none()));
    let mut events = events(&mut venue);
    events.sort();
    let refused: Vec<_> = (16..20)
        .map(|id| format!("o{id} rejected NotSent"))
        .collect();
    assert_eq!(events, refused);
}

/// Frames that outgrow the write buffer are written as they are fed. When
/// that fails halfway through a batch, no further request is taken: those
/// taken are in flight, and the other cancels still queued.
#[test]
fn a_write_that_fails_as_a_frame_is_fed_takes_no_more_requests() {
    with_session(async |session, _venue| {
        for id in 0..320 {
            session.submit(&format!("o{id}"), false);
        }
        while session.unsent() > 0 {
            session.flush().await.unwrap();
            session.orders.in_flight.clear();
        }
        for id in 0..320 {
            session.cancel(&format!("o{id}"));
        }
        // Sixteen frames of twenty cancels each are more than 16 KiB.
        session.break_writes();
        let end = session.flush().await.unwrap_err();
        assert!(matches!(end, SessionEnd::Disconnected(_)), "{end:?}");
        let taken = session.in_flight();
        assert!((2..16).contains(&taken), "{taken} frames taken");
        assert_eq!(session.orders.ready_cancels(), 320 - 20 * taken);
        assert_eq!(session.orders.open_orders().count(), 320);
    });
}

/// A socket already closing takes no frame at all: the first one it refuses
/// ends the batch.
#[test]
fn a_frame_the_socket_refuses_ends_the_batch() {
    with_session(async |session, _venue| {
        session.submit("first", false);
        session.submit("second", false);
        let close = session
            .transport
            .live
            .socket
            .send(Message::Close(None))
            .await;
        close.unwrap();
        let end = session.flush().await.unwrap_err();
        assert!(matches!(end, SessionEnd::Disconnected(_)), "{end:?}");
        assert_eq!((session.in_flight(), session.unsent()), (1, 1));
    });
}

/// `rate` orders a second, with `cancel` and `reduce` of them kept, and
/// openings dropped after 50 ms.
fn tiered(rate: u32, cancel: u32, reduce: u32) -> impl FnOnce(&mut BitgetLiveConfig) {
    move |config| {
        config.orders_per_second = Some(rate);
        config.class_reserve = Some(ClassReserve {
            cancel,
            hedge: 0,
            reduce,
        });
        config.open_max_wait = Some(Duration::from_millis(50));
    }
}

/// Longer than the pacer's window: whatever was sent before is forgotten.
const SECOND_PAST: Duration = Duration::from_millis(1_050);

/// T-30: under an opening load far past the cap, kept up over several of its
/// windows, the openings held back 50 ms are dropped, as never sent, while
/// every cancel and reducing placement leaves in the turn it was asked for.
#[test]
fn a_sustained_overload_drops_openings_and_delays_nothing_else() {
    let mut venue = with_session_on(tiered(10, 2, 3), async |session, _venue| {
        for id in 0..5 {
            session.submit(&format!("rest{id}"), false);
        }
        session.flush().await.unwrap();
        assert_eq!(session.unsent(), 0);
        sleep(SECOND_PAST).await;
        let (start, mut turns, mut urgent) = (Instant::now(), 0, 0);
        while start.elapsed() < Duration::from_millis(3_500) {
            session.submit(&format!("open{turns}"), false);
            if start.elapsed() >= Duration::from_millis(400 * (urgent + 1)) {
                if urgent % 2 == 0 {
                    session.cancel(&format!("rest{}", urgent / 2));
                } else {
                    session.submit(&format!("reduce{urgent}"), true);
                }
                urgent += 1;
            }
            session.flush().await.unwrap();
            assert_eq!(session.orders.ready_cancels(), 0, "turn {turns}");
            assert_ne!(session.orders.next_placement_reduces(), Some(true));
            let clock = session.epoch.elapsed();
            session.drop_overdue_openings().unwrap();
            if let Some(queued) = session.orders.oldest_opening_ms() {
                let waited = clock.as_millis() as u64 - queued;
                assert!(waited <= 51, "turn {turns} kept one for {waited} ms");
            }
            turns += 1;
            sleep(Duration::from_millis(5)).await;
        }
        assert!(urgent >= 7, "{urgent}");
        let (p99, max, cancels) = session.orders.pacing.cancel_queue_wait().unwrap();
        assert!(p99 <= max && max <= 200 && cancels == 4, "{p99} {max}");
        assert!(session.orders.pacing.dropped_openings >= 100);
    });
    let events = events(&mut venue);
    assert!(events.len() >= 100, "{}", events.len());
    for event in &events {
        let dropped = event.strip_suffix(" rejected LocalPacerDropped");
        assert!(dropped.is_some_and(|id| id.starts_with("open")), "{event}");
    }
}

/// With the cap taken up, a modify of an order that has rested for long is held
/// back its own 50 ms before it is dropped, and the order rests on; one that
/// reduces the position waits for its slot, however long that takes.
#[test]
fn a_modify_is_dropped_after_its_own_wait_and_only_if_it_opens() {
    for reduces in [false, true] {
        let mut venue = with_session_on(tiered(10, 2, 3), async move |session, mut venue| {
            session.submit("rest", false);
            session.flush().await.unwrap();
            let cloid = session.orders.by_internal[&InternalOrderId::from("rest")].clone();
            let row = push("order", order(&cloid, "live", "0", 0));
            session.on_text(&row.to_string()).unwrap();
            sleep(SECOND_PAST).await;
            // All the cap leaves openings, then all it leaves the others.
            for (count, reduce_only) in [(5, false), (3, true)] {
                for id in 0..count {
                    session.submit(&format!("{reduce_only}{id}"), reduce_only);
                }
                session.flush().await.unwrap();
            }
            assert_eq!(session.unsent(), 0);
            let child = InternalOrderId::from("child");
            if reduces {
                session.orders.position_steps = -2;
            }
            let asked = Instant::now();
            session.modify("rest", "child");
            session.flush().await.unwrap();
            session.drop_overdue_openings().unwrap();
            while session.orders.is_queued(&child) && asked.elapsed() < Duration::from_millis(200) {
                sleep(Duration::from_millis(5)).await;
                session.drop_overdue_openings().unwrap();
            }
            let waited = asked.elapsed();
            assert!(waited >= Duration::from_millis(50), "{waited:?}");
            assert_eq!(session.orders.is_queued(&child), reduces);
            assert_eq!(session.orders.pacing.dropped_openings, u64::from(!reduces));
            assert_eq!(session.orders.open_orders().count(), 9);
            sleep(SECOND_PAST).await;
            session.flush().await.unwrap();
            assert!(!session.orders.has_queued_work());
            let sent = venue.requests(9 + usize::from(reduces)).await;
            let modifies = sent.iter().filter(|sent| *sent == "modify-order 1");
            assert_eq!(modifies.count(), usize::from(reduces));
        });
        let dropped = [
            "rest uncancelled BatchRolledBack",
            "child rejected LocalPacerDropped",
        ];
        let dropped = if reduces { &[][..] } else { &dropped };
        assert_eq!(
            events(&mut venue),
            [&["rest accepted"], dropped].concat(),
            "{reduces}"
        );
    }
}

/// Without the longest wait an opening waits however long the cap holds it,
/// as it always has, reserves or not.
#[test]
fn no_opening_is_dropped_unless_a_longest_wait_is_set() {
    for reserves in [false, true] {
        let change = move |config: &mut BitgetLiveConfig| {
            tiered(10, 2, 3)(config);
            config.open_max_wait = None;
            if !reserves {
                config.class_reserve = None;
            }
        };
        let mut venue = with_session_on(change, async |session, _venue| {
            for id in 0..12 {
                session.submit(&format!("o{id}"), false);
            }
            session.flush().await.unwrap();
            let held = session.unsent();
            sleep(Duration::from_millis(200)).await;
            session.flush().await.unwrap();
            session.drop_overdue_openings().unwrap();
            assert_eq!(session.unsent(), held);
            sleep(SECOND_PAST).await;
            session.flush().await.unwrap();
            assert!(session.unsent() < held);
        });
        assert!(events(&mut venue).is_empty());
    }
}

/// An opening that waits for the dead-man switch is not the cap's to drop.
#[test]
fn an_opening_locked_by_the_dead_man_switch_is_not_dropped() {
    let mut venue = with_session_on(tiered(10, 2, 3), async |session, _venue| {
        for id in 0..6 {
            session.submit(&format!("o{id}"), false);
        }
        session.flush().await.unwrap();
        session.config.dead_man_switch = true;
        session.armed = ArmedTerm::confirmed_in(None);
        assert!(session.openings_locked());
        sleep(Duration::from_millis(60)).await;
        session.drop_overdue_openings().unwrap();
        assert_eq!((session.unsent(), session.pace_on_one()), (1, None));
        session.config.dead_man_switch = false;
        assert_eq!(session.pace_on_one(), Some(Duration::ZERO));
        session.drop_overdue_openings().unwrap();
        assert_eq!(session.unsent(), 0);
    });
    assert_eq!(events(&mut venue), ["o5 rejected LocalPacerDropped"]);
}

/// T-31: with openings taking all the cap leaves them, the emergency cancel of
/// 18 resting orders leaves in one turn though each takes a frame of its own,
/// and none is dropped.
#[test]
fn an_emergency_cancel_leaves_at_once_under_a_full_opening_load() {
    let change = |config: &mut BitgetLiveConfig| {
        tiered(60, 18, 10)(config);
        config.batch_cancel_per_sec = 1;
    };
    let mut venue = with_session_on(change, async |session, mut venue| {
        for id in 0..20 {
            session.submit(&format!("rest{id}"), false);
        }
        session.flush().await.unwrap();
        sleep(SECOND_PAST).await;
        session.orders.in_flight.clear();
        for id in 0..100 {
            session.submit(&format!("open{id}"), false);
        }
        session.flush().await.unwrap();
        assert_eq!(session.unsent(), 100 - (60 - 28), "all openings may take");
        // The second's one batch goes to two cancels; the rest go singly.
        session.pacer.cancel(2, session.epoch.elapsed());
        for id in 0..16 {
            session.cancel(&format!("rest{id}"));
        }
        session.flush().await.unwrap();
        assert_eq!(session.orders.ready_cancels(), 0, "a cancel waits");
        let sent = venue.requests(20 + 32 + 16).await;
        assert_eq!(sent[52..], ["cancel-order 1"; 16]);
        sleep(Duration::from_millis(60)).await;
        session.drop_overdue_openings().unwrap();
        assert_eq!(session.unsent(), 0);
        let (_, max, cancels) = session.orders.pacing.cancel_queue_wait().unwrap();
        assert!(max <= 200 && cancels == 16, "{max} ms, {cancels}");
    });
    let events = events(&mut venue);
    assert_eq!(events.len(), 68);
    assert!(events.iter().all(|event| event.starts_with("open")));
}

/// T-32: five `batch-cancel` frames in a second, then one order a frame, at
/// once: nothing waits for the next batch.
#[test]
fn cancels_past_five_batches_a_second_go_singly_at_once() {
    let change = |config: &mut BitgetLiveConfig| {
        config.batch_cancel_per_sec = DEFAULT_BATCH_CANCEL_PER_SEC;
    };
    with_session_on(change, async |session, mut venue| {
        for id in 0..14 {
            session.submit(&format!("o{id}"), false);
        }
        session.flush().await.unwrap();
        venue.requests(14).await;
        for pair in 0..7 {
            session.cancel(&format!("o{}", 2 * pair));
            session.cancel(&format!("o{}", 2 * pair + 1));
            session.flush().await.unwrap();
            assert_eq!(session.orders.ready_cancels(), 0);
        }
        let batches = vec!["batch-cancel 2"; 5];
        let singles = vec!["cancel-order 1"; 4];
        assert_eq!(venue.requests(9).await, [batches, singles].concat());
    });
}

/// [`tiered`], failing fast, with no longest wait.
fn failing_fast(config: &mut BitgetLiveConfig) {
    tiered(10, 2, 3)(config);
    config.open_max_wait = None;
    config.fail_fast_passives = true;
}

/// Write the 5 openings and 3 reducing placements the cap of
/// [`failing_fast`] lets go in one second, and forget their answers.
async fn take_the_cap(session: &mut Session) {
    for (count, reduce_only) in [(5, false), (3, true)] {
        for id in 0..count {
            session.submit(&format!("{reduce_only}{id}"), reduce_only);
        }
        session.flush().await.unwrap();
    }
    assert_eq!(session.unsent(), 0);
}

fn dropped(ids: &[&str]) -> Vec<String> {
    let told = ids.iter();
    told.map(|id| format!("{id} rejected LocalPacerDropped"))
        .collect()
}

/// A reducing placement the cap holds back is refused in the turn it was asked
/// for, with no longest wait set and with openings locked alike: nothing is
/// written, no slot taken, and the strategy told before the flush returns.
#[test]
fn failing_fast_refuses_a_held_reducing_placement_at_once() {
    for locked in [false, true] {
        let mut venue = with_session_on(failing_fast, async move |session, _venue| {
            take_the_cap(session).await;
            session.config.dead_man_switch = locked;
            session.armed = ArmedTerm::confirmed_in(None);
            assert_eq!(session.openings_locked(), locked);
            let (writes, in_flight) = (session.writes(), session.in_flight());
            for n in 0..5 {
                session.submit(&format!("reduce{n}"), true);
                session.flush().await.unwrap();
                assert!(!session.owes_a_report());
                assert_eq!((session.unsent(), session.pace_on_one()), (0, None));
            }
            assert_eq!((session.writes(), session.in_flight()), (writes, in_flight));
            assert_eq!(session.orders.pacing.dropped_fail_fast_reducings, 5);
            // A cancel of one of them, late, has nothing to answer.
            session.cancel("reduce0");
            assert_eq!(session.orders.ready_cancels(), 0);
            // The two slots kept for cancels are both still free.
            session.cancel("false0");
            session.cancel("false1");
            session.flush().await.unwrap();
            assert_eq!(session.orders.ready_cancels(), 0);
        });
        let refused = ["reduce0", "reduce1", "reduce2", "reduce3", "reduce4"];
        assert_eq!(events(&mut venue), dropped(&refused), "{locked}");
    }
}

/// What a batch refuses is told before the batch is waited for, so that a
/// write that stalls or fails does not hold it back.
#[test]
fn failing_fast_reports_before_the_write() {
    let mut venue = with_session_on(failing_fast, async |session, _venue| {
        for n in 0..7 {
            session.submit(&format!("open{n}"), false);
        }
        session.break_writes();
        session.flush().await.unwrap_err();
        assert!(!session.owes_a_report());
        assert_eq!((session.in_flight(), session.unsent()), (5, 0));
    });
    assert_eq!(events(&mut venue), dropped(&["open5", "open6"]));
}

/// A cancel the cap holds back waits for its slot; a placement asked for with
/// it does not wait behind it.
#[test]
fn failing_fast_refuses_placements_beside_a_held_cancel() {
    let mut venue = with_session_on(failing_fast, async |session, mut venue| {
        take_the_cap(session).await;
        session.cancel("false0");
        session.cancel("false1");
        session.flush().await.unwrap();
        session.cancel("false2");
        session.submit("reduce", true);
        session.submit("open", false);
        session.flush().await.unwrap();
        assert!(!session.owes_a_report());
        assert_eq!((session.orders.ready_cancels(), session.unsent()), (1, 0));
        assert!(session.pace_on_one().is_some(), "wakes for the cancel");
        venue.requests(9).await;
        sleep(SECOND_PAST).await;
        session.flush().await.unwrap();
        assert_eq!(venue.requests(1).await, ["cancel-order 1"]);
    });
    assert_eq!(events(&mut venue), dropped(&["reduce", "open"]));
}

/// An IOC the cap holds back waits for its slot, and the placements queued
/// before or behind it are refused.
#[test]
fn failing_fast_keeps_an_ioc_and_refuses_what_waits_beside_it() {
    for ioc_first in [true, false] {
        let mut venue = with_session_on(failing_fast, async move |session, mut venue| {
            take_the_cap(session).await;
            venue.requests(8).await;
            if ioc_first {
                session.submit_ioc("ioc");
                session.submit("reduce", true);
            } else {
                session.submit("open", false);
                session.submit_ioc("ioc");
            }
            session.flush().await.unwrap();
            assert!(!session.owes_a_report());
            assert!(session.orders.is_queued(&InternalOrderId::from("ioc")));
            assert_eq!(session.unsent(), 1);
            sleep(SECOND_PAST).await;
            session.flush().await.unwrap();
            assert_eq!(venue.requests(1).await, ["place-order yes"]);
            assert!(!session.orders.has_queued_work());
        });
        let refused = if ioc_first { "reduce" } else { "open" };
        assert_eq!(events(&mut venue), dropped(&[refused]));
    }
}

/// The placement refused is the one that would have gone next, a reducing one
/// first; an opening that waits for the dead-man switch is not refused.
#[test]
fn failing_fast_refuses_in_the_order_requests_go() {
    for locked in [false, true] {
        let mut venue = with_session_on(failing_fast, async move |session, _venue| {
            take_the_cap(session).await;
            session.config.dead_man_switch = locked;
            session.armed = ArmedTerm::confirmed_in(None);
            session.submit("open", false);
            session.submit("reduce", true);
            session.flush().await.unwrap();
            assert_eq!(session.unsent(), usize::from(locked));
            if locked {
                // Nor beside a held IOC, whose sweep refuses the rest.
                session.submit_ioc("ioc");
                session.submit("reduce2", true);
                session.flush().await.unwrap();
                let open = InternalOrderId::from("open");
                assert!(session.orders.is_queued(&open));
                assert_eq!(session.unsent(), 2);
            }
        });
        let refused = if locked { "reduce2" } else { "open" };
        assert_eq!(events(&mut venue), dropped(&["reduce", refused]));
    }
}

/// A burst that fills the second leaves nothing behind to go at an old price
/// once the window has room again.
#[test]
fn failing_fast_leaves_no_stale_placement_behind_a_burst() {
    let mut venue = with_session_on(failing_fast, async |session, mut venue| {
        for n in 0..100 {
            session.submit(&format!("open{n}"), false);
        }
        session.flush().await.unwrap();
        assert_eq!(venue.requests(5).await, ["place-order no"; 5]);
        let writes = session.writes();
        sleep(SECOND_PAST).await;
        session.flush().await.unwrap();
        assert_eq!((session.writes(), session.unsent()), (writes, 0));
        assert_eq!(session.orders.pacing.dropped_fail_fast_openings, 95);
    });
    assert_eq!(events(&mut venue).len(), 95);
}

/// The limit on unanswered requests refuses nothing.
#[test]
fn failing_fast_keeps_what_waits_for_answers() {
    let change = |config: &mut BitgetLiveConfig| {
        tiered(94, 20, 9)(config);
        config.fail_fast_passives = true;
    };
    let mut venue = with_session_on(change, async |session, _venue| {
        for n in 0..67 {
            session.submit(&format!("open{n}"), false);
        }
        session.flush().await.unwrap();
        assert_eq!((session.in_flight(), session.unsent()), (MAX_IN_FLIGHT, 3));
        session.orders.in_flight.clear();
        session.flush().await.unwrap();
        assert_eq!((session.in_flight(), session.unsent()), (1, 0));
    });
    assert_eq!(events(&mut venue), dropped(&["open65", "open66"]));
}

/// A modify the cap holds back is refused at once, reducing or not: its order
/// rests on and is cancelled as ever, and a late cancel of the new one is
/// answered here.
#[test]
fn failing_fast_refuses_a_held_modify_and_its_order_rests_on() {
    for reduces in [false, true] {
        let mut venue = with_session_on(failing_fast, async move |session, mut venue| {
            session.submit("rest", false);
            session.flush().await.unwrap();
            let rest = InternalOrderId::from("rest");
            let cloid = session.orders.by_internal[&rest].clone();
            let row = push("order", order(&cloid, "live", "0", 0));
            session.on_text(&row.to_string()).unwrap();
            sleep(SECOND_PAST).await;
            take_the_cap(session).await;
            venue.requests(9).await;
            session.orders.position_steps = if reduces { -2 } else { 0 };
            session.modify("rest", "child");
            session.flush().await.unwrap();
            assert!(!session.owes_a_report() && !session.orders.has_queued_work());
            assert_eq!(session.orders.pacing.dropped_fail_fast_amends, 1);
            session.handle_command(WorkerCommand::Cancel(CancelOrderRequest {
                timestamp: 1_000,
                internal_order_id: InternalOrderId::from("child"),
                venue_order_id: None,
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from(INSTRUMENT),
                side: Side::Buy,
            }));
            assert_eq!(session.orders.ready_cancels(), 0);
            session.cancel("rest");
            session.flush().await.unwrap();
            assert_eq!(venue.requests(1).await, ["cancel-order 1"]);
        });
        let told = [
            "rest accepted",
            "rest uncancelled BatchRolledBack",
            "child rejected LocalPacerDropped",
            "child uncancelled OrderNotLive",
        ];
        assert_eq!(events(&mut venue), told, "{reduces}");
    }
}

/// Queued, the default, the same load waits as it always has.
#[test]
fn nothing_is_refused_at_once_unless_failing_fast() {
    let change = |config: &mut BitgetLiveConfig| {
        failing_fast(config);
        config.fail_fast_passives = false;
    };
    let mut venue = with_session_on(change, async |session, _venue| {
        take_the_cap(session).await;
        session.submit("reduce", true);
        session.submit("open", false);
        session.submit_ioc("ioc");
        session.flush().await.unwrap();
        assert_eq!(session.unsent(), 3);
        sleep(SECOND_PAST).await;
        session.flush().await.unwrap();
        assert_eq!(session.unsent(), 0);
    });
    assert!(events(&mut venue).is_empty());
}
