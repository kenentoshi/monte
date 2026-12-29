//! What a turn of a split session writes, on which connection, and what one
//! that takes no more or fails leaves behind: a real session whose requests go
//! to three websocket servers that only keep them.

use super::*;
use crate::bitget::live::pacer::ClassReserve;
use crate::bitget::live::{BitgetPrivateWsMode, TIMING, start};
use crate::bitget::live_tests::Fake;
use crate::bitget::order_tests::{INSTRUMENT, SYMBOL, brief};
use crate::bitget::{BitgetCredentials, BitgetStpMode, DcpLease};
use crate::live_session::{RecoveryLimits, connect, spawn_session_with};
use crate::worker::{COMMAND_CAPACITY, WorkerVenue};
use futures_util::{Sink, StreamExt};
use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce};
use monte_execution::{ExecutionVenue, SubmitOrderRequest};
use serde_json::Value;
use std::os::fd::AsRawFd;
use std::pin::pin;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, accept_async};

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// The venue's side of the three connections.
struct Venue {
    push: WebSocketStream<TcpStream>,
    primary: WebSocketStream<TcpStream>,
    urgent: WebSocketStream<TcpStream>,
}

/// The next `count` frames, in brief: a ping, or the topic and how many orders
/// it names or, for a placement, whether it only reduces.
async fn frames(venue: &mut WebSocketStream<TcpStream>, count: usize) -> Vec<String> {
    let mut frames = Vec::new();
    while frames.len() < count {
        let frame = venue.next().await.unwrap().unwrap();
        let text = frame.to_text().unwrap();
        let Ok(frame) = serde_json::from_str::<Value>(text) else {
            frames.push(text.to_owned());
            continue;
        };
        let (topic, args) = (frame["topic"].as_str().unwrap(), &frame["args"]);
        frames.push(match args[0]["reduceOnly"].as_str() {
            Some(reduces) => format!("{topic} {reduces}"),
            None => format!("{topic} {}", args.as_array().unwrap().len()),
        });
    }
    frames
}

/// Nothing is on its way to the venue.
async fn is_quiet(venue: &mut WebSocketStream<TcpStream>) {
    let next = tokio::time::timeout(ms(30), venue.next()).await;
    assert!(next.is_err(), "{next:?}");
}

/// Read and drop whatever fills the connection, frames or not.
async fn drain(venue: &mut WebSocketStream<TcpStream>) {
    let mut junk = vec![0; 1 << 20];
    while let Ok(read) = tokio::time::timeout(ms(50), venue.get_mut().read(&mut junk)).await {
        assert!(read.unwrap() > 0);
    }
}

/// Use up the budget tokio gives the task for this turn, as a burst of pushes
/// does: from here on its sockets say they are not ready, whatever they are.
async fn use_up_budget() {
    std::future::poll_fn(|cx| {
        let mut left = 1_000;
        while pin!(tokio::task::coop::consume_budget())
            .poll(cx)
            .is_ready()
        {
            left -= 1;
            assert!(left > 0, "no budget to use up");
        }
        Poll::Ready(())
    })
    .await;
}

impl LaneConn {
    fn tcp(&self) -> &TcpStream {
        match self.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => tcp.get_ref(),
            _ => unreachable!("a test's socket is plain"),
        }
    }

    fn writes(&self) -> usize {
        match self.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => tcp.calls.writes,
            _ => unreachable!("a test's socket is plain"),
        }
    }

    /// Fill all the kernel buffers of the connection, so that it takes nothing
    /// more until the venue [`drain`]s it.
    async fn choke(&self) {
        let fd = self.tcp().as_raw_fd();
        let junk = vec![0_u8; 1 << 16];
        let mut full = 0;
        while full < 5 {
            // SAFETY: a system call on a socket and a buffer that outlive it.
            let sent =
                unsafe { libc::send(fd, junk.as_ptr().cast(), junk.len(), libc::MSG_DONTWAIT) };
            if sent > 0 {
                full = 0;
            } else {
                full += 1;
                tokio::time::sleep(ms(10)).await;
            }
        }
    }

    /// Hand it messages until it has no room for another, the last one still
    /// being written.
    fn clog(&mut self) {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut socket = pin!(&mut self.socket);
        while let Poll::Ready(ready) = socket.as_mut().poll_ready(&mut cx) {
            ready.unwrap();
            let message = Message::Text("x".repeat(1 << 16).into());
            socket.as_mut().start_send(message).unwrap();
        }
    }

    /// Make every later write on the socket fail.
    fn break_writes(&self) {
        let fd = self.tcp().as_raw_fd();
        // SAFETY: a system call on a socket this session keeps open.
        assert_eq!(unsafe { libc::shutdown(fd, libc::SHUT_WR) }, 0);
    }
}

impl Lanes {
    fn up_of(&mut self, lane: TradeLane) -> &mut UpLane {
        self.up_mut(lane).expect("the connection is up")
    }

    fn conn(&mut self, lane: TradeLane) -> &mut LaneConn {
        &mut self.up_of(lane).conn
    }

    fn writes(&mut self, lane: TradeLane) -> usize {
        self.conn(lane).writes()
    }

    fn is_up(&self, lane: TradeLane) -> bool {
        self.slot(lane).up().is_some()
    }
}

use TradeLane::{Primary, Urgent};

fn never<T: 'static>() -> Opening<T> {
    opening(std::future::pending())
}

impl Session<SplitTransport> {
    fn submit(&mut self, id: &str, side: Side, reduce_only: bool) {
        let request = SubmitOrderRequest {
            timestamp: 1_000,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side,
            order_type: OrderType::Limit,
            price: 1000.0,
            quantity: 0.02,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
            reference_price: None,
            reduce_only,
            priority_fee_rate: None,
        };
        self.handle_command(WorkerCommand::Submit(request));
    }

    fn open(&mut self, id: &str) {
        self.submit(id, Side::Buy, false);
    }

    fn cancel(&mut self, id: &str) {
        let request = monte_execution::CancelOrderRequest {
            timestamp: 2_000,
            internal_order_id: InternalOrderId::from(id),
            venue_order_id: None,
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from(INSTRUMENT),
            side: Side::Buy,
        };
        self.handle_command(WorkerCommand::Cancel(request));
    }

    fn unsent(&self) -> usize {
        let written = self.orders.written_orders().count();
        self.orders.open_orders().count() - written
    }

    /// Have `count` orders resting, no request of theirs in flight, and the
    /// venue's side of the primary connection read.
    async fn rest(&mut self, lanes: &mut Lanes, venue: &mut Venue, count: usize) {
        for n in 0..count {
            self.open(&format!("rest{n}"));
        }
        while self.unsent() > 0 {
            self.flush_lanes(lanes).unwrap();
            self.orders.in_flight.clear();
        }
        frames(&mut venue.primary, count).await;
    }
}

/// A listener whose connections buffer little, and no more as time goes on:
/// the kernel would else find room for them again just after they were full.
fn listen() -> TcpListener {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(1 << 16).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    socket.listen(8).unwrap()
}

/// The same for what the session's side of one sends.
fn fix_send_buffer(tcp: &TcpStream) {
    let size: libc::c_int = 1 << 16;
    // SAFETY: a system call on an open socket and an option of the size given.
    let set = unsafe {
        libc::setsockopt(
            tcp.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&raw const size).cast(),
            std::mem::size_of_val(&size) as libc::socklen_t,
        )
    };
    assert_eq!(set, 0);
}

fn config(fake: &Fake) -> BitgetLiveConfig {
    BitgetLiveConfig {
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
        stp_mode: BitgetStpMode::None,
        post_only_stp_mode: BitgetStpMode::None,
        private_ws_mode: BitgetPrivateWsMode::SplitThreeLane,
        dcp_lease: None,
        order_snapshot: None,
    }
}

/// Run `test` on a started session and its connections, each now to a
/// [`Venue`]'s; the worker venue, to read what the session reported.
fn with_lanes<F>(change: impl FnOnce(&mut BitgetLiveConfig), test: F) -> WorkerVenue
where
    F: AsyncFnOnce(&mut Session<SplitTransport>, &mut Lanes, Venue) + Send + 'static,
{
    let fake = Fake::start(|_| {});
    let mut config = config(&fake);
    change(&mut config);
    let (commands, received) = mpsc::channel(COMMAND_CAPACITY);
    let start = move |runtime: &tokio::runtime::Runtime, output| {
        let limits = RecoveryLimits::default();
        let started = start(runtime, config, limits, TIMING, received, output);
        let (_, mut session): (_, Session<SplitTransport>) = started?;
        runtime.block_on(async {
            let mut lanes = session.transport.lanes.take().unwrap();
            let listener = listen();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let replace = async |conn: &mut LaneConn| {
                let accept = async { accept_async(listener.accept().await.unwrap().0).await };
                let (socket, venue) = tokio::join!(connect(&url), accept);
                conn.socket = socket.unwrap();
                fix_send_buffer(conn.tcp());
                venue.unwrap()
            };
            let venue = Venue {
                push: replace(&mut lanes.push.conn).await,
                primary: replace(lanes.conn(Primary)).await,
                urgent: replace(lanes.conn(Urgent)).await,
            };
            let test = test(&mut session, &mut lanes, venue);
            let in_time = tokio::time::timeout(ms(20_000), test).await;
            in_time.expect("a frame or an event that never came");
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
    let brief = |event| format!("{} {}", OrderEvent::internal_order_id(event), brief(event));
    events.map(brief).collect()
}

use monte_execution::OrderEvent;

/// One turn writes each request on its connection, all of one connection's in
/// one write, cancels first and what brings the position to zero before the
/// other placements.
#[test]
fn one_turn_writes_each_request_on_its_connection() {
    let mut venue = with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 2).await;
            session.orders.position_steps = 1;
            let before = [Primary, Urgent].map(|lane| lanes.writes(lane));
            session.open("open");
            session.submit("toward-zero", Side::Sell, false);
            session.submit("reduce", Side::Sell, true);
            session.cancel("rest0");
            session.cancel("rest1");
            session.flush_lanes(lanes).unwrap();
            let after = [Primary, Urgent].map(|lane| lanes.writes(lane));
            assert_eq!(after, before.map(|writes| writes + 1));
            let urgent = frames(&mut venue.urgent, 2).await;
            assert_eq!(urgent, ["batch-cancel 2", "place-order yes"]);
            assert_eq!(frames(&mut venue.primary, 2).await, ["place-order no"; 2]);
            assert_eq!(session.orders.in_flight_on(Urgent), 2);
            assert_eq!(session.orders.in_flight_on(Primary), 2);
            for quiet in [&mut venue.push, &mut venue.primary, &mut venue.urgent] {
                is_quiet(quiet).await;
            }
        },
    );
    let timed = crate::worker::wait_for_timings(&mut venue, 7);
    assert!(timed.iter().all(|(_, sent)| *sent), "{timed:?}");
    let ids: Vec<_> = timed[2..].iter().map(|(id, _)| id.as_str()).collect();
    let want = ["rest0", "rest1", "reduce", "toward-zero", "open"];
    assert_eq!(ids, want);
}

/// Forty placements that are not reduce-only may be in flight, the rest of the
/// room being kept: a cancel and a reduce-only order go at once behind them.
#[test]
fn placements_leave_room_for_urgent_requests() {
    with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            for n in 0..70 {
                session.open(&format!("o{n}"));
            }
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.orders.in_flight_on(Primary), 40);
            assert_eq!(session.unsent(), 30);
            session.cancel("rest0");
            session.submit("reduce", Side::Sell, true);
            session.flush_lanes(lanes).unwrap();
            let urgent = frames(&mut venue.urgent, 2).await;
            assert_eq!(urgent, ["cancel-order 1", "place-order yes"]);
            assert_eq!(session.orders.in_flight_on(Primary), 40);
            assert_eq!(session.pace(lanes), None);
        },
    );
}

/// The primary connection takes no more: its placements wait, their pacing
/// unspent, while the same turn's cancel goes out on the urgent one and pushes
/// are read. After a second it is lost, alone, and what was held back timed
/// as in doubt.
#[test]
fn a_blocked_primary_connection_holds_up_nothing_else() {
    let mut venue = with_lanes(
        |config| config.orders_per_second = Some(10),
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            tokio::time::sleep(ms(1_050)).await;
            lanes.conn(Primary).choke().await;
            session.open("held");
            session.cancel("rest0");
            let turn = Instant::now();
            session.flush_lanes(lanes).unwrap();
            assert!(turn.elapsed() < ms(100), "{:?}", turn.elapsed());
            assert_eq!(frames(&mut venue.urgent, 1).await, ["cancel-order 1"]);
            assert!(lanes.conn(Primary).is_blocked());
            // Its request was taken, and is still being written.
            let held = InternalOrderId::from("held");
            assert!(lanes.is_flushing(&held) && !session.orders.is_queued(&held));
            // Nothing more is taken for it, nor counted against the rate.
            for n in 0..9 {
                session.open(&format!("later{n}"));
            }
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.unsent(), 9);
            let clock = session.epoch.elapsed();
            let spent = (0..).take_while(|_| {
                matches!(
                    session.pacer.place(true, clock),
                    PacerDecision::Allow { .. }
                )
            });
            assert_eq!(spent.count(), 10 - 2, "the cancel and one placement");

            use futures_util::SinkExt;
            for _ in 0..3 {
                venue.push.send(Message::text("pong")).await.unwrap();
                let event = lanes.next(&mut session.commands).await;
                assert!(matches!(event, Event::Lane(Source::Push, LaneEvent::Pong)));
            }
            session.expire(lanes).unwrap();
            assert!(lanes.is_up(Primary));
            let deadline = session.next_deadline(lanes).unwrap();
            assert!(deadline <= turn + ms(1_050), "{:?}", deadline - turn);
            tokio::time::sleep_until(deadline).await;
            session.expire(lanes).unwrap();
            assert!(!lanes.is_up(Primary) && lanes.is_up(Urgent));
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.unsent(), 0);
            assert_eq!(session.transport.metrics.single_lane_reconnects, 1);
        },
    );
    let mut timed = venue.poll_action_lifecycle_timestamps();
    timed.retain(|timed| timed.internal_order_id.as_str() == "held");
    let [held] = timed.as_slice() else {
        panic!("{timed:?}");
    };
    assert!(held.timing.send_start_ts.is_some() && held.timing.send_done_ts.is_none());
    let refused = events(&mut venue);
    let later: Vec<_> = (0..9)
        .map(|n| format!("later{n} rejected NotSent"))
        .collect();
    assert_eq!(refused, later, "what was written is in doubt, not refused");
}

/// A request is taken only once the socket has room for it: until then it
/// stays queued, its pacing unspent, and it goes out when there is.
#[test]
fn nothing_is_taken_for_a_connection_without_room() {
    with_lanes(
        |config| config.orders_per_second = Some(10),
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            tokio::time::sleep(ms(1_050)).await;
            lanes.conn(Urgent).clog();
            session.cancel("rest0");
            session.flush_lanes(lanes).unwrap();
            assert!(lanes.conn(Urgent).is_blocked());
            assert_eq!(session.orders.ready_cancels(), 1);
            assert_eq!(session.orders.in_flight.len(), 0);
            let clock = session.epoch.elapsed();
            assert_eq!(
                session.pacer.clone().next_at(RequestClass::Reduce, clock),
                None
            );
            let spent = (0..).take_while(|_| {
                matches!(
                    session.pacer.place(true, clock),
                    PacerDecision::Allow { .. }
                )
            });
            assert_eq!(spent.count(), 10);
            let written = async {
                let event = lanes.next(&mut session.commands).await;
                assert!(matches!(event, Event::Lane(_, LaneEvent::Flushed(_))));
                tokio::time::sleep(ms(1_050)).await;
                session.flush_lanes(lanes).unwrap();
            };
            let read = async {
                loop {
                    let frame = venue.urgent.next().await.unwrap().unwrap();
                    let text = frame.into_text().unwrap();
                    if !text.starts_with('x') {
                        break text;
                    }
                }
            };
            let ((), request) = tokio::join!(written, read);
            assert!(request.contains("cancel-order"), "{request}");
        },
    );
}

/// A request the socket is still holding is neither queued nor over, and is not
/// timed as one never sent: the trading loop times it once, as its connection
/// is lost, with when it was handed over and no more.
#[test]
fn a_request_still_being_written_is_timed_once() {
    let mut venue = with_lanes(
        |_| {},
        async |session, lanes, _venue| {
            lanes.conn(Primary).choke().await;
            session.open("held");
            let turns = tokio::time::timeout(ms(300), session.trade_on(lanes)).await;
            assert!(turns.is_err(), "{turns:?}");
            assert!(lanes.is_flushing(&InternalOrderId::from("held")));
            let turns = tokio::time::timeout(ms(900), session.trade_on(lanes)).await;
            assert!(turns.is_err(), "{turns:?}");
            assert_eq!(session.transport.metrics.single_lane_reconnects, 1);
        },
    );
    let timed = venue.poll_action_lifecycle_timestamps();
    let [held] = timed.as_slice() else {
        panic!("{timed:?}");
    };
    assert!(held.timing.send_start_ts.is_some() && held.timing.send_done_ts.is_none());
}

/// A turn that has used up the task's budget still writes at once: the socket
/// has room, whatever tokio says of the task.
#[test]
fn a_used_up_budget_delays_no_write() {
    with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            let before = lanes.writes(Urgent);
            session.cancel("rest0");
            use_up_budget().await;
            session.flush_lanes(lanes).unwrap();
            assert_eq!(lanes.writes(Urgent), before + 1);
            assert!(!lanes.conn(Urgent).is_blocked());
            assert_eq!(frames(&mut venue.urgent, 1).await, ["cancel-order 1"]);
        },
    );
}

/// A cancel taken before a burst of pushes is written before the first of them
/// is handled, and timed so.
#[test]
fn a_cancel_is_written_before_the_pushes_behind_it_are_read() {
    let mut venue = with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 33).await;
            session.cancel("rest32");
            let cloids: Vec<String> = session.orders.active.clone();
            use futures_util::SinkExt;
            for cloid in &cloids[..32] {
                let row = crate::bitget::order_tests::order(cloid, "live", "0", 0);
                let push = crate::bitget::order_tests::push("order", row);
                let push = Message::text(push.to_string());
                venue.push.feed(push).await.unwrap();
            }
            venue.push.flush().await.unwrap();
            tokio::time::sleep(ms(50)).await;
            let turns = tokio::time::timeout(ms(200), session.trade_on(lanes)).await;
            assert!(turns.is_err(), "{turns:?}");
            assert_eq!(frames(&mut venue.urgent, 1).await, ["cancel-order 1"]);
        },
    );
    let mut timed = venue.poll_action_lifecycle_timestamps();
    let sent = timed.pop().unwrap();
    assert_eq!(sent.internal_order_id.as_str(), "rest32");
    let pushed = venue.poll_with_timing();
    assert_eq!(pushed.len(), 32);
    let first = pushed[0].timing.answer_observed_ts.unwrap();
    let done = sent.timing.send_done_ts.unwrap();
    assert!(done < first, "written {} ns after it", done - first);
}

/// What an earlier turn left with the socket goes first, and as soon as there
/// is room again the same turn writes what waited behind it.
#[test]
fn a_write_held_back_goes_on_and_the_next_with_it() {
    let mut venue = with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 2).await;
            lanes.conn(Urgent).choke().await;
            session.cancel("rest0");
            session.flush_lanes(lanes).unwrap();
            assert!(lanes.conn(Urgent).is_blocked());
            session.cancel("rest1");
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.orders.ready_cancels(), 1);
            drain(&mut venue.urgent).await;
            // Nobody waits for the socket: the turn itself finds the room.
            lanes.conn(Urgent).tcp().writable().await.unwrap();
            use_up_budget().await;
            session.flush_lanes(lanes).unwrap();
            assert!(!lanes.conn(Urgent).is_blocked());
            assert_eq!(session.orders.ready_cancels(), 0);
        },
    );
    let timed = crate::worker::wait_for_timings(&mut venue, 4);
    assert!(timed.iter().all(|(_, sent)| *sent), "{timed:?}");
}

/// And while the session waits, the socket's room is what wakes it.
#[test]
fn a_write_held_back_is_flushed_while_the_session_waits() {
    with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            lanes.conn(Urgent).choke().await;
            session.cancel("rest0");
            session.flush_lanes(lanes).unwrap();
            assert!(lanes.conn(Urgent).is_blocked());
            let next = lanes.next(&mut session.commands);
            let (event, ()) = tokio::join!(next, drain(&mut venue.urgent));
            let Event::Lane(Source::Trade(Urgent), LaneEvent::Flushed((taken, done))) = event
            else {
                panic!("another event");
            };
            assert_eq!(taken[0].1, [InternalOrderId::from("rest0")]);
            assert!(done.unwrap() >= taken[0].0);
        },
    );
}

/// More frames than one write carries all go out in the same turn.
#[test]
fn twenty_cancels_leave_in_one_turn() {
    with_lanes(
        |config| config.batch_cancel_per_sec = 1,
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 22).await;
            // The one batch this second allows.
            session.cancel("rest20");
            session.cancel("rest21");
            session.flush_lanes(lanes).unwrap();
            assert_eq!(frames(&mut venue.urgent, 1).await, ["batch-cancel 2"]);
            for n in 0..20 {
                session.cancel(&format!("rest{n}"));
            }
            let before = lanes.writes(Urgent);
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.orders.ready_cancels(), 0);
            assert_eq!(lanes.writes(Urgent), before + 2);
            assert_eq!(frames(&mut venue.urgent, 20).await, ["cancel-order 1"; 20]);
        },
    );
}

/// The urgent connection fails, as a frame is handed to it or as it is
/// written: it alone is lost, and the cancel goes out on the primary one
/// within the same turn, a reduce-only order that may have left staying in
/// doubt.
#[test]
fn a_failed_urgent_write_goes_on_the_primary_connection_in_the_same_turn() {
    for is_closed in [true, false] {
        let mut venue = with_lanes(
            |_| {},
            async move |session, lanes, mut venue| {
                session.rest(lanes, &mut venue, 1).await;
                session.submit("reduce", Side::Sell, true);
                session.flush_lanes(lanes).unwrap();
                if is_closed {
                    use futures_util::SinkExt;
                    let socket = &mut lanes.conn(Urgent).socket;
                    socket.send(Message::Close(None)).await.unwrap();
                } else {
                    lanes.conn(Urgent).break_writes();
                }
                session.cancel("rest0");
                session.flush_lanes(lanes).unwrap();
                assert!(!lanes.is_up(Urgent) && lanes.is_up(Primary));
                assert_eq!(frames(&mut venue.primary, 1).await, ["cancel-order 1"]);
                assert_eq!(session.orders.in_flight_on(Urgent), 0);
                assert_eq!(session.orders.in_flight_on(Primary), 1);
                assert_eq!(session.unsent(), 0);
                assert!(session.orders.has_unconfirmed_placement());
                let due = session.orders.take_due_reads(session.now(), 9);
                assert_eq!(due.len(), 1, "the reduce-only order is read back");
            },
        );
        let mut timed = venue.poll_action_lifecycle_timestamps();
        // Timed once: by the write that failed.
        timed.retain(|timed| timed.internal_order_id.as_str() == "rest0");
        let done: Vec<_> = timed
            .iter()
            .map(|timed| timed.timing.send_done_ts.is_some())
            .collect();
        assert_eq!(done, [true, false], "its placement, then its cancel");
        assert_eq!(events(&mut venue), [""; 0]);
    }
}

/// Which connection urgent requests take, over every state the two can be in.
#[test]
fn urgent_requests_take_the_best_connection_there_is() {
    #[derive(Clone, Copy, Debug)]
    enum Is {
        Healthy,
        Suspect,
        Down,
    }
    with_lanes(
        |_| {},
        async |_, lanes, _venue| {
            let mut states = Vec::new();
            for urgent in [Is::Healthy, Is::Suspect, Is::Down] {
                for primary in [Is::Healthy, Is::Suspect, Is::Down] {
                    states.push((urgent, primary));
                }
            }
            for (urgent, primary) in states {
                let want = match (urgent, primary) {
                    (Is::Healthy, _) => Some(Urgent),
                    (_, Is::Healthy) => Some(Primary),
                    (Is::Suspect, _) => Some(Urgent),
                    (_, Is::Suspect) => Some(Primary),
                    (Is::Down, Is::Down) => None,
                };
                let mut kept = Vec::new();
                for (lane, state) in [(Urgent, urgent), (Primary, primary)] {
                    match state {
                        Is::Healthy => lanes.up_of(lane).health = Health::Healthy,
                        Is::Suspect => lanes.up_of(lane).health = Health::Suspect,
                        Is::Down => {
                            let down = LaneState::Down(never());
                            let slot = lanes.slot_mut(lane);
                            kept.push((lane, std::mem::replace(&mut slot.state, down)));
                        }
                    }
                }
                assert_eq!(lanes.urgent_target(), want, "{urgent:?} {primary:?}");
                for (lane, state) in kept {
                    lanes.slot_mut(lane).state = state;
                }
            }
        },
    );
}

/// With both connections suspect a cancel still goes out, on the urgent one,
/// while placements that are not reduce-only are refused.
#[test]
fn a_cancel_goes_out_though_both_connections_are_suspect() {
    let mut venue = with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            session.open("queued");
            session.suspect(lanes, Urgent);
            session.suspect(lanes, Primary);
            session.cancel("rest0");
            session.open("later");
            session.flush_lanes(lanes).unwrap();
            let urgent = frames(&mut venue.urgent, 2).await;
            assert_eq!(urgent, ["ping", "cancel-order 1"]);
            assert_eq!(frames(&mut venue.primary, 1).await, ["ping"]);
            is_quiet(&mut venue.primary).await;
            for lane in [Urgent, Primary] {
                let pong = LaneEvent::Pong;
                let source = Source::Trade(lane);
                session.on_lane_event(lanes, source, pong).unwrap();
                assert!(lanes.is_healthy(lane));
            }
            assert_eq!(session.transport.metrics.suspect_probes, 2);
            assert_eq!(session.transport.metrics.single_lane_reconnects, 0);
        },
    );
    let refused = ["queued rejected NotSent", "later rejected NotSent"];
    assert_eq!(events(&mut venue), refused);
}

/// A suspect urgent connection carries no requests, and yet its ping goes out
/// and its pong falls due: in the same turn its cancel leaves on the other.
#[test]
fn a_suspect_connection_is_pinged_though_it_carries_nothing() {
    with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            session.cancel("rest0");
            session.flush_lanes(lanes).unwrap();
            assert_eq!(frames(&mut venue.urgent, 1).await, ["cancel-order 1"]);
            let sent = Instant::now();
            let silent = session.next_deadline(lanes).unwrap();
            assert!(silent > sent + ms(1_450) && silent <= sent + ms(1_500));
            tokio::time::sleep_until(silent).await;
            session.expire(lanes).unwrap();
            session.flush_lanes(lanes).unwrap();
            assert_eq!(frames(&mut venue.urgent, 1).await, ["ping"]);
            assert_eq!(frames(&mut venue.primary, 1).await, ["cancel-order 1"]);
            let pong = session.next_deadline(lanes).unwrap() - Instant::now();
            assert!(pong > ms(900) && pong <= ms(1_000), "{pong:?}");
            tokio::time::sleep(pong).await;
            session.expire(lanes).unwrap();
            assert!(!lanes.is_up(Urgent) && lanes.is_up(Primary));
        },
    );
}

/// A ping the socket has no room for waits with it, and is given up on as any
/// other write is.
#[test]
fn a_ping_without_room_counts_as_a_write_held_back() {
    with_lanes(
        |_| {},
        async |session, lanes, _venue| {
            lanes.conn(Urgent).choke().await;
            // Past what the socket's own buffer holds.
            for _ in 0..2 {
                lanes.conn(Urgent).want_ping(ms(400));
                session.flush_lanes(lanes).unwrap();
            }
            assert!(lanes.conn(Urgent).is_blocked());
            let deadline = lanes.conn(Urgent).deadline().unwrap();
            assert!(deadline <= Instant::now() + ms(1_000));
            tokio::time::sleep_until(deadline).await;
            session.expire(lanes).unwrap();
            assert!(!lanes.is_up(Urgent));
        },
    );
}

/// What was queued when the primary connection is lost is refused before
/// anything is written again, also where the other one could take it; long one
/// step, a sell that is not reduce-only is no exception.
#[test]
fn queued_placements_are_refused_with_their_connection() {
    let mut venue = with_lanes(
        |config| {
            config.orders_per_second = Some(10);
        },
        async |session, lanes, mut venue| {
            session.orders.position_steps = 1;
            for n in 0..10 {
                session.open(&format!("o{n}"));
            }
            session.submit("sell", Side::Sell, false);
            session.submit("reduce", Side::Sell, true);
            let clock = session.epoch.elapsed();
            while let PacerDecision::Allow { .. } = session.pacer.place(true, clock) {}
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.unsent(), 12);
            assert!(session.pace(lanes).is_some());
            session.lose_lane(lanes, Primary, "test").unwrap();
            session.orders.position_steps = 0;
            session.flush_lanes(lanes).unwrap();
            assert_eq!(session.unsent(), 1);
            tokio::time::sleep(ms(1_050)).await;
            session.flush_lanes(lanes).unwrap();
            assert_eq!(frames(&mut venue.urgent, 1).await, ["place-order yes"]);
            is_quiet(&mut venue.urgent).await;
        },
    );
    let refused = events(&mut venue);
    assert_eq!(refused.len(), 11, "{refused:?}");
    assert!(refused.iter().all(|event| event.ends_with("NotSent")));
}

/// Losses are counted over a minute, a connection's own and both's together,
/// and a check a pong answers is none.
#[test]
fn losses_are_counted_over_a_minute() {
    with_lanes(
        |_| {},
        async |session, lanes, _venue| {
            session.suspect(lanes, Urgent);
            session.clear(lanes, Urgent);
            let mut lose = |lanes: &mut Lanes, lane| {
                let (up, other) = (LaneState::Down(never()), lanes.is_up(lane));
                assert!(other);
                let kept = std::mem::replace(&mut lanes.slot_mut(lane).state, up);
                let lost = session.lose_lane(lanes, lane, "test");
                lanes.slot_mut(lane).state = kept;
                lost.is_ok()
            };
            for _ in 0..3 {
                assert!(lose(lanes, Primary));
            }
            assert!(!lose(lanes, Primary), "four of one");
            let old = Instant::now() - FAULT_WINDOW;
            lanes.primary.faults.iter_mut().for_each(|at| *at = old);
            for lane in [Primary, Urgent, Primary, Urgent] {
                assert!(lose(lanes, lane));
            }
            assert!(!lose(lanes, Urgent), "five of both");
        },
    );
}

/// Each line can be found and read by its fixed form.
#[test]
fn metrics_are_lines_of_a_fixed_form() {
    let mut metrics = SplitMetrics::new();
    let lines = [
        metrics.full_recovery("Bitget connection\nended"),
        metrics.lane_reconnect(Urgent, "missed its pong"),
        metrics.suspect_probe(Primary, Probe::Entered),
        metrics.suspect_probe(Primary, Probe::PongOk),
        metrics.suspect_probe(Urgent, Probe::Entered),
        metrics.suspect_probe(Urgent, Probe::PongTimeout),
        metrics.summary(7),
    ];
    let want = [
        "Bitget split_metric event=full_recovery total=1 reason=Bitget connection ended",
        "Bitget split_metric event=lane_reconnect lane=urgent total=1 reason=missed its pong",
        "Bitget split_metric event=suspect_probe lane=primary outcome=entered total=1",
        "Bitget split_metric event=suspect_probe lane=primary outcome=pong_ok total=1",
        "Bitget split_metric event=suspect_probe lane=urgent outcome=entered total=2",
        "Bitget split_metric event=suspect_probe lane=urgent outcome=pong_timeout total=2",
        "Bitget split_metrics_summary full_recoveries=1 single_lane_reconnects=1 \
         suspect_probes=2 early_cancel_overtakes=7",
    ];
    assert_eq!(lines.each_ref().map(String::as_str), want);
    assert_eq!(metrics.summary_if_due(7), None);
}

/// A shutdown finishes the write under way before its cancels, and passes over
/// a connection that is only suspect.
#[test]
fn a_shutdown_cancels_behind_the_write_under_way() {
    for suspect in [None, Some(Urgent)] {
        let mut venue = with_lanes(
            |_| {},
            async move |session, lanes, mut venue| {
                session.rest(lanes, &mut venue, 2).await;
                if let Some(lane) = suspect {
                    lanes.up_of(lane).health = Health::Suspect;
                }
                let lane = if suspect.is_some() { Primary } else { Urgent };
                lanes.conn(lane).choke().await;
                session.cancel("rest0");
                session.flush_lanes(lanes).unwrap();
                assert!(lanes.conn(lane).is_blocked());
                let side = match lane {
                    Primary => &mut venue.primary,
                    Urgent => &mut venue.urgent,
                };
                let cancels = tokio::time::timeout(ms(500), session.cancel_all_on(lanes));
                let (cancels, ()) = tokio::join!(cancels, drain(side));
                assert!(cancels.is_err(), "no order ended: {cancels:?}");
                assert!(!lanes.conn(lane).is_blocked());
                assert_eq!(session.orders.in_flight.len(), 2);
            },
        );
        let timed = crate::worker::wait_for_timings(&mut venue, 3);
        assert!(timed.iter().all(|(_, sent)| *sent), "{timed:?}");
    }
}

/// With no connection it could trust a shutdown writes nothing, and leaves
/// every order to the sweep at once.
#[test]
fn a_shutdown_leaves_suspect_connections_to_the_sweep() {
    with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 1).await;
            for lane in TRADE_LANES {
                lanes.up_of(lane).health = Health::Suspect;
            }
            session.cancel_all_on(lanes).await.unwrap();
            assert_eq!(session.orders.in_flight.len(), 0);
            is_quiet(&mut venue.primary).await;
            is_quiet(&mut venue.urgent).await;
        },
    );
}

/// While recovery waits, each connection that sent no ping for the heartbeat's
/// time is sent one, and one that does not answer ends the wait.
#[test]
fn recovery_keeps_the_heartbeat_of_every_connection() {
    with_lanes(
        |_| {},
        async |session, lanes, mut venue| {
            session.timing.ping = ms(100);
            session.timing.pong_timeout = ms(150);
            session.limits.poll = ms(400);
            tokio::time::sleep(ms(120)).await;
            let answering = async |venue: &mut WebSocketStream<TcpStream>| {
                use futures_util::SinkExt;
                assert_eq!(frames(venue, 1).await, ["ping"]);
                venue.send(Message::text("pong")).await.unwrap();
            };
            let waited = tokio::join!(session.wait_poll_on(lanes), async {
                answering(&mut venue.push).await;
                answering(&mut venue.primary).await;
                assert_eq!(frames(&mut venue.urgent, 1).await, ["ping"]);
            });
            let end = waited.0.unwrap_err();
            assert!(
                matches!(&end, SessionEnd::Disconnected(why) if why.contains("pong")),
                "{end:?}"
            );
        },
    );
}

/// The dead-man switch's lock on openings, as [`Session::ordinary_may_go`]
/// sees it.
#[test]
fn openings_wait_for_the_dead_man_switch() {
    let lease = Arc::new(DcpLease::new(ms(1)));
    with_lanes(
        |config| {
            config.dead_man_switch = true;
            config.dcp_lease = Some(lease);
        },
        async |session, lanes, mut venue| {
            tokio::time::sleep(ms(10)).await;
            session.open("open");
            assert!(session.openings_locked());
            assert_eq!(session.ordinary_may_go(), None);
            session.orders.position_steps = 1;
            session.submit("toward-zero", Side::Sell, false);
            session.flush_lanes(lanes).unwrap();
            assert_eq!(frames(&mut venue.primary, 1).await, ["place-order no"]);
            is_quiet(&mut venue.primary).await;
            assert_eq!((session.unsent(), session.pace(lanes)), (1, None));
        },
    );
}

/// Openings the cap has held back 50 ms are dropped, and the loop wakes for
/// it; the cancels and the reduce-only order they waited beside leave at once
/// on the urgent connection, what the cancels free coming first.
#[test]
fn overdue_openings_are_dropped_and_urgent_requests_are_not() {
    let mut venue = with_lanes(
        |config| {
            config.orders_per_second = Some(10);
            config.batch_cancel_per_sec = 1;
            config.class_reserve = Some(ClassReserve {
                cancel: 2,
                hedge: 0,
                reduce: 3,
            });
            config.open_max_wait = Some(ms(50));
        },
        async |session, lanes, mut venue| {
            session.rest(lanes, &mut venue, 2).await;
            tokio::time::sleep(ms(1_050)).await;
            for n in 0..8 {
                session.open(&format!("open{n}"));
            }
            session.flush_lanes(lanes).unwrap();
            session.drop_overdue_openings().unwrap();
            assert_eq!(session.unsent(), 3);
            let pace = session.pace(lanes).expect("a drop to wake for");
            assert!(pace <= ms(51), "{pace:?}");
            session.submit("reduce", Side::Sell, true);
            session.cancel("rest0");
            session.cancel("rest1");
            session.flush_lanes(lanes).unwrap();
            let urgent = frames(&mut venue.urgent, 2).await;
            assert_eq!(urgent, ["batch-cancel 2", "place-order yes"]);
            tokio::time::sleep(pace + ms(1)).await;
            session.drop_overdue_openings().unwrap();
            assert_eq!((session.unsent(), session.pace(lanes)), (0, None));
        },
    );
    let dropped = [5, 6, 7].map(|n| format!("open{n} rejected LocalPacerDropped"));
    assert_eq!(events(&mut venue), dropped);
}
