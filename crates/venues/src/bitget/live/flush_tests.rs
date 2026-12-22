//! What `Session::flush` writes and in how many writes, and what a write that
//! fails leaves behind: a real session whose requests go to a websocket server
//! that only keeps them.

use super::*;
use crate::bitget::live_tests::Fake;
use crate::bitget::order_tests::{INSTRUMENT, SYMBOL, brief};
use futures_util::StreamExt;
use monte_core::{ActorId, OrderType, Side, TimeInForce};
use monte_execution::{ExecutionVenue, SubmitOrderRequest};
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
            let frame = self.0.next().await.unwrap().unwrap();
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
        let request = SubmitOrderRequest {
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
        };
        self.handle_command(WorkerCommand::Submit(request));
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
    let fake = Fake::start(|_| {});
    let config = BitgetLiveConfig {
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
        private_ws_mode: BitgetPrivateWsMode::Single,
        dcp_lease: None,
        order_snapshot: None,
    };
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
/// sent, and what was not taken yet queued. Recovery then answers every order:
/// the strategy hears once of each.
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

        session
            .recover("the write failed".to_owned())
            .await
            .unwrap();
        assert_eq!((session.in_flight(), session.unsent()), (0, 0));
        assert!(!session.orders.has_open_orders());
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
    let mut refused: Vec<_> = (0..20)
        .map(|id| format!("o{id} rejected NotSent"))
        .collect();
    refused.sort();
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
