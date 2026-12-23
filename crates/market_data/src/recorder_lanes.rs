//! Several connections ("lanes") read by one recorder loop, each lost and
//! reconnected on its own while the others keep recording.
//!
//! [`record_connections`](crate::recorder_websocket::record_connections) is
//! for a recorder with one connection: it leaves the recording loop to
//! reconnect. A recorder with several cannot, so here a lane that is down is
//! one more thing the loop polls: [`next_event`] returns the next frame of a
//! lane that is up, or says that one is connected again. The delays, the limit
//! (`WS_RECONNECT_LIMIT`) and what counts as healthy are the same, per lane.

use crate::recorder_common::ShutdownSignal;
use crate::recorder_websocket::{
    Connection, ConnectionHealth, ConnectionLost, DEFAULT_SILENCE_LIMIT, Handled,
    RECONNECT_TIMEOUT, ReadyFrames, ReceiveClock, Reconnects, RecorderWebSocket, bail_lost,
    connect_websocket,
};
use anyhow::{Context as _, Result};
use futures_util::StreamExt;
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::time::{Duration, Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Longest a lane may take to accept what the recorder writes to it: the other
/// lanes wait meanwhile.
const WRITE_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 5 });

/// One connection of a recorder that has several, up or reconnecting.
pub(crate) struct Lane<K> {
    /// What the recorder reads from it.
    pub(crate) kind: K,
    /// Whose connection it is, such as `Bybit linear`.
    venue: String,
    /// Which of them, such as `deep`.
    name: &'static str,
    url: String,
    reconnects: Reconnects,
    link: Link,
}

enum Link {
    Up(Box<LiveLink>),
    /// Waiting to reconnect, or connecting.
    Down(Attempt),
}

type Attempt = Pin<Box<dyn Future<Output = Result<Connection>>>>;

/// A lane's connection while it is up.
pub(crate) struct LiveLink {
    pub(crate) ws: RecorderWebSocket,
    receive_clock: ReceiveClock,
    last_message: Instant,
    /// The answer to a ping read this turn, sent once the frames read with
    /// it are published.
    pub(crate) pong: Option<Message>,
    health: ConnectionHealth,
}

impl LiveLink {
    fn new((ws, receive_clock): Connection) -> Self {
        Self {
            ws,
            receive_clock,
            last_message: Instant::now(),
            pong: None,
            health: ConnectionHealth::new(),
        }
    }
}

/// What the lane [`next_event`] names did.
pub(crate) enum LaneEvent {
    /// The stream's next item, for [`Lane::drain`].
    Frame(Option<Result<Message, WsError>>),
    /// Connected again: subscribe everything it carries.
    Reconnected,
    /// Out of reconnects, or refused in a way no reconnect recovers from.
    GaveUp(anyhow::Error),
}

impl<K: Copy> Lane<K> {
    /// Connect a lane for the first time. Failing to is an error, as it is
    /// for a recorder with one connection.
    pub(crate) async fn open(
        kind: K,
        venue: String,
        name: &'static str,
        url: String,
    ) -> Result<Self> {
        let reconnects = Reconnects::from_env()?;
        let connection = connect(&url).await?;
        Ok(Self {
            kind,
            venue,
            name,
            url,
            reconnects,
            link: Link::Up(Box::new(LiveLink::new(connection))),
        })
    }

    pub(crate) fn name(&self) -> &'static str {
        self.name
    }

    /// The connection, unless it is down.
    pub(crate) fn link(&mut self) -> Option<&mut LiveLink> {
        match &mut self.link {
            Link::Up(link) => Some(link),
            Link::Down(_) => None,
        }
    }

    /// Drop the connection `error` ended and start reconnecting, or return
    /// the error to stop with.
    pub(crate) fn lose(&mut self, error: anyhow::Error) -> Result<()> {
        let healthy = match &self.link {
            Link::Up(link) => link.health.is_healthy(),
            Link::Down(_) => false,
        };
        let delay = self.reconnects.next_delay(error, healthy)?;
        self.link = Link::Down(attempt(self.url.clone(), delay));
        Ok(())
    }

    /// Lost, if the connection has been silent past the limit.
    pub(crate) fn check_silence(&self) -> Result<()> {
        if let Link::Up(link) = &self.link
            && link.last_message.elapsed() > DEFAULT_SILENCE_LIMIT
        {
            bail_lost!(
                "{} websocket silent for {:?} ({})",
                self.venue,
                link.last_message.elapsed(),
                self.name
            );
        }
        Ok(())
    }

    /// Pass `first` and every frame ready after it to `handle`, with the time
    /// it was read, so the frames of one socket read go out as one envelope
    /// per market. A ping's answer is left in [`LiveLink::pong`].
    pub(crate) fn drain(
        &mut self,
        first: Option<Result<Message, WsError>>,
        mut handle: impl FnMut(Message, i64) -> Result<Handled>,
    ) -> Result<()> {
        let (venue, name) = (&self.venue, self.name);
        let Link::Up(link) = &mut self.link else {
            return Ok(());
        };
        let mut ready = ReadyFrames::new();
        let mut frame = (first, link.receive_clock.last_read_ns());
        loop {
            let (message, read_ns) = frame;
            let Some(message) = message else {
                bail_lost!("{venue} websocket closed ({name})");
            };
            link.last_message = Instant::now();
            match message.with_context(|| format!("{venue} websocket error ({name})"))? {
                message @ (Message::Text(_) | Message::Binary(_)) => {
                    link.health.note(handle(message, read_ns)?);
                }
                Message::Ping(payload) => link.pong = Some(Message::Pong(payload)),
                Message::Close(frame) => {
                    bail_lost!("{venue} websocket closed by the venue ({name}): {frame:?}")
                }
                Message::Pong(_) | Message::Frame(_) => {}
            }
            let Some(next) = ready.next(&mut link.ws, &link.receive_clock) else {
                return Ok(());
            };
            frame = (next.message, next.received_ns);
        }
    }

    fn poll_event(&mut self, cx: &mut Context<'_>) -> Poll<LaneEvent> {
        loop {
            let error = match &mut self.link {
                Link::Up(link) => return link.ws.poll_next_unpin(cx).map(LaneEvent::Frame),
                Link::Down(attempt) => match ready!(attempt.as_mut().poll(cx)) {
                    Ok(connection) => {
                        self.link = Link::Up(Box::new(LiveLink::new(connection)));
                        return Poll::Ready(LaneEvent::Reconnected);
                    }
                    Err(error) => error,
                },
            };
            // Polled again at once, so the new attempt's timer is registered.
            if let Err(error) = self.lose(error) {
                return Poll::Ready(LaneEvent::GaveUp(error));
            }
        }
    }
}

/// The next event of any of `lanes`, and which it is: `first`'s if it has one
/// ready, else the next lane's after it. Cancel safe: a frame or a reconnect
/// not returned stays with its lane.
pub(crate) async fn next_event<K: Copy>(lanes: &mut [Lane<K>], first: usize) -> (usize, LaneEvent) {
    poll_fn(|cx| {
        for offset in 0..lanes.len() {
            let index = (first + offset) % lanes.len();
            if let Poll::Ready(event) = lanes[index].poll_event(cx) {
                return Poll::Ready((index, event));
            }
        }
        Poll::Pending
    })
    .await
}

async fn connect(url: &str) -> Result<Connection> {
    connect_websocket(url)
        .await
        .with_context(|| format!("failed to connect {url}"))
}

/// Connect to `url` after `delay`.
fn attempt(url: String, delay: Duration) -> Attempt {
    Box::pin(async move {
        sleep(delay).await;
        match timeout(RECONNECT_TIMEOUT, connect(&url)).await {
            Ok(connected) => connected,
            Err(_) => bail_lost!("no connection to {url} in {RECONNECT_TIMEOUT:?}"),
        }
    })
}

/// `write`, or a lost connection once it has taken [`WRITE_TIMEOUT`].
pub(crate) async fn limit_write(write: impl Future<Output = Result<()>>) -> Result<()> {
    match timeout(WRITE_TIMEOUT, write).await {
        Ok(written) => written,
        Err(_) => Err(ConnectionLost(format!("no write taken in {WRITE_TIMEOUT:?}")).into()),
    }
}

/// `work`'s output, or `None` once a shutdown signal or `stop_at` comes first.
pub(crate) async fn unless_stopped<T>(
    shutdown: &mut ShutdownSignal,
    stop_at: Option<Instant>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        () = stopped(shutdown, stop_at) => None,
        output = work => Some(output),
    }
}

/// A shutdown signal, or `stop_at`.
pub(crate) async fn stopped(shutdown: &mut ShutdownSignal, stop_at: Option<Instant>) {
    tokio::select! {
        biased;
        () = shutdown.recv() => {}
        () = sleep_until(stop_at.unwrap_or_else(Instant::now)), if stop_at.is_some() => {}
    }
}
