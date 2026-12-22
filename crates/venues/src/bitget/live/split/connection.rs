//! One websocket of a split session: opened with a login, then read and
//! written without ever waiting for it.
//!
//! [`LaneConn::write_now`] hands the socket what it takes at once, before the
//! session waits for anything. What the socket holds back is flushed while the
//! session waits ([`LaneConn::poll_io`]), and until then nothing more is taken
//! for it, so a connection that stops taking bytes delays nobody else's.

use crate::bitget::live::{BitgetLiveConfig, MAX_BATCHED_FRAMES, SUBSCRIBE, VENUE};
use crate::bitget::orders::{Frame, LaneConnError, scalar};
use crate::live_session::{Socket, connect_within, read_frame, send_text};
use crate::worker::now_timestamp_ns;
use futures_util::{Sink, Stream, StreamExt};
use monte_core::{InternalOrderId, Timestamp};
use serde_json::Value;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;
use tokio::task::coop::unconstrained;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};

/// The codes with which Bitget refuses the credentials themselves: a failed
/// login, and an invalid key, passphrase, timestamp format, or signature.
/// Asking again cannot help, and may get the key blocked. `30014`, a timestamp
/// that expired on its way, is not one: the next login signs a new one.
const LOGIN_REFUSED: [&str; 5] = ["30005", "30011", "30012", "30013", "30015"];

/// Why a connection could not be opened, or is of no more use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum LaneError {
    /// Bitget refuses the credentials: see [`LOGIN_REFUSED`].
    LoginRefused(String),
    /// Anything another connection may mend.
    Lost(String),
}

impl LaneError {
    fn new(code: &str, why: String) -> Self {
        if LOGIN_REFUSED.contains(&code) {
            Self::LoginRefused(why)
        } else {
            Self::Lost(why)
        }
    }
}

impl From<LaneConnError> for LaneError {
    fn from(LaneConnError { code, msg }: LaneConnError) -> Self {
        let why = format!("{VENUE} websocket error {code}: {msg}");
        Self::new(&code, why)
    }
}

impl From<LaneError> for String {
    fn from(error: LaneError) -> Self {
        let (LaneError::LoginRefused(why) | LaneError::Lost(why)) = error;
        why
    }
}

/// The requests of one write, each by when its frame was handed to the socket.
pub(super) type Taken = Vec<(Timestamp, Vec<InternalOrderId>)>;
/// Those of a write that is over, and when it was done, unless it failed.
pub(super) type Settled = (Taken, Option<Timestamp>);

/// A write the socket has not taken all of.
struct FlushingBatch {
    deadline: Instant,
    taken: Taken,
}

pub(super) struct LaneConn {
    pub(super) socket: Socket,
    /// When it was logged in, which Bitget's 24-hour limit counts from.
    pub(super) opened: Instant,
    /// When the last ping was sent, or `opened`.
    pinged: Instant,
    /// When the `"pong"` of a ping sent is due, until it comes.
    pong_by: Option<Instant>,
    /// A ping to send, and how long its `"pong"` may then take.
    ping_pending: Option<Duration>,
    flushing: Option<FlushingBatch>,
    /// How long one write may take.
    write_limit: Duration,
}

/// What a connection comes to while the session waits.
pub(super) enum LaneEvent {
    Text(Utf8Bytes),
    Pong,
    /// The rest of a write is out.
    Flushed(Settled),
    /// A frame that means nothing to the session.
    Other,
    Lost(String),
}

/// Poll once, with nobody to wake: whoever waits for the connection next polls
/// it again. Outside tokio's cooperative budget, which the messages handled
/// this turn may have used up: `Pending` then means the socket, nothing else.
fn poll_now<T>(poll: impl FnMut(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    let once = pin!(unconstrained(std::future::poll_fn(poll)));
    once.poll(&mut Context::from_waker(Waker::noop()))
}

fn text(error: WsError) -> String {
    error.to_string()
}

impl LaneConn {
    pub(super) fn new(socket: Socket, write_limit: Duration) -> Self {
        let opened = Instant::now();
        Self {
            socket,
            opened,
            pinged: opened,
            pong_by: None,
            ping_pending: None,
            flushing: None,
            write_limit,
        }
    }

    /// Send a ping with the next write; its `"pong"` may take `pong_limit`, or
    /// what is left of the time an earlier one has.
    pub(super) fn want_ping(&mut self, pong_limit: Duration) {
        let sooner = self
            .ping_pending
            .map_or(pong_limit, |by| by.min(pong_limit));
        self.ping_pending = Some(sooner);
    }

    /// Whether the last ping is `period` ago, and answered.
    pub(super) fn ping_is_due(&self, period: Duration) -> bool {
        self.pong_by.is_none() && self.pinged.elapsed() >= period
    }

    /// Whether the socket still holds back part of a write.
    pub(super) fn is_blocked(&self) -> bool {
        self.flushing.is_some()
    }

    /// Whether `id` is of a write not over yet.
    pub(super) fn is_flushing(&self, id: &InternalOrderId) -> bool {
        let taken = self.flushing.iter().flat_map(|batch| &batch.taken);
        taken.into_iter().any(|(_, ids)| ids.contains(id))
    }

    /// When the connection counts as lost, unless what it owes comes first.
    pub(super) fn deadline(&self) -> Option<Instant> {
        let write = self.flushing.as_ref().map(|batch| batch.deadline);
        write.into_iter().chain(self.pong_by).min()
    }

    /// What it owed by `now`.
    pub(super) fn overdue(&self, now: Instant) -> Option<String> {
        if self.pong_by.is_some_and(|by| by <= now) {
            return Some("missed its pong".to_owned());
        }
        let write = self.flushing.as_ref();
        let late = write.is_some_and(|batch| batch.deadline <= now);
        late.then(|| format!("took no more for {:?}", self.write_limit))
    }

    /// Forget the write under way, its requests in doubt.
    pub(super) fn abandon_write(&mut self) -> Option<Settled> {
        self.flushing.take().map(|batch| (batch.taken, None))
    }

    fn poll_ready_now(&mut self) -> Poll<Result<(), String>> {
        poll_now(|cx| Pin::new(&mut self.socket).poll_ready(cx)).map_err(text)
    }

    fn poll_flush_now(&mut self) -> Poll<Result<(), String>> {
        poll_now(|cx| Pin::new(&mut self.socket).poll_flush(cx)).map_err(text)
    }

    fn start_send(&mut self, message: Message) -> Result<(), String> {
        let sent = Pin::new(&mut self.socket).start_send(message);
        sent.map_err(text)
    }

    /// Write everything there is for the connection: the rest of an earlier
    /// write, a ping, and then the requests `next` takes, in batches of
    /// [`MAX_BATCHED_FRAMES`]. A request is taken only once the socket has
    /// room for it. Every write that is over is added to `settled`; an error
    /// means the connection is lost.
    pub(super) fn write_now(
        &mut self,
        settled: &mut Vec<Settled>,
        mut next: impl FnMut() -> Option<Frame>,
    ) -> Result<(), String> {
        if self.is_blocked() {
            let Poll::Ready(result) = self.poll_flush_now() else {
                return Ok(());
            };
            let done = result.is_ok().then(now_timestamp_ns);
            settled.extend(self.flushing.take().map(|batch| (batch.taken, done)));
            result?;
        }
        loop {
            let mut taken = Taken::new();
            let flushed = match self.feed(&mut taken, &mut next) {
                Poll::Ready(Ok(false)) => return Ok(()),
                Poll::Ready(Ok(true)) => self.poll_flush_now(),
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Pending => Poll::Pending,
            };
            let Poll::Ready(result) = flushed else {
                let deadline = Instant::now() + self.write_limit;
                self.flushing = Some(FlushingBatch { deadline, taken });
                return Ok(());
            };
            let done = result.is_ok().then(now_timestamp_ns);
            let is_full = taken.len() == MAX_BATCHED_FRAMES;
            settled.push((taken, done));
            result?;
            if !is_full {
                return Ok(());
            }
        }
    }

    /// Hand the socket a ping, if one is wanted, and a batch of requests;
    /// whether there was anything. `Pending` once it has no room for more.
    fn feed(
        &mut self,
        taken: &mut Taken,
        next: &mut impl FnMut() -> Option<Frame>,
    ) -> Poll<Result<bool, String>> {
        let ping = self.ping_pending;
        if let Some(pong_limit) = ping {
            ready!(self.poll_ready_now())?;
            self.start_send(Message::Text("ping".into()))?;
            self.ping_pending = None;
            self.pinged = Instant::now();
            let due = self.pinged + pong_limit;
            self.pong_by = Some(self.pong_by.map_or(due, |by| by.min(due)));
        }
        while taken.len() < MAX_BATCHED_FRAMES {
            ready!(self.poll_ready_now())?;
            let Some(frame) = next() else {
                break;
            };
            taken.push((now_timestamp_ns(), frame.ids));
            self.start_send(Message::Text(frame.text.into()))?;
        }
        Poll::Ready(Ok(ping.is_some() || !taken.is_empty()))
    }

    /// Flush what the socket held back, and read the next frame.
    pub(super) fn poll_io(&mut self, cx: &mut Context<'_>) -> Poll<LaneEvent> {
        if self.is_blocked()
            && let Poll::Ready(result) = Pin::new(&mut self.socket).poll_flush(cx)
        {
            return Poll::Ready(match result {
                Ok(()) => {
                    let batch = self.flushing.take();
                    let taken = batch.map(|batch| batch.taken).unwrap_or_default();
                    LaneEvent::Flushed((taken, Some(now_timestamp_ns())))
                }
                Err(error) => LaneEvent::Lost(format!("{VENUE} send failed: {error}")),
            });
        }
        let frame = ready!(Pin::new(&mut self.socket).poll_next(cx));
        Poll::Ready(match frame {
            Some(Ok(Message::Text(text))) if text.as_str() == "pong" => {
                self.pong_by = None;
                LaneEvent::Pong
            }
            Some(Ok(Message::Text(text))) => LaneEvent::Text(text),
            // Its answer is queued already, and only has to go out.
            Some(Ok(Message::Ping(_))) => match self.answer_ping() {
                Ok(()) => LaneEvent::Other,
                Err(error) => LaneEvent::Lost(format!("{VENUE} pong failed: {error}")),
            },
            Some(Ok(Message::Close(frame))) => {
                LaneEvent::Lost(format!("{VENUE} closed the connection: {frame:?}"))
            }
            Some(Ok(_)) => LaneEvent::Other,
            Some(Err(error)) => LaneEvent::Lost(format!("{VENUE} connection failed: {error}")),
            None => LaneEvent::Lost(format!("{VENUE} connection ended")),
        })
    }

    fn answer_ping(&mut self) -> Result<(), String> {
        if self.is_blocked() {
            return Ok(());
        }
        match self.poll_flush_now() {
            Poll::Ready(result) => result,
            Poll::Pending => {
                let deadline = Instant::now() + self.write_limit;
                let taken = Taken::new();
                self.flushing = Some(FlushingBatch { deadline, taken });
                Ok(())
            }
        }
    }

    /// Part with a connection no longer needed, without waiting for it.
    pub(super) fn close_now(mut self) {
        if let Poll::Ready(Ok(())) = self.poll_ready_now()
            && self.start_send(Message::Close(None)).is_ok()
        {
            let _ = self.poll_flush_now();
        }
    }

    /// Finish the write under way and close; that write, if there was one.
    pub(super) async fn close(&mut self, limit: Duration) -> Option<Settled> {
        let closed = timeout(limit, self.socket.close(None)).await;
        let done = matches!(closed, Ok(Ok(()))).then(now_timestamp_ns);
        self.flushing.take().map(|batch| (batch.taken, done))
    }
}

/// Open a connection for requests alone, within `limit`: logged in, and
/// subscribed to nothing.
pub(super) async fn open_trade(
    config: BitgetLiveConfig,
    write_limit: Duration,
    limit: Duration,
) -> Result<LaneConn, LaneError> {
    let (conn, _) = open(&config, write_limit, limit, None).await?;
    Ok(conn)
}

/// Open a connection for the `order` and `fill` pushes, within `limit`; those
/// that came before both subscriptions were confirmed are returned.
pub(super) async fn open_push(
    config: BitgetLiveConfig,
    write_limit: Duration,
    limit: Duration,
) -> Result<(LaneConn, Vec<Utf8Bytes>), LaneError> {
    open(&config, write_limit, limit, Some(SUBSCRIBE)).await
}

async fn open(
    config: &BitgetLiveConfig,
    write_limit: Duration,
    limit: Duration,
    subscribe: Option<&'static str>,
) -> Result<(LaneConn, Vec<Utf8Bytes>), LaneError> {
    let deadline = Instant::now() + limit;
    let socket = connect_within(&config.network.ws_url, limit).await;
    let mut socket = socket.map_err(LaneError::Lost)?;
    let backlog = timeout_at(deadline, log_in(&mut socket, config, subscribe)).await;
    let timed_out = |_| LaneError::Lost(format!("timed out waiting for the {VENUE} login"));
    let backlog = backlog.map_err(timed_out)??;
    Ok((LaneConn::new(socket, write_limit), backlog))
}

/// Log in, then `subscribe` to both topics and wait until each is confirmed.
async fn log_in(
    socket: &mut Socket,
    config: &BitgetLiveConfig,
    subscribe: Option<&'static str>,
) -> Result<Vec<Utf8Bytes>, LaneError> {
    let seconds = (now_timestamp_ns() / 1_000_000_000).to_string();
    let login = config.credentials.ws_login_frame(&seconds);
    send_text(socket, login).await.map_err(LaneError::Lost)?;
    let mut backlog = Vec::new();
    let (mut order, mut fill) = (false, false);
    while !(order && fill) {
        let frame = socket.next().await;
        let text = read_frame(socket, frame, VENUE).await;
        let Some(text) = text.map_err(LaneError::Lost)? else {
            continue;
        };
        let value: Value = serde_json::from_str(&text).map_err(|error| {
            LaneError::Lost(format!("{VENUE} sent invalid JSON ({error}): {text}"))
        })?;
        let code = scalar(&value, "code").unwrap_or_default();
        match (value["event"].as_str(), value["arg"]["topic"].as_str()) {
            (Some("login"), _) if code == "0" => match subscribe {
                Some(subscribe) => {
                    send_text(socket, subscribe)
                        .await
                        .map_err(LaneError::Lost)?;
                }
                None => return Ok(backlog),
            },
            (Some("login" | "error"), _) => {
                let why = format!("{VENUE} refused the session: {text}");
                return Err(LaneError::new(&code, why));
            }
            (Some("subscribe"), Some("order")) => order = true,
            (Some("subscribe"), Some("fill")) => fill = true,
            (Some(_), _) => {}
            (None, _) => backlog.push(text),
        }
    }
    Ok(backlog)
}
