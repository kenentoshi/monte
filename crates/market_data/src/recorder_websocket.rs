//! The websocket every recorder reads its venue from, and the clock that
//! says when each message arrived.
//!
//! A message's receive time is taken as the socket read returns its bytes,
//! beneath TLS and tungstenite, so the time they take (decrypting, framing,
//! and zeroing tungstenite's read buffer) counts toward a message's
//! received-to-published latency instead of hiding before it. When `next`
//! returns a message, its receive time is that of the most recent read: the
//! one that completed it. Messages that arrive in one read share it. Wakeup
//! is still before the stamp: the read runs once the task is woken.
//!
//! Each read also ACKs at once: see [`quick_ack`].

use futures_util::{FutureExt, Stream, StreamExt};
use monte_venues::tcp_dial::{dial, quick_ack};
use std::{
    io,
    os::fd::AsRawFd,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    task::{Context, Poll},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{
        Error as WsError, Message, client::IntoClientRequest, protocol::WebSocketConfig,
    },
};

/// Room tungstenite zeroes before each socket read. Its default, 128 KiB,
/// is zeroed in full on every read, even though a read rarely returns more
/// than one 16 KiB TLS record; on a busy feed that `memset` was half of the
/// instructions of the thread that reads the venue and publishes. A frame
/// larger than this still arrives whole: it takes more reads.
const WEBSOCKET_READ_BUFFER_BYTES: usize = 16 * 1024;

/// A recorder's connection to its venue.
pub(crate) type RecorderWebSocket = WebSocketStream<MaybeTlsStream<ReadStamped<TcpStream>>>;

/// When a recorder's socket last returned bytes.
#[derive(Clone)]
pub(crate) struct ReceiveClock {
    last_read_ns: Arc<AtomicI64>,
    /// Set while [`ReadyFrames`] looks for frames: the socket is not read.
    buffered_only: Arc<AtomicBool>,
}

impl ReceiveClock {
    /// Unix nanoseconds of the latest socket read that returned bytes: the
    /// receive time of the message `next` just returned.
    pub(crate) fn last_read_ns(&self) -> i64 {
        self.last_read_ns.load(Ordering::Relaxed)
    }
}

/// A stream that records when each read returns bytes.
pub(crate) struct ReadStamped<S> {
    inner: S,
    last_read_ns: Arc<AtomicI64>,
    buffered_only: Arc<AtomicBool>,
    /// Bytes were read since the last [`quick_ack`].
    unacked: bool,
}

impl<S: AsyncRead + Unpin + AsRawFd> AsyncRead for ReadStamped<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.buffered_only.load(Ordering::Relaxed) {
            // Only frames already read are wanted: no syscall, and no waker
            // to register, as `ReadyFrames` polls once and moves on.
            return Poll::Pending;
        }
        let filled = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if buf.filled().len() > filled {
            self.last_read_ns.store(now_ns(), Ordering::Relaxed);
            self.unacked = true;
        } else if poll.is_pending() && self.unacked {
            // About to wait: ACK now, off the path of the message just read.
            quick_ack(self.inner.as_raw_fd());
            self.unacked = false;
        }
        poll
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ReadStamped<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos().min(i64::MAX as u128) as i64)
}

/// Most frames [`ReadyFrames`] hands out before the recorder goes back to its
/// other work (timers, config refreshes, shutdown) on a feed that never runs
/// dry. The recorder publishes what it has gathered first, so a long burst
/// is published in pieces rather than held.
pub(crate) const MAX_READY_FRAMES: usize = 256;

/// The frames a recorder can take after one it waited for without reading
/// the socket again: the rest of the read that completed it, already in the
/// websocket's and TLS's buffers, so all stamped with that read's time.
///
/// A recorder handles each one, then publishes once none is left, so the
/// frames of one socket read go out as one envelope per market (see
/// `live_publish::LiveBatcher`), as replay merges them into one packet.
/// Looking costs no syscall, so a read of one frame publishes as soon as it
/// did before.
pub(crate) struct ReadyFrames {
    taken: usize,
}

/// A frame [`ReadyFrames`] handed out.
pub(crate) struct ReadyFrame {
    /// What `next` returned for it.
    pub message: Option<Result<Message, WsError>>,
    /// When the read that completed it returned: its receive time.
    pub received_ns: i64,
}

impl ReadyFrames {
    pub(crate) fn new() -> Self {
        Self { taken: 0 }
    }

    /// The next frame of the read, if any is left; `None` once none is, or
    /// after [`MAX_READY_FRAMES`].
    pub(crate) fn next<S>(&mut self, ws: &mut S, clock: &ReceiveClock) -> Option<ReadyFrame>
    where
        S: Stream<Item = Result<Message, WsError>> + Unpin,
    {
        if self.taken >= MAX_READY_FRAMES {
            return None;
        }
        // Polling `next` is cancel safe: a frame not yet complete stays in
        // the stream's buffer for the next poll.
        let message = {
            let _guard = BufferedOnly::set(clock);
            ws.next().now_or_never()?
        };
        self.taken += 1;
        Some(ReadyFrame {
            message,
            received_ns: clock.last_read_ns(),
        })
    }
}

/// Keeps the socket unread while it lives.
struct BufferedOnly<'a>(&'a AtomicBool);

impl<'a> BufferedOnly<'a> {
    fn set(clock: &'a ReceiveClock) -> Self {
        clock.buffered_only.store(true, Ordering::Relaxed);
        Self(&clock.buffered_only)
    }
}

impl Drop for BufferedOnly<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Connect a recorder's websocket to the nearest of the venue's addresses
/// (see [`dial`]), with a [`WEBSOCKET_READ_BUFFER_BYTES`] read buffer, and
/// return the clock its messages are stamped with. Every recorder connects
/// through this.
pub(crate) async fn connect_websocket<R>(
    request: R,
) -> Result<(RecorderWebSocket, ReceiveClock), WsError>
where
    R: IntoClientRequest + Unpin,
{
    let request = request.into_client_request()?;
    let socket = dial(request.uri()).await?;
    let last_read_ns = Arc::new(AtomicI64::new(now_ns()));
    let buffered_only = Arc::new(AtomicBool::new(false));
    let stream = ReadStamped {
        inner: socket,
        last_read_ns: Arc::clone(&last_read_ns),
        buffered_only: Arc::clone(&buffered_only),
        unacked: false,
    };
    let config = WebSocketConfig::default().read_buffer_size(WEBSOCKET_READ_BUFFER_BYTES);
    let (ws, _) = client_async_tls_with_config(request, stream, Some(config), None).await?;
    Ok((
        ws,
        ReceiveClock {
            last_read_ns,
            buffered_only,
        },
    ))
}

/// Default time a recorder websocket may go without any inbound frame before
/// failing so the service supervisor restarts it.
pub(crate) const DEFAULT_SILENCE_LIMIT: std::time::Duration =
    std::time::Duration::from_secs(if cfg!(test) { 2 } else { 60 });

/// Build a [`tokio::time::Interval`] whose first tick fires after `period`
/// (never immediately at tick 0) and skips missed ticks instead of bursting.
pub(crate) fn skip_interval(period: std::time::Duration) -> tokio::time::Interval {
    let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer
}

/// Handle `first_message` and drain every additional frame already buffered in
/// `ws` before returning, answering pings and passing each text/UTF-8-binary
/// payload to `on_text`.
pub(crate) async fn drain_ready_frames(
    ws: &mut RecorderWebSocket,
    receive_clock: &ReceiveClock,
    first_message: Option<Result<Message, WsError>>,
    venue: &str,
    mut on_text: impl FnMut(&str, i64) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use anyhow::{Context, bail};
    use futures_util::SinkExt;

    let mut ready = ReadyFrames::new();
    let mut frame = (first_message, receive_clock.last_read_ns());
    loop {
        let (message, received_timestamp_ns) = frame;
        let Some(message) = message else {
            bail!("{venue} websocket closed");
        };
        match message.with_context(|| format!("{venue} websocket error"))? {
            Message::Text(text) => on_text(&text, received_timestamp_ns)?,
            Message::Binary(bytes) => {
                let text = std::str::from_utf8(&bytes)
                    .with_context(|| format!("{venue} websocket binary message is not UTF-8"))?;
                on_text(text, received_timestamp_ns)?;
            }
            Message::Ping(payload) => {
                ws.send(Message::Pong(payload))
                    .await
                    .with_context(|| format!("failed to send {venue} pong"))?;
            }
            Message::Close(frame) => {
                bail!("{venue} websocket closed by the venue: {frame:?}");
            }
            Message::Pong(_) | Message::Frame(_) => {}
        }
        let Some(next) = ready.next(ws, receive_clock) else {
            break;
        };
        frame = (next.message, next.received_ns);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;

    /// After a frame it waited for, a recorder takes the rest of that read
    /// without waiting, stamped alike, and stops once it is used up, even
    /// with a later read's bytes waiting on the socket.
    #[tokio::test]
    async fn ready_frames_are_the_rest_of_the_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // One write, so one read takes all three.
            for text in ["one", "two", "three"] {
                socket.feed(Message::Text(text.into())).await.unwrap();
            }
            socket.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket.send(Message::Text("four".into())).await.unwrap();
            socket.next().await;
        });
        let (mut ws, clock) = connect_websocket(url).await.unwrap();

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("one".into())
        );
        let one = clock.last_read_ns();
        let mut ready = ReadyFrames::new();
        for text in ["two", "three"] {
            let frame = ready.next(&mut ws, &clock).expect("read with one");
            assert_eq!(frame.message.unwrap().unwrap(), Message::Text(text.into()));
            assert_eq!(frame.received_ns, one);
        }
        assert!(ready.next(&mut ws, &clock).is_none(), "the read is used up");
        // Four arrives in a later read, which `ReadyFrames` leaves to the
        // recorder's wait: it never reads the socket.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            ready.next(&mut ws, &clock).is_none(),
            "four is not read yet"
        );

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("four".into())
        );
        assert!(clock.last_read_ns() > one);
        ws.close(None).await.unwrap();
        server.await.unwrap();
    }

    /// Messages that arrive in one read share its time, however late the
    /// recorder gets to the second; one sent later is stamped later.
    #[tokio::test]
    async fn a_message_is_stamped_when_its_bytes_were_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // One write, so one read takes both.
            socket.feed(Message::Text("one".into())).await.unwrap();
            socket.feed(Message::Text("two".into())).await.unwrap();
            socket.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket.send(Message::Text("three".into())).await.unwrap();
            socket.next().await;
        });
        let (mut ws, clock) = connect_websocket(url).await.unwrap();

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("one".into())
        );
        let one = clock.last_read_ns();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("two".into())
        );
        assert_eq!(
            clock.last_read_ns(),
            one,
            "read with one, so stamped with it"
        );

        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Text("three".into())
        );
        let three = clock.last_read_ns();
        assert!(
            three - one >= 90_000_000,
            "sent 100 ms later, stamped later"
        );
        assert!(three <= now_ns());

        ws.close(None).await.unwrap();
        server.await.unwrap();
    }

    /// The venue is asked for by the host of the URL, in the upgrade and in
    /// the TLS handshake, not by the address dialed.
    #[tokio::test]
    async fn a_recorder_names_the_host_of_its_url() {
        use tokio::io::AsyncReadExt;
        for (scheme, named) in [("ws", "\r\nHost: localhost:"), ("wss", "localhost")] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut start = Vec::with_capacity(16 * 1024);
                tcp.read_buf(&mut start).await.unwrap();
                String::from_utf8_lossy(&start).into_owned()
            });
            let connected = connect_websocket(format!("{scheme}://localhost:{port}/")).await;
            assert!(connected.is_err(), "the server hung up on the handshake");
            let start = server.await.unwrap();
            assert!(start.contains(named), "{scheme}: {start:?}");
        }
    }

    #[tokio::test]
    async fn drain_ready_frames_coalesces_text_binary_replies_ping_and_errors_on_close() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.feed(Message::Text("alpha".into())).await.unwrap();
            ws.feed(Message::Binary(b"beta".to_vec().into()))
                .await
                .unwrap();
            ws.feed(Message::Ping(b"hi".to_vec().into())).await.unwrap();
            ws.flush().await.unwrap();
            assert_eq!(
                ws.next().await.unwrap().unwrap(),
                Message::Pong(b"hi".to_vec().into())
            );
            ws.send(Message::Close(None)).await.unwrap();
        });

        let (mut ws, clock) = connect_websocket(&format!("ws://{addr}")).await.unwrap();
        let first = ws.next().await;
        let mut seen = Vec::new();
        drain_ready_frames(&mut ws, &clock, first, "TestVenue", |text, ts| {
            seen.push((text.to_string(), ts));
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, "alpha");
        assert_eq!(seen[1].0, "beta");
        assert_eq!(seen[0].1, seen[1].1);

        let closed = ws.next().await;
        let err = drain_ready_frames(&mut ws, &clock, closed, "TestVenue", |_, _| Ok(()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("TestVenue"), "{err:#}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn skip_interval_waits_full_period_before_first_tick() {
        let period = Duration::from_millis(80);
        let mut timer = skip_interval(period);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), timer.tick())
                .await
                .is_err()
        );
        tokio::time::timeout(Duration::from_millis(250), timer.tick())
            .await
            .unwrap();
    }
}
