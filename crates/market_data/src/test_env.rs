//! Test fakes and harness for recorders: the process environment, a venue's
//! REST API and websocket, the recorded instruments file, and the segments a
//! run writes.
//!
//! The environment is process-wide and the test harness runs tests on
//! parallel threads. Every test that sets a variable must hold this one lock,
//! or one module's test can observe another module's values mid-run.

use futures_util::{SinkExt, StreamExt};
use serde_json::Value as JsonValue;
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

static LOCK: Mutex<()> = Mutex::new(());

/// Spawning a process copies every descriptor this one has open into the
/// child until it execs, close-on-exec or not, and an `flock` lives as long
/// as any descriptor of its open file. So while one test spawns, a lock
/// another test has just dropped can still be held, by the child, under this
/// process's pid. A test that spawns a process holds [`spawning`]; one that
/// checks a dropped lock is released holds [`checking_locks`], so the two
/// never overlap.
static FORK_GUARD: RwLock<()> = RwLock::new(());

pub(crate) fn spawning() -> RwLockWriteGuard<'static, ()> {
    FORK_GUARD.write().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn checking_locks() -> RwLockReadGuard<'static, ()> {
    FORK_GUARD.read().unwrap_or_else(PoisonError::into_inner)
}

/// Run `body` with `vars` set (`None` unsets), then restore what they were.
/// Not reentrant: `body` must not call it again.
pub(crate) fn with_env(vars: &[(&str, Option<&str>)], body: impl FnOnce()) {
    let _env = env_guard(vars);
    body();
}

/// [`with_env`] for a test that awaits: `vars` stay set until the guard drops.
pub(crate) struct EnvGuard {
    saved: Vec<(String, Option<String>)>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

pub(crate) fn env_guard(vars: &[(&str, Option<&str>)]) -> EnvGuard {
    let _lock = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let mut saved = Vec::new();
    for (key, value) in vars {
        saved.push((key.to_string(), env::var(key).ok()));
        set(key, *value);
    }
    EnvGuard { saved, _lock }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        self.saved
            .iter()
            .for_each(|(key, value)| set(key, value.as_deref()));
    }
}

fn set(key: &str, value: Option<&str>) {
    // SAFETY: every test that touches the environment holds `LOCK`.
    match value {
        Some(value) => unsafe { env::set_var(key, value) },
        None => unsafe { env::remove_var(key) },
    }
}

/// Serve HTTP requests on a local port, keeping connections alive, answering
/// each with what `route` gives its target (path and query, such as
/// `/products?id=1`) and JSON body (`Null` for a GET): a status and a JSON
/// body. Returns the base URL.
pub(crate) async fn serve_json(
    route: impl Fn(&str, &JsonValue) -> (u16, JsonValue) + Send + Sync + 'static,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let route = Arc::new(route);
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let route = route.clone();
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                while let Some((target, body)) = next_request(&mut stream, &mut buffer).await {
                    let (status, body) = route(&target, &body);
                    let reason = reqwest::StatusCode::from_u16(status)
                        .ok()
                        .and_then(|status| status.canonical_reason())
                        .unwrap_or("X");
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if stream.write_all(response.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    url
}

/// The target and JSON body (`Null` if none) of the next request on a
/// keep-alive connection.
async fn next_request(
    stream: &mut tokio::net::TcpStream,
    buffer: &mut Vec<u8>,
) -> Option<(String, JsonValue)> {
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
            let length: usize = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().unwrap())
                })
                .unwrap_or(0);
            let body_start = end + 4;
            if buffer.len() >= body_start + length {
                let target = head.split_whitespace().nth(1)?.to_owned();
                let body: Vec<u8> = buffer
                    .drain(..body_start + length)
                    .skip(body_start)
                    .collect();
                let body = serde_json::from_slice(&body).unwrap_or(JsonValue::Null);
                return Some((target, body));
            }
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// A local stand-in for a venue's websocket endpoint.
pub(crate) struct VenueSocket {
    pub(crate) url: String,
    /// Connections accepted so far.
    pub(crate) connections: Arc<AtomicUsize>,
}

/// A websocket whose first connection reads `reads` client messages (its
/// subscribes), is sent `messages`, then a Close frame, the way a venue that
/// drops a connection does. Every later connection is held open and silent.
pub(crate) async fn scripted_socket(reads: usize, messages: Vec<JsonValue>) -> VenueSocket {
    serve_socket(1, reads, messages).await
}

/// A websocket that reads `reads` client messages (its subscriptions), waits
/// for the recorder's NATS connection to settle, then sends each batch of
/// `batches` in one write, so one socket read takes the whole batch, and
/// closes. Batches are 100 ms apart, so each is read on its own.
pub(crate) async fn batched_socket(reads: usize, batches: Vec<Vec<JsonValue>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        for _ in 0..reads {
            socket.next().await;
        }
        for batch in batches {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            for message in batch {
                socket
                    .feed(Message::Text(message.to_string().into()))
                    .await
                    .unwrap();
            }
            socket.flush().await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let _ = socket.send(Message::Close(None)).await;
        while socket.next().await.is_some() {}
    });
    url
}

/// A NATS server that keeps every payload published to it, in order.
pub(crate) fn capturing_nats() -> (String, Arc<Mutex<Vec<Vec<u8>>>>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let payloads = Arc::new(Mutex::new(Vec::new()));
    let kept = payloads.clone();
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        writer.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            if line.starts_with("PING") {
                let _ = writer.write_all(b"PONG\r\n");
            }
            let Some(rest) = line.strip_prefix("PUB ") else {
                continue;
            };
            let length: usize = rest.split_whitespace().last().unwrap().parse().unwrap();
            let mut payload = vec![0; length + 2];
            if reader.read_exact(&mut payload).is_err() {
                return;
            }
            payload.truncate(length);
            kept.lock().unwrap().push(payload);
        }
    });
    (url, payloads)
}

/// A websocket that holds every connection open and silent, as a healthy
/// but quiet feed is.
pub(crate) async fn silent_socket() -> VenueSocket {
    serve_socket(0, 0, Vec::new()).await
}

/// A websocket that holds every connection open and pings it every 200 ms
/// but never sends data, as a connection whose streams stopped can.
pub(crate) async fn pinging_socket() -> VenueSocket {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let mut ping = tokio::time::interval(std::time::Duration::from_millis(200));
                loop {
                    tokio::select! {
                        _ = ping.tick() => {
                            if socket.send(Message::Ping(Vec::new().into())).await.is_err() {
                                return;
                            }
                        }
                        message = socket.next() => {
                            if !matches!(message, Some(Ok(_))) {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    VenueSocket { url, connections }
}

async fn serve_socket(scripted: usize, reads: usize, messages: Vec<JsonValue>) -> VenueSocket {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let index = accepted.fetch_add(1, Ordering::SeqCst);
            let messages = messages.clone();
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                if index < scripted {
                    for _ in 0..reads {
                        socket.next().await;
                    }
                    for message in messages {
                        let text = message.to_string();
                        socket.send(Message::Text(text.into())).await.unwrap();
                    }
                    let _ = socket.send(Message::Close(None)).await;
                }
                while socket.next().await.is_some() {}
            });
        }
    });
    VenueSocket { url, connections }
}

/// How a [`reconnecting_socket`] connection ends: a Close frame `Away` (as
/// Binance, Bitget and Gate send), or `Normal` "Expired" (as Hyperliquid's),
/// or a drop with no closing handshake, as a reset is.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Hangup {
    Away,
    Expired,
    Drop,
}

/// When a [`reconnecting_socket`] connection sends and hangs up: at once,
/// after [`IDLE`], or hanging up only once notified (or after a second).
#[derive(Clone)]
pub(crate) enum Pace {
    Now,
    Idle,
    Hold(Arc<tokio::sync::Notify>),
}

/// Long enough that a connection with market data would count as healthy,
/// and well before the recorder gives one up as silent.
const IDLE: std::time::Duration =
    crate::recorder_websocket::HEALTHY_AFTER.saturating_add(std::time::Duration::from_millis(300));
const _: () =
    assert!(IDLE.as_millis() + 500 < crate::recorder_websocket::DEFAULT_SILENCE_LIMIT.as_millis());

/// `messages` as the text frames a venue sends.
pub(crate) fn frames(messages: impl IntoIterator<Item = JsonValue>) -> Vec<Message> {
    let text = |message: JsonValue| Message::Text(message.to_string().into());
    messages.into_iter().map(text).collect()
}

/// A websocket whose `n`th connection reads `reads` subscribes, is sent
/// `scripts[n].0` at `pace`, and hangs up as `scripts[n].1`. It refuses
/// every connection after the last, as a venue that is down does.
pub(crate) async fn reconnecting_socket(
    reads: usize,
    pace: Pace,
    scripts: Vec<(Vec<Message>, Hangup)>,
) -> VenueSocket {
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        for (messages, hangup) in scripts {
            let (stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::SeqCst);
            let pace = pace.clone();
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                for _ in 0..reads {
                    socket.next().await;
                }
                if let Pace::Idle = pace {
                    tokio::time::sleep(IDLE).await;
                }
                for message in messages {
                    let _ = socket.send(message).await;
                }
                if let Pace::Hold(hold) = pace {
                    let _ = tokio::time::timeout(Duration::from_secs(1), hold.notified()).await;
                    // Let the recorder take in what `hold` announced.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let close = match hangup {
                    Hangup::Away => Some((CloseCode::Away, "".into())),
                    Hangup::Expired => Some((CloseCode::Normal, "Expired".into())),
                    Hangup::Drop => None,
                };
                if let Some((code, reason)) = close {
                    let frame = CloseFrame { code, reason };
                    let _ = socket.send(Message::Close(Some(frame))).await;
                }
                // Let the recorder read all of it before a drop ends the stream.
                let drain = async { while socket.next().await.is_some() {} };
                let _ = tokio::time::timeout(Duration::from_millis(100), drain).await;
            });
        }
    });
    VenueSocket { url, connections }
}

/// A venue a test plays by hand, one connection at a time. It answers each
/// request as `answer` says, and sends a `pong` every 200 ms so that no
/// connection is given up as silent.
pub(crate) struct PlayedVenue {
    pub(crate) url: String,
    /// Connections accepted so far.
    pub(crate) connections: Arc<AtomicUsize>,
    /// While set, a new connection is left without a handshake, and dropped
    /// once this is unset. Not counted in `connections`.
    pub(crate) unreachable: Arc<AtomicBool>,
    opened: UnboundedReceiver<PlayedConnection>,
    waiting: Vec<PlayedConnection>,
}

/// One connection of a [`PlayedVenue`], held open until told otherwise.
pub(crate) struct PlayedConnection {
    /// The first request read on it.
    pub(crate) first: JsonValue,
    requests: UnboundedReceiver<JsonValue>,
    orders: UnboundedSender<Order>,
}

enum Order {
    /// Send these in one write, so that one socket read takes them all.
    Send(Vec<Message>),
    /// Send no more `pong`s.
    FallSilent,
    /// Close with a TCP RST: no closing handshake, and unread data dropped.
    Reset,
}

/// How long a step a test waits for may take.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

impl PlayedVenue {
    pub(crate) async fn open(
        answer: impl Fn(&JsonValue) -> Vec<JsonValue> + Send + Sync + 'static,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        let unreachable = Arc::new(AtomicBool::new(false));
        let down = unreachable.clone();
        let (open, opened) = unbounded_channel();
        let answer = Arc::new(answer);
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                if down.load(Ordering::SeqCst) {
                    let down = down.clone();
                    tokio::spawn(async move {
                        while down.load(Ordering::SeqCst) {
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                        drop(stream);
                    });
                    continue;
                }
                accepted.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(play(stream, answer.clone(), open.clone()));
            }
        });
        Self {
            url,
            connections,
            unreachable,
            opened,
            waiting: Vec::new(),
        }
    }

    /// The next connection whose first request `is` one the test means.
    pub(crate) async fn connection(&mut self, is: impl Fn(&JsonValue) -> bool) -> PlayedConnection {
        loop {
            if let Some(index) = self.waiting.iter().position(|open| is(&open.first)) {
                return self.waiting.remove(index);
            }
            let opened = tokio::time::timeout(PATIENCE, self.opened.recv()).await;
            self.waiting.push(opened.expect("a connection").unwrap());
        }
    }
}

impl PlayedConnection {
    pub(crate) fn send(&self, messages: Vec<Message>) {
        self.orders.send(Order::Send(messages)).unwrap();
    }

    pub(crate) fn fall_silent(&self) {
        self.orders.send(Order::FallSilent).unwrap();
    }

    pub(crate) fn reset(self) {
        self.orders.send(Order::Reset).unwrap();
    }

    /// The next request read after `first`.
    pub(crate) async fn request(&mut self) -> JsonValue {
        let request = tokio::time::timeout(PATIENCE, self.requests.recv()).await;
        request.expect("a request").expect("an open connection")
    }

    /// Every request read since the last one taken.
    pub(crate) fn unread_requests(&mut self) -> Vec<JsonValue> {
        std::iter::from_fn(|| self.requests.try_recv().ok()).collect()
    }
}

async fn play(
    stream: tokio::net::TcpStream,
    answer: Arc<impl Fn(&JsonValue) -> Vec<JsonValue>>,
    open: UnboundedSender<PlayedConnection>,
) {
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    let (order, mut orders) = unbounded_channel();
    let (read, requests) = unbounded_channel();
    let mut unopened = Some((order, requests));
    let mut silent = false;
    let mut pong = tokio::time::interval(std::time::Duration::from_millis(200));
    loop {
        let messages = tokio::select! {
            message = socket.next() => {
                let Some(Ok(message)) = message else { return };
                // Anything else is a ping, a pong or a close.
                let Ok(request) = serde_json::from_str(message.to_text().unwrap_or("")) else {
                    continue;
                };
                let answers = frames(answer(&request));
                match unopened.take() {
                    Some((orders, requests)) => {
                        let first = request;
                        let _ = open.send(PlayedConnection { first, requests, orders });
                    }
                    None => {
                        let _ = read.send(request);
                    }
                }
                answers
            }
            Some(order) = orders.recv() => match order {
                Order::Send(messages) => messages,
                Order::FallSilent => {
                    silent = true;
                    continue;
                }
                Order::Reset => {
                    socket.get_ref().set_zero_linger().unwrap();
                    return;
                }
            },
            _ = pong.tick(), if !silent => frames([serde_json::json!({"op": "pong"})]),
        };
        for message in messages {
            if socket.feed(message).await.is_err() {
                return;
            }
        }
        let _ = socket.flush().await;
    }
}

/// Wait for `done`, failing the test after [`PATIENCE`].
pub(crate) async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while !done() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "still waiting: {what}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// The updates published live for `instrument` so far.
pub(crate) fn live_updates(payloads: &Mutex<Vec<Vec<u8>>>, instrument: &str) -> usize {
    let payloads = payloads.lock().unwrap();
    let envelopes = payloads
        .iter()
        .map(|payload| serde_json::from_slice::<JsonValue>(payload).expect("a JSON envelope"));
    envelopes
        .filter(|envelope| envelope["instrument"] == instrument)
        .filter_map(|envelope| envelope["updates"].as_array().map(Vec::len))
        .sum()
}

/// Every row archived under `dir`, in order.
pub(crate) fn archived_rows(dir: &Path) -> Vec<JsonValue> {
    let files = segment_files(dir);
    let rows = files.iter().flat_map(|file| segment_reader(file));
    rows.map(|row| JsonValue::try_from(row.unwrap()).unwrap())
        .collect()
}

/// Assert that a recorder gave up after `limit` reconnects in a row, as
/// `lost` says, having connected to `socket` twice.
pub(crate) fn assert_gave_up(
    result: anyhow::Result<()>,
    socket: &VenueSocket,
    limit: u32,
    lost: &str,
) {
    let error = result.expect_err("gave up");
    let gave_up = format!("gave up after {limit} reconnects in a row");
    assert_eq!(error.to_string(), gave_up, "{error:#}");
    assert!(format!("{error:#}").contains(lost), "{error:#}");
    assert_eq!(socket.connections.load(Ordering::SeqCst), 2, "{error:#}");
}

/// For each of `controls`, run `record` (under `WS_RECONNECT_LIMIT=1`) against
/// a venue whose connections send only those frames after [`IDLE`], then hang
/// up: it must give up on losing the second, the first counting as unhealthy.
pub(crate) fn assert_idle_unhealthy(
    runtime: &tokio::runtime::Runtime,
    (reads, hangup, lost): (usize, Hangup, &str),
    controls: Vec<Vec<Message>>,
    mut record: impl FnMut(&str) -> anyhow::Result<()>,
) {
    for control in controls {
        let scripts = vec![(control, hangup); 3];
        let socket = runtime.block_on(reconnecting_socket(reads, Pace::Idle, scripts));
        assert_gave_up(record(&socket.url), &socket, 1, lost);
    }
}

/// Each row of the one segment under `dir`, as its event type and, for a
/// whole book, its bid prices: `"Snapshot [100.0, 99.0]"`. Asserts that the
/// recorder wrote one segment, its rows numbered and received in order.
pub(crate) fn one_segment_books(dir: &Path) -> Vec<String> {
    let files = segment_files(dir);
    assert_eq!(files.len(), 1, "one segment: {files:?}");
    let (mut last, mut rows) = ((i64::MIN, i64::MIN), Vec::new());
    let price = |level: &JsonValue| level["price"].as_f64();
    for row in segment_reader(&files[0]) {
        let row: JsonValue = apache_avro::from_value(&row.unwrap()).unwrap();
        let number = row["sequenceNumber"].as_i64().unwrap();
        let received = row["receivedTimestampNs"].as_i64().unwrap();
        assert!(number >= last.0 && received >= last.1, "{row}");
        last = (number, received);
        let levels = row["payload"]["bids"].as_array().cloned();
        let bids: Vec<f64> = levels.iter().flatten().filter_map(price).collect();
        rows.push(format!("{} {bids:?}", row["eventType"].as_str().unwrap()));
    }
    rows
}

/// The bid and ask prices of each whole book in `packets`, in order.
pub(crate) fn whole_books(packets: &[monte_engine::MarketDataPacket]) -> Vec<(Vec<f64>, Vec<f64>)> {
    let prices = |levels: &[monte_feed::FeedBookLevel]| -> Vec<f64> {
        levels.iter().map(|level| level.price).collect()
    };
    packets
        .iter()
        .flat_map(|packet| packet.updates())
        .filter_map(|update| update.as_book_snapshot())
        .map(|book| (prices(&book.bids), prices(&book.asks)))
        .collect()
}

/// Write a recorded instruments file listing `entries` under `dir`, and
/// return its path. Entries are native-ID objects (`JsonValue`), or anything
/// else a test means a recorder to refuse.
pub(crate) fn write_recorded_instruments<T: serde::Serialize>(dir: &Path, entries: &[T]) -> String {
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("recorded-instruments.json");
    std::fs::write(
        &path,
        serde_json::json!({ "instruments": entries }).to_string(),
    )
    .unwrap();
    path.to_string_lossy().into_owned()
}

/// Every segment (`.avro` file) under `dir`, sorted; none if it is missing.
pub(crate) fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return files;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(segment_files(&path));
        } else if path
            .extension()
            .is_some_and(|extension| extension == "avro")
        {
            files.push(path);
        }
    }
    files.sort();
    files
}

fn segment_reader(path: &Path) -> apache_avro::Reader<'static, std::fs::File> {
    apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap()
}

/// The `market_definition` header of the segment at `path`.
pub(crate) fn segment_definition<T: serde::de::DeserializeOwned>(path: &Path) -> T {
    serde_json::from_slice(&segment_reader(path).user_metadata()["market_definition"])
        .expect("the segment carries a market definition")
}

/// The number of rows in the segment at `path`.
pub(crate) fn segment_rows(path: &Path) -> usize {
    segment_reader(path).count()
}

/// The packets replay builds for `instrument` from the archive under
/// `market_data_root`, from ten minutes before now to a minute after.
pub(crate) fn replay_recent(
    market_data_root: &Path,
    instrument: &str,
) -> anyhow::Result<Vec<monte_engine::MarketDataPacket>> {
    let now = crate::recorder_common::now_timestamp_ns()?;
    let reader =
        crate::replay::HistoricalMarketDataReader::new(Some(market_data_root.to_path_buf()))?;
    reader.load_packets(
        &monte_core::InstrumentId::from(instrument),
        (now - 600_000_000_000) as u64,
        (now + 60_000_000_000) as u64,
    )
}

/// Run `body` over a scratch root `name`, unregistered, with `entries` as the
/// recorded instruments (see [`write_recorded_instruments`]) and the
/// recorder variables reset, then `vars` set (a later entry wins). Removes
/// the root afterwards. `body` runs under [`with_env`], so must not call it.
pub(crate) fn with_recorder_env<T: serde::Serialize>(
    name: &str,
    entries: &[T],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let root = env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let instruments = write_recorded_instruments(&root, entries);
    let market_data = root.join("market_data").to_string_lossy().into_owned();
    let mut all_vars = vec![
        ("MARKET_DATA_ROOT", Some(market_data.as_str())),
        ("DATA_DIR", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
        (
            crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV,
            Some(instruments.as_str()),
        ),
        ("MARKET_DATA_CONFIG", None),
        ("WS_URL", None),
        ("RUN_SECONDS", None),
        ("CAPTURE_SECONDS", None),
        ("SEGMENT_SECONDS", None),
        ("AVRO_CODEC", Some("null")),
        ("AVRO_ZSTD_LEVEL", None),
        ("MARKET_DATA_NATS_URL", None),
        ("NATS_URL", None),
        ("NATS_ADDR", None),
        ("MARKET_DATA_CONFIG_REFRESH_SECONDS", Some("0")),
        ("CONFIG_REFRESH_SECONDS", None),
        // A test may stamp its frames before it waits for the other tests'
        // turns with the environment, longer than the default lookback.
        ("INITIAL_LOOKBACK_SECONDS", Some("600")),
        // A test's venue hangs up to end the run, unless it asks to reconnect.
        (crate::recorder_websocket::RECONNECT_LIMIT_ENV, Some("0")),
    ];
    all_vars.extend_from_slice(vars);
    with_env(&all_vars, || body(&root));
    let _ = std::fs::remove_dir_all(&root);
}

/// Run a recorder until it returns, failing after 20 seconds: that is the
/// hang a closed connection must not cause.
pub(crate) fn run_until_done<F>(
    runtime: &tokio::runtime::Runtime,
    run: impl FnOnce() -> F,
) -> anyhow::Result<()>
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(20), run())
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("recorder still running after 20s")))
    })
}

pub(crate) fn captured_envelopes(
    payloads: &Mutex<Vec<Vec<u8>>>,
    instrument: &str,
    expected: usize,
) -> Vec<crate::live_consume::ParsedEnvelope> {
    use std::time::{Duration, Instant};
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let envelopes: Vec<_> = payloads
            .lock()
            .unwrap()
            .iter()
            .filter_map(|raw| {
                crate::live_consume::parse_market_data_envelope(raw).expect("decode live envelope")
            })
            .filter(|env| env.meta.instrument.as_str() == instrument)
            .collect();
        if envelopes.len() >= expected || Instant::now() >= deadline {
            assert_eq!(envelopes.len(), expected, "{instrument} live envelopes");
            return envelopes;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub(crate) fn parity_signals(instrument: &str) -> Vec<monte_config::SignalConfig> {
    serde_json::from_value(serde_json::json!([
        {
            "id": "Microprice:book",
            "type": "Microprice",
            "instrument": instrument,
            "exclude_own_orders": true
        },
        {
            "id": "MarketDataCounter:updates",
            "type": "MarketDataCounter",
            "instrument": instrument,
            "mode": "updates"
        },
        {
            "id": "TradePacketAccumulatorImpulse:flow",
            "type": "TradePacketAccumulatorImpulse",
            "instrument": instrument,
            "attr": "signed_quantity"
        }
    ]))
    .unwrap()
}

/// Compare a single market's live envelopes with its archived rows.
/// Flat updates carry venue time once per envelope, on the last row.
/// Keep the original packets intact for the Engine comparison.
pub(crate) fn assert_live_replay_equivalence(
    instrument: monte_core::InstrumentId,
    live: Vec<crate::live_consume::ParsedEnvelope>,
    replay: Vec<monte_engine::MarketDataPacket>,
    signals: &[monte_config::SignalConfig],
) {
    use monte_engine::MarketDataEngine;
    use monte_signals::SignalRegistry;

    assert!(!replay.is_empty());
    assert_eq!(live.len(), replay.len(), "packet count");
    let build = || {
        MarketDataEngine::from_signal_configs(
            signals,
            [instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    };
    let mut live_engine = build();
    let mut replay_engine = build();
    for (i, (envelope, archived)) in live.into_iter().zip(replay).enumerate() {
        let packet = envelope
            .packet
            .unwrap_or_else(|| panic!("missing live packet {i}"));
        assert_eq!(packet.timestamp(), archived.timestamp(), "packet {i}");
        // Replay omits venue time when the recorder used receive time
        // for both timestamps (for example, a synthetic unseed marker).
        let last = &archived.updates().last().unwrap().header;
        assert_eq!(
            envelope.meta.event_ts_ns,
            Some(last.venue_timestamp_ns.unwrap_or(last.timestamp_ns)),
            "packet {i} venue time"
        );
        assert_eq!(
            packet.updates().len(),
            archived.updates().len(),
            "packet {i} update count"
        );
        for (j, (actual, expected)) in packet.updates().iter().zip(archived.updates()).enumerate() {
            let mut header = expected.header.clone();
            // Binance publishes full trade updates with per-trade venue time.
            // Flat book updates and generic trades only carry the envelope time.
            if !matches!(
                expected.payload,
                monte_engine::MarketDataUpdatePayload::PublicTrade(
                    monte_feed::PublicTradeUpdate::Binance(_)
                )
            ) {
                header.venue_timestamp_ns = None;
            }
            assert_eq!(actual.header, header, "packet {i} update {j}");
            assert_eq!(actual.payload, expected.payload, "packet {i} update {j}");
        }

        live_engine.on_packet_signal_notifications(packet);
        replay_engine.on_packet_signal_notifications(archived);
        live_engine.on_before_end_of_packet();
        replay_engine.on_before_end_of_packet();
        let a = live_engine.feeds.get(&instrument).unwrap();
        let b = replay_engine.feeds.get(&instrument).unwrap();
        assert_eq!(
            a.buy_book().levels(),
            b.buy_book().levels(),
            "packet {i} bids"
        );
        assert_eq!(
            a.sell_book().levels(),
            b.sell_book().levels(),
            "packet {i} asks"
        );
        for signal in signals {
            let id = signal.id.as_ref().unwrap();
            assert_eq!(
                live_engine.signal_snapshot(id).unwrap(),
                replay_engine.signal_snapshot(id).unwrap(),
                "packet {i} {id}"
            );
        }
        live_engine.on_after_packet();
        replay_engine.on_after_packet();
    }
}
