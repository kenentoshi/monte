//! One websocket connection to Binance's equity stream: what it subscribes,
//! how it is kept alive, and how its failures are logged.

use super::events::EventRow;
use crate::recorder_websocket::{ReceiveClock, RecorderWebSocket, connect_websocket};
use chrono::DateTime;
use futures_util::{SinkExt, StreamExt};
use std::collections::{BTreeMap, HashSet, VecDeque};
use tokio::time::{Duration, Instant, timeout};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Most streams Binance takes in one `SUBSCRIBE`.
pub(super) const STREAMS_PER_REQUEST: usize = 50;
/// Channels subscribed for each equity, besides the one `price` stream that
/// carries them all.
const CHANNELS: [&str; 3] = ["quote", "tradingStatus", "tradability"];

/// The recorder's waits. Tests shorten them.
#[derive(Clone, Copy, Debug)]
pub(super) struct Timing {
    /// How long a connection has to open.
    pub(super) open_within: Duration,
    /// Least time between two subscription requests. Binance closes a
    /// connection that sends it more than five messages a second.
    pub(super) request_gap: Duration,
    pub(super) ping_every: Duration,
    /// Silence, without an event or a Pong, that ends a connection. Also
    /// how long Binance has to accept all of its subscriptions.
    pub(super) silence: Duration,
    /// How long a working connection must last before the next failure is
    /// retried at once again.
    pub(super) healthy_after: Duration,
    /// Waits before each retry in a row; the last repeats.
    pub(super) backoff: [Duration; 5],
    /// How long both connections are read when a new one takes over.
    pub(super) overlap: Duration,
    /// How long after a failed change of connection to try it again.
    pub(super) rotate_retry: Duration,
    pub(super) health_every: Duration,
}

impl Timing {
    pub(super) const PRODUCTION: Self = Self {
        open_within: Duration::from_secs(15),
        request_gap: Duration::from_millis(250),
        ping_every: Duration::from_secs(20),
        silence: Duration::from_secs(60),
        healthy_after: Duration::from_secs(60),
        backoff: [
            Duration::from_millis(250),
            Duration::from_secs(1),
            Duration::from_secs(5),
            Duration::from_secs(15),
            Duration::from_secs(60),
        ],
        overlap: Duration::from_secs(2),
        rotate_retry: Duration::from_secs(60),
        health_every: Duration::from_secs(30),
    };
}

/// How long one send may take: a peer that stopped reading must not stop the
/// recorder.
const SEND_LIMIT: Duration = Duration::from_secs(5);

/// The `SUBSCRIBE` requests for `symbols`, and the ID of each.
pub(super) fn subscribe_requests(symbols: &[&str]) -> VecDeque<(u64, String)> {
    let mut streams = vec!["price".to_owned()];
    for symbol in symbols {
        streams.extend(CHANNELS.map(|channel| format!("{symbol}@{channel}")));
    }
    streams
        .chunks(STREAMS_PER_REQUEST)
        .zip(1..)
        .map(|(params, id)| {
            let request = serde_json::json!({"method": "SUBSCRIBE", "params": params, "id": id});
            (id, request.to_string())
        })
        .collect()
}

/// The newest quote of each market, by its index, from a connection that is to
/// take over and is not confirmed yet.
pub(super) type EarlyQuotes = BTreeMap<usize, EventRow>;

pub(super) struct Link {
    /// Names this connection in the log.
    pub(super) id: u64,
    pub(super) ws: RecorderWebSocket,
    pub(super) clock: ReceiveClock,
    opened_at: Instant,
    /// The last event or Pong, or the opening.
    heard_at: Instant,
    /// Whether an event or Pong ever arrived.
    heard: bool,
    ping_at: Instant,
    unsent: VecDeque<(u64, String)>,
    send_at: Instant,
    /// Requests sent and not yet answered.
    unanswered: HashSet<u64>,
    /// Binance refused a request, so part of the recording is missing.
    refused: bool,
    /// Taken once the connection is confirmed, and lost with it if it never is.
    pub(super) early: EarlyQuotes,
}

/// Why a connection cannot be used any more.
pub(super) type Lost = String;

impl Link {
    pub(super) async fn open(
        id: u64,
        url: String,
        requests: VecDeque<(u64, String)>,
        timing: Timing,
    ) -> Result<Self, Lost> {
        let (ws, clock) = timeout(timing.open_within, connect_websocket(url.as_str()))
            .await
            .map_err(|_| format!("did not open within {:?}", timing.open_within))?
            .map_err(|error| format!("did not open: {}", describe(&error)))?;
        let now = Instant::now();
        Ok(Self {
            id,
            ws,
            clock,
            opened_at: now,
            heard_at: now,
            heard: false,
            ping_at: now + timing.ping_every,
            unsent: requests,
            send_at: now,
            unanswered: HashSet::new(),
            refused: false,
            early: EarlyQuotes::new(),
        })
    }

    /// Send what is due, and check that Binance still answers and has accepted
    /// every subscription. A connection short of one is given up however much
    /// it does send: nothing else would ever make it whole.
    pub(super) async fn tick(&mut self, timing: &Timing) -> Result<(), Lost> {
        let now = Instant::now();
        if now.duration_since(self.heard_at) >= timing.silence {
            return Err(format!(
                "sent no data and answered no ping for {:?}",
                timing.silence
            ));
        }
        if self.refused {
            return Err("was refused a subscription".to_owned());
        }
        if !self.confirmed() && now.duration_since(self.opened_at) >= timing.silence {
            return Err(format!(
                "was not fully subscribed within {:?}: {} requests unanswered",
                timing.silence,
                self.unanswered.len()
            ));
        }
        if now >= self.send_at
            && let Some((id, request)) = self.unsent.pop_front()
        {
            self.send(Message::Text(request.into())).await?;
            self.unanswered.insert(id);
            self.send_at = now + timing.request_gap;
        } else if now >= self.ping_at {
            self.send(Message::Ping(Vec::new().into())).await?;
            self.ping_at = now + timing.ping_every;
        }
        Ok(())
    }

    async fn send(&mut self, message: Message) -> Result<(), Lost> {
        timeout(SEND_LIMIT, self.ws.send(message))
            .await
            .map_err(|_| format!("took no message for {SEND_LIMIT:?}"))?
            .map_err(|error| format!("took no message: {}", describe(&error)))
    }

    /// An event the recorder subscribed, or a Pong, arrived.
    pub(super) fn heard(&mut self) {
        self.heard = true;
        self.heard_at = Instant::now();
    }

    /// Binance answered request `id`, or refused one it did not name.
    pub(super) fn answered(&mut self, id: Option<u64>, refused: bool) {
        let known = id.is_some_and(|id| self.unanswered.remove(&id));
        self.refused |= refused;
        if refused || !known {
            return;
        }
        if self.subscribed() {
            // A closed market sends nothing, so ask for a Pong now rather
            // than call the connection unproven until the next ping.
            self.ping_at = Instant::now();
        }
    }

    fn subscribed(&self) -> bool {
        self.unsent.is_empty() && self.unanswered.is_empty() && !self.refused
    }

    /// Whether Binance accepted every subscription and has been heard from.
    pub(super) fn confirmed(&self) -> bool {
        self.subscribed() && self.heard
    }

    /// Whether it has worked for long enough to forget earlier failures.
    pub(super) fn healthy(&self, timing: &Timing) -> bool {
        self.confirmed() && self.opened_at.elapsed() >= timing.healthy_after
    }

    /// Say goodbye without holding the recorder up.
    pub(super) fn close(mut self) {
        tokio::spawn(async move {
            let _ = timeout(SEND_LIMIT, self.ws.close(None)).await;
        });
    }
}

/// What reading a [`Link`] gave, and when the read returned.
pub(super) type Read = (Option<Result<Message, WsError>>, i64);

/// The next message of `link`; never, without one.
pub(super) async fn read(link: &mut Option<Link>) -> Read {
    match link {
        Some(link) => {
            let message = link.ws.next().await;
            (message, link.clock.last_read_ns())
        }
        None => std::future::pending().await,
    }
}

/// A websocket error, with an HTTP refusal reduced to its status.
pub(super) fn describe(error: &WsError) -> String {
    match error {
        WsError::Http(response) => format!("HTTP error: {}", response.status()),
        other => other.to_string(),
    }
}

/// Log something about the websocket.
pub(super) fn log_ws(message: &str) {
    eprintln!("{}", sanitize_ws_log(message));
}

/// `message` as one line that does not read as a REST rate limit.
///
/// A supervisor watches this process's log for Binance's REST limits (418,
/// 429, -1003, `banned until`) and, on seeing one, stops every recorder that
/// shares the IP address's REST budget. The equity websocket is a different
/// service with limits of its own, so its refusals must not look the same. The
/// line breaks go first: a phrase split by one would otherwise be put back
/// together after the phrases were looked for.
pub(super) fn sanitize_ws_log(message: &str) -> String {
    let line = message.split_whitespace().collect::<Vec<_>>().join(" ");
    let line = format!("[ws_nbstream] {line}")
        .replace("-1003", "ws_throttle=limit")
        .replace("429", "ws_throttle=too_many_requests")
        .replace("418", "ws_throttle=banned");
    replace_ignoring_case(&line, "banned until", "ws_throttle_until")
}

/// `ns` as a UTC time for a websocket log line, its fraction in pairs of
/// digits: `2026-12-31T16:00:00.12_34_56_78_9Z`. No three digits in a row
/// besides the year's, so [`sanitize_ws_log`] never finds a limit in one.
pub(super) fn log_time(ns: i64) -> String {
    let at = DateTime::from_timestamp_nanos(ns);
    let digits = format!("{:09}", at.timestamp_subsec_nanos());
    let pairs = [0..2, 2..4, 4..6, 6..8, 8..9].map(|pair| &digits[pair]);
    format!("{}.{}Z", at.format("%Y-%m-%dT%H:%M:%S"), pairs.join("_"))
}

fn replace_ignoring_case(text: &str, from: &str, to: &str) -> String {
    // ASCII lower-casing keeps every byte offset.
    let lowered = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    for (start, found) in lowered.match_indices(from) {
        out.push_str(&text[copied..start]);
        out.push_str(to);
        copied = start + found.len();
    }
    out.push_str(&text[copied..]);
    out
}
