//! REST depth snapshots that seed a diff-depth book: spot `/api/v3/depth`,
//! USD-M `/fapi/v1/depth`.

use super::book_sync::{BookSync, SnapshotRejection};
use super::{VENUE, levels_from_ws};
use crate::level_events::Level;
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::{Duration, Instant};

pub(super) const DEFAULT_SPOT_REST_URL: &str = "https://api.binance.com";
pub(super) const DEFAULT_USDM_REST_URL: &str = "https://fapi.binance.com";
/// Levels a side. Binance's request weight is 50 on spot and 20 on USD-M at
/// this depth, against 6,000 and 2,400 a minute an IP.
pub(super) const DEFAULT_SNAPSHOT_LIMIT: u16 = 1000;
/// The first retry after a failed or unbridged snapshot; each later one
/// doubles, up to [`MAX_RETRY_DELAY`].
pub(crate) const FIRST_RETRY_DELAY: Duration = Duration::from_millis(500);
pub(crate) const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct DepthSnapshot {
    pub last_update_id: i64,
    /// USD-M only.
    pub event_time_ms: Option<i64>,
    /// USD-M only.
    pub transaction_time_ms: Option<i64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Deserialize)]
struct RestDepth {
    #[serde(rename = "lastUpdateId")]
    last_update_id: i64,
    #[serde(rename = "E", default)]
    event_time_ms: Option<i64>,
    #[serde(rename = "T", default)]
    transaction_time_ms: Option<i64>,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

pub(super) fn http_client() -> Result<reqwest::Client> {
    http_client_for_venue(VENUE)
}

pub(crate) fn http_client_for_venue(venue: &str) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .with_context(|| format!("failed to build {venue} REST client"))
}

pub(crate) async fn fetch_for_venue(
    client: &reqwest::Client,
    venue: &str,
    base_url: &str,
    is_perp: bool,
    symbol: &str,
    limit: u16,
) -> Result<DepthSnapshot> {
    let path = if is_perp {
        "fapi/v1/depth"
    } else {
        "api/v3/depth"
    };
    let url = format!("{}/{path}", base_url.trim_end_matches('/'));
    let response = client
        .get(&url)
        .query(&[("symbol", symbol), ("limit", &limit.to_string())])
        .send()
        .await
        .with_context(|| format!("failed to request {url} for {symbol}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .with_context(|| format!("failed to read {url} for {symbol}"))?;
    if !status.is_success() {
        bail!("{venue} depth snapshot for {symbol} failed with {status}: {body}");
    }
    parse(&body).with_context(|| format!("bad {venue} depth snapshot for {symbol}"))
}

fn parse(body: &str) -> Result<DepthSnapshot> {
    let depth: RestDepth = serde_json::from_str(body)?;
    Ok(DepthSnapshot {
        last_update_id: depth.last_update_id,
        event_time_ms: depth.event_time_ms,
        transaction_time_ms: depth.transaction_time_ms,
        bids: levels_from_ws(depth.bids, "snapshot bid")?,
        asks: levels_from_ws(depth.asks, "snapshot ask")?,
    })
}

pub(crate) struct SnapshotResult {
    pub(crate) symbol: String,
    pub(crate) snapshot: Result<DepthSnapshot>,
}

pub(crate) struct SnapshotFetcher {
    http: reqwest::Client,
    base_url: String,
    venue: &'static str,
    is_perp: bool,
    limit: u16,
    results: UnboundedSender<SnapshotResult>,
}

impl SnapshotFetcher {
    pub(crate) fn new(
        http: reqwest::Client,
        base_url: String,
        venue: &'static str,
        is_perp: bool,
        limit: u16,
        results: UnboundedSender<SnapshotResult>,
    ) -> Self {
        Self {
            http,
            base_url,
            venue,
            is_perp,
            limit,
            results,
        }
    }

    pub(crate) fn spawn(&self, symbol: String) {
        let http = self.http.clone();
        let base_url = self.base_url.clone();
        let venue = self.venue;
        let is_perp = self.is_perp;
        let limit = self.limit;
        let results = self.results.clone();
        tokio::spawn(async move {
            let snapshot = fetch_for_venue(&http, venue, &base_url, is_perp, &symbol, limit).await;
            let _ = results.send(SnapshotResult { symbol, snapshot });
        });
    }
}

/// One market's outstanding request and exponential backoff. A reconnect
/// resets the delay but can still use a request already in flight.
pub(crate) struct SnapshotRequest {
    pending: bool,
    retry_at: Option<Instant>,
    retry_delay: Duration,
}

impl Default for SnapshotRequest {
    fn default() -> Self {
        Self {
            pending: false,
            retry_at: None,
            retry_delay: FIRST_RETRY_DELAY,
        }
    }
}

impl SnapshotRequest {
    pub(crate) fn reset_backoff(&mut self) {
        self.retry_at = None;
        self.retry_delay = FIRST_RETRY_DELAY;
    }

    pub(crate) fn start(&mut self) -> bool {
        if self.pending {
            return false;
        }
        self.pending = true;
        self.retry_at = None;
        true
    }

    pub(crate) fn retry_due(&mut self, now: Instant) -> bool {
        self.retry_at.is_some_and(|at| at <= now) && self.start()
    }

    fn schedule_retry(&mut self, now: Instant) {
        self.retry_at = Some(now + self.retry_delay);
        self.retry_delay = (self.retry_delay * 2).min(MAX_RETRY_DELAY);
    }

    pub(crate) fn accept<T>(
        &mut self,
        sync: &mut BookSync<T>,
        snapshot: Result<DepthSnapshot>,
        venue: &str,
        category: &str,
        symbol: &str,
    ) -> Option<(DepthSnapshot, Vec<T>)> {
        self.pending = false;
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(error) => {
                eprintln!("{error:#}; retrying");
                self.schedule_retry(Instant::now());
                return None;
            }
        };
        let replay = match sync.accept_snapshot(snapshot.last_update_id) {
            Ok(replay) => replay,
            Err(SnapshotRejection::NotAwaited) => return None,
            Err(SnapshotRejection::DoesNotBridge {
                last_update_id,
                diff,
            }) => {
                eprintln!(
                    "{venue} {category} {symbol} snapshot lastUpdateId={last_update_id} does not \
                     bridge buffered diff {diff}; fetching another"
                );
                self.schedule_retry(Instant::now());
                return None;
            }
        };
        self.reset_backoff();
        Some((snapshot, replay))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_spot_and_usdm_snapshots() {
        let spot = parse(
            r#"{"lastUpdateId":1027024,"bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]}"#,
        )
        .unwrap();
        assert_eq!(spot.last_update_id, 1027024);
        assert_eq!(spot.event_time_ms, None);
        assert_eq!(
            spot.bids,
            vec![Level {
                price: 4.0,
                size: 431.0
            }]
        );
        assert_eq!(
            spot.asks,
            vec![Level {
                price: 4.000002,
                size: 12.0
            }]
        );
        let usdm = parse(
            r#"{"lastUpdateId":1027024,"E":1589436922972,"T":1589436922959,"bids":[["4.00000000","431.00000000"]],"asks":[]}"#,
        )
        .unwrap();
        assert_eq!(usdm.event_time_ms, Some(1589436922972));
        assert_eq!(usdm.transaction_time_ms, Some(1589436922959));
        assert!(usdm.asks.is_empty());
    }

    #[test]
    fn reset_preserves_an_outstanding_request_and_clears_backoff() {
        let mut request = SnapshotRequest::default();
        let now = Instant::now();
        request.schedule_retry(now);
        assert!(!request.retry_due(now));
        assert!(request.retry_due(now + FIRST_RETRY_DELAY));
        request.reset_backoff();
        assert!(!request.start());
        assert_eq!(request.retry_at, None);
        assert_eq!(request.retry_delay, FIRST_RETRY_DELAY);
    }

    #[test]
    fn retries_back_off_to_a_ceiling() {
        let mut book = SnapshotRequest::default();
        let now = Instant::now();
        book.schedule_retry(now);
        assert_eq!(book.retry_at, Some(now + FIRST_RETRY_DELAY));
        for _ in 0..20 {
            book.schedule_retry(now);
        }
        assert_eq!(book.retry_at, Some(now + MAX_RETRY_DELAY));
    }
}
