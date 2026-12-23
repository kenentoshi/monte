//! Bitget's public trade history over REST: `fills-history`, newest first, a
//! page at a time. What its bounds and pages were measured to do is in
//! `docs/venues/market-data/bitget.md`.

use crate::recorder_common::{parse_buy_sell_side, parse_decimal_f64, timestamp_ms_to_ns};
use anyhow::{Context, Result, bail};
use monte_core::Side;
use monte_venues::bitget::Category;
use reqwest::header::RETRY_AFTER;
use serde::Deserialize;
use tokio::time::{Duration, Instant};

/// Least time between two requests, whatever markets they are for. Going by
/// its headers, Bitget takes 10 a second from an IP address on spot and 20 on
/// perpetuals: this leaves room for a recorder of each on one host, and for
/// whatever else asks from it.
pub(super) const REQUEST_INTERVAL: Duration =
    Duration::from_millis(if cfg!(test) { 20 } else { 350 });
/// How long to ask nothing once rate limited, if Bitget does not say.
const RATE_LIMITED_PAUSE: Duration = Duration::from_millis(if cfg!(test) { 200 } else { 30_000 });
/// The longest `Retry-After` obeyed.
const MAX_RATE_LIMITED_PAUSE: Duration = Duration::from_secs(600);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Trades asked for at once: 1000 is the most Bitget gives.
pub(super) const PAGE_LIMIT: usize = if cfg!(test) { 5 } else { 1_000 };
/// Bitget refuses a range longer than seven days.
pub(super) const MAX_RANGE_NS: i64 = 6 * 24 * 3_600 * 1_000_000_000;
/// Bitget refuses a range that starts over 90 days ago. A little less, as
/// the start must still be in range when Bitget reads it.
pub(super) const HISTORY_NS: i64 = 90 * 24 * 3_600 * 1_000_000_000 - 3_600 * 1_000_000_000;

/// A trade from the history.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct HistoryTrade {
    /// `trade_id` as a number.
    pub(super) number: u64,
    pub(super) trade_id: String,
    pub(super) timestamp_ns: i64,
    pub(super) side: Side,
    pub(super) price: f64,
    pub(super) size: f64,
}

/// A trade ID as the number it is. Bitget numbers a market's trades upwards,
/// and pages through them by that number.
pub(super) fn trade_number(trade_id: &str) -> Result<u64> {
    trade_id
        .parse()
        .with_context(|| format!("Bitget trade ID {trade_id:?} is not a number"))
}

/// One page to ask for: the newest trades of a market from `start_ns` to
/// `end_ns`, older than `before` if given. Bitget may cut a bound to the
/// second, so the trades within a second of either are not all there.
pub(super) struct PageRequest<'a> {
    pub(super) category: Category,
    pub(super) symbol: &'a str,
    pub(super) start_ns: i64,
    pub(super) end_ns: i64,
    pub(super) before: Option<u64>,
}

/// Bitget's trade history, asked one request at a time and no faster than
/// [`REQUEST_INTERVAL`].
pub(super) struct TradeHistory {
    client: reqwest::Client,
    rest_url: String,
    next_request: Instant,
}

#[derive(Deserialize)]
struct Response {
    code: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    data: Option<Vec<Row>>,
}

#[derive(Deserialize)]
struct Row {
    #[serde(rename = "tradeId")]
    trade_id: String,
    price: String,
    size: String,
    side: String,
    ts: String,
}

impl TradeHistory {
    pub(super) fn new(rest_url: String) -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
                .context("failed to build the Bitget trade history client")?,
            rest_url,
            next_request: Instant::now(),
        })
    }

    /// The page asked for, newest first. Empty once there is nothing older in
    /// the range.
    pub(super) async fn page(&mut self, request: &PageRequest<'_>) -> Result<Vec<HistoryTrade>> {
        tokio::time::sleep_until(self.next_request).await;
        self.next_request = Instant::now() + REQUEST_INTERVAL;
        let (path, product_type) = endpoint(request.category);
        let mut query = vec![
            ("symbol", request.symbol.to_owned()),
            (
                "startTime",
                request.start_ns.div_euclid(1_000_000).to_string(),
            ),
            (
                "endTime",
                (request.end_ns.div_euclid(1_000_000) + 1).to_string(),
            ),
            ("limit", PAGE_LIMIT.to_string()),
        ];
        query.extend(product_type.map(|product| ("productType", product.to_owned())));
        query.extend(request.before.map(|id| ("idLessThan", id.to_string())));
        let response = self
            .client
            .get(format!("{}{path}", self.rest_url.trim_end_matches('/')))
            .query(&query)
            .send()
            .await
            .context("Bitget trade history request failed")?;
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let asked = response.headers().get(RETRY_AFTER);
            let seconds = asked.and_then(|value| value.to_str().ok()?.trim().parse().ok());
            let pause = seconds.map_or(RATE_LIMITED_PAUSE, Duration::from_secs);
            self.next_request =
                Instant::now() + pause.clamp(REQUEST_INTERVAL, MAX_RATE_LIMITED_PAUSE);
            bail!("Bitget rate limited the trade history (HTTP 429)");
        }
        let body = response
            .bytes()
            .await
            .context("Bitget trade history response was cut short")?;
        if !status.is_success() {
            let start: String = String::from_utf8_lossy(&body).chars().take(200).collect();
            bail!("Bitget trade history answered HTTP {status}: {start}");
        }
        parse_page(&body)
    }
}

/// The path of a category's trade history, and the `productType` it needs.
fn endpoint(category: Category) -> (&'static str, Option<&'static str>) {
    match category {
        Category::Spot => ("/api/v2/spot/market/fills-history", None),
        Category::Perp => (
            "/api/v2/mix/market/fills-history",
            Some(category.ws_inst_type()),
        ),
    }
}

fn parse_page(body: &[u8]) -> Result<Vec<HistoryTrade>> {
    let response: Response =
        serde_json::from_slice(body).context("Bitget trade history is not what was expected")?;
    if response.code != "00000" {
        bail!(
            "Bitget trade history answered {}: {}",
            response.code,
            response.msg
        );
    }
    let rows = response
        .data
        .context("Bitget trade history answered without data")?;
    rows.into_iter().map(parse_row).collect()
}

fn parse_row(row: Row) -> Result<HistoryTrade> {
    let ms: i64 = row
        .ts
        .parse()
        .with_context(|| format!("Bitget trade {} has time {:?}", row.trade_id, row.ts))?;
    Ok(HistoryTrade {
        number: trade_number(&row.trade_id)?,
        timestamp_ns: timestamp_ms_to_ns("Bitget", ms)?,
        side: parse_buy_sell_side("Bitget", &row.side)?,
        price: parse_decimal_f64("Bitget", &row.price, "price")?,
        size: parse_decimal_f64("Bitget", &row.size, "size")?,
        trade_id: row.trade_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row as Bitget sent it, but for the numbers.
    #[test]
    fn a_page_is_parsed() {
        let body = br#"{"code":"00000","msg":"success","requestTime":1796656706259,"data":[
            {"tradeId":"1385062389042225153","price":"87001.2","size":"0.0013","side":"Sell",
             "ts":"1796656706001","symbol":"BTCUSDT"}]}"#;
        let trade = HistoryTrade {
            number: 1_385_062_389_042_225_153,
            trade_id: "1385062389042225153".to_owned(),
            timestamp_ns: 1_796_656_706_001_000_000,
            side: Side::Sell,
            price: 87_001.2,
            size: 0.0013,
        };
        assert_eq!(parse_page(body).unwrap(), [trade]);
    }

    /// Nothing but a list of trades may pass for one: an empty page ends a
    /// backfill.
    #[test]
    fn an_answer_without_trades_is_an_error() {
        for body in [
            r#"{"code":"40034","msg":"Parameter does not exist","data":[]}"#,
            r#"{"code":"00000","msg":"success","data":null}"#,
            r#"{"code":"00000","msg":"success"}"#,
            r#"{"code":"00000","data":[{"tradeId":"x","price":"1","size":"1","side":"buy","ts":"1"}]}"#,
            "<html>",
        ] {
            assert!(parse_page(body.as_bytes()).is_err(), "{body}");
        }
        assert!(
            parse_page(br#"{"code":"00000","data":[]}"#)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn each_category_has_its_own_history() {
        assert_eq!(
            endpoint(Category::Spot),
            ("/api/v2/spot/market/fills-history", None)
        );
        assert_eq!(
            endpoint(Category::Perp),
            ("/api/v2/mix/market/fills-history", Some("usdt-futures"))
        );
    }
}
