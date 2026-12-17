//! The signed Bitget UTA v3 REST client behind startup checks, the watchdog's
//! reads, recovery, sweeps, and wallet telemetry.
//!
//! Every answer is `{code, msg, requestTime, data}` with `code` `"00000"` on
//! success. Lists are read page by page until their `cursor` runs out (a short
//! page does not end one), and a list this client cannot read whole, or a row
//! missing a field it needs, is an error, never an empty or partial answer.

use super::super::orders::{CodeKind, OrderRead, code_kind, scalar};
use super::super::signing::{BitgetCredentials, rest_timestamp_now};
use super::super::units::OrderUnits;
use crate::resting_at_startup::{RestingAtStartup, RestingOrders};
use monte_core::endpoint_url::{EndpointTransport, check_endpoint_url};
use monte_execution::ExecutionError;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// Bounds startup's cancels: a hung `cancel-batch` must leave time for the
/// cancels one by one that follow it.
const STARTUP_CANCEL_DEADLINE: Duration = Duration::from_secs(30);
const MAX_PAGES: usize = 50;
/// Orders a REST `cancel-batch` names at most.
const CANCEL_BATCH: usize = 20;
pub(crate) const CATEGORY: &str = "USDT-FUTURES";

/// Why a REST call failed. A transport failure is [`CodeKind::Unknown`]: the
/// request may have run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RestError {
    pub(crate) kind: CodeKind,
    pub(crate) text: String,
}

impl From<RestError> for String {
    fn from(error: RestError) -> Self {
        error.text
    }
}

/// An answer that breaks its contract, which asking again would not mend.
fn invalid(text: String) -> RestError {
    let kind = CodeKind::Refused;
    RestError { kind, text }
}

/// `answer`, or nothing where Bitget says there is no such order.
fn if_any<T: Default>(answer: Result<T, RestError>) -> Result<T, RestError> {
    match answer {
        Err(error) if error.kind == CodeKind::NotFound => Ok(T::default()),
        answer => answer,
    }
}

/// `data`'s rows: an array, or an object's `list`; none for `null`.
fn rows(mut data: Value) -> Result<Vec<Value>, RestError> {
    let list = match &mut data {
        Value::Object(page) => page
            .remove("list")
            .ok_or_else(|| invalid("Bitget page missing list".to_owned()))?,
        other => other.take(),
    };
    match list {
        Value::Null => Ok(Vec::new()),
        Value::Array(rows) => Ok(rows),
        other => Err(invalid(format!("Bitget answered {other} for a list"))),
    }
}

/// How a cancel names the order of `row`: by its `orderId`, or its `clientOid`
/// where it has none.
pub(super) fn name(category: &str, row: &Value) -> Value {
    let listed = scalar(row, "orderId").is_some();
    let id = if listed { "orderId" } else { "clientOid" };
    json!({"category": category, "symbol": row["symbol"], id: row[id]})
}

/// Whether the order of a cancel's `line` is cancelled, or already gone.
fn is_gone(line: &Value) -> bool {
    let code = scalar(line, "code").unwrap_or_default();
    matches!(&*code, "" | "0" | "00000") || code_kind(&code) == CodeKind::NotFound
}

/// Run `attempt` again, backing off, while it is rate-limited, or with
/// `even_unknown` (for calls safe to run twice) its outcome unknown, and a retry
/// would start before `deadline`.
pub(super) async fn with_backoff<T>(
    deadline: Instant,
    even_unknown: bool,
    mut attempt: impl AsyncFnMut() -> Result<T, RestError>,
) -> Result<T, RestError> {
    let mut delay = Duration::from_millis(250);
    loop {
        let error = match attempt().await {
            Err(error) if Instant::now() + delay < deadline => error,
            result => return result,
        };
        match error.kind {
            CodeKind::RateLimited => {}
            CodeKind::Unknown if even_unknown => {}
            _ => return Err(error),
        }
        eprintln!("{}; retrying in {delay:?}", error.text);
        sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

#[derive(Clone)]
pub(crate) struct BitgetRest {
    http: reqwest::Client,
    base_url: Arc<str>,
    credentials: Arc<BitgetCredentials>,
}

impl BitgetRest {
    pub(crate) fn new(base_url: &str, credentials: BitgetCredentials) -> Result<Self, String> {
        check_endpoint_url(base_url, EndpointTransport::Http)?;
        let http = reqwest::Client::builder()
            // Redirects can forward the custom ACCESS-* authentication headers.
            .redirect(reqwest::redirect::Policy::none())
            .timeout(REQUEST_TIMEOUT)
            .build();
        Ok(Self {
            http: http.map_err(|error| format!("cannot build the Bitget HTTP client: {error}"))?,
            base_url: base_url.trim_end_matches('/').into(),
            credentials: Arc::new(credentials),
        })
    }

    /// Send a signed request; its answer's `data`.
    async fn call(&self, method: Method, path: &str, body: String) -> Result<Value, RestError> {
        let what = path.split('?').next().unwrap_or(path);
        let now = rest_timestamp_now();
        let signer = &self.credentials;
        let headers = signer.rest_headers(&now, method.as_str(), path, &body);
        let url = format!("{}{path}", self.base_url);
        let mut request = self.http.request(method, url);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if !body.is_empty() {
            let json = request.header("Content-Type", "application/json");
            request = json.body(body);
        }
        let lost = |error: reqwest::Error| RestError {
            kind: CodeKind::Unknown,
            text: format!("Bitget {what}: {}", error.without_url()),
        };
        let response = request.send().await.map_err(lost)?;
        let status = response.status();
        let text = response.text().await.map_err(lost)?;
        let mut answer: Value = serde_json::from_str(&text).unwrap_or_default();
        let code = scalar(&answer, "code").unwrap_or_default();
        if code == "00000" && status.is_success() {
            return answer
                .get_mut("data")
                .map(Value::take)
                .ok_or_else(|| invalid(format!("Bitget {what} response missing data")));
        }
        let kind = match &*code {
            _ if status == StatusCode::TOO_MANY_REQUESTS => CodeKind::RateLimited,
            "" => CodeKind::Unknown,
            code => code_kind(code),
        };
        let text = format!("Bitget {what} refused ({status}): {text}");
        Err(RestError { kind, text })
    }

    pub(crate) async fn get(&self, path: &str) -> Result<Value, RestError> {
        self.call(Method::GET, path, String::new()).await
    }

    pub(super) async fn post(&self, path: &str, body: Value) -> Result<Value, RestError> {
        self.call(Method::POST, path, body.to_string()).await
    }

    /// Every row of the list at `path`, read to the last page.
    async fn list(&self, path: &str) -> Result<Vec<Value>, RestError> {
        let mut listed = Vec::new();
        let mut cursor = String::new();
        for _ in 0..MAX_PAGES {
            let page = self.get(&format!("{path}&limit=100{cursor}")).await?;
            let next = scalar(&page, "cursor").map(|next| format!("&cursor={next}"));
            let page = rows(page)?;
            if next.as_ref() == Some(&cursor) {
                return Err(invalid(format!("{path} repeated a page cursor")));
            }
            listed.extend(page);
            match next {
                Some(next) => cursor = next,
                None => return Ok(listed),
            }
        }
        Err(invalid(format!("{path} has over {MAX_PAGES} pages")))
    }

    /// Every order open in `category`, as a cancel names it.
    pub(crate) async fn open_orders(
        &self,
        category: &str,
        symbol: Option<&str>,
    ) -> Result<Vec<Value>, RestError> {
        let symbol = symbol.map_or(String::new(), |symbol| format!("&symbol={symbol}"));
        let path = format!("/api/v3/trade/unfilled-orders?category={category}{symbol}");
        let open = self.list(&path).await?;
        Ok(open.iter().map(|row| name(category, row)).collect())
    }

    /// The account's open orders on `symbol`, and why it may not trade if it
    /// rests one on any other market.
    pub(super) async fn scan_open_orders(
        &self,
        symbol: &str,
    ) -> Result<(Vec<Value>, Option<String>), String> {
        let mut open = self.open_orders(CATEGORY, None).await?;
        for category in ["SPOT", "MARGIN", "COIN-FUTURES", "USDC-FUTURES"] {
            open.extend(self.open_orders(category, None).await?);
        }
        let is_own = |order: &Value| order["category"] == CATEGORY && order["symbol"] == symbol;
        let (own, other): (Vec<_>, Vec<_>) = open.into_iter().partition(is_own);
        let foreign = other.first();
        let foreign = foreign.map(|order| format!("Bitget account also rests {order}"));
        Ok((own, foreign))
    }

    /// Cancel `orders` over REST: in batches, then one by one whatever a batch
    /// refused, going on past a refusal. `Err` names every order neither
    /// cancelled nor gone once `deadline` cuts the cancels off.
    pub(crate) async fn cancel_orders(
        &self,
        orders: &[Value],
        deadline: Instant,
    ) -> Result<(), String> {
        let mut left = Vec::from(orders);
        let mut errors = Vec::new();
        let cancels = async {
            for chunk in orders.chunks(CANCEL_BATCH) {
                let batch = async || self.post("/api/v3/trade/cancel-batch", json!(chunk)).await;
                let lines = with_backoff(deadline, false, batch).await.and_then(rows);
                let lines = lines.unwrap_or_else(|error| {
                    eprintln!("{}; cancelling one by one", error.text);
                    Vec::new()
                });
                for line in lines.iter().filter(|line| is_gone(line)) {
                    let is = |order: &Value, id| order.get(id).is_some_and(|of| *of == line[id]);
                    left.retain(|order| !is(order, "orderId") && !is(order, "clientOid"));
                }
            }
            let mut at = 0;
            while let Some(order) = left.get(at) {
                let single = async || self.post("/api/v3/trade/cancel-order", order.clone()).await;
                match if_any(with_backoff(deadline, false, single).await) {
                    Ok(_) => drop(left.remove(at)),
                    Err(error) => {
                        errors.push(error.text);
                        at += 1;
                    }
                }
            }
        };
        if timeout_at(deadline, cancels).await.is_err() {
            errors.push("cut off at the deadline".to_owned());
        }
        if left.is_empty() {
            return Ok(());
        }
        let (count, of) = (left.len(), orders.len());
        let (left, errors) = (json!(left), errors.join("; "));
        let text = format!("could not cancel {count} of {of} orders: {left} ({errors})");
        Err(text)
    }

    /// Cancel every order on `symbol`; the lines of those refused. With none
    /// resting Bitget answers "does not exist": none to cancel.
    pub(crate) async fn cancel_symbol_orders(&self, symbol: &str) -> Result<Vec<Value>, RestError> {
        let body = json!({"category": CATEGORY, "symbol": symbol});
        let data = if_any(self.post("/api/v3/trade/cancel-symbol-order", body).await)?;
        let mut lines = rows(data)?;
        lines.retain(|line| !is_gone(line));
        Ok(lines)
    }

    pub(super) async fn read_order(&self, client_oid: &str) -> OrderRead {
        let path = format!("/api/v3/trade/order-info?clientOid={client_oid}");
        let info = if_any(self.get(&path).await)?;
        match scalar(&info, "orderId") {
            Some(order_id) => Ok((Some(info), self.fills(&order_id).await?)),
            None => Ok(((!info.is_null()).then_some(info), Vec::new())),
        }
    }

    /// Every fill of `order_id`. Rows naming another order are dropped, so a
    /// filter Bitget ignored cannot book them here.
    pub(crate) async fn fills(&self, order_id: &str) -> Result<Vec<Value>, String> {
        let path = format!("/api/v3/trade/fills?category={CATEGORY}&orderId={order_id}");
        let mut fills = if_any(self.list(&path).await)?;
        fills.retain(|row| scalar(row, "orderId").is_none_or(|id| id == order_id));
        Ok(fills)
    }

    /// The signed sizes of `symbol`'s position as Bitget lists its sides, none
    /// when flat. A row without its `symbol`, `total`, or a `posSide` of
    /// `long` or `short` is an error, never flat, and so is hedge mode.
    pub(crate) async fn position_sizes(&self, symbol: &str) -> Result<Vec<String>, RestError> {
        let path = format!("/api/v3/position/current-position?category={CATEGORY}&symbol={symbol}");
        let mut sizes = Vec::new();
        for row in rows(self.get(&path).await?)? {
            let bad = |what| invalid(format!("Bitget position row has no {what}: {row}"));
            if scalar(&row, "symbol").ok_or_else(|| bad("symbol"))? != symbol {
                continue;
            }
            let mode = scalar(&row, "holdMode").unwrap_or_default();
            if mode.eq_ignore_ascii_case("hedge_mode") {
                return Err(bad("one-way mode, but hedge mode"));
            }
            let total = scalar(&row, "total").ok_or_else(|| bad("total"))?;
            let size = total.trim().trim_start_matches('-');
            let side = scalar(&row, "posSide").unwrap_or_default();
            sizes.push(match side.to_ascii_lowercase().as_str() {
                "long" => size.to_owned(),
                "short" => format!("-{size}"),
                _ => return Err(bad("posSide of long or short")),
            });
        }
        Ok(sizes)
    }

    pub(crate) async fn position_steps(&self, units: &OrderUnits) -> Result<i128, String> {
        let sizes = self.position_sizes(&units.symbol).await?;
        let steps = sizes.iter().map(|size| units.parse_signed_steps(size));
        let steps: Result<i128, String> = steps.sum();
        steps.map_err(|error| format!("Bitget position {sizes:?}: {error}"))
    }

    /// Arm (`secs > 0`) or disarm (`0`) the account-wide dead-man switch.
    pub(super) async fn countdown_cancel_all(&self, secs: u64) -> Result<(), RestError> {
        let body = json!({"countdown": secs.to_string()});
        let path = "/api/v3/trade/countdown-cancel-all";
        self.post(path, body).await.map(drop)
    }
}

pub(super) struct RestingBitgetOrders<'a>(
    pub(super) &'a tokio::runtime::Runtime,
    pub(super) &'a BitgetRest,
    pub(super) &'a str,
);

impl RestingAtStartup for RestingBitgetOrders<'_> {
    type Order = Value;

    fn resting_orders(&mut self) -> Result<RestingOrders<Value>, ExecutionError> {
        let scanned = self.0.block_on(self.1.scan_open_orders(self.2));
        let (own, foreign) = scanned.map_err(ExecutionError::new)?;
        let foreign = foreign.map(ExecutionError::new);
        Ok(RestingOrders::with_other_market(own, foreign))
    }

    fn cancel(&mut self, orders: &[Value]) -> Result<(), ExecutionError> {
        let deadline = Instant::now() + STARTUP_CANCEL_DEADLINE;
        let cancelled = self.0.block_on(self.1.cancel_orders(orders, deadline));
        cancelled.map_err(ExecutionError::new)
    }
}
