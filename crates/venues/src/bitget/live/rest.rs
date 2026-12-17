//! The signed Bitget UTA v3 REST client order entry uses for startup checks,
//! the watchdog's reads, recovery, and sweeps. One persistent `reqwest`
//! client is kept per session.
//!
//! Every answer is `{code, msg, requestTime, data}` with `code` `"00000"` on
//! success. A cancel of several orders answers order by order, so each line's
//! own code is read, never the envelope's alone. Lists (`unfilled-orders`,
//! `fills`) are read page by page with their `cursor` until it runs out (a
//! short page does not end the list; an empty one does), and a list longer
//! than [`MAX_PAGES`] pages is an error, never silently cut short.

use super::super::orders::{
    CodeKind, FillRow, Loose, OrderRow, QueryKind, QueryRequest, RestOutcome, code_kind,
};
use super::super::signing::{BitgetCredentials, rest_timestamp_now};
use super::super::units::OrderUnits;
use super::super::{Category, InstrumentInfo, InstrumentsResponse};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders};
use monte_execution::{ExecutionError, FatalKind};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

/// Bounds each REST call.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// Bounds startup's cancel of the contract's resting orders: a `cancel-batch`
/// may hang for its whole [`REQUEST_TIMEOUT`], and the cancels one by one
/// that follow it still need time of their own.
const STARTUP_CANCEL_DEADLINE: Duration = Duration::from_secs(30);
const _: () = assert!(STARTUP_CANCEL_DEADLINE.as_secs() >= 2 * REQUEST_TIMEOUT.as_secs());
/// Bitget lists at most 100 rows a page.
const PAGE_LIMIT: usize = 100;
const MAX_PAGES: usize = 50;
/// Rows a REST `cancel-batch` names at most.
const CANCEL_BATCH: usize = 20;
const REST_CATEGORY: &str = "USDT-FUTURES";
const FIRST_BACKOFF: Duration = Duration::from_millis(250);
const LAST_BACKOFF: Duration = Duration::from_secs(2);

/// Why a REST call failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RestError {
    RateLimited(String),
    /// Bitget's "order does not exist".
    NotFound(String),
    Refused {
        code: String,
        msg: String,
    },
    Transport(String),
    /// An answer that breaks its contract (a field missing, a list longer
    /// than this client reads): never taken as an empty or partial answer.
    Invalid(String),
}

impl fmt::Display for RestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RateLimited(text)
            | Self::NotFound(text)
            | Self::Transport(text)
            | Self::Invalid(text) => f.write_str(text),
            Self::Refused { code, msg } => write!(f, "Bitget refused ({code}): {msg}"),
        }
    }
}

impl From<RestError> for String {
    fn from(error: RestError) -> Self {
        error.to_string()
    }
}

/// An order Bitget lists as open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OpenOrder {
    pub(crate) category: String,
    pub(crate) symbol: String,
    pub(crate) order_id: String,
    pub(crate) client_oid: String,
}

/// One order's line in the answer to a cancel of several.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CancelLine {
    Taken,
    /// Already gone.
    Gone,
    Refused {
        order_id: String,
        client_oid: String,
        code: String,
        msg: String,
    },
}

/// What a watchdog read returned, for the session to apply.
pub(crate) enum QueryDone {
    Info {
        client_oid: String,
        outcome: RestOutcome<OrderRow<'static>>,
    },
    Fills {
        client_oid: String,
        outcome: RestOutcome<Vec<FillRow<'static>>>,
    },
}

/// A Bitget account's settings (`GET /api/v3/account/settings`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BitgetAccountSettings {
    pub uid: String,
    pub account_mode: String,
    pub hold_mode: String,
    pub symbols: Vec<BitgetSymbolConfig>,
}

/// One symbol's margin mode and leverage in [`BitgetAccountSettings`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BitgetSymbolConfig {
    pub category: String,
    pub symbol: String,
    pub margin_mode: String,
    pub leverage: Option<String>,
}

impl BitgetAccountSettings {
    pub fn symbol(&self, symbol: &str) -> Option<&BitgetSymbolConfig> {
        self.symbols.iter().find(|config| {
            config.symbol == symbol && config.category.eq_ignore_ascii_case(REST_CATEGORY)
        })
    }
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow, default)]
    code: Loose<'a>,
    #[serde(borrow, default)]
    msg: Loose<'a>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SettingsData<'a> {
    #[serde(borrow, default)]
    uid: Loose<'a>,
    #[serde(borrow, default)]
    account_mode: Loose<'a>,
    #[serde(borrow, default)]
    hold_mode: Loose<'a>,
    #[serde(borrow, default)]
    symbol_config_list: Option<Vec<SymbolConfigRow<'a>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SymbolConfigRow<'a> {
    #[serde(borrow, default)]
    category: Loose<'a>,
    #[serde(borrow, default)]
    symbol: Loose<'a>,
    #[serde(borrow, default)]
    margin_mode: Loose<'a>,
    #[serde(borrow, default)]
    leverage: Loose<'a>,
}

#[derive(Deserialize)]
struct OrderPage<'a> {
    #[serde(borrow, default)]
    list: Option<Vec<OrderRow<'a>>>,
    #[serde(borrow, default)]
    cursor: Loose<'a>,
}

#[derive(Deserialize)]
struct FillPage<'a> {
    #[serde(borrow, default)]
    list: Option<Vec<FillRow<'a>>>,
    #[serde(borrow, default)]
    cursor: Loose<'a>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionRow<'a> {
    #[serde(borrow, default)]
    symbol: Loose<'a>,
    #[serde(borrow, default)]
    pos_side: Loose<'a>,
    #[serde(borrow, default)]
    hold_mode: Loose<'a>,
    #[serde(borrow, default)]
    total: Loose<'a>,
}

#[derive(Deserialize)]
struct PositionPage<'a> {
    #[serde(borrow, default)]
    list: Option<Vec<PositionRow<'a>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelLineRow<'a> {
    #[serde(borrow, default)]
    order_id: Loose<'a>,
    #[serde(borrow, default)]
    client_oid: Loose<'a>,
    #[serde(borrow, default)]
    code: Loose<'a>,
    #[serde(borrow, default)]
    msg: Loose<'a>,
}

#[derive(Deserialize)]
struct CancelLinePage<'a> {
    #[serde(borrow, default)]
    list: Option<Vec<CancelLineRow<'a>>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OrderRef<'a> {
    category: &'static str,
    symbol: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    order_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_oid: Option<&'a str>,
}

#[derive(Serialize)]
struct SymbolBody<'a> {
    category: &'static str,
    symbol: &'a str,
}

#[derive(Serialize)]
struct CountdownBody {
    countdown: String,
}

#[derive(Serialize)]
struct LeverageBody<'a> {
    category: &'static str,
    symbol: &'a str,
    leverage: String,
}

/// Which failures [`with_backoff`] tries again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Retry {
    /// Rate limits only.
    RateLimits,
    /// Rate limits, transport failures, and answers whose code leaves the
    /// outcome unknown (a timeout or an internal error on Bitget's side, in
    /// a JSON body whatever the HTTP status): for calls that do the same
    /// whether they ran once or twice. A refusal (a permission or a
    /// parameter) is never tried again.
    Transient,
}

impl Retry {
    fn tries_again(self, error: &RestError) -> bool {
        match error {
            RestError::RateLimited(_) => true,
            RestError::Transport(_) => self == Self::Transient,
            RestError::Refused { code, .. } => {
                self == Self::Transient && code_kind(code) == CodeKind::Unknown
            }
            RestError::NotFound(_) | RestError::Invalid(_) => false,
        }
    }
}

/// Retry `attempt` while it fails in a way `retry` names, backing off, until
/// a retry would start after `deadline`; then its last error.
pub(crate) async fn with_backoff<T>(
    deadline: Instant,
    what: &str,
    retry: Retry,
    mut attempt: impl AsyncFnMut() -> Result<T, RestError>,
) -> Result<T, RestError> {
    let mut delay = FIRST_BACKOFF;
    loop {
        let result = attempt().await;
        let again = result.as_ref().is_err_and(|error| retry.tries_again(error));
        if !again || Instant::now() + delay >= deadline {
            return result;
        }
        if let Err(error) = &result {
            eprintln!("Bitget {what} failed ({error}); retrying in {delay:?}");
        }
        sleep(delay).await;
        delay = (delay * 2).min(LAST_BACKOFF);
    }
}

/// One side of a contract's position, as Bitget lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PositionSide {
    pub(crate) long: bool,
    /// The unsigned size in base units, as Bitget wrote it.
    pub(crate) size: String,
}

/// The sides of `symbol`'s position in a `current-position` answer: none
/// when flat (`list: null` or `[]`); rows of other contracts are skipped. A
/// row without its `symbol`, `total`, or a `posSide` of `long`/`short` is an
/// error, never a flat position, and so is a position in hedge mode.
pub(crate) fn position_sides(body: &str, symbol: &str) -> Result<Vec<PositionSide>, RestError> {
    let what = "current position";
    let invalid = |problem: String| RestError::Invalid(format!("Bitget {what} {problem}"));
    let page: Option<PositionPage<'_>> = BitgetRest::data(body, what)?;
    let mut sizes = Vec::new();
    for row in page.and_then(|page| page.list).unwrap_or_default() {
        match row.symbol.as_str() {
            Some(listed) if listed == symbol => {}
            Some(_) => continue,
            None => return Err(invalid("row has no symbol".to_owned())),
        }
        if row
            .hold_mode
            .as_str()
            .is_some_and(|mode| mode.eq_ignore_ascii_case("hedge_mode"))
        {
            return Err(RestError::Refused {
                code: String::new(),
                msg: "the position is in hedge mode; one-way mode is required".to_owned(),
            });
        }
        let Some(total) = row.total.as_str() else {
            return Err(invalid(format!("row of {symbol} has no total")));
        };
        let side = row.pos_side.as_str().map(str::to_ascii_lowercase);
        let long = match side.as_deref() {
            Some("long") => true,
            Some("short") => false,
            other => {
                return Err(invalid(format!(
                    "row of {symbol} has posSide {other:?}, not long or short"
                )));
            }
        };
        sizes.push(PositionSide {
            long,
            size: total.trim().trim_start_matches('-').to_owned(),
        });
    }
    Ok(sizes)
}

/// `call`, given up once `deadline` passes with it still unanswered.
async fn by_deadline<T>(
    deadline: Instant,
    what: &str,
    call: impl Future<Output = Result<T, RestError>>,
) -> Result<T, RestError> {
    timeout_at(deadline, call).await.unwrap_or_else(|_| {
        Err(RestError::Transport(format!(
            "Bitget {what} unanswered at the deadline"
        )))
    })
}

/// The cursor of the next page, or `None` once the list is read: Bitget
/// returned no rows, no cursor, or the cursor it was asked with.
fn next_cursor(rows: usize, next: Option<&str>, asked: Option<&str>) -> Option<String> {
    let next = next.map(str::trim).filter(|next| !next.is_empty())?;
    (rows > 0 && Some(next) != asked).then(|| next.to_owned())
}

fn too_many_pages(what: &str) -> String {
    format!("Bitget {what} lists more than {MAX_PAGES} pages; refusing a partial list")
}

fn line_of(row: &CancelLineRow<'_>) -> CancelLine {
    match row.code.as_str() {
        None | Some("0" | "00000") => CancelLine::Taken,
        Some(code) if code_kind(code) == CodeKind::NotFound => CancelLine::Gone,
        Some(code) => CancelLine::Refused {
            order_id: row.order_id.as_str().unwrap_or("").to_owned(),
            client_oid: row.client_oid.as_str().unwrap_or("").to_owned(),
            code: code.to_owned(),
            msg: row.msg.as_str().unwrap_or("").to_owned(),
        },
    }
}

/// Authenticated Bitget REST client.
#[derive(Clone)]
pub(crate) struct BitgetRest {
    http: reqwest::Client,
    base_url: Arc<str>,
    credentials: Arc<BitgetCredentials>,
}

impl BitgetRest {
    pub(crate) fn new(base_url: &str, credentials: BitgetCredentials) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| format!("cannot build the Bitget HTTP client: {error}"))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').into(),
            credentials: Arc::new(credentials),
        })
    }

    /// Send a request and return its body once Bitget's `code` is `00000`.
    async fn send(
        &self,
        post: bool,
        path: &str,
        body: Option<String>,
        what: &str,
    ) -> Result<String, RestError> {
        let url = format!("{}{path}", self.base_url);
        let body = body.unwrap_or_default();
        let timestamp = rest_timestamp_now();
        let method = if post { "POST" } else { "GET" };
        let headers = self
            .credentials
            .rest_headers(&timestamp, method, path, &body);
        let mut request = if post {
            self.http
                .post(&url)
                .header("Content-Type", "application/json")
                .body(body)
        } else {
            self.http.get(&url)
        };
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = request.send().await.map_err(|error| {
            RestError::Transport(format!("Bitget {what}: {}", error.without_url()))
        })?;
        let status = response.status();
        let text = response.text().await.map_err(|error| {
            RestError::Transport(format!("Bitget {what}: {}", error.without_url()))
        })?;
        let envelope: Option<Envelope<'_>> = serde_json::from_str(&text).ok();
        let code = envelope
            .as_ref()
            .and_then(|envelope| envelope.code.as_str())
            .unwrap_or("")
            .to_owned();
        let msg = envelope
            .as_ref()
            .and_then(|envelope| envelope.msg.as_str())
            .unwrap_or("")
            .to_owned();
        if status.as_u16() == 429 || code_kind(&code) == CodeKind::RateLimited {
            return Err(RestError::RateLimited(format!(
                "Bitget {what} rate-limited ({code}): {msg}"
            )));
        }
        if code == "00000" && status.is_success() {
            return Ok(text);
        }
        if code_kind(&code) == CodeKind::NotFound {
            return Err(RestError::NotFound(format!(
                "Bitget {what} ({code}): {msg}"
            )));
        }
        if envelope.is_none() || code.is_empty() {
            return Err(RestError::Transport(format!(
                "Bitget {what} HTTP {status}: {text}"
            )));
        }
        Err(RestError::Refused {
            code,
            msg: format!("{what}: {msg}"),
        })
    }

    async fn get(&self, path: &str, what: &str) -> Result<String, RestError> {
        self.send(false, path, None, what).await
    }

    async fn post<B: Serialize>(
        &self,
        path: &str,
        body: &B,
        what: &str,
    ) -> Result<String, RestError> {
        let body = serde_json::to_string(body)
            .map_err(|error| RestError::Transport(format!("Bitget {what}: {error}")))?;
        self.send(true, path, Some(body), what).await
    }

    fn data<'a, T: Deserialize<'a>>(body: &'a str, what: &str) -> Result<Option<T>, RestError> {
        let envelope: Envelope<'a> = serde_json::from_str(body).map_err(|error| {
            RestError::Transport(format!("Bitget {what} unreadable ({error}): {body}"))
        })?;
        let Some(data) = envelope.data else {
            return Ok(None);
        };
        serde_json::from_str(data.get()).map(Some).map_err(|error| {
            RestError::Transport(format!("Bitget {what} unreadable ({error}): {body}"))
        })
    }

    pub(crate) async fn account_settings(&self) -> Result<BitgetAccountSettings, RestError> {
        let what = "account settings";
        let body = self.get("/api/v3/account/settings", what).await?;
        let data: SettingsData<'_> = Self::data(&body, what)?
            .ok_or_else(|| RestError::Transport(format!("Bitget {what} has no data")))?;
        let text = |loose: &Loose<'_>| loose.as_str().unwrap_or("").to_owned();
        Ok(BitgetAccountSettings {
            uid: text(&data.uid),
            account_mode: text(&data.account_mode),
            hold_mode: text(&data.hold_mode),
            symbols: data
                .symbol_config_list
                .unwrap_or_default()
                .iter()
                .map(|row| BitgetSymbolConfig {
                    category: text(&row.category),
                    symbol: text(&row.symbol),
                    margin_mode: text(&row.margin_mode),
                    leverage: row.leverage.as_str().map(str::to_owned),
                })
                .collect(),
        })
    }

    /// The public instrument listing of `category`.
    pub(crate) async fn instruments(
        &self,
        category: Category,
    ) -> Result<Vec<InstrumentInfo>, RestError> {
        let url = format!(
            "{}/api/v3/market/instruments?category={}",
            self.base_url,
            category.rest_category()
        );
        let text = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|error| {
                RestError::Transport(format!("Bitget instruments: {}", error.without_url()))
            })?
            .text()
            .await
            .map_err(|error| {
                RestError::Transport(format!("Bitget instruments: {}", error.without_url()))
            })?;
        let response: InstrumentsResponse = serde_json::from_str(&text).map_err(|error| {
            RestError::Transport(format!("Bitget instruments unreadable ({error})"))
        })?;
        if response.code != "00000" {
            return Err(RestError::Refused {
                code: response.code,
                msg: response.msg,
            });
        }
        Ok(response.data)
    }

    /// Every order Bitget lists as open in `category` (`USDT-FUTURES` or
    /// `SPOT`), optionally on one symbol, read to the last page.
    pub(crate) async fn unfilled_orders(
        &self,
        category: &str,
        symbol: Option<&str>,
    ) -> Result<Vec<OpenOrder>, RestError> {
        let what = "unfilled orders";
        let mut open = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut path =
                format!("/api/v3/trade/unfilled-orders?category={category}&limit={PAGE_LIMIT}");
            if let Some(symbol) = symbol {
                path.push_str(&format!("&symbol={symbol}"));
            }
            if let Some(cursor) = &cursor {
                path.push_str(&format!("&cursor={cursor}"));
            }
            let body = self.get(&path, what).await?;
            let page: Option<OrderPage<'_>> = Self::data(&body, what)?;
            let Some(page) = page else {
                return Ok(open);
            };
            let rows = page.list.unwrap_or_default();
            open.extend(rows.iter().map(|row| OpenOrder {
                category: row.category.as_str().unwrap_or(category).to_owned(),
                symbol: row.symbol.as_str().unwrap_or("").to_owned(),
                order_id: row.order_id.as_str().unwrap_or("").to_owned(),
                client_oid: row.client_oid.as_str().unwrap_or("").to_owned(),
            }));
            cursor = match next_cursor(rows.len(), page.cursor.as_str(), cursor.as_deref()) {
                Some(next) => Some(next),
                None => return Ok(open),
            };
        }
        Err(RestError::Invalid(too_many_pages(what)))
    }

    /// Read-only: the account's open orders on `symbol`, and one order it
    /// rests on any other market (another perpetual, or spot), read to the
    /// last page of both categories.
    pub(crate) async fn scan_open_orders(
        &self,
        symbol: &str,
    ) -> Result<(Vec<OpenOrder>, Option<OpenOrder>), RestError> {
        let futures = self.unfilled_orders(REST_CATEGORY, None).await?;
        let spot = self.unfilled_orders("SPOT", None).await?;
        let (own, other): (Vec<_>, Vec<_>) = futures
            .into_iter()
            .partition(|order| order.symbol == symbol);
        let foreign = other.into_iter().chain(spot).next();
        Ok((own, foreign))
    }

    /// `POST /api/v3/trade/cancel-batch`, 20 orders a request, each named by
    /// `orderId` where known and `clientOid` otherwise.
    pub(crate) async fn cancel_batch(
        &self,
        symbol: &str,
        orders: &[OpenOrder],
    ) -> Result<Vec<CancelLine>, RestError> {
        let what = "cancel-batch";
        let mut lines = Vec::new();
        for chunk in orders.chunks(CANCEL_BATCH) {
            let body: Vec<OrderRef<'_>> =
                chunk.iter().map(|order| order_ref(symbol, order)).collect();
            let text = self.post("/api/v3/trade/cancel-batch", &body, what).await?;
            let rows: Vec<CancelLineRow<'_>> = Self::lines(&text, what)?;
            for order in chunk {
                let line = rows.iter().find(|row| {
                    (!order.order_id.is_empty()
                        && row.order_id.as_str() == Some(order.order_id.as_str()))
                        || (!order.client_oid.is_empty()
                            && row.client_oid.as_str() == Some(order.client_oid.as_str()))
                });
                lines.push(match line {
                    Some(row) => line_of(row),
                    None => CancelLine::Refused {
                        order_id: order.order_id.clone(),
                        client_oid: order.client_oid.clone(),
                        code: String::new(),
                        msg: "no line in the answer".to_owned(),
                    },
                });
            }
        }
        Ok(lines)
    }

    fn lines<'a>(body: &'a str, what: &str) -> Result<Vec<CancelLineRow<'a>>, RestError> {
        let envelope: Envelope<'a> = serde_json::from_str(body)
            .map_err(|error| RestError::Transport(format!("Bitget {what} unreadable ({error})")))?;
        let Some(data) = envelope.data else {
            return Ok(Vec::new());
        };
        let raw = data.get().trim_start();
        let parsed = if raw.starts_with('[') {
            serde_json::from_str::<Vec<CancelLineRow<'a>>>(data.get())
        } else {
            serde_json::from_str::<CancelLinePage<'a>>(data.get())
                .map(|page| page.list.unwrap_or_default())
        };
        parsed.map_err(|error| RestError::Transport(format!("Bitget {what} unreadable ({error})")))
    }

    /// `POST /api/v3/trade/cancel-order` of one order.
    pub(crate) async fn cancel_order(
        &self,
        symbol: &str,
        order: &OpenOrder,
    ) -> Result<CancelLine, RestError> {
        match self
            .post(
                "/api/v3/trade/cancel-order",
                &order_ref(symbol, order),
                "cancel-order",
            )
            .await
        {
            Ok(_) => Ok(CancelLine::Taken),
            Err(RestError::NotFound(_)) => Ok(CancelLine::Gone),
            Err(error) => Err(error),
        }
    }

    /// `POST /api/v3/trade/cancel-symbol-order`: one line an order, each
    /// naming only its `orderId` and `clientOid`. With no order resting on
    /// `symbol`, Bitget answers `25204` rather than an empty list: none to
    /// cancel, as a single cancel's `NotFound` is an order already gone.
    pub(crate) async fn cancel_symbol_order(
        &self,
        symbol: &str,
    ) -> Result<Vec<CancelLine>, RestError> {
        let what = "cancel-symbol-order";
        let body = SymbolBody {
            category: REST_CATEGORY,
            symbol,
        };
        let text = match self
            .post("/api/v3/trade/cancel-symbol-order", &body, what)
            .await
        {
            Ok(text) => text,
            Err(RestError::NotFound(_)) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        Ok(Self::lines(&text, what)?.iter().map(line_of).collect())
    }

    /// Cancel `orders` over REST: in batches, then one by one whatever a
    /// batch refused, every one of them even after a refusal. `Ok` once every
    /// order's cancel was taken or it was gone; otherwise every failure.
    /// Nothing runs past `deadline`: a request still unanswered then is given
    /// up, and the orders not yet tried count as failures.
    pub(crate) async fn cancel_orders(
        &self,
        symbol: &str,
        orders: &[OpenOrder],
        deadline: Instant,
    ) -> Result<(), String> {
        let batch = with_backoff(deadline, "cancel-batch", Retry::RateLimits, async || {
            self.cancel_batch(symbol, orders).await
        });
        let lines = by_deadline(deadline, "cancel-batch", batch)
            .await
            .unwrap_or_else(|error| {
                eprintln!("Bitget cancel-batch failed ({error}); cancelling one by one");
                vec![
                    CancelLine::Refused {
                        order_id: String::new(),
                        client_oid: String::new(),
                        code: String::new(),
                        msg: String::new()
                    };
                    orders.len()
                ]
            });
        let mut failures = Vec::new();
        let mut untried = 0;
        for (order, line) in orders.iter().zip(lines) {
            if !matches!(line, CancelLine::Refused { .. }) {
                continue;
            }
            if Instant::now() >= deadline {
                untried += 1;
                failures.push(format!("{order:?} not tried: the deadline passed"));
                continue;
            }
            let single = with_backoff(deadline, "cancel-order", Retry::RateLimits, async || {
                self.cancel_order(symbol, order).await
            });
            match by_deadline(deadline, "cancel-order", single).await {
                Ok(CancelLine::Refused { code, msg, .. })
                | Err(RestError::Refused { code, msg }) => {
                    failures.push(format!("{order:?} refused ({code}): {msg}"));
                }
                Ok(_) => {}
                Err(error) => failures.push(format!("{order:?} failed: {error}")),
            }
        }
        if untried > 0 {
            eprintln!("Bitget cancel deadline passed with {untried} orders not tried");
        }
        if failures.is_empty() {
            return Ok(());
        }
        Err(format!(
            "Bitget could not cancel {} of {} orders: {}",
            failures.len(),
            orders.len(),
            failures.join("; ")
        ))
    }

    pub(crate) async fn order_info(&self, client_oid: &str) -> RestOutcome<OrderRow<'static>> {
        let what = "order-info";
        let path = format!("/api/v3/trade/order-info?clientOid={client_oid}");
        let body = match self.get(&path, what).await {
            Ok(body) => body,
            Err(RestError::NotFound(_)) => return RestOutcome::NotFound,
            Err(error) => return RestOutcome::Failed(error.to_string()),
        };
        match Self::data::<OrderRow<'_>>(&body, what) {
            Ok(Some(row)) => RestOutcome::Found(row.into_owned()),
            Ok(None) => RestOutcome::NotFound,
            Err(error) => RestOutcome::Failed(error.to_string()),
        }
    }

    /// Every fill of `order_id`, read to the last page. Rows naming another
    /// order are dropped (those are read with their own order), so a filter
    /// Bitget ignored cannot book them here; a row naming no order is kept
    /// for the order state to check.
    pub(crate) async fn fills(&self, order_id: &str) -> RestOutcome<Vec<FillRow<'static>>> {
        let what = "fills";
        let mut fills = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut path = format!(
                "/api/v3/trade/fills?category={REST_CATEGORY}&orderId={order_id}&limit={PAGE_LIMIT}"
            );
            if let Some(cursor) = &cursor {
                path.push_str(&format!("&cursor={cursor}"));
            }
            let body = match self.get(&path, what).await {
                Ok(body) => body,
                Err(RestError::NotFound(_)) => return RestOutcome::Found(fills),
                Err(error) => return RestOutcome::Failed(error.to_string()),
            };
            let page = match Self::data::<FillPage<'_>>(&body, what) {
                Ok(Some(page)) => page,
                Ok(None) => return RestOutcome::Found(fills),
                Err(error) => return RestOutcome::Failed(error.to_string()),
            };
            let rows = page.list.unwrap_or_default();
            let count = rows.len();
            fills.extend(
                rows.into_iter()
                    .filter(|row| row.order_id.as_str().is_none_or(|id| id == order_id))
                    .map(FillRow::into_owned),
            );
            cursor = match next_cursor(count, page.cursor.as_str(), cursor.as_deref()) {
                Some(next) => Some(next),
                None => return RestOutcome::Found(fills),
            };
        }
        RestOutcome::Failed(too_many_pages(what))
    }

    /// The account's signed position on the contract in size steps; Bitget
    /// lists none (`list: null` or `[]`) when flat. A row without its
    /// `symbol`, `total`, or a `posSide` of `long`/`short` is an error, never
    /// a flat position.
    pub(crate) async fn position_steps(&self, units: &OrderUnits) -> Result<i128, RestError> {
        let what = "current position";
        let path = format!(
            "/api/v3/position/current-position?category={REST_CATEGORY}&symbol={}",
            units.symbol()
        );
        let body = self.get(&path, what).await?;
        let mut steps: i128 = 0;
        for side in position_sides(&body, units.symbol())? {
            let size = units.parse_signed_steps(&side.size).map_err(|error| {
                RestError::Invalid(format!("Bitget {what} size {:?}: {error}", side.size))
            })?;
            steps += if side.long { size } else { -size };
        }
        Ok(steps)
    }

    /// Arm (`secs > 0`) or disarm (`0`) the account-wide dead-man switch.
    pub(crate) async fn countdown_cancel_all(&self, secs: u64) -> Result<(), RestError> {
        let body = CountdownBody {
            countdown: secs.to_string(),
        };
        self.post(
            "/api/v3/trade/countdown-cancel-all",
            &body,
            "countdown-cancel-all",
        )
        .await
        .map(|_| ())
    }

    pub(crate) async fn set_leverage(&self, symbol: &str, leverage: u32) -> Result<(), RestError> {
        let body = LeverageBody {
            category: REST_CATEGORY,
            symbol,
            leverage: leverage.to_string(),
        };
        self.post("/api/v3/account/set-leverage", &body, "set-leverage")
            .await
            .map(|_| ())
    }

    pub(crate) async fn run_query(&self, query: QueryRequest) -> QueryDone {
        match (query.kind, query.order_id) {
            (QueryKind::Fills, Some(order_id)) => QueryDone::Fills {
                outcome: self.fills(&order_id).await,
                client_oid: query.client_oid,
            },
            _ => QueryDone::Info {
                outcome: self.order_info(&query.client_oid).await,
                client_oid: query.client_oid,
            },
        }
    }
}

fn order_ref<'a>(symbol: &'a str, order: &'a OpenOrder) -> OrderRef<'a> {
    let order_id = Some(order.order_id.as_str()).filter(|id| !id.is_empty());
    OrderRef {
        category: REST_CATEGORY,
        symbol,
        client_oid: order_id
            .is_none()
            .then_some(order.client_oid.as_str())
            .filter(|id| !id.is_empty()),
        order_id,
    }
}

/// The startup cancel of orders already resting on the contract, through
/// [`crate::resting_at_startup`].
pub(crate) struct RestingBitgetOrders<'a> {
    pub(crate) runtime: &'a tokio::runtime::Runtime,
    pub(crate) rest: &'a BitgetRest,
    pub(crate) symbol: &'a str,
}

impl RestingAtStartup for RestingBitgetOrders<'_> {
    type Order = OpenOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<OpenOrder>, ExecutionError> {
        let (own, foreign) = self
            .runtime
            .block_on(self.rest.scan_open_orders(self.symbol))
            .map_err(|error| ExecutionError::new(error.to_string()))?;
        Ok(RestingOrders::with_other_market(
            own,
            foreign.map(|order| foreign_order_error(self.symbol, &order)),
        ))
    }

    fn cancel(&mut self, orders: &[OpenOrder]) -> Result<(), ExecutionError> {
        let deadline = Instant::now() + STARTUP_CANCEL_DEADLINE;
        self.runtime
            .block_on(self.rest.cancel_orders(self.symbol, orders, deadline))
            .map_err(ExecutionError::new)
    }
}

pub(crate) fn foreign_order_error(symbol: &str, order: &OpenOrder) -> ExecutionError {
    ExecutionError::fatal(
        FatalKind::ForeignOrder,
        format!(
            "Bitget account rests order {} ({}) on another market {} {} (configured {REST_CATEGORY} {symbol}); \
             one account trades one strategy",
            order.order_id, order.client_oid, order.category, order.symbol
        ),
    )
}
