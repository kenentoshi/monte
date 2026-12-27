//! Binance REST client for startup checks, resting order cleanup, balance /
//! position reads, listenKey lifecycle (USD-M Futures), and reconnect recovery.

use super::super::limiter::{BinanceLimiter, RateLimit, parse_rate_limits};
use super::super::orders::{RestOrderStatus, RestTrade};
use super::super::signing::BinanceSigner;
use super::super::units::OrderUnits;
use super::super::{
    Category, ExchangeInfo, MarketDefinition, exchange_info_url, parse_perp_position_amt,
    parse_spot_asset_total, resolve_trading_symbol,
};
use crate::worker::now_timestamp_ns;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;

pub(super) struct Rest {
    client: reqwest::Client,
    base_url: String,
    category: Category,
    symbol: String,
    signer: BinanceSigner,
    clock_offset_ms: AtomicI64,
    /// Told what every answer says about the rate limits, if the session has
    /// a live gate.
    limiter: Option<Rc<RefCell<BinanceLimiter>>>,
}

/// What `exchangeInfo` says of the market and the rate limits.
pub(super) struct MarketRules {
    pub(super) definition: MarketDefinition,
    pub(super) rate_limits: Vec<RateLimit>,
    /// A digest of the rules as Binance wrote them: it changes when they do.
    pub(super) version: u64,
}

/// Why the market's rules could not be read.
pub(super) enum RulesFetchError {
    /// Binance refused the read over its rate limit, which passes by itself.
    RateLimited(String),
    Other(String),
}

impl RulesFetchError {
    pub(super) fn message(&self) -> &str {
        match self {
            Self::RateLimited(message) | Self::Other(message) => message,
        }
    }

    fn into_message(self) -> String {
        match self {
            Self::RateLimited(message) | Self::Other(message) => message,
        }
    }

    /// The refusal of a GET answered with `status` and `body`.
    fn refused(message: String, status: u16, body: &str) -> Self {
        let code = serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|json| json["code"].as_i64());
        if matches!(status, 429 | 418) || matches!(code, Some(-1003 | -1015)) {
            Self::RateLimited(message)
        } else {
            Self::Other(message)
        }
    }
}

impl MarketRules {
    fn parse(text: &str, category: Category, symbol: &str) -> Result<Self, String> {
        let raw: Value =
            serde_json::from_str(text).map_err(|e| format!("Binance exchangeInfo JSON: {e}"))?;
        let rate_limits = parse_rate_limits(&raw)?;
        let listing = raw["symbols"]
            .as_array()
            .and_then(|symbols| symbols.iter().find(|entry| entry["symbol"] == symbol))
            .ok_or_else(|| format!("Binance lists no {} symbol {symbol}", category.as_str()))?;
        let digest = Sha256::new()
            .chain_update(listing.to_string())
            .chain_update(raw["rateLimits"].to_string())
            .finalize();
        let version = digest
            .iter()
            .take(8)
            .fold(0, |version, byte| version << 8 | u64::from(*byte));
        let info = ExchangeInfo {
            symbols: vec![
                serde_json::from_value(listing.clone())
                    .map_err(|e| format!("Binance exchangeInfo {symbol}: {e}"))?,
            ],
        };
        Ok(Self {
            definition: resolve_trading_symbol(&info, category, symbol)?,
            rate_limits,
            version,
        })
    }
}

impl Rest {
    pub(super) fn new(
        base_url: &str,
        category: Category,
        symbol: String,
        signer: BinanceSigner,
        limiter: Option<Rc<RefCell<BinanceLimiter>>>,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| format!("Binance HTTP client: {e}"))?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_owned(),
            category,
            symbol,
            signer,
            clock_offset_ms: AtomicI64::new(0),
            limiter,
        })
    }

    pub(super) fn category(&self) -> Category {
        self.category
    }

    pub(super) fn symbol(&self) -> &str {
        &self.symbol
    }

    fn local_now_ms() -> u64 {
        now_timestamp_ns() / 1_000_000
    }

    /// Current Unix timestamp in milliseconds adjusted by the synced Binance
    /// server-time offset so local clock skew does not trigger `-1021`.
    pub(super) fn adjusted_now_ms(&self) -> u64 {
        let offset = self.clock_offset_ms.load(Ordering::Relaxed);
        Self::local_now_ms().saturating_add_signed(offset)
    }

    /// Tell the rate limiter what an answer to a request sent at `sent_ms`
    /// says: how much of each limit is used, and any 429 or 418.
    fn observe(&self, resp: &reqwest::Response, sent_ms: u64) {
        let Some(limiter) = &self.limiter else {
            return;
        };
        let now_ms = self.adjusted_now_ms();
        let mut limiter = limiter.borrow_mut();
        for (name, value) in resp.headers() {
            if let Ok(value) = value.to_str() {
                limiter.observe_header(name.as_str(), value, sent_ms, now_ms);
            }
        }
        let status = resp.status().as_u16();
        if matches!(status, 429 | 418) {
            let retry_ms = resp
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok()?.trim().parse::<u64>().ok())
                .map(|secs| secs.saturating_mul(1_000));
            limiter.refused(status == 418, retry_ms, now_ms);
        }
    }

    /// Fetch Binance server time (`/api/v3/time` or `/fapi/v1/time`) and
    /// record the midpoint clock offset.
    pub(super) async fn sync_server_time(&self) -> Result<i64, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/time",
            Category::Perp => "/fapi/v1/time",
        };
        let url = format!("{}{path}", self.base_url);
        let sent_ms = self.adjusted_now_ms();
        let t0 = Self::local_now_ms();
        let resp = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("Binance {path}: {}", e.without_url()))?;
        let t1 = Self::local_now_ms();
        self.observe(&resp, sent_ms);
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Binance {path} body: {e}"))?;
        if !status.is_success() {
            return Err(format!("Binance {path} refused ({status}): {text}"));
        }
        let json: Value =
            serde_json::from_str(&text).map_err(|e| format!("Binance {path} JSON: {e}"))?;
        let server_ms = json["serverTime"]
            .as_u64()
            .ok_or_else(|| format!("Binance {path} missing serverTime: {json}"))?;
        let midpoint = t0 + (t1.saturating_sub(t0)) / 2;
        let offset = (server_ms as i128 - midpoint as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        self.clock_offset_ms.store(offset, Ordering::Relaxed);
        Ok(offset)
    }

    /// Fetch `exchangeInfo` and validate that `symbol` is listed and `TRADING`.
    pub(super) async fn fetch_definition(&self) -> Result<MarketDefinition, String> {
        let text = self.exchange_info().await?;
        let info: ExchangeInfo =
            serde_json::from_str(&text).map_err(|e| format!("Binance exchangeInfo JSON: {e}"))?;
        resolve_trading_symbol(&info, self.category, &self.symbol)
    }

    /// [`Self::fetch_definition`] with the rate limits. USD-M serves its whole
    /// listing, which takes long enough to parse to hold up the session, so
    /// another thread does it.
    pub(super) async fn fetch_rules(&self) -> Result<MarketRules, String> {
        self.fetch_rules_classified()
            .await
            .map_err(RulesFetchError::into_message)
    }

    /// [`Self::fetch_rules`], telling a rate limit from every other failure.
    pub(super) async fn fetch_rules_classified(&self) -> Result<MarketRules, RulesFetchError> {
        let url = exchange_info_url(&self.base_url, self.category, &self.symbol);
        let text = self.public_get_classified("exchangeInfo", &url).await?;
        let (category, symbol) = (self.category, self.symbol.clone());
        tokio::task::spawn_blocking(move || MarketRules::parse(&text, category, &symbol))
            .await
            .map_err(|e| RulesFetchError::Other(format!("Binance exchangeInfo parse: {e}")))?
            .map_err(RulesFetchError::Other)
    }

    async fn exchange_info(&self) -> Result<String, String> {
        let url = exchange_info_url(&self.base_url, self.category, &self.symbol);
        self.public_get("exchangeInfo", &url).await
    }

    /// GET a public endpoint, without the key or signature: Binance may refuse
    /// parameters an endpoint does not take.
    async fn public_get(&self, what: &str, url: &str) -> Result<String, String> {
        self.public_get_classified(what, url)
            .await
            .map_err(RulesFetchError::into_message)
    }

    async fn public_get_classified(
        &self,
        what: &str,
        url: &str,
    ) -> Result<String, RulesFetchError> {
        let sent_ms = self.adjusted_now_ms();
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| RulesFetchError::Other(format!("Binance {what}: {e}")))?;
        self.observe(&resp, sent_ms);
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| RulesFetchError::Other(format!("Binance {what} body: {e}")))?;
        if !status.is_success() {
            let message = format!("Binance {what} refused ({status}): {text}");
            return Err(RulesFetchError::refused(message, status.as_u16(), &text));
        }
        Ok(text)
    }

    /// USD-M Futures: restart the dead-man switch on `symbol`, which cancels
    /// every open order there once `countdown_ms` pass, or stop it with 0.
    pub(super) async fn countdown_cancel_all(&self, countdown_ms: u64) -> Result<(), String> {
        const PATH: &str = "/fapi/v1/countdownCancelAll";
        let params = [
            ("symbol", self.symbol.clone()),
            ("countdownTime", countdown_ms.to_string()),
        ];
        let json = self
            .signed_request(reqwest::Method::POST, PATH, &params)
            .await?;
        let echoed = match &json["countdownTime"] {
            Value::String(text) => text.parse().ok(),
            other => other.as_u64(),
        };
        if json["symbol"].as_str() != Some(self.symbol.as_str()) || echoed != Some(countdown_ms) {
            return Err(format!(
                "Binance {PATH} confirmed something else than {countdown_ms} ms on {}: {json}",
                self.symbol
            ));
        }
        Ok(())
    }

    /// USD-M Futures: the account's `(maker, taker)` commission on `symbol`,
    /// in basis points.
    pub(super) async fn commission_rate(&self) -> Result<(f64, f64), String> {
        let params = [("symbol", self.symbol.clone())];
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v1/commissionRate", &params)
            .await?;
        let bps = |field: &str| {
            json[field]
                .as_str()
                .and_then(|text| text.parse::<f64>().ok())
                .filter(|rate| rate.is_finite())
                .map(|rate| rate * 10_000.0)
                .ok_or_else(|| format!("Binance commissionRate has no {field}: {json}"))
        };
        Ok((bps("makerCommissionRate")?, bps("takerCommissionRate")?))
    }

    /// Whether the account is a portfolio-margin account, as the account API
    /// at `base_url` tells. An answer without the field is an error.
    pub(super) async fn is_portfolio_margin(&self, base_url: &str) -> Result<bool, String> {
        for (path, field) in [
            (
                "/sapi/v1/account/apiRestrictions",
                "enablePortfolioMarginTrading",
            ),
            ("/sapi/v1/account/info", "isPortfolioMarginRetailEnabled"),
        ] {
            // Another host, with rate limits of its own.
            let json = self
                .signed_send(base_url, false, reqwest::Method::GET, path, &[])
                .await
                .map_err(|(_, code, msg)| format!("Binance {path} failed ({code}): {msg}"))?;
            let unified = json[field]
                .as_bool()
                .ok_or_else(|| format!("Binance {path} has no {field}"))?;
            if unified {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// USD-M Futures: the price of `symbol` at the end of the minute holding
    /// `at_ms`, or the latest one while that minute lasts.
    pub(super) async fn minute_close(&self, symbol: &str, at_ms: u64) -> Result<f64, String> {
        let start_ms = at_ms / 60_000 * 60_000;
        let url = format!(
            "{}/fapi/v1/klines?symbol={symbol}&interval=1m&startTime={start_ms}&limit=1",
            self.base_url
        );
        let text = self.public_get("klines", &url).await?;
        let json: Value =
            serde_json::from_str(&text).map_err(|e| format!("Binance klines JSON: {e}"))?;
        json[0][4]
            .as_str()
            .filter(|_| json[0][0].as_u64() == Some(start_ms))
            .and_then(|text| text.parse::<f64>().ok())
            .filter(|price| price.is_finite() && *price > 0.0)
            .ok_or_else(|| format!("Binance has no {symbol} price for the minute at {start_ms}"))
    }

    /// Cancel one order by client order ID. An order Binance does not hold
    /// counts as cancelled.
    pub(super) async fn cancel_order(&self, cloid: &str) -> Result<(), String> {
        let path = match self.category {
            Category::Spot => "/api/v3/order",
            Category::Perp => "/fapi/v1/order",
        };
        let params = [
            ("symbol", self.symbol.clone()),
            ("origClientOrderId", cloid.to_owned()),
        ];
        match self
            .signed_request_raw(reqwest::Method::DELETE, path, &params)
            .await
        {
            Ok(_) | Err((_, -2011, _)) => Ok(()),
            Err((_, code, msg)) => Err(format!("Binance cancel failed ({code}): {msg}")),
        }
    }

    /// How many orders are open on `symbol`, whoever placed them.
    pub(super) async fn open_order_count(&self) -> Result<usize, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/openOrders",
        };
        let params = [("symbol", self.symbol.clone())];
        let json = self
            .signed_request(reqwest::Method::GET, path, &params)
            .await?;
        json.as_array()
            .map(Vec::len)
            .ok_or_else(|| format!("Binance openOrders is not an array: {json}"))
    }

    /// USD-M Futures: verify the account is in One-way position mode (`dualSidePosition == false`).
    pub(super) async fn check_perp_one_way_mode(&self) -> Result<(), String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v1/positionSide/dual", &[])
            .await?;
        let dual = json["dualSidePosition"]
            .as_bool()
            .ok_or_else(|| format!("Binance positionSide/dual missing dualSidePosition: {json}"))?;
        if dual {
            return Err(
                "Binance USD-M account is in Hedge mode (dualSidePosition=true); switch to \
                 One-way mode before trading"
                    .to_owned(),
            );
        }
        Ok(())
    }

    /// USD-M Futures: set initial leverage for `symbol`.
    pub(super) async fn set_perp_leverage(&self, leverage: u32) -> Result<(), String> {
        let params = [
            ("symbol", self.symbol.clone()),
            ("leverage", leverage.to_string()),
        ];
        self.signed_request(reqwest::Method::POST, "/fapi/v1/leverage", &params)
            .await?;
        Ok(())
    }

    /// All open orders on the account across ALL symbols: `(symbol, orderId)`.
    pub(super) async fn all_open_orders(&self) -> Result<Vec<(String, u64)>, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/openOrders",
        };
        let json = self.signed_request(reqwest::Method::GET, path, &[]).await?;
        let list = json
            .as_array()
            .ok_or_else(|| format!("Binance openOrders is not an array: {json}"))?;
        let mut out = Vec::with_capacity(list.len());
        for item in list {
            let sym = item["symbol"]
                .as_str()
                .ok_or_else(|| format!("Binance openOrders entry missing symbol: {item}"))?;
            let oid = item["orderId"]
                .as_u64()
                .ok_or_else(|| format!("Binance openOrders entry missing orderId: {item}"))?;
            out.push((sym.to_owned(), oid));
        }
        Ok(out)
    }

    /// Cancel all open orders on `self.symbol` over REST (`DELETE /api/v3/openOrders`
    /// on Spot, `DELETE /fapi/v1/allOpenOrders` on USD-M Perp).
    /// Treats `-2011` (no open orders on Spot) as success.
    pub(super) async fn cancel_all_open_orders(&self) -> Result<(), String> {
        match self.cancel_all_open_orders_raw().await {
            Ok(()) => Ok(()),
            Err((_, -2011, _)) => Ok(()),
            Err((_, code, msg)) => Err(format!("Binance cancel-all failed ({code}): {msg}")),
        }
    }

    /// Cancel all open orders on `self.symbol`, preserving `(http_status, code, msg)` on refusal.
    pub(super) async fn cancel_all_open_orders_raw(&self) -> Result<(), (Option<u16>, i64, String)> {
        let path = match self.category {
            Category::Spot => "/api/v3/openOrders",
            Category::Perp => "/fapi/v1/allOpenOrders",
        };
        let params = [("symbol", self.symbol.clone())];
        self.signed_request_raw(reqwest::Method::DELETE, path, &params)
            .await
            .map(|_| ())
    }

    /// USD-M Futures: read signed position for `symbol` in integer steps.
    pub(super) async fn read_perp_position(&self, units: &OrderUnits) -> Result<i128, String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/fapi/v2/account", &[])
            .await?;
        let amt = parse_perp_position_amt(&json, &self.symbol)?;
        units.signed_qty_from_str(amt)
    }

    /// Spot: read total (`free + locked`) balance of `base` asset.
    pub(super) async fn read_spot_base_balance(&self, base: &str) -> Result<f64, String> {
        let json = self
            .signed_request(reqwest::Method::GET, "/api/v3/account", &[])
            .await?;
        parse_spot_asset_total(&json, base)
    }

    /// Query one order by `origClientOrderId`. Returns `Ok(None)` if Binance
    /// reports `-2013` (Order does not exist).
    pub(super) async fn query_order(&self, cloid: &str) -> Result<Option<RestOrderStatus>, String> {
        let path = match self.category {
            Category::Spot => "/api/v3/order",
            Category::Perp => "/fapi/v1/order",
        };
        let params = [
            ("symbol", self.symbol.clone()),
            ("origClientOrderId", cloid.to_owned()),
        ];
        match self
            .signed_request_raw(reqwest::Method::GET, path, &params)
            .await
        {
            Ok(json) => {
                let order_id = json["orderId"]
                    .as_u64()
                    .ok_or_else(|| format!("Binance order query missing orderId: {json}"))?;
                let status = json["status"]
                    .as_str()
                    .ok_or_else(|| format!("Binance order query missing status: {json}"))?
                    .to_owned();
                let update_time_ms = json["updateTime"]
                    .as_u64()
                    .or_else(|| json["time"].as_u64());
                Ok(Some(RestOrderStatus {
                    order_id,
                    status,
                    update_time_ms,
                    orig_qty: json["origQty"].as_str().map(str::to_owned),
                }))
            }
            Err((_, -2013, _)) => Ok(None),
            Err((_, code, msg)) => Err(format!("Binance order query failed ({code}): {msg}")),
        }
    }

    /// Fetch account trades for `self.symbol`, paging forward with `fromId`
    /// (`limit=1000`) so sessions with more than 500 trades never miss fills.
    ///
    /// When `from_id` is `Some(id)`, starts at `fromId = id` (without
    /// `startTime`, which Binance rejects alongside `fromId`). Otherwise starts
    /// from `start_time_ms` (clamped inside Binance's 24 h Spot / 7 d USD-M
    /// query window) and switches to `fromId` for any subsequent pages.
    pub(super) async fn user_trades(
        &self,
        start_time_ms: u64,
        from_id: Option<u64>,
    ) -> Result<Vec<RestTrade>, String> {
        const PAGE_LIMIT: usize = 1000;
        const SPOT_MAX_WINDOW_MS: u64 = 23 * 3600 * 1000;
        const PERP_MAX_WINDOW_MS: u64 = 6 * 86_400 * 1000;

        let path = match self.category {
            Category::Spot => "/api/v3/myTrades",
            Category::Perp => "/fapi/v1/userTrades",
        };
        let max_window_ms = match self.category {
            Category::Spot => SPOT_MAX_WINDOW_MS,
            Category::Perp => PERP_MAX_WINDOW_MS,
        };
        let effective_start_ms =
            start_time_ms.max(self.adjusted_now_ms().saturating_sub(max_window_ms));

        let mut all_trades = Vec::new();
        let mut cursor_from_id = from_id;
        loop {
            let params = match cursor_from_id {
                Some(id) => vec![
                    ("symbol", self.symbol.clone()),
                    ("fromId", id.to_string()),
                    ("limit", PAGE_LIMIT.to_string()),
                ],
                None => vec![
                    ("symbol", self.symbol.clone()),
                    ("startTime", effective_start_ms.to_string()),
                    ("limit", PAGE_LIMIT.to_string()),
                ],
            };
            let json = self
                .signed_request(reqwest::Method::GET, path, &params)
                .await?;
            let list = json
                .as_array()
                .ok_or_else(|| format!("Binance trades response is not an array: {json}"))?;
            let mut max_id = None::<u64>;
            for item in list {
                let trade_id = item["id"]
                    .as_u64()
                    .ok_or_else(|| format!("Binance trade missing id: {item}"))?;
                let order_id = item["orderId"]
                    .as_u64()
                    .ok_or_else(|| format!("Binance trade missing orderId: {item}"))?;
                let price: f64 = item["price"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .map_err(|e| format!("Binance trade price: {e}"))?;
                let qty_str = item["qty"].as_str().unwrap_or("0").to_owned();
                let commission: f64 = item["commission"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(f64::NAN);
                let commission_asset = item["commissionAsset"].as_str().map(str::to_owned);
                let is_maker = item["isMaker"]
                    .as_bool()
                    .or_else(|| item["maker"].as_bool())
                    .unwrap_or(false);
                let time_ms = item["time"].as_u64().unwrap_or(0);
                max_id = Some(max_id.map_or(trade_id, |prev| prev.max(trade_id)));
                all_trades.push(RestTrade {
                    trade_id,
                    order_id,
                    price,
                    qty_str,
                    commission,
                    commission_asset,
                    is_maker,
                    time_ms,
                });
            }
            if list.len() < PAGE_LIMIT {
                break;
            }
            let Some(next_id) = max_id.and_then(|id| id.checked_add(1)) else {
                break;
            };
            if cursor_from_id.is_some_and(|prev| next_id <= prev) {
                break;
            }
            cursor_from_id = Some(next_id);
        }
        Ok(all_trades)
    }

    /// USD-M Futures: create a listenKey (`POST /fapi/v1/listenKey`).
    pub(super) async fn create_listen_key(&self) -> Result<String, String> {
        let url = format!("{}/fapi/v1/listenKey", self.base_url);
        let sent_ms = self.adjusted_now_ms();
        let resp = self
            .client
            .post(&url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| format!("Binance create listenKey: {e}"))?;
        self.observe(&resp, sent_ms);
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Binance listenKey body: {e}"))?;
        if !status.is_success() {
            return Err(format!("Binance create listenKey refused ({status}): {text}"));
        }
        let json: Value =
            serde_json::from_str(&text).map_err(|e| format!("Binance listenKey JSON: {e}"))?;
        json["listenKey"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("Binance listenKey missing field: {json}"))
    }

    /// USD-M Futures: extend an active listenKey (`PUT /fapi/v1/listenKey`).
    pub(super) async fn keepalive_listen_key(&self) -> Result<(), String> {
        let url = format!("{}/fapi/v1/listenKey", self.base_url);
        let sent_ms = self.adjusted_now_ms();
        let resp = self
            .client
            .put(&url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| format!("Binance keepalive listenKey: {e}"))?;
        self.observe(&resp, sent_ms);
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!(
                "Binance keepalive listenKey refused ({status}): {text}"
            ));
        }
        Ok(())
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Value, String> {
        self.signed_request_raw(method, path, params)
            .await
            .map_err(|(_, code, msg)| format!("Binance {path} failed ({code}): {msg}"))
    }

    async fn signed_request_raw(
        &self,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Value, (Option<u16>, i64, String)> {
        self.signed_send(&self.base_url, true, method, path, params)
            .await
    }

    /// Send one signed request to `base_url`. `counted` says whether it falls
    /// under the rate limits the session keeps count of.
    async fn signed_send(
        &self,
        base_url: &str,
        counted: bool,
        method: reqwest::Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Value, (Option<u16>, i64, String)> {
        let sent_ms = self.adjusted_now_ms();
        let mut signed_params = Vec::with_capacity(params.len() + 1);
        signed_params.extend_from_slice(params);
        signed_params.push(("recvWindow", DEFAULT_RECV_WINDOW_MS.to_string()));
        let query = self
            .signer
            .signed_query(&signed_params, sent_ms);
        let url = format!("{}{path}?{query}", base_url.trim_end_matches('/'));
        let resp = self
            .client
            .request(method, &url)
            .header("X-MBX-APIKEY", self.signer.api_key())
            .send()
            .await
            .map_err(|e| (None, -1, format!("HTTP error: {}", e.without_url())))?;
        if counted {
            self.observe(&resp, sent_ms);
        }
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| (None, -1, format!("HTTP body error: {e}")))?;
        if !status.is_success() {
            let status_code = status.as_u16();
            if let Ok(val) = serde_json::from_str::<Value>(&text) {
                let code = val["code"].as_i64().unwrap_or(status_code as i64);
                let msg = val["msg"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| text.clone());
                return Err((Some(status_code), code, msg));
            }
            return Err((Some(status_code), status_code as i64, text));
        }
        serde_json::from_str(&text).map_err(|e| (None, -1, format!("JSON parse error: {e}: {text}")))
    }
}
