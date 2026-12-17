//! Bitget market definitions: what a spot trading pair or USDT-settled linear
//! perpetual contract is, looked up from the venue's v3 REST API
//! (`GET /api/v3/market/instruments`), and the instrument ID every installation
//! gives it.
//!
//! A host names the markets it wants by category and Bitget native symbol:
//! `{"category": "spot", "symbol": "BTCUSDT"}` for spot, or
//! `{"category": "perp", "symbol": "BTCUSDT"}` for a USDT-settled perpetual.
//! Spot and perpetual markets share the same `BTCUSDT` spelling, so the symbol
//! alone does not name a market.
//!
//! The naming rule: a spot market is its symbol, and a perpetual is its symbol
//! plus `P`: spot `BTCUSDT` is `BITGET.BTCUSDT`, and the USDT perpetual
//! `BTCUSDT` is `BITGET.BTCUSDTP`. Symbols, base coins, and quote coins must be
//! uppercase ASCII letters and digits.
//!
//! Both Bitget spot and USDT-settled linear perpetuals state all order book and
//! trade quantities directly in base asset units (not contracts), so Bitget is
//! a base-unit venue (`BASE_UNIT_VENUES`).
//!
//! Order entry ([`connect_bitget_live_venue`]) trades USDT-settled
//! perpetuals of a unified trading account over the v3 private websocket.

mod dcp_lease;
mod live;
#[cfg(test)]
mod order_entry_tests;
mod order_snapshot;
mod orders;
pub mod signing;
mod units;

pub use dcp_lease::{DEFAULT_DCP_LEASE_STALE_MS, DcpLease};
pub use live::pacer::{BitgetPacer, PacerConfig, PacerDecision};
pub(crate) use live::rest::position_sides;
pub use live::{
    BitgetAccountSettings, BitgetLiveConfig, BitgetStartupInfo, BitgetSymbolConfig,
    DEFAULT_BATCH_CANCEL_PER_SEC, ORDERS_PER_SECOND, connect_bitget_live_venue,
    fetch_bitget_account_settings, fetch_bitget_account_uid,
};
pub use order_snapshot::{OrderSnapshot, OrderSnapshotHandle, TrackedOrder};
pub use orders::is_order_not_found_code;
pub use signing::{BitgetCredentials, api_key_fingerprint};

use crate::market_rest::{
    DistinctNames, get_json, normalize_optional_positive, parse_positive_decimal, validate_symbol,
};
use monte_core::endpoint_url::{EndpointTransport, secure_or_loopback};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "BITGET";
pub const DEFAULT_REST_URL: &str = "https://api.bitget.com";
/// The v3 (unified trading account) private websocket.
pub const DEFAULT_WS_PRIVATE_URL: &str = "wss://ws.bitget.com/v3/ws/private";

/// Where order entry reaches Bitget: mainnet by default, or other HTTPS and
/// WSS endpoints (such as a dedicated host) when configured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BitgetNetwork {
    rest_url: String,
    ws_url: String,
}

impl Default for BitgetNetwork {
    fn default() -> Self {
        Self::mainnet()
    }
}

impl BitgetNetwork {
    pub fn mainnet() -> Self {
        Self {
            rest_url: DEFAULT_REST_URL.to_owned(),
            ws_url: DEFAULT_WS_PRIVATE_URL.to_owned(),
        }
    }

    /// Mainnet with either endpoint replaced; a REST URL must be `https://`
    /// and a websocket URL `wss://`, or `http://` and `ws://` to a loopback
    /// host (a local proxy), and neither may carry user info. The error does
    /// not repeat the URL, whose user info could be a secret.
    pub fn with_overrides(rest_url: Option<&str>, ws_url: Option<&str>) -> Result<Self, String> {
        let mut network = Self::mainnet();
        if let Some(url) = rest_url {
            let url = url.trim().trim_end_matches('/');
            if !secure_or_loopback(url, EndpointTransport::Http) {
                return Err(
                    "Bitget rest_url must be an https:// URL (http:// only to a loopback \
                     host) without user info"
                        .to_owned(),
                );
            }
            network.rest_url = url.to_owned();
        }
        if let Some(url) = ws_url {
            let url = url.trim();
            if !secure_or_loopback(url, EndpointTransport::WebSocket) {
                return Err(
                    "Bitget ws_url must be a wss:// URL (ws:// only to a loopback host) \
                     without user info"
                        .to_owned(),
                );
            }
            network.ws_url = url.to_owned();
        }
        Ok(network)
    }

    /// Plain-text local endpoints for a fake venue in tests.
    #[cfg(test)]
    pub(crate) fn local(rest_url: &str, ws_url: &str) -> Self {
        Self {
            rest_url: rest_url.to_owned(),
            ws_url: ws_url.to_owned(),
        }
    }

    pub fn rest_url(&self) -> &str {
        &self.rest_url
    }

    pub fn ws_url(&self) -> &str {
        &self.ws_url
    }
}

/// Bitget's account-wide dead-man switch (`countdown-cancel-all`): armed at
/// startup and refreshed while trading, so Bitget cancels every open order
/// if this process stops refreshing it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BitgetDeadManSwitch {
    /// Arm it at startup (failing startup if it cannot be armed) and refresh
    /// it every 15 s.
    #[default]
    Required,
    /// Never arm it; startup logs a warning.
    Off,
}
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Bitget market category: spot or USDT-settled linear perpetual.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Spot,
    Perp,
}

impl Category {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "perp",
        }
    }

    /// The `category` query parameter on `GET /api/v3/market/instruments`.
    pub fn rest_category(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Perp => "USDT-FUTURES",
        }
    }

    /// The `instType` field on `wss://ws.bitget.com/v3/ws/public`.
    pub fn ws_inst_type(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "usdt-futures",
        }
    }
}

/// A market as a host lists it: one entry of a Bitget recorder's recorded
/// instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// As Bitget spells it: `BTCUSDT`.
    pub symbol: String,
}

/// Everything needed to read one Bitget market's recording, as the v3 REST API
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `BITGET.<SYMBOL>` (spot) or `BITGET.<SYMBOL>P` (perp).
    pub instrument: String,
    pub category: Category,
    /// Native Bitget symbol, e.g. `BTCUSDT`.
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// Price tick size as a decimal string (`priceMultiplier` on perp when
    /// present, otherwise `10^-pricePrecision`).
    pub tick_size: String,
    /// Order size step in base units (`quantityMultiplier` on perp when
    /// present, otherwise `10^-quantityPrecision`).
    pub qty_step: String,
    /// Minimum order size in base units (`minOrderQty`) when reported positive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<String>,
    /// Minimum order quote notional (`minOrderAmount`) when reported positive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(category: Category, symbol: &str) -> Result<String, String> {
    validate_symbol("Bitget symbol", symbol)?;
    Ok(match category {
        Category::Spot => format!("{VENUE}.{symbol}"),
        Category::Perp => format!("{VENUE}.{symbol}P"),
    })
}

/// Response envelope from `GET /api/v3/market/instruments`.
#[derive(Clone, Debug, Deserialize)]
pub struct InstrumentsResponse {
    pub code: String,
    #[serde(default)]
    pub msg: String,
    #[serde(default)]
    pub data: Vec<InstrumentInfo>,
}

/// One entry from `GET /api/v3/market/instruments`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentInfo {
    pub symbol: String,
    pub category: String,
    pub base_coin: String,
    pub quote_coin: String,
    pub price_precision: String,
    pub quantity_precision: String,
    #[serde(default)]
    pub price_multiplier: Option<String>,
    #[serde(default)]
    pub quantity_multiplier: Option<String>,
    #[serde(default)]
    pub min_order_qty: Option<String>,
    #[serde(default)]
    pub min_order_amount: Option<String>,
    /// `"perpetual"` on USDT-FUTURES perpetuals; absent on spot.
    #[serde(rename = "type", default)]
    pub contract_type: Option<String>,
}

fn decimal_step(decimals: u32) -> Result<String, String> {
    crate::market_rest::decimal_step("Bitget", decimals)
}

fn resolve_step(
    symbol: &str,
    field: &str,
    multiplier: Option<&str>,
    precision: &str,
) -> Result<String, String> {
    if let Some(raw) = multiplier {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if parse_positive_decimal(trimmed).is_none() {
                return Err(format!("Bitget {symbol} has invalid {field} {raw:?}"));
            }
            return Ok(trimmed.to_string());
        }
    }
    let decimals: u32 = precision
        .trim()
        .parse()
        .map_err(|_| format!("Bitget {symbol} has invalid precision {precision:?} for {field}"))?;
    decimal_step(decimals)
}

/// Resolve markets of one category from a `GET /api/v3/market/instruments` listing.
pub fn resolve_category(
    category: Category,
    markets: &[MarketId],
    listed: &[InstrumentInfo],
) -> Result<Vec<MarketDefinition>, String> {
    let by_symbol: BTreeMap<&str, &InstrumentInfo> =
        listed.iter().map(|i| (i.symbol.as_str(), i)).collect();
    let label = match category {
        Category::Spot => "Bitget spot",
        Category::Perp => "Bitget perp",
    };
    let mut names = DistinctNames::new(label);
    let mut definitions = Vec::with_capacity(markets.len());

    for market in markets {
        if market.category != category {
            return Err(format!(
                "expected {label} market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let instrument = instrument_id(category, &market.symbol)?;
        let Some(info) = by_symbol.get(market.symbol.as_str()) else {
            return Err(format!("{label} does not list {}", market.symbol));
        };
        if !info.category.eq_ignore_ascii_case(category.rest_category()) {
            return Err(format!(
                "{label} {} reported unexpected category {:?}",
                market.symbol, info.category
            ));
        }
        validate_symbol("Bitget base", &info.base_coin)?;
        validate_symbol("Bitget quote", &info.quote_coin)?;
        if category == Category::Perp {
            if info.quote_coin != "USDT" {
                return Err(format!(
                    "Bitget perp {} is not USDT-settled (quote is {})",
                    market.symbol, info.quote_coin
                ));
            }
            let contract_type = info.contract_type.as_deref().unwrap_or("");
            if !contract_type.eq_ignore_ascii_case("perpetual") {
                return Err(format!(
                    "Bitget perp {} has type {contract_type:?}, only perpetual contracts are supported",
                    market.symbol
                ));
            }
        }
        let tick_size = resolve_step(
            &market.symbol,
            "priceMultiplier",
            info.price_multiplier.as_deref(),
            &info.price_precision,
        )?;
        let qty_step = resolve_step(
            &market.symbol,
            "quantityMultiplier",
            info.quantity_multiplier.as_deref(),
            &info.quantity_precision,
        )?;
        names.insert(&instrument, &market.symbol)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category,
            symbol: info.symbol.clone(),
            base: info.base_coin.clone(),
            quote: info.quote_coin.clone(),
            tick_size,
            qty_step,
            min_size: normalize_optional_positive(info.min_order_qty.as_deref()),
            min_notional: normalize_optional_positive(info.min_order_amount.as_deref()),
        });
    }
    Ok(definitions)
}

async fn fetch_category_listing(
    client: &reqwest::Client,
    rest_url: &str,
    category: Category,
) -> Result<Vec<InstrumentInfo>, String> {
    let base = rest_url.trim_end_matches('/');
    let url = format!(
        "{base}/api/v3/market/instruments?category={}",
        category.rest_category()
    );
    let label = match category {
        Category::Spot => "Bitget spot",
        Category::Perp => "Bitget perp",
    };
    let response: InstrumentsResponse = get_json(client, label, &url).await?;
    if response.code != "00000" {
        return Err(format!(
            "{label} instruments request failed: code={} msg={:?}",
            response.code, response.msg
        ));
    }
    Ok(response.data)
}

/// Fetch Bitget's spot and/or USDT perpetual instrument listings as needed and
/// resolve every market in `markets`, preserving order.
pub async fn fetch_definitions(
    client: &reqwest::Client,
    rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let spot_ids: Vec<MarketId> = markets
        .iter()
        .filter(|m| m.category == Category::Spot)
        .cloned()
        .collect();
    let perp_ids: Vec<MarketId> = markets
        .iter()
        .filter(|m| m.category == Category::Perp)
        .cloned()
        .collect();

    let mut spot_defs = if spot_ids.is_empty() {
        Vec::new()
    } else {
        let listed = fetch_category_listing(client, rest_url, Category::Spot).await?;
        resolve_category(Category::Spot, &spot_ids, &listed)?
    };
    let mut perp_defs = if perp_ids.is_empty() {
        Vec::new()
    } else {
        let listed = fetch_category_listing(client, rest_url, Category::Perp).await?;
        resolve_category(Category::Perp, &perp_ids, &listed)?
    };

    let mut spot_iter = spot_defs.drain(..);
    let mut perp_iter = perp_defs.drain(..);
    let mut ordered = Vec::with_capacity(markets.len());
    for market in markets {
        let def = match market.category {
            Category::Spot => spot_iter.next(),
            Category::Perp => perp_iter.next(),
        }
        .ok_or_else(|| format!("missing resolved definition for {}", market.symbol))?;
        ordered.push(def);
    }
    Ok(ordered)
}

/// One market's definition, for a caller outside any async runtime (such as
/// wallet telemetry).
pub fn fetch_definition_blocking(
    rest_url: &str,
    market: MarketId,
) -> Result<MarketDefinition, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("Bitget runtime init failed: {error}"))?;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|error| format!("Bitget HTTP client: {error}"))?;
    let symbol = market.symbol.clone();
    runtime
        .block_on(fetch_definitions(&client, rest_url, &[market]))?
        .pop()
        .ok_or_else(|| format!("Bitget does not list {symbol}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Trimmed real `GET /api/v3/market/instruments?category=SPOT` response.
    const SPOT_FIXTURE: &str = r#"{
        "code": "00000",
        "msg": "success",
        "requestTime": 1796656706259,
        "data": [
            {
                "symbol": "BTCUSDT",
                "category": "SPOT",
                "baseCoin": "BTC",
                "quoteCoin": "USDT",
                "minOrderQty": "0",
                "maxOrderQty": "0",
                "pricePrecision": "2",
                "quantityPrecision": "6",
                "quotePrecision": "8",
                "minOrderAmount": "1",
                "status": "online"
            },
            {
                "symbol": "ETHUSDT",
                "category": "SPOT",
                "baseCoin": "ETH",
                "quoteCoin": "USDT",
                "minOrderQty": "0.0005",
                "pricePrecision": "2",
                "quantityPrecision": "4",
                "quotePrecision": "6",
                "minOrderAmount": "1",
                "status": "online"
            },
            {
                "symbol": "PEPEUSDT",
                "category": "SPOT",
                "baseCoin": "PEPE",
                "quoteCoin": "USDT",
                "minOrderQty": "0",
                "pricePrecision": "9",
                "quantityPrecision": "0",
                "quotePrecision": "9",
                "minOrderAmount": "1",
                "status": "online"
            }
        ]
    }"#;

    /// Trimmed real `GET /api/v3/market/instruments?category=USDT-FUTURES` response.
    const PERP_FIXTURE: &str = r#"{
        "code": "00000",
        "msg": "success",
        "requestTime": 1796656706571,
        "data": [
            {
                "symbol": "BTCUSDT",
                "category": "USDT-FUTURES",
                "baseCoin": "BTC",
                "quoteCoin": "USDT",
                "minOrderQty": "0.0001",
                "maxOrderQty": "1200",
                "pricePrecision": "1",
                "quantityPrecision": "4",
                "priceMultiplier": "0.1",
                "quantityMultiplier": "0.0001",
                "type": "perpetual",
                "minOrderAmount": "5",
                "status": "online"
            },
            {
                "symbol": "1000BONKUSDT",
                "category": "USDT-FUTURES",
                "baseCoin": "1000BONK",
                "quoteCoin": "USDT",
                "minOrderQty": "1",
                "pricePrecision": "6",
                "quantityPrecision": "0",
                "priceMultiplier": "0.000001",
                "quantityMultiplier": "1",
                "type": "perpetual",
                "minOrderAmount": "5",
                "status": "online"
            },
            {
                "symbol": "BTCUSDT_261225",
                "category": "USDT-FUTURES",
                "baseCoin": "BTC",
                "quoteCoin": "USDT",
                "minOrderQty": "0.0001",
                "pricePrecision": "1",
                "quantityPrecision": "4",
                "priceMultiplier": "0.1",
                "quantityMultiplier": "0.0001",
                "type": "delivery",
                "minOrderAmount": "5",
                "status": "online"
            },
            {
                "symbol": "BTCUSDC",
                "category": "USDT-FUTURES",
                "baseCoin": "BTC",
                "quoteCoin": "USDC",
                "minOrderQty": "0.0001",
                "pricePrecision": "1",
                "quantityPrecision": "4",
                "priceMultiplier": "0.1",
                "quantityMultiplier": "0.0001",
                "type": "perpetual",
                "minOrderAmount": "5",
                "status": "online"
            }
        ]
    }"#;

    #[test]
    fn naming_rule_pins_spot_and_perp_names() {
        let cases = [
            (Category::Spot, "BTCUSDT", "BITGET.BTCUSDT"),
            (Category::Spot, "ETHUSDT", "BITGET.ETHUSDT"),
            (Category::Spot, "PEPEUSDT", "BITGET.PEPEUSDT"),
            (Category::Perp, "BTCUSDT", "BITGET.BTCUSDTP"),
            (Category::Perp, "ETHUSDT", "BITGET.ETHUSDTP"),
            (Category::Perp, "1000BONKUSDT", "BITGET.1000BONKUSDTP"),
        ];
        for (category, symbol, expected) in cases {
            assert_eq!(instrument_id(category, symbol).unwrap(), expected);
        }
    }

    #[test]
    fn malformed_symbols_are_refused_without_echoing_them() {
        let max = "A".repeat(64);
        assert_eq!(
            instrument_id(Category::Perp, &max).unwrap(),
            format!("BITGET.{max}P")
        );
        for symbol in ["", "btcusdt", "<BTC>USDT", &"A".repeat(65)] {
            let market = MarketId {
                category: Category::Perp,
                symbol: symbol.to_string(),
            };
            let error = resolve_category(Category::Perp, &[market], &[]).unwrap_err();
            assert!(error.starts_with("Bitget symbol "), "{error}");
            assert!(symbol.is_empty() || !error.contains(symbol));
        }

        let market = MarketId {
            category: Category::Perp,
            symbol: "BTCUSDT".to_string(),
        };
        for (base, quote, field) in [
            ("<BTC>", "USDT", "Bitget base "),
            ("BTC", "<USDT>", "Bitget quote "),
        ] {
            let mut listed = serde_json::from_str::<InstrumentsResponse>(PERP_FIXTURE)
                .unwrap()
                .data;
            listed[0].base_coin = base.to_string();
            listed[0].quote_coin = quote.to_string();
            let error = resolve_category(Category::Perp, std::slice::from_ref(&market), &listed)
                .unwrap_err();
            assert!(error.starts_with(field), "{error}");
            assert!(!error.contains('<'), "{error}");
        }
    }

    #[test]
    fn resolves_spot_definitions_from_real_response() {
        let resp: InstrumentsResponse = serde_json::from_str(SPOT_FIXTURE).unwrap();
        let defs = resolve_category(
            Category::Spot,
            &[
                MarketId {
                    category: Category::Spot,
                    symbol: "BTCUSDT".to_string(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "ETHUSDT".to_string(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "PEPEUSDT".to_string(),
                },
            ],
            &resp.data,
        )
        .unwrap();

        assert_eq!(defs.len(), 3);
        assert_eq!(defs[0].instrument, "BITGET.BTCUSDT");
        assert_eq!(defs[0].tick_size, "0.01");
        assert_eq!(defs[0].qty_step, "0.000001");
        assert_eq!(defs[0].min_size, None); // "0" normalized to None
        assert_eq!(defs[0].min_notional.as_deref(), Some("1"));

        assert_eq!(defs[1].instrument, "BITGET.ETHUSDT");
        assert_eq!(defs[1].min_size.as_deref(), Some("0.0005"));

        assert_eq!(defs[2].instrument, "BITGET.PEPEUSDT");
        assert_eq!(defs[2].tick_size, "0.000000001");
        assert_eq!(defs[2].qty_step, "1");
    }

    #[test]
    fn resolves_perp_definitions_from_real_response() {
        let resp: InstrumentsResponse = serde_json::from_str(PERP_FIXTURE).unwrap();
        let defs = resolve_category(
            Category::Perp,
            &[
                MarketId {
                    category: Category::Perp,
                    symbol: "BTCUSDT".to_string(),
                },
                MarketId {
                    category: Category::Perp,
                    symbol: "1000BONKUSDT".to_string(),
                },
            ],
            &resp.data,
        )
        .unwrap();

        assert_eq!(defs.len(), 2);
        assert_eq!(defs[0].instrument, "BITGET.BTCUSDTP");
        assert_eq!(defs[0].tick_size, "0.1");
        assert_eq!(defs[0].qty_step, "0.0001");
        assert_eq!(defs[0].min_size.as_deref(), Some("0.0001"));
        assert_eq!(defs[0].min_notional.as_deref(), Some("5"));

        assert_eq!(defs[1].instrument, "BITGET.1000BONKUSDTP");
        assert_eq!(defs[1].tick_size, "0.000001");
        assert_eq!(defs[1].qty_step, "1");
    }

    #[test]
    fn refuses_unlisted_delivery_non_usdt_and_duplicate_markets() {
        let resp: InstrumentsResponse = serde_json::from_str(PERP_FIXTURE).unwrap();

        assert!(
            resolve_category(
                Category::Perp,
                &[MarketId {
                    category: Category::Perp,
                    symbol: "NOPEUSDT".to_string(),
                }],
                &resp.data,
            )
            .unwrap_err()
            .contains("does not list")
        );

        assert!(
            resolve_category(
                Category::Perp,
                &[MarketId {
                    category: Category::Perp,
                    symbol: "BTCUSDC".to_string(),
                }],
                &resp.data,
            )
            .unwrap_err()
            .contains("not USDT-settled")
        );

        let delivery_only = vec![InstrumentInfo {
            symbol: "BTCDELIVERY".to_string(),
            category: "USDT-FUTURES".to_string(),
            base_coin: "BTC".to_string(),
            quote_coin: "USDT".to_string(),
            price_precision: "1".to_string(),
            quantity_precision: "4".to_string(),
            price_multiplier: Some("0.1".to_string()),
            quantity_multiplier: Some("0.0001".to_string()),
            min_order_qty: Some("0.0001".to_string()),
            min_order_amount: Some("5".to_string()),
            contract_type: Some("delivery".to_string()),
        }];
        assert!(
            resolve_category(
                Category::Perp,
                &[MarketId {
                    category: Category::Perp,
                    symbol: "BTCDELIVERY".to_string(),
                }],
                &delivery_only,
            )
            .unwrap_err()
            .contains("only perpetual")
        );

        assert!(
            resolve_category(
                Category::Perp,
                &[
                    MarketId {
                        category: Category::Perp,
                        symbol: "BTCUSDT".to_string(),
                    },
                    MarketId {
                        category: Category::Perp,
                        symbol: "BTCUSDT".to_string(),
                    },
                ],
                &resp.data,
            )
            .is_err()
        );
    }

    #[test]
    fn definition_round_trips_json_and_denies_unknown_fields() {
        let resp: InstrumentsResponse = serde_json::from_str(PERP_FIXTURE).unwrap();
        let def = resolve_category(
            Category::Perp,
            &[MarketId {
                category: Category::Perp,
                symbol: "BTCUSDT".to_string(),
            }],
            &resp.data,
        )
        .unwrap()
        .pop()
        .unwrap();
        let json = serde_json::to_string(&def).unwrap();
        let parsed: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, def);
        assert_eq!(parsed.instrument_symbol(), "BTCUSDTP");

        let with_unknown = json.replacen('}', r#","extra":1}"#, 1);
        assert!(serde_json::from_str::<MarketDefinition>(&with_unknown).is_err());
    }

    #[test]
    fn network_overrides_must_be_https_and_wss() {
        let mainnet = BitgetNetwork::default();
        assert_eq!(mainnet.rest_url(), DEFAULT_REST_URL);
        assert_eq!(mainnet.ws_url(), DEFAULT_WS_PRIVATE_URL);
        let custom = BitgetNetwork::with_overrides(
            Some("https://rest.example.com/"),
            Some("wss://ws.example.com/v3/ws/private"),
        )
        .unwrap();
        assert_eq!(custom.rest_url(), "https://rest.example.com");
        assert_eq!(custom.ws_url(), "wss://ws.example.com/v3/ws/private");
        assert!(BitgetNetwork::with_overrides(Some("http://rest.example.com"), None).is_err());
        assert!(BitgetNetwork::with_overrides(None, Some("ws://ws.example.com")).is_err());
        assert!(BitgetNetwork::with_overrides(Some("https://"), None).is_err());
        // Plain text only to a loopback host.
        let local = BitgetNetwork::with_overrides(
            Some("http://127.0.0.1:8080"),
            Some("ws://localhost:8081/v3/ws/private"),
        )
        .unwrap();
        assert_eq!(local.rest_url(), "http://127.0.0.1:8080");
        assert!(BitgetNetwork::with_overrides(Some("http://[::1]"), None).is_ok());
        assert!(BitgetNetwork::with_overrides(Some("http://127.0.0.1.example.com"), None).is_err());
        assert!(BitgetNetwork::with_overrides(None, Some("ws://localhostx")).is_err());
        // User info could make a URL that starts like a loopback one reach
        // another host, so it is refused under either scheme, and the error
        // does not repeat it.
        for rest in [
            "http://localhost:x@example.com",
            "http://127.0.0.1@example.com",
            "https://user:secret@api.bitget.com",
        ] {
            let error = BitgetNetwork::with_overrides(Some(rest), None).unwrap_err();
            assert!(error.contains("without user info"), "{rest}: {error}");
            assert!(!error.contains("example.com") && !error.contains("secret"));
        }
        for ws in [
            "ws://localhost:x@example.com/v3",
            "ws://[::1]@example.com",
            "wss://user@ws.bitget.com/v3/ws/private",
        ] {
            let error = BitgetNetwork::with_overrides(None, Some(ws)).unwrap_err();
            assert!(error.contains("without user info"), "{ws}: {error}");
        }
        assert_eq!(
            BitgetDeadManSwitch::default(),
            BitgetDeadManSwitch::Required
        );
    }
}
