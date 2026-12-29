//! Lighter market definitions: what a market is, looked up from the venue's
//! public `orderBooks` API, and the instrument ID every installation gives it.
//!
//! A host names the markets it wants by Lighter market index, `91` for the MON
//! perp. The naming rule, keeping only ASCII letters and digits, uppercased:
//!
//! - a perp is its symbol, `USDC`, `P`: `MON` is `MONUSDCP`. Lighter margins
//!   and settles every perp in USDC, which its API does not restate per
//!   market;
//! - a spot market is its base then its quote: `ETH/USDC` is `ETHUSDC`.
//!
//! Every market already recorded is named by it, which a test pins.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod signing;
mod tx;
mod units;

pub use live::{LighterKeyMode, LighterLiveConfig, connect_lighter_live_venue};

use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "LIGHTER";
/// The production REST API.
pub const DEFAULT_REST_URL: &str = "https://mainnet.zklighter.elliot.ai";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 2;
/// The token every perp margins and settles in.
const PERP_QUOTE: &str = "USDC";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Perp,
    Spot,
}

impl MarketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
        }
    }
}

/// Everything needed to read one Lighter market's recording, as `orderBooks`
/// described it when the market was resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `LIGHTER.<symbol>`.
    pub instrument: String,
    /// The index the websocket channels name, `order_book/91`.
    pub market_index: i64,
    pub kind: MarketKind,
    /// The market's symbol as the venue spells it: `MON`, `ETH/USDC`.
    pub venue_symbol: String,
    pub base: String,
    pub quote: String,
    /// Decimals of a size, in base units.
    pub size_decimals: u32,
    /// Decimals of a price.
    pub price_decimals: u32,
    /// The least base quantity an order may be, as a decimal string. Absent
    /// from definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_base_amount: Option<String>,
    /// The least quote value an order may be, as a decimal string. Absent
    /// from definitions before schema 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_quote_amount: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `MONUSDCP`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// The market's directory under its kind's stream: the perp's base,
    /// `MON`, or the spot symbol, `ETHUSDC`. Recorders before definitions
    /// named directories this way, so older segments sit where newer ones do.
    pub fn market_dir(&self) -> String {
        match self.kind {
            MarketKind::Perp => self
                .base
                .chars()
                .filter(char::is_ascii_alphanumeric)
                .map(|ch| ch.to_ascii_uppercase())
                .collect(),
            MarketKind::Spot => self.symbol().to_owned(),
        }
    }
}

/// The `orderBooks` response.
#[derive(Clone, Debug, Deserialize)]
pub struct OrderBooks {
    pub order_books: Vec<OrderBook>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OrderBook {
    pub symbol: String,
    pub market_id: i64,
    pub market_type: String,
    pub supported_size_decimals: u32,
    pub supported_price_decimals: u32,
    /// Base units per unit of size, as a decimal string.
    pub multiplier: String,
    /// The least base quantity an order may be, as a decimal string.
    #[serde(default)]
    pub min_base_amount: Option<String>,
    /// The least quote value an order may be, as a decimal string.
    #[serde(default)]
    pub min_quote_amount: Option<String>,
}

/// The definitions of `market_indexes`, in order, from the `orderBooks`
/// listing. Refuses a market the venue does not list, one whose size is not
/// in base units, and two markets given one name.
pub fn resolve(
    market_indexes: &[i64],
    books: &OrderBooks,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Lighter markets");
    market_indexes
        .iter()
        .map(|&market_index| {
            let book = books
                .order_books
                .iter()
                .find(|book| book.market_id == market_index)
                .ok_or_else(|| format!("Lighter lists no market {market_index}"))?;
            if book.multiplier.parse::<f64>().ok() != Some(1.0) {
                return Err(format!(
                    "Lighter market {market_index} ({}) has size multiplier {}, not base units",
                    book.symbol, book.multiplier
                ));
            }
            let (kind, base, quote) = match book.market_type.as_str() {
                "perp" => (MarketKind::Perp, book.symbol.as_str(), PERP_QUOTE),
                "spot" => {
                    let (base, quote) = book.symbol.split_once('/').ok_or_else(|| {
                        format!(
                            "Lighter spot market {market_index} symbol {} is not BASE/QUOTE",
                            book.symbol
                        )
                    })?;
                    (MarketKind::Spot, base, quote)
                }
                other => {
                    return Err(format!(
                        "Lighter market {market_index} has unsupported market_type {other}"
                    ));
                }
            };
            let symbol = match kind {
                MarketKind::Perp => format!("{}{PERP_QUOTE}P", symbol_part(base)?),
                MarketKind::Spot => format!("{}{}", symbol_part(base)?, symbol_part(quote)?),
            };
            let instrument = format!("{VENUE}.{symbol}");
            names.insert(&instrument, market_index)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                market_index,
                kind,
                venue_symbol: book.symbol.clone(),
                base: base.to_owned(),
                quote: quote.to_owned(),
                size_decimals: book.supported_size_decimals,
                price_decimals: book.supported_price_decimals,
                min_base_amount: book.min_base_amount.clone(),
                min_quote_amount: book.min_quote_amount.clone(),
            })
        })
        .collect()
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("Lighter", value)
}

/// Look `market_indexes` up on `orderBooks` at `rest_url` and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    market_indexes: &[i64],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/api/v1/orderBooks", rest_url.trim_end_matches('/'));
    let books: OrderBooks = crate::market_rest::get_json(http, "Lighter", &url).await?;
    resolve(market_indexes, &books)
}

/// The definition of market `market_index` from `orderBooks` at `rest_url`,
/// blocking: for live startup, before the venue's worker runs.
pub fn fetch_definition_blocking(
    rest_url: &str,
    market_index: i64,
) -> Result<MarketDefinition, String> {
    let url = format!("{}/api/v1/orderBooks", rest_url.trim_end_matches('/'));
    let books: OrderBooks = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .and_then(|client| client.get(&url).send())
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|error| format!("Lighter orderBooks: {}", error.without_url()))?;
    resolve(&[market_index], &books)?
        .pop()
        .ok_or_else(|| format!("Lighter lists no market {market_index}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Each market recorded before definitions were resolved, with the name
    /// (symbol) its segments carry: test data, from the retired
    /// checked-in config, which this pins every name to.
    fn recorded_config() -> Value {
        json!({
            "markets": [
                {"market_type": "perp", "symbol": "MON", "market_index": 91},
                {"market_type": "perp", "symbol": "BTC", "market_index": 1},
                {"market_type": "perp", "symbol": "ETH", "market_index": 0},
                {"market_type": "perp", "symbol": "SOL", "market_index": 2},
                {"market_type": "perp", "symbol": "XAU", "market_index": 92}
            ]
        })
    }

    /// Trimmed from the live `orderBooks`.
    fn books() -> OrderBooks {
        let book = |symbol: &str, id: i64, kind: &str, size: u32, price: u32, multiplier: &str| {
            json!({
                "symbol": symbol, "market_id": id, "market_type": kind,
                "base_asset_id": 0, "quote_asset_id": 0, "status": "active",
                "taker_fee": "0.0000", "maker_fee": "0.0000", "min_base_amount": "250.0",
                "min_quote_amount": "10.000000",
                "supported_size_decimals": size, "supported_price_decimals": price,
                "supported_quote_decimals": 6, "multiplier": multiplier
            })
        };
        serde_json::from_value(json!({
            "code": 200,
            "order_books": [
                book("ETH", 0, "perp", 4, 2, "1.000000000000000000"),
                book("BTC", 1, "perp", 5, 1, "1.000000000000000000"),
                book("SOL", 2, "perp", 3, 3, "1.000000000000000000"),
                book("MON", 91, "perp", 1, 5, "1.000000000000000000"),
                book("XAU", 92, "perp", 4, 2, "1.000000000000000000"),
                book("ETH/USDC", 2048, "spot", 4, 2, "1.000000000000000000"),
                book("weETH/USDC", 4510, "spot", 4, 2, "1.000000000000000000"),
                book("rhSPY/USDC", 2057, "spot", 4, 2, "1.001717991187472003"),
            ]
        }))
        .unwrap()
    }

    fn instruments(indexes: &[i64]) -> Result<Vec<String>, String> {
        Ok(resolve(indexes, &books())?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions were resolved keeps its name
    /// and directory. These are the entries of the retired Lighter config.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config: Value = recorded_config();
        for market in config["markets"].as_array().unwrap() {
            let index = market["market_index"].as_i64().unwrap();
            let symbol = market["symbol"].as_str().unwrap();
            assert_eq!(market["market_type"], "perp");
            let definition = resolve(&[index], &books()).unwrap().remove(0);
            assert_eq!(definition.instrument, format!("LIGHTER.{symbol}USDCP"));
            assert_eq!(definition.market_dir(), symbol);
            assert_eq!(definition.kind, MarketKind::Perp);
        }
    }

    #[test]
    fn spot_markets_are_named_for_their_tokens() {
        assert_eq!(
            instruments(&[2048, 4510]).unwrap(),
            vec!["LIGHTER.ETHUSDC", "LIGHTER.WEETHUSDC"]
        );
        let definition = resolve(&[4510], &books()).unwrap().remove(0);
        assert_eq!(definition.market_dir(), "WEETHUSDC");
        assert_eq!(definition.base, "weETH");
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let definition = resolve(&[91], &books()).unwrap().remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 2,
                instrument: "LIGHTER.MONUSDCP".to_owned(),
                market_index: 91,
                kind: MarketKind::Perp,
                venue_symbol: "MON".to_owned(),
                base: "MON".to_owned(),
                quote: "USDC".to_owned(),
                size_decimals: 1,
                price_decimals: 5,
                min_base_amount: Some("250.0".to_owned()),
                min_quote_amount: Some("10.000000".to_owned()),
            }
        );
    }

    #[test]
    fn a_market_the_venue_does_not_list_is_refused() {
        let error = instruments(&[99_999]).unwrap_err();
        assert!(error.contains("lists no market 99999"), "{error}");
    }

    /// Replay and the live stream take Lighter sizes as base units.
    #[test]
    fn a_market_sized_in_other_units_is_refused() {
        let error = instruments(&[2057]).unwrap_err();
        assert!(error.contains("not base units"), "{error}");
    }

    /// The live API still names every recorded market as before. Run with
    /// `cargo test -p monte-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live Lighter API"]
    async fn live_api_names_recorded_markets_as_before() {
        let config: Value = recorded_config();
        let markets = config["markets"].as_array().unwrap();
        let indexes: Vec<i64> = markets
            .iter()
            .map(|market| market["market_index"].as_i64().unwrap())
            .collect();
        let definitions = fetch_definitions(&reqwest::Client::new(), DEFAULT_REST_URL, &indexes)
            .await
            .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            let symbol = market["symbol"].as_str().unwrap();
            assert_eq!(definition.symbol(), format!("{symbol}USDCP"));
            assert_eq!(definition.market_dir(), symbol);
        }
    }
}
