//! Ondo Perps linear USD markets. Both live trading and recording resolve
//! the native market and its grids from the same public directory.
use crate::market_rest::{get_json, parse_positive_decimal, validate_symbol};
use serde::{Deserialize, Serialize};
pub const VENUE: &str = "ONDO";
pub const REST: &str = "https://api.ondoperps.xyz";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub market: String,
}
#[derive(Deserialize)]
struct Directory {
    result: Products,
}
#[derive(Deserialize)]
struct Products {
    perps: Perps,
}
#[derive(Deserialize)]
struct Perps {
    #[serde(rename = "tradingPairs")]
    pairs: Vec<Pair>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pair {
    market: String,
    base_increment: String,
    quote_increment: String,
    #[serde(default)]
    disabled: bool,
    trading_state: String,
}

#[derive(Serialize, Debug, Clone)]
pub struct MarketDefinition {
    pub schema_version: u32,
    pub instrument: String,
    pub market: String,
    pub base: String,
    pub quote: String,
    pub tick_size: String,
    pub quantity_step: String,
    pub min_quantity: String,
    pub trading_state: String,
}
impl Pair {
    fn definition(self) -> Result<MarketDefinition, String> {
        let base = self
            .market
            .strip_suffix("-USD.P")
            .ok_or("expected linear USD perpetual")?
            .to_ascii_uppercase();
        validate_symbol("Ondo base", &base)?;
        if self.disabled
            || parse_positive_decimal(&self.base_increment).is_none()
            || parse_positive_decimal(&self.quote_increment).is_none()
        {
            return Err(format!(
                "unavailable or invalid Ondo market {}",
                self.market
            ));
        }
        Ok(MarketDefinition {
            schema_version: 1,
            instrument: format!("ONDO.{base}USDP"),
            market: self.market,
            base,
            quote: "USD".into(),
            tick_size: self.quote_increment,
            min_quantity: self.base_increment.clone(),
            quantity_step: self.base_increment,
            trading_state: self.trading_state,
        })
    }
}
pub async fn definitions(
    http: &reqwest::Client,
    url: &str,
    ids: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let directory: Directory = get_json(
        http,
        VENUE,
        &format!("{}/v1/markets", url.trim_end_matches('/')),
    )
    .await?;
    let mut pairs = directory.result.perps.pairs;
    let mut names = std::collections::BTreeSet::new();
    ids.iter()
        .map(|id| {
            let index = pairs
                .iter()
                .position(|p| p.market == id.market)
                .ok_or_else(|| format!("unknown or duplicate Ondo market {}", id.market))?;
            let def = pairs.swap_remove(index).definition()?;
            if !names.insert(def.instrument.clone()) {
                return Err(format!("ambiguous {}", def.instrument));
            }
            Ok(def)
        })
        .collect()
}
mod account;
/// Every market's public REST and websocket shapes, for `ondo_recorder`.
pub mod public;
pub use account::Account;
mod live;
pub use live::connect_venue as connect;
