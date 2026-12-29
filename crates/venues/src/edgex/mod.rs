//! EdgeX V2 linear perpetuals. Contract IDs, unlike display aliases, are stable.
use crate::market_rest::{DistinctNames, get_json, parse_positive_decimal, validate_symbol};
use serde::{Deserialize, Serialize};

pub const VENUE: &str = "EDGEX";
pub const REST: &str = "https://edgex-prod-v2.edgex.exchange";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub contract_id: String,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MarketDefinition {
    pub schema_version: u32,
    pub venue: String,
    pub instrument: String,
    pub contract_id: String,
    pub tick_size: String,
    pub size_step: String,
    pub min_order_size: String,
    pub max_order_size: String,
    pub resolution: String,
    pub quote_coin_id: String,
    pub quote_resolution: String,
    pub maker_fee: String,
    pub taker_fee: String,
    pub chain_id: String,
    pub contract_address: String,
    pub enable_trade: bool,
}

#[derive(Deserialize)]
struct Response {
    code: String,
    data: Metadata,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    contract_list: Vec<Contract>,
    coin_list: Vec<Coin>,
    global: Global,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Global {
    native_chain_id: String,
    contract_address: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Coin {
    coin_id: String,
    coin_name: String,
    resolution: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
    contract_id: String,
    contract_name: String,
    quote_coin_id: String,
    tick_size: String,
    step_size: String,
    min_order_size: String,
    max_order_size: String,
    resolution: String,
    default_maker_fee_rate: String,
    default_taker_fee_rate: String,
    enable_trade: bool,
}

pub async fn definitions(
    http: &reqwest::Client,
    base: &str,
    ids: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let response: Response = get_json(
        http,
        VENUE,
        &format!(
            "{}/api/v2/public/meta/getMetaData",
            base.trim_end_matches('/')
        ),
    )
    .await?;
    if response.code != "SUCCESS" {
        return Err(response.code);
    }
    resolve(response.data, ids)
}
fn resolve(meta: Metadata, ids: &[MarketId]) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("EdgeX");
    ids.iter()
        .map(|id| {
            let c = meta
                .contract_list
                .iter()
                .find(|c| c.contract_id == id.contract_id)
                .ok_or_else(|| format!("unknown EdgeX contract {}", id.contract_id))?;
            let quote = meta
                .coin_list
                .iter()
                .find(|q| q.coin_id == c.quote_coin_id)
                .ok_or("missing quote coin")?;
            validate_symbol("contractName", &c.contract_name)?;
            if quote.coin_name != "USDC"
                || !c.contract_name.ends_with("USDC")
                || c.contract_id.parse::<u64>().is_err()
            {
                return Err("expected numeric EdgeX USDC contract".into());
            }
            for raw in [
                &c.tick_size,
                &c.step_size,
                &c.min_order_size,
                &c.max_order_size,
            ] {
                parse_positive_decimal(raw).ok_or("invalid EdgeX order grid")?;
            }
            let instrument = format!("EDGEX.{}P", c.contract_name);
            names.insert(&instrument, &c.contract_id)?;
            Ok(MarketDefinition {
                schema_version: 1,
                venue: VENUE.into(),
                instrument,
                contract_id: c.contract_id.clone(),
                tick_size: c.tick_size.clone(),
                size_step: c.step_size.clone(),
                min_order_size: c.min_order_size.clone(),
                max_order_size: c.max_order_size.clone(),
                resolution: c.resolution.clone(),
                quote_coin_id: c.quote_coin_id.clone(),
                quote_resolution: quote.resolution.clone().ok_or("missing quote resolution")?,
                maker_fee: c.default_maker_fee_rate.clone(),
                taker_fee: c.default_taker_fee_rate.clone(),
                chain_id: meta.global.native_chain_id.clone(),
                contract_address: meta.global.contract_address.clone(),
                enable_trade: c.enable_trade,
            })
        })
        .collect()
}

mod live;
mod rest;
mod signing;
pub use live::connect;
pub use rest::{Account, BalanceSession};

#[cfg(test)]
mod tests;
