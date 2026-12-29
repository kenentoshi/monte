//! Assembling the Coinbase Advanced Trade spot live venue from runtime config
//! and the environment.
//!
//! Product grids and minimums come from `GET /api/v3/brokerage/products/{id}`
//! at startup; the config names the instrument, `product_id`, `tick_size`, and
//! `target_base_quantity`. Secrets come from `--secrets-env`: the CDP API key
//! name (`api_key_name_env`, default `COINBASE_API_KEY_NAME`) and private key
//! (`private_key_env`, default `STRATEGY_PRIVATE_KEY`, Ed25519 or ECDSA P-256).

use crate::RuntimeBuildError;
use crate::order_rules::coinbase_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{CoinbaseVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::coinbase::{
    CoinbaseLiveConfig, CoinbaseSigner, DEFAULT_BROKERAGE_REST_URL, DEFAULT_USER_WS_URL,
    connect_coinbase_live_venue, fetch_brokerage_product_blocking, fetch_portfolio_id_blocking,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn coinbase_venue_config(
    venue: &VenueConfig,
) -> Result<&CoinbaseVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Coinbase(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn coinbase_shutdown_grace(venue: &CoinbaseVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn coinbase_api_key_name(venue: &CoinbaseVenueConfig) -> Result<String, String> {
    Ok(strategy_key::from_env_named(venue.api_key_name_env())?
        .trim()
        .to_owned())
}

pub fn coinbase_signer(
    venue_config: &VenueConfig,
    venue: &CoinbaseVenueConfig,
) -> Result<CoinbaseSigner, String> {
    let api_key_name = coinbase_api_key_name(venue)?;
    let private_key = strategy_key::from_env_named(venue_config.private_key_env())?;
    CoinbaseSigner::new(&api_key_name, &private_key)
}

/// Split a Coinbase spot `product_id` (e.g. `MON-USD`) into `(base, quote)`.
pub fn coinbase_currencies(product_id: &str) -> Result<(String, String), String> {
    let (base, quote) = product_id
        .split_once('-')
        .filter(|(b, q)| !b.is_empty() && !q.is_empty() && !q.contains('-'))
        .ok_or_else(|| format!("invalid Coinbase product_id {product_id:?}"))?;
    Ok((base.to_owned(), quote.to_owned()))
}

/// Connect to Coinbase Advanced Trade and start the spot order-entry worker.
pub fn build_coinbase_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = coinbase_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let product_id = venue
        .product_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.product_id"))?;

    let api_key_name = coinbase_api_key_name(venue).map_err(venue_error)?;
    let private_key =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    let signer = CoinbaseSigner::new(&api_key_name, &private_key).map_err(venue_error)?;

    crate::wallet_lock::claim_coinbase_api_key(&api_key_name)?;
    if let Some(portfolio_id) =
        fetch_portfolio_id_blocking(DEFAULT_BROKERAGE_REST_URL, &signer).map_err(venue_error)?
    {
        crate::wallet_lock::claim_coinbase_portfolio(&portfolio_id)?;
    }

    let product =
        fetch_brokerage_product_blocking(DEFAULT_BROKERAGE_REST_URL, &product_id, &signer)
            .map_err(venue_error)?;
    let (_, units) = product.into_spot_definition().map_err(venue_error)?;
    let order_rules = coinbase_order_rules(&units).map_err(venue_error)?;

    let live = connect_coinbase_live_venue(CoinbaseLiveConfig {
        instrument,
        product_id,
        tick_size,
        rest_url: DEFAULT_BROKERAGE_REST_URL.to_owned(),
        websocket_url: DEFAULT_USER_WS_URL.to_owned(),
        api_key_name,
        private_key,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        order_rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Coinbase: {message}"))
}
