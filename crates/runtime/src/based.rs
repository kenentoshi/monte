//! Assembling the Based (Atlas on Zero chain) live venue from runtime config
//! and the environment.
//!
//! Market filters (`PRICE_FILTER`, `LOT_SIZE`, `MIN_NOTIONAL` / `NOTIONAL`)
//! are read from Based's `exchangeInfo` at startup. Secrets come from
//! `api_key_env` (default `BASED_API_KEY`) and `api_secret_env` (default
//! `BASED_API_SECRET`) in `--secrets-env`; both HMAC-SHA256 secrets and
//! Ed25519 PKCS#8 PEM keys are supported. Startup claims a process lock on the
//! API key's fingerprint so two live strategies cannot share one key.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard, offchain_shutdown_grace};
use monte_config::{BasedCategoryConfig, BasedNetworkConfig, BasedVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::based::{BasedLiveConfig, BasedNetwork, Category, connect_based_live_venue};
use monte_venues::{signing::api_key_fingerprint, strategy_key};
use std::time::Duration;

pub fn based_venue_config(venue: &VenueConfig) -> Result<&BasedVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Based(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn based_shutdown_grace(venue: &BasedVenueConfig) -> Duration {
    offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn based_network(venue: &BasedVenueConfig) -> BasedNetwork {
    match venue.network.unwrap_or_default() {
        BasedNetworkConfig::Mainnet => BasedNetwork::Mainnet,
        BasedNetworkConfig::Testnet => BasedNetwork::Testnet,
    }
}

pub fn based_category(venue: &BasedVenueConfig) -> Result<Category, String> {
    match venue.resolved_category() {
        Some(BasedCategoryConfig::Spot) => Ok(Category::Spot),
        Some(BasedCategoryConfig::Perp) => Ok(Category::Perp),
        None => Err("venue.category or a valid BASED.<symbol> instrument is required".to_owned()),
    }
}

/// Safe non-secret account label for wallet telemetry (`based:<category>:<fingerprint>`),
/// after confirming both API key and secret env vars are set.
pub fn based_account_label(venue: &BasedVenueConfig) -> Result<String, String> {
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let _api_secret = strategy_key::from_env_named(venue.api_secret_env())?;
    let category = based_category(venue)?;
    Ok(format!(
        "based:{}:{}",
        category.as_str(),
        api_key_fingerprint(&api_key)
    ))
}

/// Connect to Based (perpetual or spot) and start the `based-oe` worker venue.
pub fn build_based_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = based_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let symbol = venue
        .symbol
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.symbol"))?;
    let category = based_category(venue).map_err(venue_error)?;
    let leverage = match category {
        Category::Perp => Some(
            venue
                .leverage
                .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32,
        ),
        Category::Spot => None,
    };
    let network = based_network(venue);
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret = strategy_key::from_env_named(venue.api_secret_env()).map_err(venue_error)?;

    crate::wallet_lock::claim_based_api_key(&api_key)?;

    let (live, definition) = connect_based_live_venue(BasedLiveConfig {
        instrument,
        category,
        symbol,
        tick_size,
        leverage,
        rest_url: network.rest_url().to_owned(),
        user_stream_url: network.user_stream_url(),
        api_key,
        api_secret,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    let order_rules = crate::order_rules::based_order_rules(&definition).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("Based: {message}"))
}
