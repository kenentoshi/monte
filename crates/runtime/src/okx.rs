//! Assembling the OKX live venue (spot or perpetual swap) from runtime config
//! and the environment.
//!
//! Credentials come from `api_key_env` (`OKX_API_KEY`), `api_secret_env`
//! (`OKX_API_SECRET`), and `api_passphrase_env` (`OKX_API_PASSPHRASE`) in the
//! `--secrets-env` file. Startup claims an exclusive lock on the API key,
//! checks the instrument and tick, verifies `net_mode` and sets cross-margin
//! leverage for perps, cancels resting orders on the instrument (refusing to
//! start if another instrument rests orders), reads the starting position or
//! base balance, and subscribes to the `orders` channel on the private
//! WebSocket.

use crate::RuntimeBuildError;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{OkxNetworkConfig, OkxVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::okx::{
    OkxCredentials, OkxLiveConfig, OkxNetwork, connect_okx_live_venue, fetch_okx_account_uid,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn okx_venue_config(venue: &VenueConfig) -> Result<&OkxVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Okx(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn okx_shutdown_grace(venue: &OkxVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn okx_network(venue: &OkxVenueConfig) -> OkxNetwork {
    match venue.network.unwrap_or_default() {
        OkxNetworkConfig::Mainnet => OkxNetwork::Mainnet,
        OkxNetworkConfig::Testnet => OkxNetwork::Testnet,
    }
}

pub fn okx_credentials(venue: &OkxVenueConfig) -> Result<OkxCredentials, String> {
    let network = okx_network(venue);
    Ok(OkxCredentials {
        api_key: strategy_key::from_env_named(venue.api_key_env())?,
        secret_key: strategy_key::from_env_named(venue.api_secret_env())?,
        passphrase: strategy_key::from_env_named(venue.api_passphrase_env())?,
        simulated: network.is_simulated(),
    })
}

/// The account label used in wallet telemetry (an 8-char prefix of the API
/// key, never the full key, secret, or passphrase).
pub fn okx_account(venue: &OkxVenueConfig) -> Result<String, String> {
    let creds = okx_credentials(venue)?;
    let prefix: String = creds.api_key.chars().take(8).collect();
    Ok(format!("okx:{prefix}..."))
}

pub fn build_okx_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = okx_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let inst_id = venue
        .native_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.native_id"))?;
    let leverage = if venue.is_perp() {
        Some(
            venue
                .leverage
                .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32,
        )
    } else {
        None
    };
    let network = okx_network(venue);
    let credentials = okx_credentials(venue).map_err(venue_error)?;
    crate::wallet_lock::claim_okx_api_key(&credentials.api_key)?;
    let uid = fetch_okx_account_uid(network.rest_url(), &credentials)
        .map_err(|error| venue_error(error.to_string()))?;
    crate::wallet_lock::claim_okx_account(&uid)?;

    let (live, info) = connect_okx_live_venue(OkxLiveConfig {
        instrument,
        inst_id,
        tick_size,
        rest_url: network.rest_url().to_owned(),
        websocket_url: network.websocket_url().to_owned(),
        credentials,
        leverage,
    })
    .map_err(|error| venue_error(error.to_string()))?;
    let rules = crate::order_rules::okx_order_rules(&info);
    Ok((
        guard(
            live,
            venue.max_order_quantity,
            venue.max_order_quote_notional,
        ),
        rules,
    ))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("OKX: {message}"))
}
