//! Assembling the Bitget live venue (a USDT-settled perpetual of a unified
//! trading account) from runtime config and the environment.
//!
//! Credentials come from `api_key_env` (`BITGET_API_KEY`), `api_secret_env`
//! (`BITGET_API_SECRET`), and `api_passphrase_env` (`BITGET_API_PASSPHRASE`)
//! in the `--secrets-env` file. Startup claims an exclusive lock on the API
//! key, reads the account's `uid` without changing anything and claims the
//! account too, then the venue checks the account (unified, one-way, crossed
//! margin, leverage), the instrument and tick, refuses an order resting on
//! any other market, sets leverage if asked to, cancels resting orders on the
//! contract, reads the starting position, subscribes to the private `order`
//! and `fill` channels, and arms the dead-man switch.

use crate::RuntimeBuildError;
use crate::worker_venue::{LiveVenueHandles, WorkerLiveExecutionVenue, guard};
use monte_config::{BitgetDeadManSwitchConfig, BitgetVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::bitget::{
    BitgetCredentials, BitgetDeadManSwitch, BitgetLiveConfig, BitgetNetwork, Category,
    DEFAULT_BATCH_CANCEL_PER_SEC, MarketDefinition, MarketId, api_key_fingerprint,
    connect_bitget_live_venue, fetch_bitget_account_uid, fetch_definition_blocking,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn bitget_venue_config(venue: &VenueConfig) -> Result<&BitgetVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Bitget(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn bitget_shutdown_grace(venue: &BitgetVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Mainnet, or the configured `rest_url` and `websocket_url`.
pub fn bitget_network(venue: &BitgetVenueConfig) -> Result<BitgetNetwork, String> {
    BitgetNetwork::with_overrides(venue.rest_url.as_deref(), venue.websocket_url.as_deref())
}

pub fn bitget_credentials(venue: &BitgetVenueConfig) -> Result<BitgetCredentials, String> {
    Ok(BitgetCredentials {
        api_key: strategy_key::from_env_named(venue.api_key_env())?,
        secret_key: strategy_key::from_env_named(venue.api_secret_env())?,
        passphrase: strategy_key::from_env_named(venue.api_passphrase_env())?,
    })
}

/// The account label wallet telemetry shows: the API key's non-secret
/// fingerprint, once the key, secret, and passphrase are in the environment.
pub fn bitget_account(venue: &BitgetVenueConfig) -> Result<String, String> {
    let credentials = bitget_credentials(venue)?;
    Ok(format!(
        "bitget:{}",
        api_key_fingerprint(&credentials.api_key)
    ))
}

/// The Bitget account (`uid`) the venue's key trades, read from its
/// settings without changing anything.
pub fn bitget_account_uid(venue: &BitgetVenueConfig) -> Result<String, String> {
    let network = bitget_network(venue)?;
    let credentials = bitget_credentials(venue)?;
    fetch_bitget_account_uid(&network, &credentials).map_err(|error| error.to_string())
}

/// The traded perpetual's definition, read from Bitget's public instruments.
pub fn bitget_definition(venue: &BitgetVenueConfig) -> Result<MarketDefinition, String> {
    let network = bitget_network(venue)?;
    let symbol = venue.symbol.clone().ok_or("Missing Bitget symbol")?;
    fetch_definition_blocking(
        network.rest_url(),
        MarketId {
            category: Category::Perp,
            symbol,
        },
    )
}

/// The venue's order entry config, read from runtime config and the
/// environment.
pub fn bitget_live_config(
    venue: &BitgetVenueConfig,
) -> Result<BitgetLiveConfig, RuntimeBuildError> {
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    let tick_size = venue
        .tick_size
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    let symbol = venue
        .symbol
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.symbol"))?;
    let leverage = venue
        .leverage
        .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32;
    Ok(BitgetLiveConfig {
        instrument,
        category: Category::Perp,
        symbol,
        tick_size,
        network: bitget_network(venue).map_err(venue_error)?,
        credentials: bitget_credentials(venue).map_err(venue_error)?,
        leverage,
        set_leverage_at_startup: venue.set_leverage_at_startup,
        dead_man_switch: match venue.dead_man_switch {
            BitgetDeadManSwitchConfig::Required => BitgetDeadManSwitch::Required,
            BitgetDeadManSwitchConfig::Off => BitgetDeadManSwitch::Off,
        },
        batch_cancel_per_sec: venue
            .batch_cancel_per_sec
            .unwrap_or(DEFAULT_BATCH_CANCEL_PER_SEC),
        orders_per_second: venue.orders_per_second,
        dcp_lease: None,
        order_snapshot: None,
    })
}

pub fn build_bitget_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    build_bitget_live_venue_with(venue_config, &LiveVenueHandles::default())
}

/// [`build_bitget_live_venue`], with the lease its dead-man switch is kept
/// under and the place it leaves its order snapshot.
pub fn build_bitget_live_venue_with(
    venue_config: &VenueConfig,
    handles: &LiveVenueHandles,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = bitget_venue_config(venue_config)?;
    let mut config = bitget_live_config(venue)?;
    config.dcp_lease.clone_from(&handles.dcp_lease);
    config.order_snapshot.clone_from(&handles.order_snapshot);
    crate::wallet_lock::claim_bitget_api_key(&config.credentials.api_key)?;
    let uid = fetch_bitget_account_uid(&config.network, &config.credentials)
        .map_err(|error| venue_error(error.to_string()))?;
    crate::wallet_lock::claim_bitget_account(&uid)?;

    let (live, info) =
        connect_bitget_live_venue(config).map_err(|error| venue_error(error.to_string()))?;
    let rules = crate::order_rules::bitget_order_rules(&info.definition).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("Bitget: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn venue(json: &str) -> BitgetVenueConfig {
        match serde_json::from_str::<VenueConfig>(json).unwrap() {
            VenueConfig::Bitget(venue) => venue,
            other => panic!("expected a Bitget venue, got {other:?}"),
        }
    }

    /// Config becomes the venue's order entry config: the safe defaults
    /// unset (dead-man switch required, no leverage change, the venue's
    /// batch-cancel rate, no frame cap), each setting as configured.
    #[test]
    fn config_becomes_the_order_entry_config() {
        // Names only this test reads.
        unsafe {
            std::env::set_var("BITGET_RUNTIME_TEST_KEY", "test-key");
            std::env::set_var("BITGET_RUNTIME_TEST_SECRET", "test-secret");
            std::env::set_var("BITGET_RUNTIME_TEST_PASS", "test-pass");
        }
        let keys = r#""api_key_env": "BITGET_RUNTIME_TEST_KEY",
            "api_secret_env": "BITGET_RUNTIME_TEST_SECRET",
            "api_passphrase_env": "BITGET_RUNTIME_TEST_PASS""#;
        let minimal = venue(&format!(
            r#"{{"type": "Bitget", "instrument": "BITGET.ETHUSDTP", "symbol": "ETHUSDT",
                "tick_size": 0.01, "leverage": 5, {keys}}}"#
        ));
        let config = bitget_live_config(&minimal).unwrap();
        assert_eq!(config.instrument.as_str(), "BITGET.ETHUSDTP");
        assert_eq!(config.category, Category::Perp);
        assert_eq!(config.symbol, "ETHUSDT");
        assert_eq!(config.leverage, 5);
        assert!(!config.set_leverage_at_startup);
        assert_eq!(config.dead_man_switch, BitgetDeadManSwitch::Required);
        assert_eq!(config.batch_cancel_per_sec, DEFAULT_BATCH_CANCEL_PER_SEC);
        assert_eq!(config.orders_per_second, None);
        assert_eq!(config.network, BitgetNetwork::mainnet());
        assert_eq!(config.credentials.passphrase, "test-pass");
        assert_eq!(
            bitget_account(&minimal).unwrap(),
            format!("bitget:{}", api_key_fingerprint("test-key"))
        );

        let full = venue(&format!(
            r#"{{"type": "Bitget", "instrument": "BITGET.ETHUSDTP", "symbol": "ETHUSDT",
                "tick_size": 0.01, "leverage": 3, "set_leverage_at_startup": true,
                "dead_man_switch": "off", "batch_cancel_per_sec": 2, "orders_per_second": 50,
                "rest_url": "https://rest.example.invalid",
                "websocket_url": "wss://ws.example.invalid/v3/ws/private", {keys}}}"#
        ));
        let config = bitget_live_config(&full).unwrap();
        assert_eq!(config.leverage, 3);
        assert!(config.set_leverage_at_startup);
        assert_eq!(config.dead_man_switch, BitgetDeadManSwitch::Off);
        assert_eq!(config.batch_cancel_per_sec, 2);
        assert_eq!(config.orders_per_second, Some(50));
        assert_eq!(config.network.rest_url(), "https://rest.example.invalid");
        assert_eq!(
            config.network.ws_url(),
            "wss://ws.example.invalid/v3/ws/private"
        );
    }

    /// The frame cap config accepts is the one order entry accepts.
    #[test]
    fn config_and_order_entry_agree_on_the_frame_cap() {
        assert_eq!(
            monte_config::BITGET_ORDERS_PER_SECOND,
            monte_venues::bitget::ORDERS_PER_SECOND
        );
    }

    /// A key missing from the environment fails before anything is read.
    #[test]
    fn a_missing_key_is_named() {
        let missing = venue(
            r#"{"type": "Bitget", "instrument": "BITGET.ETHUSDTP", "symbol": "ETHUSDT",
                "tick_size": 0.01, "leverage": 5,
                "api_key_env": "BITGET_RUNTIME_TEST_UNSET_KEY"}"#,
        );
        let error = bitget_account_uid(&missing).unwrap_err();
        assert!(error.contains("BITGET_RUNTIME_TEST_UNSET_KEY"), "{error}");
    }
}
