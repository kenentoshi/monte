//! Assembling the Bitget live venue (a USDT-settled perpetual of a unified
//! trading account) from runtime config and the environment.

use crate::RuntimeBuildError;
use crate::worker_venue::{LiveVenueHandles, WorkerLiveExecutionVenue, guard};
use monte_config::{
    BitgetDeadManSwitchConfig, BitgetPrivateWsModeConfig, BitgetStpModeConfig, BitgetVenueConfig,
    PassivePacerPolicy,
};
use monte_strategy::OrderSizeRules;
use monte_venues::bitget::{
    BitgetCredentials, BitgetLiveConfig, BitgetNetwork, BitgetPrivateWsMode, BitgetStpMode,
    BitgetStpModes, ClassReserve, DEFAULT_BATCH_CANCEL_PER_SEC, api_key_fingerprint,
    connect_bitget_live_venue, fetch_bitget_account_uid,
};
use monte_venues::strategy_key::from_env_named;
use std::time::Duration;

pub fn bitget_shutdown_grace(venue: &BitgetVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Mainnet, or the configured `rest_url` and `websocket_url`.
pub fn bitget_network(venue: &BitgetVenueConfig) -> Result<BitgetNetwork, String> {
    BitgetNetwork::new(venue.rest_url.as_deref(), venue.websocket_url.as_deref())
}

pub fn bitget_credentials(venue: &BitgetVenueConfig) -> Result<BitgetCredentials, String> {
    Ok(BitgetCredentials {
        api_key: from_env_named(venue.api_key_env())?,
        secret_key: from_env_named(venue.api_secret_env())?,
        passphrase: from_env_named(venue.api_passphrase_env())?,
    })
}

/// The account label wallet telemetry shows: the API key's non-secret
/// fingerprint, once all credentials are in the environment.
pub fn bitget_account(venue: &BitgetVenueConfig) -> Result<String, String> {
    let key = bitget_credentials(venue)?.api_key;
    Ok(format!("bitget:{}", api_key_fingerprint(&key)))
}

/// The account (`uid`) the venue's key trades, read without changing anything.
pub fn bitget_account_uid(venue: &BitgetVenueConfig) -> Result<String, String> {
    fetch_bitget_account_uid(&bitget_network(venue)?, &bitget_credentials(venue)?)
}

/// The venue's order entry config, from runtime config and the environment.
pub fn bitget_live_config(
    venue: &BitgetVenueConfig,
) -> Result<BitgetLiveConfig, RuntimeBuildError> {
    let missing = RuntimeBuildError::MissingField;
    let leverage = venue.leverage.ok_or(missing("venue.leverage"))?;
    let instrument = venue.instrument.clone();
    let batch_cancels = venue.batch_cancel_per_sec;
    Ok(BitgetLiveConfig {
        instrument: instrument.ok_or(missing("venue.instrument"))?,
        symbol: venue.symbol.clone().ok_or(missing("venue.symbol"))?,
        tick_size: venue.tick_size.ok_or(missing("venue.tick_size"))?,
        network: bitget_network(venue).map_err(venue_error)?,
        credentials: bitget_credentials(venue).map_err(venue_error)?,
        leverage: leverage as u32,
        set_leverage_at_startup: venue.set_leverage_at_startup,
        dead_man_switch: venue.dead_man_switch == BitgetDeadManSwitchConfig::Required,
        batch_cancel_per_sec: batch_cancels.unwrap_or(DEFAULT_BATCH_CANCEL_PER_SEC),
        orders_per_second: venue.orders_per_second,
        class_reserve: venue.class_reserve.map(|reserve| ClassReserve {
            cancel: reserve.cancel,
            hedge: reserve.hedge,
            reduce: reserve.reduce,
        }),
        open_max_wait: venue.open_max_wait_ms.map(Duration::from_millis),
        fail_fast_passives: venue.passive_pacer_policy == PassivePacerPolicy::FailFast,
        stp_modes: bitget_stp_modes(venue),
        private_ws_mode: match venue.private_ws_mode {
            BitgetPrivateWsModeConfig::Single => BitgetPrivateWsMode::Single,
            BitgetPrivateWsModeConfig::SplitThreeLane => BitgetPrivateWsMode::SplitThreeLane,
        },
        dcp_lease: None,
        order_snapshot: None,
    })
}

/// What the placements of a session on `venue` state for self-trade
/// prevention: the value [`bitget_live_config`] hands the session, which
/// writes them from it.
pub fn bitget_stp_modes(venue: &BitgetVenueConfig) -> BitgetStpModes {
    let mode = |mode| match mode {
        BitgetStpModeConfig::None => BitgetStpMode::None,
        BitgetStpModeConfig::CancelTaker => BitgetStpMode::CancelTaker,
        BitgetStpModeConfig::CancelMaker => BitgetStpMode::CancelMaker,
        BitgetStpModeConfig::CancelBoth => BitgetStpMode::CancelBoth,
    };
    BitgetStpModes {
        taking: mode(venue.stp_mode),
        post_only: mode(venue.post_only_stp_mode),
    }
}

/// Claims the API key, then the account it reads without changing anything,
/// before the venue checks and changes the account.
pub fn build_bitget_live_venue(
    venue: &BitgetVenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    build_bitget_live_venue_with(venue, &LiveVenueHandles::default())
}

/// [`build_bitget_live_venue`], with the lease its dead-man switch is kept
/// under and the place it leaves its order snapshot.
pub fn build_bitget_live_venue_with(
    venue: &BitgetVenueConfig,
    handles: &LiveVenueHandles,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let mut config = bitget_live_config(venue)?;
    config.dcp_lease.clone_from(&handles.dcp_lease);
    config.order_snapshot.clone_from(&handles.order_snapshot);
    crate::wallet_lock::claim_bitget_api_key(&config.credentials.api_key)?;
    let uid = fetch_bitget_account_uid(&config.network, &config.credentials);
    crate::wallet_lock::claim_bitget_account(&uid.map_err(venue_error)?)?;
    let live = connect_bitget_live_venue(config);
    let (live, definition) = live.map_err(|error| venue_error(error.to_string()))?;
    let rules = crate::order_rules::bitget_order_rules(&definition).map_err(venue_error)?;
    let notional = venue.max_order_quote_notional;
    Ok((guard(live, venue.max_order_quantity, notional), rules))
}

fn venue_error(message: String) -> RuntimeBuildError {
    RuntimeBuildError::Venue(format!("Bitget: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_config::VenueConfig;
    use serde_json::{Value, json};

    /// A key missing from the environment is named before anything is read.
    #[test]
    fn config_becomes_the_order_entry_config() {
        let live = |key: &str, set: Value| {
            let venue = json!({"type": "Bitget", "instrument": "BITGET.ETHUSDTP",
                "symbol": "ETHUSDT", "tick_size": 0.01, "leverage": 5, "api_key_env": key,
                "api_secret_env": key, "api_passphrase_env": key, "dead_man_switch": set["dms"],
                "set_leverage_at_startup": set["set"], "orders_per_second": set["cap"],
                "class_reserve": set["reserve"], "open_max_wait_ms": set["wait"],
                "passive_pacer_policy": set["policy"].as_str().unwrap_or("queue"),
                "stp_mode": set["stp"].as_str().unwrap_or("none"),
                "post_only_stp_mode": set["post_only_stp"].as_str().unwrap_or("none")});
            let VenueConfig::Bitget(venue) = serde_json::from_value(venue).unwrap() else {
                panic!("expected a Bitget venue");
            };
            bitget_live_config(&venue)
        };
        // A name only this test reads.
        unsafe { std::env::set_var("BITGET_RUNTIME_TEST", "secret") };
        for (dms, set, cap) in [("required", false, None), ("off", true, Some(50))] {
            let settings = json!({"dms": dms, "set": set, "cap": cap});
            let config = live("BITGET_RUNTIME_TEST", settings).unwrap();
            assert_eq!((config.symbol.as_str(), config.leverage), ("ETHUSDT", 5));
            assert_eq!(config.dead_man_switch, dms == "required");
            assert_eq!(config.set_leverage_at_startup, set);
            assert_eq!(config.orders_per_second, cap);
            assert_eq!(config.batch_cancel_per_sec, DEFAULT_BATCH_CANCEL_PER_SEC);
            assert_eq!(config.network, BitgetNetwork::new(None, None).unwrap());
            assert!(config.class_reserve.is_none() && config.open_max_wait.is_none());
            assert!(!config.fail_fast_passives);
            assert_eq!(config.stp_modes, BitgetStpModes::default());
        }
        let reserve = json!({"cancel": 18, "hedge": 1, "reduce": 10});
        let tiered = json!({"dms": "off", "set": false, "cap": 50, "reserve": reserve, "wait": 75});
        let config = live("BITGET_RUNTIME_TEST", tiered).unwrap();
        let reserve = config.class_reserve.unwrap();
        assert_eq!((reserve.cancel, reserve.hedge, reserve.reduce), (18, 1, 10));
        assert_eq!(config.open_max_wait, Some(Duration::from_millis(75)));
        let policy = json!({"dms": "off", "set": false, "policy": "fail_fast"});
        assert!(
            live("BITGET_RUNTIME_TEST", policy)
                .unwrap()
                .fail_fast_passives
        );
        for (stp, mode) in [
            ("cancel_taker", BitgetStpMode::CancelTaker),
            ("cancel_maker", BitgetStpMode::CancelMaker),
            ("cancel_both", BitgetStpMode::CancelBoth),
        ] {
            let one = json!({"dms": "off", "set": false, "stp": stp});
            let config = live("BITGET_RUNTIME_TEST", one).unwrap();
            let modes = |taking, post_only| BitgetStpModes { taking, post_only };
            assert_eq!(config.stp_modes, modes(mode, BitgetStpMode::None));
            let other = json!({"dms": "off", "set": false, "post_only_stp": stp});
            let config = live("BITGET_RUNTIME_TEST", other).unwrap();
            assert_eq!(config.stp_modes, modes(BitgetStpMode::None, mode));
        }
        let unset = live("BITGET_UNSET", json!({"dms": "off", "set": false}));
        assert!(unset.unwrap_err().to_string().contains("BITGET_UNSET"));
    }
}
