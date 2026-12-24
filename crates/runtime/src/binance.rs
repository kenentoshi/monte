//! Assembling the Binance live venue (Spot or USD-M perpetual) from runtime
//! config and the environment.
//!
//! Market filters (`PRICE_FILTER`, `LOT_SIZE`, `NOTIONAL` / `MIN_NOTIONAL`)
//! are read from Binance's `exchangeInfo` at startup. Secrets come from
//! `api_key_env` (default `BINANCE_API_KEY`) and `api_secret_env` (default
//! `BINANCE_API_SECRET`) in `--secrets-env`; both HMAC-SHA256 secrets and
//! Ed25519 PKCS#8 PEM keys are supported. Startup claims a process lock on the
//! API key's fingerprint so two live strategies cannot share one key. With
//! `live_gate = "required"`, the venue also locks the account's market, for as
//! long as it holds Binance's dead-man switch.

use crate::RuntimeBuildError;
use crate::wallet_lock::WALLET_LOCK_DIR_ENV;
use crate::worker_venue::{LiveVenueHandles, WorkerLiveExecutionVenue, guard};
use monte_config::{
    BinanceCategoryConfig, BinanceFuturesLineConfig, BinanceNetworkConfig, BinanceVenueConfig,
    VenueConfig,
};
use monte_strategy::OrderSizeRules;
use monte_venues::binance::{
    BinanceLiveConfig, BinanceLiveGate, BinanceNetwork, Category, DmsTiming, FEE_TOLERANCE_BPS,
    FeeRates, FuturesLine, connect_binance_live_venue,
};
use monte_venues::bitget::DcpLease;
use monte_venues::{signing::api_key_fingerprint, strategy_key};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// How often a gated session reads the market's rules again.
const RULES_REFRESH: Duration = Duration::from_secs(60);
/// Where `wallet_lock` keeps its locks unless `MONTE_WALLET_LOCK_DIR` is set.
const DEFAULT_LOCK_DIR: &str = "/run/monte-wallets";

pub fn binance_venue_config(
    venue: &VenueConfig,
) -> Result<&BinanceVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Binance(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn binance_shutdown_grace(venue: &BinanceVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

pub fn binance_network(venue: &BinanceVenueConfig) -> BinanceNetwork {
    match venue.network.unwrap_or_default() {
        BinanceNetworkConfig::Mainnet => BinanceNetwork::Mainnet,
        BinanceNetworkConfig::Testnet => BinanceNetwork::Testnet,
    }
}

pub fn binance_category(venue: &BinanceVenueConfig) -> Result<Category, String> {
    match venue.resolved_category() {
        Some(BinanceCategoryConfig::Spot) => Ok(Category::Spot),
        Some(BinanceCategoryConfig::Perp) => Ok(Category::Perp),
        None => Err("venue.category or a valid BINANCE.<symbol> instrument is required".to_owned()),
    }
}

/// Safe non-secret account label for wallet telemetry (`binance:<category>:<fingerprint>`),
/// after confirming both API key and secret env vars are set.
pub fn binance_account_label(venue: &BinanceVenueConfig) -> Result<String, String> {
    let api_key = strategy_key::from_env_named(venue.api_key_env())?;
    let _api_secret = strategy_key::from_env_named(venue.api_secret_env())?;
    let category = binance_category(venue)?;
    Ok(format!(
        "binance:{}:{}",
        category.as_str(),
        api_key_fingerprint(&api_key)
    ))
}

/// What a session with `live_gate = "required"` has to satisfy, or `None`.
/// `account` names the account in the lock on its market. The engine's loop
/// has to touch `engine_lease`: without one, nothing would tell a session whose
/// engine hangs to let its orders go.
fn binance_live_gate(
    venue: &BinanceVenueConfig,
    account: String,
    engine_lease: Option<&Arc<DcpLease>>,
) -> Result<Option<BinanceLiveGate>, RuntimeBuildError> {
    if !venue.requires_live_gate() {
        return Ok(None);
    }
    let engine_lease = engine_lease.map(Arc::clone).ok_or_else(|| {
        venue_error(
            "live_gate = \"required\" needs a lease the engine's loop touches".to_owned(),
        )
    })?;
    let maker_bps = venue
        .maker_cost_bps
        .ok_or(RuntimeBuildError::MissingField("venue.maker_cost_bps"))?;
    let taker_bps = venue
        .taker_cost_bps
        .ok_or(RuntimeBuildError::MissingField("venue.taker_cost_bps"))?;
    let tolerance_bps = venue.fee_tolerance_bps.unwrap_or(FEE_TOLERANCE_BPS);
    let account_probe_url = match binance_network(venue) {
        BinanceNetwork::Mainnet => Some(BinanceNetwork::Mainnet.spot_rest_url().to_owned()),
        // Testnet has no `/sapi`, and no portfolio-margin accounts.
        BinanceNetwork::Testnet => None,
    };
    Ok(Some(BinanceLiveGate {
        fees: FeeRates::new(maker_bps, taker_bps, tolerance_bps).map_err(venue_error)?,
        dms: DmsTiming::new(
            Duration::from_millis(venue.dead_man_switch_countdown_ms()),
            Duration::from_millis(venue.dead_man_switch_refresh_ms()),
        )
        .map_err(venue_error)?,
        lock_dir: std::env::var_os(WALLET_LOCK_DIR_ENV)
            .filter(|dir| !dir.is_empty())
            .map_or_else(|| PathBuf::from(DEFAULT_LOCK_DIR), PathBuf::from),
        lock_account: account,
        account_probe_url,
        rules_refresh: RULES_REFRESH,
        engine_lease,
    }))
}

/// Connect to Binance (Spot or USD-M perpetual) and start the worker venue,
/// which shares `handles`: a session behind the live gate needs the lease.
pub fn build_binance_live_venue(
    venue_config: &VenueConfig,
    handles: &LiveVenueHandles,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = binance_venue_config(venue_config)?;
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
    let category = binance_category(venue).map_err(venue_error)?;
    let leverage = match category {
        Category::Perp => Some(
            venue
                .leverage
                .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32,
        ),
        Category::Spot => None,
    };
    let network = binance_network(venue);
    let (rest_url, ws_api_url, usdm_user_stream_url) = match category {
        Category::Spot => (network.spot_rest_url(), network.spot_ws_api_url(), None),
        Category::Perp => {
            let line = match venue.futures_line() {
                BinanceFuturesLineConfig::Public => FuturesLine::Public,
                BinanceFuturesLineConfig::Dedicated => FuturesLine::Dedicated,
            };
            let usdm = line.endpoints(network).map_err(venue_error)?;
            (usdm.rest_url, usdm.ws_api_url, Some(usdm.user_stream_url))
        }
    };
    let api_key = strategy_key::from_env_named(venue.api_key_env()).map_err(venue_error)?;
    let api_secret = strategy_key::from_env_named(venue.api_secret_env()).map_err(venue_error)?;

    // Claim an exclusive lock on this API key so two strategies cannot share it.
    crate::wallet_lock::claim_binance_api_key(&api_key)?;
    // Claim the account too, so two keys on one account cannot both trade it.
    // Only Spot's `/api/v3/account` names the account (`uid`); USD-M's account
    // endpoint does not, so a perp reads the same `uid` there with its key.
    // Spot and USD-M wallets are separate, so each category has its own lock.
    let mut lock_account = api_key_fingerprint(&api_key);
    match category {
        Category::Spot => {
            if let Some(uid) =
                monte_venues::binance::fetch_spot_account_uid(rest_url, &api_key, &api_secret)
                    .map_err(venue_error)?
            {
                crate::wallet_lock::claim_binance_account("spot", uid)?;
            }
        }
        Category::Perp => match monte_venues::binance::fetch_spot_account_uid(
            network.rest_url(Category::Spot),
            &api_key,
            &api_secret,
        ) {
            Ok(Some(uid)) => {
                crate::wallet_lock::claim_binance_account("perp", uid)?;
                lock_account = uid.to_string();
            }
            // A futures-only key (such as a USD-M testnet key) cannot read
            // the Spot account; the API key lock still holds.
            Ok(None) | Err(_) => eprintln!(
                "Binance: cannot read the account uid with this key, so only the API key \
                 is locked; do not run another key on this account"
            ),
        },
    }

    let (live, definition) = connect_binance_live_venue(BinanceLiveConfig {
        instrument,
        category,
        symbol,
        tick_size,
        leverage,
        rest_url: rest_url.to_owned(),
        ws_api_url: ws_api_url.to_owned(),
        usdm_user_stream_url: usdm_user_stream_url.map(str::to_owned),
        api_key,
        api_secret,
        reduce_only_exempt: venue.reduce_only_exempt.unwrap_or(false),
        live_gate: binance_live_gate(venue, lock_account, handles.dcp_lease.as_ref())?,
    })
    .map_err(|error| venue_error(error.to_string()))?;

    let order_rules = crate::order_rules::binance_order_rules(&definition).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("Binance: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn venue(extra: &str) -> BinanceVenueConfig {
        serde_json::from_str(&format!(
            r#"{{"instrument": "BINANCE.BTCUSDTP", "symbol": "BTCUSDT"{extra}}}"#
        ))
        .unwrap()
    }

    fn gate(venue: &BinanceVenueConfig) -> Result<Option<BinanceLiveGate>, RuntimeBuildError> {
        binance_live_gate(venue, "7".into(), Some(&Arc::default()))
    }

    #[test]
    fn the_live_gate_takes_its_config_over() {
        assert!(gate(&venue("")).unwrap().is_none());

        let costs = r#", "live_gate": "required", "maker_cost_bps": 1.5, "taker_cost_bps": 4"#;
        let lease = Arc::new(DcpLease::default());
        let taken = binance_live_gate(&venue(costs), "7".into(), Some(&lease));
        let gate = taken.unwrap().unwrap();
        assert!(Arc::ptr_eq(&gate.engine_lease, &lease));
        assert_eq!(
            format!("{:?}", gate.fees),
            format!("{:?}", FeeRates::new(1.5, 4.0, FEE_TOLERANCE_BPS).unwrap())
        );
        assert_eq!(gate.dms, DmsTiming::default());
        assert_eq!(gate.lock_account, "7");
        assert_eq!(gate.account_probe_url.as_deref(), Some("https://api.binance.com"));

        let set = format!(
            r#"{costs}, "network": "testnet", "fee_tolerance_bps": 0.5,
               "dead_man_switch_countdown_ms": 60000, "dead_man_switch_refresh_ms": 15000"#
        );
        let gate = self::gate(&venue(&set)).unwrap().unwrap();
        assert_eq!(
            format!("{:?}", gate.fees),
            format!("{:?}", FeeRates::new(1.5, 4.0, 0.5).unwrap())
        );
        let timing = DmsTiming::new(Duration::from_secs(60), Duration::from_secs(15));
        assert_eq!(gate.dms, timing.unwrap());
        assert_eq!(gate.account_probe_url, None);
    }

    #[test]
    fn the_live_gate_needs_both_costs() {
        for costs in [r#", "maker_cost_bps": 2"#, r#", "taker_cost_bps": 4"#, ""] {
            let venue = venue(&format!(r#", "live_gate": "required"{costs}"#));
            let refused = gate(&venue).unwrap_err();
            assert!(matches!(refused, RuntimeBuildError::MissingField(_)), "{refused:?}");
        }
    }

    /// Nothing would tell a session whose engine hangs to let its orders go.
    #[test]
    fn the_live_gate_needs_a_lease_of_the_engines_loop() {
        let costs = r#", "live_gate": "required", "maker_cost_bps": 1.5, "taker_cost_bps": 4"#;
        let refused = binance_live_gate(&venue(costs), "7".into(), None).unwrap_err();
        assert!(format!("{refused:?}").contains("needs a lease"), "{refused:?}");
        assert!(binance_live_gate(&venue(""), "7".into(), None).unwrap().is_none());
    }

    /// Only a gated session takes a lease. A plain run may stop the switch once
    /// it has closed clean; a takeover has to permit that first.
    #[test]
    fn only_a_gated_session_shares_a_lease() {
        let config = |extra: &str| VenueConfig::Binance(venue(extra));
        let off = config("");
        assert!(LiveVenueHandles::for_plain_run(&off).dcp_lease.is_none());
        assert!(LiveVenueHandles::for_venue(&off).dcp_lease.is_none());
        let gated = config(r#", "live_gate": "required""#);
        let plain = LiveVenueHandles::for_plain_run(&gated).dcp_lease.unwrap();
        assert!(plain.can_disarm());
        let hooked = LiveVenueHandles::for_venue(&gated).dcp_lease.unwrap();
        assert!(!hooked.can_disarm());
    }
}
