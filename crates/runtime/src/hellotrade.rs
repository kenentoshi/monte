//! Assembling the HelloTrade live venue from runtime config and the environment.
//!
//! The instrument's units (ID, precisions, minimum size) come from HelloTrade;
//! the config names the instrument, its tick, and HelloTrade's symbol for it.
//! The only secret is `STRATEGY_PRIVATE_KEY`, from the `--secrets-env` file:
//! it signs every order, and startup refuses a wallet another live strategy
//! holds. The wallet needs HelloTrade app access and USDC collateral; the
//! venue trades cross margin and sets the instrument's leverage at startup.

use crate::RuntimeBuildError;
use crate::order_rules::hellotrade_order_rules;
use crate::worker_venue::{WorkerLiveExecutionVenue, guard};
use monte_config::{HelloTradeNetworkConfig, HelloTradeVenueConfig, VenueConfig};
use monte_core::InstrumentId;
use monte_execution::FeeBps;
use monte_strategy::OrderSizeRules;
use monte_venues::fees::default_fee_bps;
use monte_venues::hellotrade::{
    HelloTradeLiveConfig, HelloTradeNetwork, connect_hellotrade_live_venue,
};
use monte_venues::strategy_key;
use std::time::Duration;

pub fn hellotrade_venue_config(
    venue: &VenueConfig,
) -> Result<&HelloTradeVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::HelloTrade(venue) => Ok(venue),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

pub fn hellotrade_shutdown_grace(venue: &HelloTradeVenueConfig) -> Duration {
    crate::worker_venue::offchain_shutdown_grace(venue.shutdown_grace_secs)
}

/// Connect to HelloTrade and start the venue. Startup cancels the orders the
/// account already rests on the instrument, reads the instrument, sets its
/// leverage, and opens an authenticated session; it places no order.
/// The venue's fees, each side from config if it sets it, else the
/// instrument's default.
fn hellotrade_fees(
    venue: &HelloTradeVenueConfig,
    instrument: &InstrumentId,
) -> Result<FeeBps, RuntimeBuildError> {
    let default = default_fee_bps(instrument.as_str());
    let side = |given: Option<f64>, default: Option<f64>, field: &str| {
        given.or(default).ok_or_else(|| {
            venue_error(format!(
                "{instrument} has no default fees; set venue.{field}"
            ))
        })
    };
    let maker = side(
        venue.maker_fee_bps,
        default.map(FeeBps::maker_bps),
        "maker_fee_bps",
    )?;
    let taker = side(
        venue.taker_fee_bps,
        default.map(FeeBps::taker_bps),
        "taker_fee_bps",
    )?;
    FeeBps::new(maker, taker).map_err(venue_error)
}

pub fn build_hellotrade_live_venue(
    venue_config: &VenueConfig,
) -> Result<(WorkerLiveExecutionVenue, OrderSizeRules), RuntimeBuildError> {
    let venue = hellotrade_venue_config(venue_config)?;
    let (instrument, tick_size) = crate::instrument_and_tick_size(venue_config)?;
    let native_id = venue
        .native_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.native_id"))?;
    // Validation keeps it a whole number in range.
    let leverage = venue
        .leverage
        .ok_or(RuntimeBuildError::MissingField("venue.leverage"))? as u32;
    let network = match venue.network.unwrap_or_default() {
        HelloTradeNetworkConfig::Mainnet => HelloTradeNetwork::Mainnet,
        HelloTradeNetworkConfig::Testnet => HelloTradeNetwork::Testnet,
    };
    // Fills do not report their fee, so each is charged these.
    let fees = hellotrade_fees(venue, &instrument)?;
    let private_key_hex =
        strategy_key::from_env_named(venue_config.private_key_env()).map_err(venue_error)?;
    let address = strategy_key::address(&private_key_hex).map_err(venue_error)?;
    crate::wallet_lock::claim(&address)?;

    let (live, instrument_meta) = connect_hellotrade_live_venue(HelloTradeLiveConfig {
        instrument,
        native_id,
        tick_size,
        trading_url: network.trading_url().to_owned(),
        market_data_url: network.market_data_url().to_owned(),
        api_url: network.api_url().to_owned(),
        vault_domain: network.vault_domain(),
        private_key_hex,
        fees,
        leverage,
    })
    .map_err(|error| venue_error(error.to_string()))?;
    // Dropping the venue on an error stops it: it has sent no order.
    let order_rules = hellotrade_order_rules(&instrument_meta).map_err(venue_error)?;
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
    RuntimeBuildError::Venue(format!("HelloTrade: {message}"))
}
