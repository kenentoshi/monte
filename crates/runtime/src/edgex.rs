use crate::{
    RuntimeBuildError, wallet_lock,
    worker_venue::{WorkerLiveExecutionVenue, guard, offchain_shutdown_grace},
};
use monte_config::{EdgeXVenueConfig, VenueConfig};
use monte_strategy::OrderSizeRules;
use monte_venues::{
    edgex::{Account, connect},
    strategy_key,
};
use std::time::Duration;

pub(crate) fn account(v: &EdgeXVenueConfig) -> Result<Account, String> {
    let instrument = v.instrument.as_ref().ok_or("missing EdgeX instrument")?;
    account_for(v, instrument)
}

fn account_for(
    v: &EdgeXVenueConfig,
    instrument: &monte_core::InstrumentId,
) -> Result<Account, String> {
    Ok(Account {
        account_id: v.account_id,
        contract_id: v.contract_id,
        instrument: instrument.to_string(),
        api_key: strategy_key::from_env_named(v.api_key_env())?,
        secret: strategy_key::from_env_named(
            v.api_secret_env.as_deref().unwrap_or("EDGEX_API_SECRET"),
        )?,
        passphrase: strategy_key::from_env_named(
            v.passphrase_env.as_deref().unwrap_or("EDGEX_PASSPHRASE"),
        )?,
    })
}

pub(crate) fn build(
    config: &VenueConfig,
    v: &EdgeXVenueConfig,
) -> Result<(WorkerLiveExecutionVenue, Duration, OrderSizeRules), RuntimeBuildError> {
    let error = RuntimeBuildError::Venue;
    let (instrument, tick) = crate::instrument_and_tick_size(config)?;
    let account = account_for(v, &instrument).map_err(error)?;
    let key = strategy_key::from_env_named(config.private_key_env()).map_err(error)?;
    wallet_lock::claim(&strategy_key::address(&key).map_err(error)?)?;
    wallet_lock::claim_account(&format!(
        "edgex-api-{}",
        strategy_key::api_key_fingerprint(&account.api_key)
    ))?;
    wallet_lock::claim_account(&format!("edgex-{}", v.account_id))?;
    let (worker, market) = connect(account, key, tick).map_err(|e| error(e.to_string()))?;
    let rules = crate::order_rules::edgex_order_rules(&market).map_err(error)?;
    Ok((
        guard(worker, v.max_order_quantity, v.max_order_quote_notional),
        offchain_shutdown_grace(v.shutdown_grace_secs),
        rules,
    ))
}
