//! Live venues whose order entry runs on a worker thread (Crystal,
//! HelloTrade, Hyperliquid, Lighter, ATLAS): the one type the live runner drives for all of
//! them, and the size limits each sits behind.

use crate::{
    RuntimeBuildError, aftermath_perps, atlas, based, binance, bitget, bybit, coinbase, crystal,
    hellotrade, hyperliquid, kraken, lighter, okx, univ3, univ4,
};
use monte_config::VenueConfig;
use monte_execution::{ExecutionLimits, GuardedExecutionVenue};
use monte_strategy::OrderSizeRules;
use monte_venues::WorkerVenue;
use monte_venues::bitget::{DcpLease, OrderSnapshotHandle};
use std::sync::Arc;
use std::time::Duration;

/// A worker venue as the live runner drives it: off-thread, behind limits.
pub type WorkerLiveExecutionVenue = GuardedExecutionVenue<WorkerVenue>;

/// Default graceful-shutdown wait for off-chain worker venues whose cancels
/// are acknowledged within a round trip over REST / WebSocket.
const DEFAULT_OFFCHAIN_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

pub(crate) fn offchain_shutdown_grace(secs: Option<u64>) -> Duration {
    secs.map_or(DEFAULT_OFFCHAIN_SHUTDOWN_GRACE, Duration::from_secs)
}

/// What a run shares with its venue's worker. A worker that takes none of it
/// leaves both empty.
#[derive(Clone, Debug, Default)]
pub struct LiveVenueHandles {
    /// The dead-man switch is refreshed only while the run's loop touches this.
    pub dcp_lease: Option<Arc<DcpLease>>,
    pub order_snapshot: Option<Arc<OrderSnapshotHandle>>,
}

impl LiveVenueHandles {
    /// The handles `config`'s worker takes in a run that takes its position
    /// over as it ends. The dead-man switch is stopped only once the takeover
    /// permits it.
    pub fn for_venue(config: &VenueConfig) -> Self {
        match config {
            VenueConfig::Bitget(_) => Self {
                dcp_lease: Some(Arc::default()),
                order_snapshot: Some(Arc::default()),
            },
            _ => Self {
                dcp_lease: requires_engine_lease(config).then(Arc::default),
                order_snapshot: None,
            },
        }
    }

    /// The handles `config`'s worker takes in a run without a takeover. The
    /// worker stops the dead-man switch itself once it has closed clean.
    pub fn for_plain_run(config: &VenueConfig) -> Self {
        Self {
            dcp_lease: requires_engine_lease(config).then(|| {
                let lease = DcpLease::default();
                lease.permit_disarm();
                Arc::new(lease)
            }),
            order_snapshot: None,
        }
    }
}

/// Whether `config`'s worker trades only under a lease of the run's loop, with
/// a takeover or without.
fn requires_engine_lease(config: &VenueConfig) -> bool {
    matches!(config, VenueConfig::Binance(venue) if venue.requires_live_gate())
}

/// Connect `config`'s venue and start it, with how long graceful shutdown
/// should wait for its cancels and the size rules the strategy sizes
/// reducing orders by. A Binance venue behind its live gate is refused: it
/// needs a lease, which only [`build_worker_live_venue_with`] takes.
pub fn build_worker_live_venue(
    config: &VenueConfig,
    remaining: &[VenueConfig],
) -> Result<(WorkerLiveExecutionVenue, Duration, OrderSizeRules), RuntimeBuildError> {
    build_worker_live_venue_with(config, remaining, &LiveVenueHandles::default())
}

/// [`build_worker_live_venue`], with the `handles` its worker shares.
pub fn build_worker_live_venue_with(
    config: &VenueConfig,
    remaining: &[VenueConfig],
    handles: &LiveVenueHandles,
) -> Result<(WorkerLiveExecutionVenue, Duration, OrderSizeRules), RuntimeBuildError> {
    match config {
        VenueConfig::AftermathPerps(venue) => {
            let (live, order_rules) = aftermath_perps::build_aftermath_perps_live_venue(config)?;
            Ok((
                live,
                aftermath_perps::aftermath_perps_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Crystal(venue) => {
            let (live, order_rules) = crystal::build_crystal_live_venue(config)?;
            Ok((live, crystal::crystal_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Univ3(venue) => Ok((
            univ3::build_univ3_live_venue(config)?,
            univ3::univ3_shutdown_grace(venue),
            OrderSizeRules::default(),
        )),
        VenueConfig::Univ4(venue) => Ok((
            univ4::build_univ4_live_venue(config)?,
            univ4::univ4_shutdown_grace(venue),
            OrderSizeRules::default(),
        )),
        VenueConfig::HelloTrade(venue) => {
            let (live, order_rules) = hellotrade::build_hellotrade_live_venue(config)?;
            Ok((
                live,
                hellotrade::hellotrade_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Hyperliquid(venue) => {
            let (live, order_rules) = hyperliquid::build_hyperliquid_live_venue(config)?;
            Ok((
                live,
                hyperliquid::hyperliquid_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Kraken(venue) => {
            let (live, order_rules) = kraken::build_kraken_live_venue(config)?;
            Ok((live, kraken::kraken_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Arcus(venue) => crate::arcus::build(config, venue),
        VenueConfig::EdgeX(venue) => crate::edgex::build(config, venue),
        VenueConfig::Extended(venue) => {
            let (live, order_rules) = crate::extended::build_extended_live_venue(config)?;
            Ok((
                live,
                crate::extended::extended_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Atlas(venue) => {
            let (live, order_rules) = atlas::build_atlas_live_venue(config)?;
            Ok((live, atlas::atlas_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Lighter(venue) => {
            let (live, order_rules) = lighter::build_lighter_live_venue(config)?;
            Ok((live, lighter::lighter_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Okx(venue) => {
            let (live, order_rules) = okx::build_okx_live_venue(config)?;
            Ok((live, okx::okx_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Based(venue) => {
            let (live, order_rules) = based::build_based_live_venue(config)?;
            Ok((live, based::based_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Binance(venue) => {
            let (live, order_rules) = binance::build_binance_live_venue(config, handles)?;
            Ok((live, binance::binance_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Bitget(venue) => {
            let (live, order_rules) = bitget::build_bitget_live_venue_with(venue, handles)?;
            Ok((live, bitget::bitget_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Bybit(venue) => {
            let (live, order_rules) = bybit::build_bybit_live_venue(config)?;
            Ok((live, bybit::bybit_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Coinbase(venue) => {
            let (live, order_rules) = coinbase::build_coinbase_live_venue(config)?;
            Ok((live, coinbase::coinbase_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Ondo(v) => {
            let (instrument, tick_size) = crate::instrument_and_tick_size(config)?;
            let err = RuntimeBuildError::Venue;
            let account = crate::wallet_telemetry::ondo_account(v).map_err(err)?;
            crate::wallet_lock::claim_account(&format!("ondo-key-{}", account.fingerprint()))?;
            crate::wallet_lock::claim_account(&format!("ondo-account-{}", v.account_id))?;
            let (live, def) = monte_venues::ondo::connect(account, instrument, tick_size)
                .map_err(|e| err(e.to_string()))?;
            let rules = crate::order_rules::step_order_rules(
                "quantity_step",
                &def.quantity_step,
                &Some(def.min_quantity),
                &None,
            )
            .map_err(err)?;
            Ok((
                guard(live, v.max_order_quantity, v.max_order_quote_notional),
                Duration::from_secs(15),
                rules,
            ))
        }
        VenueConfig::Phoenix(venue) => {
            let (live, order_rules) = crate::phoenix::build_phoenix_live_venue(config, remaining)?;
            Ok((
                live,
                crate::phoenix::phoenix_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Qfex(venue) => {
            let (live, order_rules) = crate::qfex::build_qfex_live_venue(config)?;
            Ok((live, crate::qfex::qfex_shutdown_grace(venue), order_rules))
        }
        VenueConfig::Kalshi(venue) => {
            let (live, order_rules) = crate::kalshi::build_kalshi_live_venue(config)?;
            Ok((
                live,
                crate::kalshi::kalshi_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Travix(venue) => {
            let (live, order_rules) = crate::travix::build_travix_live_venue(config)?;
            Ok((
                live,
                crate::travix::travix_shutdown_grace(venue),
                order_rules,
            ))
        }
        VenueConfig::Polymarket(venue) => {
            let (live, order_rules) = crate::polymarket::build_polymarket_live_venue(config)?;
            Ok((
                live,
                crate::polymarket::polymarket_shutdown_grace(venue),
                order_rules,
            ))
        }
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

/// Put `venue` behind the configured per-order caps.
pub(crate) fn guard(
    venue: WorkerVenue,
    max_order_quantity: Option<f64>,
    max_order_quote_notional: Option<f64>,
) -> WorkerLiveExecutionVenue {
    let name = venue.name();
    GuardedExecutionVenue::new(
        venue,
        name,
        ExecutionLimits {
            max_base_quantity: max_order_quantity,
            max_quote_notional: max_order_quote_notional,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offchain_shutdown_grace_defaults_to_ten_seconds_and_honors_override() {
        assert_eq!(offchain_shutdown_grace(None), Duration::from_secs(10));
        assert_eq!(offchain_shutdown_grace(Some(3)), Duration::from_secs(3));
    }
}
