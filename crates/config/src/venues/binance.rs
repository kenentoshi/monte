use crate::validation::{
    ValidationError, validate_env_names, validate_nonzero_options, validate_order_caps,
    validate_positive_option, validate_required_string_option, validate_venue_instrument,
    validate_whole_leverage,
};
use monte_core::InstrumentId;
use serde::Deserialize;

/// A Binance Spot or USD-M perpetual market, traded over Binance's WebSocket
/// API and User Data Stream. Market filters (tick, step, minimums) are read
/// from `exchangeInfo` at startup.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BinanceVenueConfig {
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to: a whole multiple of `PRICE_FILTER.tickSize`.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// `spot` or `perp` (USD-M perpetual). Optional: inferred from `instrument`
    /// when unset, and checked against `instrument` when set.
    #[serde(default)]
    pub category: Option<BinanceCategoryConfig>,
    /// Binance symbol as the venue spells it, e.g. `BTCUSDT`. Required.
    #[serde(default)]
    pub symbol: Option<String>,
    /// USD-M perpetual only: initial leverage, a whole number such as 5 for 5x.
    /// Required for `perp`, forbidden for `spot`.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Spot only: the base balance the account holds when flat. Required for
    /// `spot` live trading, forbidden for `perp`.
    #[serde(default)]
    pub target_base_quantity: Option<f64>,
    /// Defaults to mainnet (production).
    #[serde(default)]
    pub network: Option<BinanceNetworkConfig>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
    /// Environment variable holding the Binance API key; defaults to `BINANCE_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Binance API secret (HMAC-SHA256 secret
    /// or Ed25519 PKCS#8 PEM); defaults to `BINANCE_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// USD-M perpetual only: which of Binance's endpoints to trade over.
    /// Defaults to `public`.
    #[serde(default)]
    pub futures_line: Option<BinanceFuturesLineConfig>,
    /// USD-M perpetual only: send a reduce-only order below the minimum
    /// notional instead of refusing it locally. Defaults to `false`.
    #[serde(default)]
    pub reduce_only_exempt: Option<bool>,
    /// USD-M perpetual only: `required` refuses to trade unless the dead-man
    /// switch is armed and the account's commissions are no higher than
    /// `maker_cost_bps` and `taker_cost_bps`. Defaults to `off`.
    #[serde(default)]
    pub live_gate: Option<BinanceLiveGateConfig>,
    /// Maker commission the strategy was priced with, in basis points of
    /// notional; a rebate is negative. Required with the live gate, as is
    /// `taker_cost_bps`.
    #[serde(default)]
    pub maker_cost_bps: Option<f64>,
    #[serde(default)]
    pub taker_cost_bps: Option<f64>,
    /// How far commissions may exceed the costs above, in basis points.
    #[serde(default)]
    pub fee_tolerance_bps: Option<f64>,
    /// How long after the last renewal Binance cancels every open order.
    /// Defaults to 30000.
    #[serde(default)]
    pub dead_man_switch_countdown_ms: Option<u64>,
    /// How often the countdown is renewed. Defaults to 10000.
    #[serde(default)]
    pub dead_man_switch_refresh_ms: Option<u64>,
}

/// Which of Binance's USD-M endpoints a session trades over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinanceFuturesLineConfig {
    #[default]
    Public,
    /// The market-maker endpoints: mainnet only, for accounts Binance approved.
    Dedicated,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinanceLiveGateConfig {
    #[default]
    Off,
    Required,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinanceCategoryConfig {
    Spot,
    Perp,
}

pub type BinanceNetworkConfig = super::NetworkConfig;

pub const DEFAULT_BINANCE_API_KEY_ENV: &str = "BINANCE_API_KEY";
pub const DEFAULT_BINANCE_API_SECRET_ENV: &str = "BINANCE_API_SECRET";
pub const DEFAULT_BINANCE_DMS_COUNTDOWN_MS: u64 = 30_000;
pub const DEFAULT_BINANCE_DMS_REFRESH_MS: u64 = 10_000;
/// Longest countdown: how long orders may outlive the process.
const MAX_DMS_COUNTDOWN_MS: u64 = 120_000;
const MIN_DMS_REFRESH_MS: u64 = 1_000;
/// Opening stops with less than this left, so a renewal has to be due sooner.
const MIN_DMS_SLACK_MS: u64 = 20_000;

impl BinanceVenueConfig {
    /// Resolved category: explicit `category`, or inferred from `instrument`
    /// (`BINANCE.BTCUSDTP` -> `Perp`, `BINANCE.BTCUSDT` -> `Spot`).
    pub fn resolved_category(&self) -> Option<BinanceCategoryConfig> {
        if let Some(category) = self.category {
            return Some(category);
        }
        let symbol = self
            .instrument
            .as_ref()?
            .as_str()
            .strip_prefix("BINANCE.")?;
        Some(if monte_core::is_perp_symbol(symbol) {
            BinanceCategoryConfig::Perp
        } else {
            BinanceCategoryConfig::Spot
        })
    }

    pub fn is_perp(&self) -> bool {
        self.resolved_category() == Some(BinanceCategoryConfig::Perp)
    }

    pub fn futures_line(&self) -> BinanceFuturesLineConfig {
        self.futures_line.unwrap_or_default()
    }

    pub fn requires_live_gate(&self) -> bool {
        self.live_gate == Some(BinanceLiveGateConfig::Required)
    }

    pub fn dead_man_switch_countdown_ms(&self) -> u64 {
        self.dead_man_switch_countdown_ms
            .unwrap_or(DEFAULT_BINANCE_DMS_COUNTDOWN_MS)
    }

    pub fn dead_man_switch_refresh_ms(&self) -> u64 {
        self.dead_man_switch_refresh_ms
            .unwrap_or(DEFAULT_BINANCE_DMS_REFRESH_MS)
    }

    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_BINANCE_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_BINANCE_API_SECRET_ENV)
    }
}

pub(crate) fn validate_binance_venue(
    venue: &BinanceVenueConfig,
    errors: &mut Vec<ValidationError>,
) {
    validate_venue_instrument(venue.instrument.as_ref(), "BINANCE.", "Binance", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    validate_required_string_option(venue.symbol.as_deref(), "venue.symbol", errors);
    if let Some(symbol) = venue.symbol.as_deref()
        && (symbol.is_empty()
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()))
    {
        errors.push(ValidationError::new(
            "venue.symbol",
            "must be uppercase ASCII letters and digits, e.g. BTCUSDT",
        ));
    }

    let inferred = venue
        .instrument
        .as_ref()
        .and_then(|id| id.as_str().strip_prefix("BINANCE."))
        .map(|sym| {
            if monte_core::is_perp_symbol(sym) {
                BinanceCategoryConfig::Perp
            } else {
                BinanceCategoryConfig::Spot
            }
        });
    if let (Some(explicit), Some(inferred)) = (venue.category, inferred)
        && explicit != inferred
    {
        errors.push(ValidationError::new(
            "venue.category",
            "does not match venue.instrument (perp instruments end in P)",
        ));
    }

    match venue.resolved_category() {
        Some(BinanceCategoryConfig::Perp) => {
            validate_whole_leverage(venue.leverage, errors);
            if venue.target_base_quantity.is_some() {
                errors.push(ValidationError::new(
                    "venue.target_base_quantity",
                    "only used for Binance spot; perps read position from the account",
                ));
            }
        }
        Some(BinanceCategoryConfig::Spot) => {
            if venue.leverage.is_some() {
                errors.push(ValidationError::new(
                    "venue.leverage",
                    "only used for Binance perp, not spot",
                ));
            }
            for (path, set) in [
                ("venue.futures_line", venue.futures_line.is_some()),
                (
                    "venue.reduce_only_exempt",
                    venue.reduce_only_exempt.is_some(),
                ),
                ("venue.live_gate", venue.live_gate.is_some()),
            ] {
                if set {
                    errors.push(ValidationError::new(
                        path,
                        "only used for Binance perp, not spot",
                    ));
                }
            }
        }
        None => {}
    }
    if venue.futures_line() == BinanceFuturesLineConfig::Dedicated
        && venue.network.unwrap_or_default() == BinanceNetworkConfig::Testnet
    {
        errors.push(ValidationError::new(
            "venue.futures_line",
            "the dedicated line exists on mainnet only",
        ));
    }
    validate_live_gate(venue, errors);

    validate_env_names(
        &[
            (venue.api_key_env.as_deref(), "venue.api_key_env"),
            (venue.api_secret_env.as_deref(), "venue.api_secret_env"),
        ],
        errors,
    );
    validate_nonzero_options(
        &[(venue.shutdown_grace_secs, "venue.shutdown_grace_secs")],
        errors,
    );
    validate_order_caps(
        venue.max_order_quantity,
        venue.max_order_quote_notional,
        errors,
    );
}

fn validate_live_gate(venue: &BinanceVenueConfig, errors: &mut Vec<ValidationError>) {
    if !venue.requires_live_gate() {
        for (path, set) in [
            ("venue.maker_cost_bps", venue.maker_cost_bps.is_some()),
            ("venue.taker_cost_bps", venue.taker_cost_bps.is_some()),
            ("venue.fee_tolerance_bps", venue.fee_tolerance_bps.is_some()),
            (
                "venue.dead_man_switch_countdown_ms",
                venue.dead_man_switch_countdown_ms.is_some(),
            ),
            (
                "venue.dead_man_switch_refresh_ms",
                venue.dead_man_switch_refresh_ms.is_some(),
            ),
        ] {
            if set {
                errors.push(ValidationError::new(
                    path,
                    "only used with venue.live_gate = \"required\"",
                ));
            }
        }
        return;
    }
    for (path, cost) in [
        ("venue.maker_cost_bps", venue.maker_cost_bps),
        ("venue.taker_cost_bps", venue.taker_cost_bps),
    ] {
        if !cost.is_some_and(f64::is_finite) {
            errors.push(ValidationError::new(
                path,
                "required with venue.live_gate = \"required\"",
            ));
        }
    }
    if venue
        .fee_tolerance_bps
        .is_some_and(|bps| !bps.is_finite() || bps < 0.0)
    {
        errors.push(ValidationError::new(
            "venue.fee_tolerance_bps",
            "must not be negative",
        ));
    }
    let countdown = venue.dead_man_switch_countdown_ms();
    let refresh = venue.dead_man_switch_refresh_ms();
    if refresh < MIN_DMS_REFRESH_MS {
        errors.push(ValidationError::new(
            "venue.dead_man_switch_refresh_ms",
            format!("must be at least {MIN_DMS_REFRESH_MS}"),
        ));
    }
    if countdown > MAX_DMS_COUNTDOWN_MS {
        errors.push(ValidationError::new(
            "venue.dead_man_switch_countdown_ms",
            format!("must be at most {MAX_DMS_COUNTDOWN_MS}"),
        ));
    }
    if countdown < refresh.saturating_add(MIN_DMS_SLACK_MS) {
        errors.push(ValidationError::new(
            "venue.dead_man_switch_countdown_ms",
            format!(
                "must exceed venue.dead_man_switch_refresh_ms by at least {MIN_DMS_SLACK_MS}"
            ),
        ));
    }
}
