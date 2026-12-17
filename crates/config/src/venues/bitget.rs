use crate::validation::{
    ValidationError, validate_distinct_api_key_envs, validate_env_names, validate_nonzero_options,
    validate_order_caps, validate_positive_option, validate_venue_instrument,
    validate_whole_leverage,
};
use monte_core::InstrumentId;
use monte_core::endpoint_url::{EndpointTransport, secure_or_loopback};
use serde::Deserialize;
use std::ops::RangeInclusive;

/// Default environment variables holding a Bitget venue's API credentials.
pub const DEFAULT_BITGET_API_KEY_ENV: &str = "BITGET_API_KEY";
pub const DEFAULT_BITGET_API_SECRET_ENV: &str = "BITGET_API_SECRET";
pub const DEFAULT_BITGET_API_PASSPHRASE_ENV: &str = "BITGET_API_PASSPHRASE";

/// The request frames a second `orders_per_second` may cap, over any rolling
/// second. One would be all reserve for cancels and position-reducing
/// placements, so openings could never go; Bitget's own order rate tops out
/// at 600 a second.
pub const BITGET_ORDERS_PER_SECOND: RangeInclusive<u32> = 2..=600;

/// A Bitget USDT-settled linear perpetual (`BITGET.<SYMBOL>P`), traded from a
/// unified trading account (one-way position mode, crossed margin) over the
/// v3 private websocket, with an HMAC API key, secret, and passphrase. Spot
/// is not traded yet.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BitgetVenueConfig {
    /// `BITGET.<SYMBOL>P`, e.g. `BITGET.ETHUSDTP`.
    #[serde(default)]
    pub instrument: Option<InstrumentId>,
    /// Price tick the strategy rounds to; startup checks it is a whole
    /// multiple of Bitget's tick.
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// Bitget's symbol, e.g. `ETHUSDT`.
    #[serde(default)]
    pub symbol: Option<String>,
    /// The contract's cross-margin leverage (whole number >= 1). Startup
    /// refuses an account set to another, unless `set_leverage_at_startup`.
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Set `leverage` at startup when the account has another (the key
    /// needs account-management permission). Defaults to `false`: a
    /// mismatch refuses startup and nothing is changed.
    #[serde(default)]
    pub set_leverage_at_startup: bool,
    /// Bitget's account-wide dead-man switch (`countdown-cancel-all`):
    /// `required` (the default) arms it at startup, failing startup if it
    /// cannot, and refreshes it every 15 s; `off` never arms it.
    #[serde(default)]
    pub dead_man_switch: BitgetDeadManSwitchConfig,
    /// `batch-cancel` frames a second at most (at least 1); past it, cancels
    /// go one by one. Unset, the venue's default (5) applies; mainnet reports
    /// a `rateLimit.limit` of 30 on `batch-cancel` answers.
    #[serde(default)]
    pub batch_cancel_per_sec: Option<u32>,
    /// An optional cap on request frames over any rolling second, within
    /// [`BITGET_ORDERS_PER_SECOND`]; 30% of it is kept for cancels and
    /// position-reducing placements. Set it to the account's real Bitget
    /// limit, not lower as a throttle. Unset, nothing is capped locally.
    #[serde(default)]
    pub orders_per_second: Option<u32>,
    /// HTTPS REST base URL replacing `https://api.bitget.com`, e.g. a
    /// dedicated host.
    #[serde(default)]
    pub rest_url: Option<String>,
    /// WSS private websocket URL replacing
    /// `wss://ws.bitget.com/v3/ws/private`.
    #[serde(default)]
    pub websocket_url: Option<String>,
    /// Environment variable holding the Bitget API key; defaults to `BITGET_API_KEY`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Environment variable holding the Bitget API secret; defaults to `BITGET_API_SECRET`.
    #[serde(default)]
    pub api_secret_env: Option<String>,
    /// Environment variable holding the Bitget API passphrase; defaults to
    /// `BITGET_API_PASSPHRASE`.
    #[serde(default)]
    pub api_passphrase_env: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    #[serde(default)]
    pub shutdown_grace_secs: Option<u64>,
    #[serde(default)]
    pub max_order_quantity: Option<f64>,
    #[serde(default)]
    pub max_order_quote_notional: Option<f64>,
}

/// See [`BitgetVenueConfig::dead_man_switch`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BitgetDeadManSwitchConfig {
    #[default]
    Required,
    Off,
}

impl BitgetVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env
            .as_deref()
            .unwrap_or(DEFAULT_BITGET_API_KEY_ENV)
    }

    pub fn api_secret_env(&self) -> &str {
        self.api_secret_env
            .as_deref()
            .unwrap_or(DEFAULT_BITGET_API_SECRET_ENV)
    }

    pub fn api_passphrase_env(&self) -> &str {
        self.api_passphrase_env
            .as_deref()
            .unwrap_or(DEFAULT_BITGET_API_PASSPHRASE_ENV)
    }
}

pub(crate) fn validate_bitget_venue(venue: &BitgetVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "BITGET.", "Bitget", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    match venue.symbol.as_deref() {
        None | Some("") => errors.push(ValidationError::new(
            "venue.symbol",
            "missing non-empty string field",
        )),
        Some(symbol)
            if !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) =>
        {
            errors.push(ValidationError::new(
                "venue.symbol",
                "must be uppercase ASCII letters and digits, e.g. ETHUSDT",
            ));
        }
        Some(symbol) => {
            if let Some(instrument) = venue.instrument.as_ref() {
                let expected = format!("BITGET.{symbol}P");
                if instrument.as_str() == format!("BITGET.{symbol}") {
                    errors.push(ValidationError::new(
                        "venue.instrument",
                        format!(
                            "Bitget order entry trades USDT-settled perpetuals only; \
                             spot is not supported yet (the perpetual is {expected})"
                        ),
                    ));
                } else if instrument.as_str() != expected
                    && instrument.as_str().starts_with("BITGET.")
                {
                    errors.push(ValidationError::new(
                        "venue.instrument",
                        format!("Bitget symbol {symbol} must use instrument {expected}"),
                    ));
                }
            }
        }
    }
    if venue.leverage.is_none() {
        errors.push(ValidationError::new(
            "venue.leverage",
            "missing numeric field: the contract's cross-margin leverage",
        ));
    } else {
        validate_whole_leverage(venue.leverage, errors);
        if venue.leverage.is_some_and(|leverage| leverage < 1.0) {
            errors.push(ValidationError::new("venue.leverage", "must be at least 1"));
        }
    }
    if venue.batch_cancel_per_sec == Some(0) {
        errors.push(ValidationError::new(
            "venue.batch_cancel_per_sec",
            "must be at least 1",
        ));
    }
    if let Some(rate) = venue.orders_per_second
        && !BITGET_ORDERS_PER_SECOND.contains(&rate)
    {
        errors.push(ValidationError::new(
            "venue.orders_per_second",
            format!(
                "must be within {}..={} frames over a rolling second; 1 would leave none \
                 for openings past the reserve for cancels",
                BITGET_ORDERS_PER_SECOND.start(),
                BITGET_ORDERS_PER_SECOND.end()
            ),
        ));
    }
    validate_url(
        venue.rest_url.as_deref(),
        "venue.rest_url",
        EndpointTransport::Http,
        errors,
    );
    validate_url(
        venue.websocket_url.as_deref(),
        "venue.websocket_url",
        EndpointTransport::WebSocket,
        errors,
    );
    validate_env_names(
        &[
            (venue.api_key_env.as_deref(), "venue.api_key_env"),
            (venue.api_secret_env.as_deref(), "venue.api_secret_env"),
            (
                venue.api_passphrase_env.as_deref(),
                "venue.api_passphrase_env",
            ),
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

/// A set URL must use the transport's secure scheme; its plain `http://` or
/// `ws://` is accepted only to a loopback host (a local proxy), and user info
/// never, by the same check order entry applies when it connects.
fn validate_url(
    url: Option<&str>,
    path: &str,
    transport: EndpointTransport,
    errors: &mut Vec<ValidationError>,
) {
    let Some(url) = url.map(str::trim) else {
        return;
    };
    if !secure_or_loopback(url, transport) {
        errors.push(ValidationError::new(
            path,
            format!(
                "must be a {}:// URL ({}:// only to a loopback host) without user info",
                transport.secure_scheme(),
                transport.plain_scheme()
            ),
        ));
    }
}

/// Venues of one strategy name distinct Bitget API keys. Two keys of one
/// account are refused at startup instead, once each key's account `uid` is
/// read, before either venue changes anything.
pub(crate) fn validate_bitget_multi_venue(
    venues: &[crate::VenueConfig],
    listed_venues: bool,
    errors: &mut Vec<ValidationError>,
) {
    validate_distinct_api_key_envs(
        venues,
        listed_venues,
        "api_key_env",
        |venue| match venue {
            crate::VenueConfig::Bitget(bitget) => Some(bitget.api_key_env()),
            _ => None,
        },
        |paths, name| {
            format!(
                "{paths} all use Bitget API key {name}; give each Bitget venue its own API key and account"
            )
        },
        errors,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyUse, RuntimeConfig, VenueConfig};

    fn bitget(json: &str) -> BitgetVenueConfig {
        match serde_json::from_str::<VenueConfig>(json).unwrap() {
            VenueConfig::Bitget(bitget) => bitget,
            other => panic!("expected a Bitget venue, got {other:?}"),
        }
    }

    fn errors_of(venue: &BitgetVenueConfig) -> Vec<String> {
        let mut errors = Vec::new();
        validate_bitget_venue(venue, &mut errors);
        errors.into_iter().map(|error| error.path).collect()
    }

    const VALID: &str = r#"{
        "type": "Bitget",
        "instrument": "BITGET.ETHUSDTP",
        "symbol": "ETHUSDT",
        "tick_size": 0.01,
        "leverage": 5
    }"#;

    #[test]
    fn a_minimal_bitget_venue_takes_the_safe_defaults() {
        let venue = bitget(VALID);
        assert!(errors_of(&venue).is_empty(), "{:?}", errors_of(&venue));
        assert_eq!(venue.dead_man_switch, BitgetDeadManSwitchConfig::Required);
        assert!(!venue.set_leverage_at_startup);
        assert_eq!(venue.batch_cancel_per_sec, None);
        assert_eq!(venue.orders_per_second, None);
        assert_eq!(venue.api_key_env(), DEFAULT_BITGET_API_KEY_ENV);
        assert_eq!(venue.api_secret_env(), DEFAULT_BITGET_API_SECRET_ENV);
        assert_eq!(
            venue.api_passphrase_env(),
            DEFAULT_BITGET_API_PASSPHRASE_ENV
        );
        let config: VenueConfig = serde_json::from_str(VALID).unwrap();
        assert_eq!(config.venue_type(), "Bitget");
        assert_eq!(config.key_use(), KeyUse::Unshared);
        assert!(!config.signs_with_key());
        assert_eq!(config.target_base_quantity(), None);
        assert_eq!(config.tick_size(), Some(0.01));
        assert_eq!(
            config.instrument().map(|id| id.as_str()),
            Some("BITGET.ETHUSDTP")
        );
    }

    #[test]
    fn every_field_reads_and_validates() {
        let venue = bitget(
            r#"{
                "type": "Bitget",
                "instrument": "BITGET.ETHUSDTP",
                "symbol": "ETHUSDT",
                "tick_size": 0.01,
                "leverage": 3,
                "set_leverage_at_startup": true,
                "dead_man_switch": "off",
                "batch_cancel_per_sec": 2,
                "orders_per_second": 100,
                "rest_url": "https://example.invalid",
                "websocket_url": "wss://example.invalid/v3/ws/private",
                "api_key_env": "BG_KEY",
                "api_secret_env": "BG_SECRET",
                "api_passphrase_env": "BG_PASS",
                "shutdown_grace_secs": 10,
                "max_order_quantity": 1.5,
                "max_order_quote_notional": 5000
            }"#,
        );
        assert!(errors_of(&venue).is_empty(), "{:?}", errors_of(&venue));
        assert_eq!(venue.dead_man_switch, BitgetDeadManSwitchConfig::Off);
        assert!(venue.set_leverage_at_startup);
        assert_eq!(venue.batch_cancel_per_sec, Some(2));
        assert_eq!(venue.orders_per_second, Some(100));
        assert_eq!(venue.api_passphrase_env(), "BG_PASS");
        assert!(
            serde_json::from_str::<VenueConfig>(
                r#"{"type": "Bitget", "dead_man_switch": "sometimes"}"#
            )
            .is_err()
        );
        assert!(serde_json::from_str::<VenueConfig>(r#"{"type": "Bitget", "colour": 1}"#).is_err());
    }

    /// The cap counts frames over a rolling second: 2 is the least (1 would
    /// be all reserve) and 600 the most.
    #[test]
    fn orders_per_second_must_be_within_two_to_six_hundred() {
        for (rate, valid) in [
            (0, false),
            (1, false),
            (2, true),
            (3, true),
            (600, true),
            (601, false),
            (u32::MAX, false),
        ] {
            let mut venue = bitget(VALID);
            venue.orders_per_second = Some(rate);
            let errors = errors_of(&venue);
            assert_eq!(
                errors.iter().any(|path| path == "venue.orders_per_second"),
                !valid,
                "{rate}: {errors:?}"
            );
        }
        assert_eq!(BITGET_ORDERS_PER_SECOND, 2..=600);
    }

    #[test]
    fn spot_a_mismatched_symbol_and_bad_fields_are_refused() {
        let mut venue = bitget(VALID);
        venue.instrument = Some(InstrumentId::from("BITGET.ETHUSDT"));
        let mut errors = Vec::new();
        validate_bitget_venue(&venue, &mut errors);
        assert!(
            errors
                .iter()
                .any(|e| e.path == "venue.instrument" && e.message.contains("perpetuals only")),
            "{errors:?}"
        );
        venue.instrument = Some(InstrumentId::from("BITGET.BTCUSDTP"));
        assert_eq!(errors_of(&venue), ["venue.instrument"]);
        venue.instrument = Some(InstrumentId::from("OKX.ETHUSDTP"));
        assert_eq!(errors_of(&venue), ["venue.instrument"]);

        let bad = bitget(
            r#"{
                "type": "Bitget",
                "instrument": "BITGET.ETHUSDTP",
                "symbol": "ethusdt",
                "tick_size": -0.01,
                "leverage": 2.5,
                "batch_cancel_per_sec": 0,
                "rest_url": "http://api.bitget.com",
                "websocket_url": "ws://ws.bitget.com",
                "api_key_env": "123BAD",
                "api_secret_env": "BAD NAME",
                "api_passphrase_env": "",
                "shutdown_grace_secs": 0,
                "max_order_quantity": -1
            }"#,
        );
        let errors = errors_of(&bad);
        for expected in [
            "venue.symbol",
            "venue.tick_size",
            "venue.leverage",
            "venue.batch_cancel_per_sec",
            "venue.rest_url",
            "venue.websocket_url",
            "venue.api_key_env",
            "venue.api_secret_env",
            "venue.api_passphrase_env",
            "venue.shutdown_grace_secs",
            "venue.max_order_quantity",
        ] {
            assert!(
                errors.iter().any(|path| path == expected),
                "{expected}: {errors:?}"
            );
        }
        let missing = bitget(r#"{"type": "Bitget"}"#);
        let errors = errors_of(&missing);
        for expected in [
            "venue.instrument",
            "venue.tick_size",
            "venue.symbol",
            "venue.leverage",
        ] {
            assert!(
                errors.iter().any(|path| path == expected),
                "{expected}: {errors:?}"
            );
        }
        let mut low = bitget(VALID);
        low.leverage = Some(0.0);
        assert!(errors_of(&low).iter().any(|path| path == "venue.leverage"));
    }

    #[test]
    fn plain_urls_reach_only_a_loopback_host() {
        for (rest, ws, valid) in [
            (
                "https://api.bitget.com",
                "wss://ws.bitget.com/v3/ws/private",
                true,
            ),
            (
                "http://127.0.0.1:8080",
                "ws://127.0.0.1:8081/v3/ws/private",
                true,
            ),
            ("http://localhost", "ws://[::1]:9000", true),
            ("http://127.0.0.1.example.com", "wss://ws.bitget.com", false),
            ("https://", "wss://ws.bitget.com", false),
            ("ftp://api.bitget.com", "wss://ws.bitget.com", false),
            // User info: the host after `@` is the one reached.
            (
                "http://localhost:x@example.com",
                "wss://ws.bitget.com",
                false,
            ),
            ("http://127.0.0.1@example.com", "wss://ws.bitget.com", false),
            (
                "https://api.bitget.com",
                "ws://localhost:x@example.com/v3",
                false,
            ),
            ("https://api.bitget.com", "ws://[::1]@example.com", false),
            // Refused even to a loopback host or over TLS.
            ("http://user@localhost", "wss://ws.bitget.com", false),
            (
                "https://user:secret@api.bitget.com",
                "wss://ws.bitget.com",
                false,
            ),
            ("https://api.bitget.com", "wss://user@ws.bitget.com", false),
        ] {
            let mut venue = bitget(VALID);
            venue.rest_url = Some(rest.to_owned());
            venue.websocket_url = Some(ws.to_owned());
            assert_eq!(errors_of(&venue).is_empty(), valid, "{rest} {ws}");
        }
    }

    #[test]
    fn two_bitget_venues_need_their_own_api_keys() {
        let config = |second_key: &str| {
            format!(
                r#"{{
                    "strategy_id": "Test:bitget",
                    "strategy": {{
                        "pnl_monitor_params": {{"drawdown_reduce": 50, "drawdown_shutdown": 100}},
                        "signals": [], "actors": [], "feeds": []
                    }},
                    "venues": [
                        {{"type": "Bitget", "instrument": "BITGET.ETHUSDTP", "symbol": "ETHUSDT",
                          "tick_size": 0.01, "leverage": 5}},
                        {{"type": "Bitget", "instrument": "BITGET.BTCUSDTP", "symbol": "BTCUSDT",
                          "tick_size": 0.1, "leverage": 5{second_key}}}
                    ]
                }}"#
            )
        };
        let shared: RuntimeConfig = serde_json::from_str(&config("")).unwrap();
        let error = shared.validate().unwrap_err().to_string();
        assert!(
            error.contains("all use Bitget API key BITGET_API_KEY"),
            "{error}"
        );
        let own: RuntimeConfig =
            serde_json::from_str(&config(r#", "api_key_env": "BITGET_API_KEY_2""#)).unwrap();
        if let Err(error) = own.validate() {
            assert!(!error.to_string().contains("Bitget API key"), "{error}");
        }
    }
}
