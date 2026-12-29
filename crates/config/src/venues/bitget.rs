use crate::validation::{
    ValidationError, validate_distinct_api_key_envs, validate_env_names, validate_nonzero_options,
    validate_order_caps, validate_positive_option, validate_venue_instrument,
    validate_whole_leverage,
};
use monte_core::InstrumentId;
use monte_core::endpoint_url::{EndpointTransport, check_endpoint_url};
use serde::Deserialize;

/// A Bitget USDT-settled linear perpetual, traded from a unified trading account
/// (one-way position mode, crossed margin) over the v3 private websocket.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BitgetVenueConfig {
    /// `BITGET.<SYMBOL>P`, e.g. `BITGET.ETHUSDTP`.
    pub instrument: Option<InstrumentId>,
    /// The strategy's price tick, a whole multiple of Bitget's.
    pub tick_size: Option<f64>,
    /// Bitget's symbol, e.g. `ETHUSDT`.
    pub symbol: Option<String>,
    /// The contract's cross-margin leverage, a whole number.
    pub leverage: Option<f64>,
    /// Set `leverage` at startup when the account has another (the key needs
    /// account-management permission), instead of refusing to start.
    pub set_leverage_at_startup: bool,
    /// Bitget's account-wide dead-man switch (`countdown-cancel-all`):
    /// `required` (the default) arms it at startup, failing startup if it
    /// cannot, and refreshes it every 15 s; `off` never arms it.
    pub dead_man_switch: BitgetDeadManSwitchConfig,
    /// `batch-cancel` frames a second at most (default 5); past it, cancels go
    /// one by one. Mainnet reports a `rateLimit.limit` of 30 for them.
    pub batch_cancel_per_sec: Option<u32>,
    /// A cap of 2 to 600 on orders placed or cancelled over any rolling second,
    /// 30% of it kept for cancels and position-reducing placements. Set it to
    /// the account's real Bitget limit, not lower as a throttle.
    pub orders_per_second: Option<u32>,
    /// What of `orders_per_second` is kept for each class of request from the
    /// less urgent ones, in place of that 30%. The three must sum to less than
    /// `orders_per_second`.
    pub class_reserve: Option<BitgetClassReserveConfig>,
    /// Drop an opening placement `orders_per_second` has held back this long,
    /// at least 50 ms, instead of sending it at an old price. Needs
    /// `orders_per_second` and `class_reserve`. Unset, none is ever dropped;
    /// cancels and position-reducing placements never are.
    pub open_max_wait_ms: Option<u64>,
    /// What becomes of a resting placement or a modify `orders_per_second`
    /// holds back: `queue` (the default) keeps it waiting; `fail_fast` refuses
    /// it at once, never sent. A cancel or an IOC waits either way. `fail_fast`
    /// needs `private_ws_mode` `single`.
    pub passive_pacer_policy: PassivePacerPolicy,
    /// Bitget's self-trade prevention, the `stpMode` of every placement that
    /// may take liquidity (an IOC, or a GTC that is not post-only): `none` (the
    /// default) leaves the field out. It works among the orders of one main
    /// account and its sub-accounts, and only where both orders state one; the
    /// taking order's says which are cancelled. So this and
    /// `post_only_stp_mode` are set together or not at all.
    pub stp_mode: BitgetStpModeConfig,
    /// The same of every post-only placement.
    pub post_only_stp_mode: BitgetStpModeConfig,
    /// `single` (the default) trades over one private websocket;
    /// `split_three_lane` over three: one for the `order` and `fill` pushes,
    /// one for placements that are not reduce-only, and one for cancels and
    /// reduce-only placements.
    pub private_ws_mode: BitgetPrivateWsModeConfig,
    /// Replaces `https://api.bitget.com`, e.g. with a dedicated host.
    pub rest_url: Option<String>,
    /// Replaces `wss://ws.bitget.com/v3/ws/private`.
    pub websocket_url: Option<String>,
    /// Environment variables holding the API credentials; they default to
    /// `BITGET_API_KEY`, `BITGET_API_SECRET`, and `BITGET_API_PASSPHRASE`.
    pub api_key_env: Option<String>,
    pub api_secret_env: Option<String>,
    pub api_passphrase_env: Option<String>,
    /// How long graceful shutdown waits for cancels to be confirmed.
    pub shutdown_grace_secs: Option<u64>,
    pub max_order_quantity: Option<f64>,
    pub max_order_quote_notional: Option<f64>,
}

/// See [`BitgetVenueConfig::class_reserve`]. Each number is of orders a second.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BitgetClassReserveConfig {
    /// Kept for cancels from everything else.
    pub cancel: u32,
    /// Kept for placements that hedge from those that reduce or open.
    pub hedge: u32,
    /// Kept for placements that reduce the position from those that open.
    pub reduce: u32,
}

impl BitgetClassReserveConfig {
    /// Whether `cancel` lets every resting order go at once: both sides of
    /// `levels` price levels on each of the `instruments` one account trades.
    /// The venue config knows neither number, so whoever does has to ask.
    pub fn check_cancels_cover(&self, instruments: u32, levels: u32) -> Result<(), String> {
        let resting = u64::from(instruments) * u64::from(levels) * 2;
        if u64::from(self.cancel) >= resting {
            return Ok(());
        }
        Err(format!(
            "class_reserve.cancel is {}, under the {resting} orders of {instruments} instruments \
             with {levels} levels a side",
            self.cancel
        ))
    }
}

/// The least [`BitgetVenueConfig::open_max_wait_ms`].
const MIN_OPEN_MAX_WAIT_MS: u64 = 50;

/// See [`BitgetVenueConfig::dead_man_switch`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BitgetDeadManSwitchConfig {
    #[default]
    Required,
    Off,
}

/// See [`BitgetVenueConfig::private_ws_mode`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BitgetPrivateWsModeConfig {
    #[default]
    Single,
    SplitThreeLane,
}

/// See [`BitgetVenueConfig::passive_pacer_policy`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PassivePacerPolicy {
    #[default]
    Queue,
    FailFast,
}

/// See [`BitgetVenueConfig::stp_mode`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BitgetStpModeConfig {
    #[default]
    None,
    CancelTaker,
    CancelMaker,
    CancelBoth,
}

impl BitgetVenueConfig {
    pub fn api_key_env(&self) -> &str {
        self.api_key_env.as_deref().unwrap_or("BITGET_API_KEY")
    }

    pub fn api_secret_env(&self) -> &str {
        let name = self.api_secret_env.as_deref();
        name.unwrap_or("BITGET_API_SECRET")
    }

    pub fn api_passphrase_env(&self) -> &str {
        let name = self.api_passphrase_env.as_deref();
        name.unwrap_or("BITGET_API_PASSPHRASE")
    }
}

pub(crate) fn validate_bitget_venue(venue: &BitgetVenueConfig, errors: &mut Vec<ValidationError>) {
    validate_venue_instrument(venue.instrument.as_ref(), "BITGET.", "Bitget", errors);
    validate_positive_option(venue.tick_size, "venue.tick_size", errors);
    let mut refuse = |path, message: &str| errors.push(ValidationError::new(path, message));
    let symbol = venue.symbol.as_deref().unwrap_or("");
    let instrument = venue.instrument.as_ref().map(|id| id.as_str());
    let spelled = |b: u8| b.is_ascii_uppercase() || b.is_ascii_digit();
    if symbol.is_empty() || !symbol.bytes().all(spelled) {
        let message = "must be uppercase ASCII letters and digits, e.g. ETHUSDT";
        refuse("venue.symbol", message);
    } else if instrument.is_some_and(|id| id != format!("BITGET.{symbol}P")) {
        let message = format!("Bitget trades USDT perpetuals only; {symbol}'s is BITGET.{symbol}P");
        refuse("venue.instrument", &message);
    }
    if venue.leverage.is_none_or(|leverage| leverage < 1.0) {
        let message = "must be the contract's cross-margin leverage, at least 1";
        refuse("venue.leverage", message);
    }
    if venue.batch_cancel_per_sec == Some(0) {
        refuse("venue.batch_cancel_per_sec", "must be at least 1");
    }
    if let Some(rate) = venue.orders_per_second
        && !(2..=600).contains(&rate)
    {
        let message = "must be within 2..=600; 1 would leave none for openings past the reserve";
        refuse("venue.orders_per_second", message);
    }
    if let Some(reserve) = venue.class_reserve {
        let kept = [reserve.cancel, reserve.hedge, reserve.reduce];
        let kept = kept.into_iter().map(u64::from).sum::<u64>();
        match venue.orders_per_second {
            None => refuse("venue.class_reserve", "needs venue.orders_per_second"),
            Some(rate) if kept >= u64::from(rate) => {
                let message = format!("sums to {kept}, not under the {rate} orders_per_second");
                refuse("venue.class_reserve", &message);
            }
            Some(_) => {}
        }
    }
    if let Some(wait) = venue.open_max_wait_ms {
        if wait < MIN_OPEN_MAX_WAIT_MS {
            refuse("venue.open_max_wait_ms", "must be at least 50");
        }
        if venue.orders_per_second.is_none() || venue.class_reserve.is_none() {
            let message = "needs venue.orders_per_second and venue.class_reserve";
            refuse("venue.open_max_wait_ms", message);
        }
    }
    if venue.passive_pacer_policy == PassivePacerPolicy::FailFast
        && venue.private_ws_mode == BitgetPrivateWsModeConfig::SplitThreeLane
    {
        let message = "fail_fast needs venue.private_ws_mode single, not split_three_lane";
        refuse("venue.passive_pacer_policy", message);
    }
    let none = BitgetStpModeConfig::None;
    if (venue.stp_mode == none) != (venue.post_only_stp_mode == none) {
        let message = "stp_mode and post_only_stp_mode are both none or neither: Bitget prevents \
                       no trade with an order that states none";
        refuse("venue.post_only_stp_mode", message);
    }
    let http = (&venue.rest_url, "venue.rest_url", EndpointTransport::Http);
    let ws = EndpointTransport::WebSocket;
    for (url, path, transport) in [http, (&venue.websocket_url, "venue.websocket_url", ws)] {
        if let Some(url) = url
            && let Err(message) = check_endpoint_url(url, transport)
        {
            refuse(path, &message);
        }
    }
    validate_whole_leverage(venue.leverage, errors);
    let passphrase = venue.api_passphrase_env.as_deref();
    let names = [
        (venue.api_key_env.as_deref(), "venue.api_key_env"),
        (venue.api_secret_env.as_deref(), "venue.api_secret_env"),
        (passphrase, "venue.api_passphrase_env"),
    ];
    validate_env_names(&names, errors);
    let grace = (venue.shutdown_grace_secs, "venue.shutdown_grace_secs");
    validate_nonzero_options(&[grace], errors);
    let notional = venue.max_order_quote_notional;
    validate_order_caps(venue.max_order_quantity, notional, errors);
}

/// Venues of one strategy name distinct Bitget API keys. Two keys of one account
/// are refused at startup, once each key's account is read.
pub(crate) fn validate_bitget_multi_venue(
    venues: &[crate::VenueConfig],
    listed_venues: bool,
    errors: &mut Vec<ValidationError>,
) {
    let message = |paths: &str, name: &str| {
        format!("{paths} all use Bitget API key {name}; give each Bitget venue its own")
    };
    validate_distinct_api_key_envs(
        venues,
        listed_venues,
        "api_key_env",
        |venue| match venue {
            crate::VenueConfig::Bitget(bitget) => Some(bitget.api_key_env()),
            _ => None,
        },
        message,
        errors,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyUse, RuntimeConfig, VenueConfig};
    use serde_json::{Value, json};

    /// A valid venue with `changes` applied, and the paths of its errors.
    fn bitget(changes: Value) -> (BitgetVenueConfig, Vec<String>) {
        let mut venue = json!({"type": "Bitget", "instrument": "BITGET.ETHUSDTP",
                               "symbol": "ETHUSDT", "tick_size": 0.01, "leverage": 5});
        for (field, value) in changes.as_object().unwrap() {
            venue[field] = value.clone();
        }
        let VenueConfig::Bitget(venue) = serde_json::from_value(venue).unwrap() else {
            panic!("expected a Bitget venue");
        };
        let mut errors = Vec::new();
        validate_bitget_venue(&venue, &mut errors);
        (venue, errors.into_iter().map(|error| error.path).collect())
    }

    #[test]
    fn a_minimal_venue_takes_the_safe_defaults_and_every_field_reads() {
        let (venue, errors) = bitget(json!({}));
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(venue.dead_man_switch, BitgetDeadManSwitchConfig::Required);
        assert_eq!(venue.private_ws_mode, BitgetPrivateWsModeConfig::Single);
        assert!(!venue.set_leverage_at_startup && venue.orders_per_second.is_none());
        assert!(venue.class_reserve.is_none() && venue.open_max_wait_ms.is_none());
        assert_eq!(venue.passive_pacer_policy, PassivePacerPolicy::Queue);
        assert_eq!(venue.stp_mode, BitgetStpModeConfig::None);
        assert_eq!(venue.post_only_stp_mode, BitgetStpModeConfig::None);
        assert_eq!(venue.api_key_env(), "BITGET_API_KEY");
        let config = VenueConfig::Bitget(venue);
        assert_eq!(config.venue_type(), "Bitget");
        assert_eq!(config.key_use(), KeyUse::Unshared);
        assert!(!config.signs_with_key() && config.tick_size() == Some(0.01));

        let (venue, errors) = bitget(json!({
            "set_leverage_at_startup": true, "dead_man_switch": "off", "batch_cancel_per_sec": 2,
            "orders_per_second": 600, "class_reserve": {"cancel": 18, "hedge": 0, "reduce": 10},
            "open_max_wait_ms": 50, "private_ws_mode": "split_three_lane", "rest_url": "http://127.0.0.1:8080",
            "websocket_url": "wss://example.invalid/v3/ws/private", "api_key_env": "BG_KEY",
            "api_secret_env": "BG_SECRET", "api_passphrase_env": "BG_PASS",
            "shutdown_grace_secs": 10, "max_order_quantity": 1.5, "max_order_quote_notional": 5000
        }));
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(venue.dead_man_switch, BitgetDeadManSwitchConfig::Off);
        let split = BitgetPrivateWsModeConfig::SplitThreeLane;
        assert_eq!(venue.private_ws_mode, split);
        assert_eq!(venue.api_passphrase_env(), "BG_PASS");
        for (spelled, mode) in [
            ("none", BitgetStpModeConfig::None),
            ("cancel_taker", BitgetStpModeConfig::CancelTaker),
            ("cancel_maker", BitgetStpModeConfig::CancelMaker),
            ("cancel_both", BitgetStpModeConfig::CancelBoth),
        ] {
            let (venue, errors) =
                bitget(json!({"stp_mode": spelled, "post_only_stp_mode": spelled}));
            assert!(errors.is_empty(), "{errors:?}");
            assert_eq!((venue.stp_mode, venue.post_only_stp_mode), (mode, mode));
        }
        for half in ["stp_mode", "post_only_stp_mode"] {
            let (_, errors) = bitget(json!({half: "cancel_maker"}));
            assert_eq!(errors, ["venue.post_only_stp_mode"]);
        }
        for unknown in [
            r#"{"type": "Bitget", "colour": 1}"#,
            r#"{"type": "Bitget", "stp_mode": "cancel_old"}"#,
            r#"{"type": "Bitget", "private_ws_mode": "split"}"#,
            r#"{"type": "Bitget", "passive_pacer_policy": "drop"}"#,
            r#"{"type": "Bitget", "class_reserve": {"cancel": 1, "hedge": 0}}"#,
            r#"{"type": "Bitget", "class_reserve": {"cancel": 1, "hedge": 0, "reduce": 1, "open": 1}}"#,
        ] {
            assert!(serde_json::from_str::<VenueConfig>(unknown).is_err());
        }
    }

    #[test]
    fn each_bad_field_is_refused_by_name() {
        // Spot, another contract, and another venue.
        let instruments = json!(["BITGET.ETHUSDT", "BITGET.BTCUSDTP", "OKX.ETHUSDTP", null]);
        for (field, values) in [
            ("instrument", instruments),
            ("symbol", json!(["ethusdt", "", null])),
            ("tick_size", json!([-0.01, null])),
            ("leverage", json!([2.5, 0, null])),
            ("batch_cancel_per_sec", json!([0])),
            ("orders_per_second", json!([0, 1, 601, u32::MAX])),
            ("rest_url", json!(["http://a.com", "https://u:p@a.com"])),
            ("websocket_url", json!(["ws://a.com", "https://a.com"])),
            ("api_key_env", json!(["123BAD"])),
            ("api_secret_env", json!(["BAD NAME"])),
            ("api_passphrase_env", json!([""])),
            ("shutdown_grace_secs", json!([0])),
            ("max_order_quantity", json!([-1])),
        ] {
            for value in values.as_array().unwrap() {
                let (_, errors) = bitget(json!({field: value}));
                let path = format!("venue.{field}");
                assert!(errors.contains(&path), "{field} {value}: {errors:?}");
            }
        }
    }

    /// The reserves must leave something for openings, and an opening may only
    /// be dropped, after 50 ms at least, where both the cap and the reserves
    /// are set.
    #[test]
    fn reserves_and_the_longest_wait_are_checked_against_the_cap() {
        let paths = |rate: Value, kept: [u32; 3], wait: Value| {
            let [cancel, hedge, reduce] = kept;
            let reserve = json!({"cancel": cancel, "hedge": hedge, "reduce": reduce});
            let (_, errors) = bitget(json!({
                "orders_per_second": rate, "class_reserve": reserve, "open_max_wait_ms": wait
            }));
            errors
        };
        let (reserve, wait) = ("venue.class_reserve", "venue.open_max_wait_ms");
        let ok: [&str; 0] = [];
        assert_eq!(paths(json!(29), [18, 0, 10], json!(null)), ok);
        assert_eq!(paths(json!(29), [18, 0, 10], json!(50)), ok);
        for (kept, rate) in [([18, 0, 10], 28), ([18, 0, 10], 27), ([0, 28, 0], 28)] {
            assert_eq!(paths(json!(rate), kept, json!(50)), [reserve], "{kept:?}");
        }
        // Past what the three numbers' own type holds.
        assert_eq!(paths(json!(600), [u32::MAX, 1, 0], json!(null)), [reserve]);
        assert_eq!(paths(json!(null), [1, 0, 1], json!(null)), [reserve]);
        assert_eq!(paths(json!(null), [1, 0, 1], json!(50)), [reserve, wait]);
        for short in [0, 1, 49] {
            assert_eq!(
                paths(json!(29), [18, 0, 10], json!(short)),
                [wait],
                "{short}"
            );
        }
        for changes in [
            json!({"open_max_wait_ms": 50}),
            json!({"open_max_wait_ms": 50, "orders_per_second": 29}),
        ] {
            assert_eq!(bitget(changes).1, [wait]);
        }
    }

    /// Only a single connection refuses what the cap holds back.
    #[test]
    fn failing_fast_needs_a_single_connection() {
        let ok: [&str; 0] = [];
        for (mode, policy, refused) in [
            ("single", "queue", &ok[..]),
            ("single", "fail_fast", &ok),
            ("split_three_lane", "queue", &ok),
            (
                "split_three_lane",
                "fail_fast",
                &["venue.passive_pacer_policy"],
            ),
        ] {
            let changes = json!({"private_ws_mode": mode, "passive_pacer_policy": policy});
            let (venue, errors) = bitget(changes);
            assert_eq!(errors, refused, "{mode} {policy}");
            let fails_fast = venue.passive_pacer_policy == PassivePacerPolicy::FailFast;
            assert_eq!(fails_fast, policy == "fail_fast");
        }
    }

    /// T-31: 3 instruments with 3 levels a side rest 18 orders.
    #[test]
    fn the_cancel_reserve_must_cover_every_resting_order() {
        let check = |cancel, instruments, levels| {
            let (hedge, reduce) = (0, 10);
            let reserve = BitgetClassReserveConfig {
                cancel,
                hedge,
                reduce,
            };
            reserve.check_cancels_cover(instruments, levels)
        };
        let refused = check(15, 3, 3).unwrap_err();
        assert!(refused.contains("is 15, under the 18 orders"), "{refused}");
        assert!(check(17, 3, 3).is_err() && check(18, 3, 3).is_ok());
        assert!(check(1, 1, 1).is_err() && check(2, 1, 1).is_ok());
        assert!(check(u32::MAX, u32::MAX, 2).is_err());
    }

    #[test]
    fn two_bitget_venues_need_their_own_api_keys() {
        let error = |second_key: &str| {
            let venue = |symbol: &str, key: &str| {
                json!({"type": "Bitget", "instrument": format!("BITGET.{symbol}P"),
                       "symbol": symbol, "tick_size": 0.1, "leverage": 5, "api_key_env": key})
            };
            let pnl = json!({"drawdown_reduce": 50, "drawdown_shutdown": 100});
            let config = json!({
                "strategy_id": "Test:bitget",
                "strategy": {"pnl_monitor_params": pnl, "signals": [], "actors": [], "feeds": []},
                "venues": [venue("ETHUSDT", "BITGET_API_KEY"), venue("BTCUSDT", second_key)]
            });
            let config: RuntimeConfig = serde_json::from_value(config).unwrap();
            config.validate().unwrap_err().to_string()
        };
        let shared = error("BITGET_API_KEY");
        assert!(shared.contains("all use Bitget API key BITGET_API_KEY"));
        assert!(!error("BITGET_API_KEY_2").contains("Bitget API key"));
    }
}
