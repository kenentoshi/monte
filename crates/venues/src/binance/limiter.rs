//! A local count of Binance's rate limits, so that what matters most gets what
//! is left of them. No I/O: times are Binance's clock in milliseconds.
//!
//! The windows come from `exchangeInfo`, and every answer's used count
//! corrects ours. Orders are refused in reverse order of importance as a
//! window fills up:
//!
//! 1. A **cancel** is never refused here, whatever the count says.
//! 2. An **IOC** (a hedge) may use the whole order limit.
//! 3. A **reduce-only** order leaves the last 5% to IOCs.
//! 4. Any other order leaves the last 20%, of the weight limit too, since
//!    each resting order costs a cancel later.
//!
//! After a 429 or 418 only cancels and reduce-only orders go out until the
//! time Binance names has passed.

use serde_json::Value;

const MINUTE_MS: u64 = 60_000;
/// How long to hold back after a 429 or 418 that names no time. Binance's
/// limits run by the minute, and its shortest ban is two.
const DEFAULT_RETRY_MS: u64 = MINUTE_MS;
const DEFAULT_BAN_MS: u64 = 2 * MINUTE_MS;
/// A refusal that comes this soon after the last hold ended continues it: the
/// first order after a hold may itself be what Binance refuses, and a strategy
/// may wait half a minute before it sends that order.
const LIMITER_HOLD_CHAIN_GAP_MS: u64 = 45_000;

const REDUCE_ONLY_PERCENT: u64 = 95;
const PASSIVE_PERCENT: u64 = 80;

/// What a rate limit counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitKind {
    /// New orders and modifies, per account.
    Orders,
    /// Request weight, per IP.
    Weight,
}

/// One `exchangeInfo` rate limit. Outside this crate only
/// [`parse_rate_limits`] makes one, so its interval is never zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimit {
    pub(crate) kind: LimitKind,
    pub(crate) interval_ms: u64,
    pub(crate) limit: u32,
}

impl RateLimit {
    pub fn kind(&self) -> LimitKind {
        self.kind
    }

    /// The length of the fixed window the limit counts over.
    pub fn interval_ms(&self) -> u64 {
        self.interval_ms
    }

    /// How much one window allows.
    pub fn limit(&self) -> u32 {
        self.limit
    }
}

/// What an order is for, as far as the venue can tell, most important first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderClass {
    HedgeIoc,
    ReduceOnly,
    Passive,
}

impl OrderClass {
    pub fn of(ioc: bool, reduce_only: bool) -> Self {
        match (ioc, reduce_only) {
            (true, _) => Self::HedgeIoc,
            (false, true) => Self::ReduceOnly,
            (false, false) => Self::Passive,
        }
    }

    fn percent(self) -> u64 {
        match self {
            Self::HedgeIoc => 100,
            Self::ReduceOnly => REDUCE_ONLY_PERCENT,
            Self::Passive => PASSIVE_PERCENT,
        }
    }
}

/// Binance counts in fixed windows of its own clock.
#[derive(Clone, Debug)]
struct Window {
    rule: RateLimit,
    index: u64,
    used: u32,
}

impl Window {
    fn used_at(&mut self, now_ms: u64) -> &mut u32 {
        let index = now_ms / self.rule.interval_ms;
        if index != self.index {
            self.index = index;
            self.used = 0;
        }
        &mut self.used
    }
}

/// Counts what was sent against each limit's current window.
#[derive(Debug)]
pub struct BinanceLimiter {
    windows: Vec<Window>,
    held_until_ms: u64,
    /// When the first of the holds that follow each other without a break
    /// began.
    hold_streak_started_ms: Option<u64>,
}

impl BinanceLimiter {
    pub fn new(rules: &[RateLimit]) -> Self {
        let mut limiter = Self {
            windows: Vec::new(),
            held_until_ms: 0,
            hold_streak_started_ms: None,
        };
        limiter.set_rules(rules);
        limiter
    }

    /// Take over the limits `exchangeInfo` gives now, keeping the counts.
    pub(crate) fn set_rules(&mut self, rules: &[RateLimit]) {
        let old = std::mem::take(&mut self.windows);
        self.windows = rules
            .iter()
            .map(|&rule| {
                old.iter()
                    .find(|w| w.rule.kind == rule.kind && w.rule.interval_ms == rule.interval_ms)
                    .map_or(
                        Window {
                            rule,
                            index: 0,
                            used: 0,
                        },
                        |w| Window { rule, ..w.clone() },
                    )
            })
            .collect();
    }

    /// Whether Binance told us to stop and the time it named has not passed.
    pub(crate) fn is_held(&self, now_ms: u64) -> bool {
        now_ms < self.held_until_ms
    }

    /// How long Binance has kept telling us to stop, over holds that follow
    /// each other within [`LIMITER_HOLD_CHAIN_GAP_MS`]; 0 when not held.
    pub(crate) fn hold_streak_ms(&self, now_ms: u64) -> u64 {
        if !self.is_held(now_ms) {
            return 0;
        }
        self.hold_streak_started_ms
            .map_or(0, |started| now_ms.saturating_sub(started))
    }

    /// Whether an order may go out now, or why not.
    pub fn admit(
        &mut self,
        class: OrderClass,
        reduce_only: bool,
        now_ms: u64,
    ) -> Result<(), String> {
        if self.is_held(now_ms) && !reduce_only {
            return Err(format!(
                "Binance rate-limited this account; no new risk for {} ms",
                self.held_until_ms - now_ms
            ));
        }
        for window in &mut self.windows {
            if window.rule.kind == LimitKind::Weight && class != OrderClass::Passive {
                continue;
            }
            let share = u64::from(window.rule.limit) * class.percent() / 100;
            let used = u64::from(*window.used_at(now_ms));
            if used >= share {
                return Err(format!(
                    "{used} of {} {:?} per {} ms used, {share} allowed for {class:?}",
                    window.rule.limit, window.rule.kind, window.rule.interval_ms
                ));
            }
        }
        Ok(())
    }

    /// An order or a modify went out.
    pub fn order_sent(&mut self, now_ms: u64) {
        self.add(LimitKind::Orders, now_ms);
    }

    /// A cancel went out: it costs weight, and is never refused.
    pub fn cancel_sent(&mut self, now_ms: u64) {
        self.add(LimitKind::Weight, now_ms);
    }

    fn add(&mut self, kind: LimitKind, now_ms: u64) {
        for window in self.windows.iter_mut().filter(|w| w.rule.kind == kind) {
            let used = window.used_at(now_ms);
            *used = used.saturating_add(1);
        }
    }

    /// Binance counted `used` when it answered a request sent at `sent_ms`.
    /// Requests of ours it has not seen yet are only in our own count, so the
    /// larger one holds. A count from before the window turned says nothing
    /// about this one.
    pub(crate) fn observe_used(
        &mut self,
        kind: LimitKind,
        interval_ms: u64,
        used: u32,
        sent_ms: u64,
        now_ms: u64,
    ) {
        for window in &mut self.windows {
            if window.rule.kind == kind
                && window.rule.interval_ms == interval_ms
                && sent_ms / interval_ms == now_ms / interval_ms
            {
                let counted = window.used_at(now_ms);
                *counted = (*counted).max(used);
            }
        }
    }

    /// A REST answer's `X-MBX-USED-WEIGHT-1M` or `X-MBX-ORDER-COUNT-10S`.
    pub(crate) fn observe_header(&mut self, name: &str, value: &str, sent_ms: u64, now_ms: u64) {
        let name = name.to_ascii_lowercase();
        let (kind, interval) = if let Some(rest) = name.strip_prefix("x-mbx-used-weight-") {
            (LimitKind::Weight, rest)
        } else if let Some(rest) = name.strip_prefix("x-mbx-order-count-") {
            (LimitKind::Orders, rest)
        } else {
            return;
        };
        if let (Some(interval_ms), Ok(used)) = (header_interval_ms(interval), value.trim().parse())
        {
            self.observe_used(kind, interval_ms, used, sent_ms, now_ms);
        }
    }

    /// A WebSocket API answer: its `rateLimits` counts, and its refusal if it
    /// is a 429 or 418.
    pub(crate) fn observe_ws_reply(&mut self, reply: &Value, now_ms: u64) {
        for entry in reply["rateLimits"].as_array().into_iter().flatten() {
            if let Some(rule) = parse_rate_limit(entry)
                && let Some(used) = entry["count"].as_u64()
            {
                let used = u32::try_from(used).unwrap_or(u32::MAX);
                self.observe_used(rule.kind, rule.interval_ms, used, now_ms, now_ms);
            }
        }
        let status = reply["status"].as_u64().unwrap_or(0);
        let code = reply["error"]["code"].as_i64().unwrap_or(0);
        if matches!(status, 429 | 418) || matches!(code, -1003 | -1015) {
            let retry_ms = reply["error"]["data"]["retryAfter"]
                .as_u64()
                .map(|at_ms| at_ms.saturating_sub(now_ms));
            self.refused(status == 418, retry_ms, now_ms);
        }
    }

    /// Binance answered 429, or 418 (`banned`): stop adding risk for
    /// `retry_ms`, or for a time that covers its window if it names none.
    pub(crate) fn refused(&mut self, banned: bool, retry_ms: Option<u64>, now_ms: u64) {
        let chained = self.held_until_ms > 0
            && now_ms <= self.held_until_ms.saturating_add(LIMITER_HOLD_CHAIN_GAP_MS);
        if !chained {
            self.hold_streak_started_ms = Some(now_ms);
        }
        let hold_ms = retry_ms.filter(|ms| *ms > 0).unwrap_or(if banned {
            DEFAULT_BAN_MS
        } else {
            DEFAULT_RETRY_MS
        });
        self.held_until_ms = self.held_until_ms.max(now_ms.saturating_add(hold_ms));
    }
}

/// `exchangeInfo`'s `rateLimits`. Both an order and a weight limit have to be
/// there, or the count would guard nothing.
pub fn parse_rate_limits(exchange_info: &Value) -> Result<Vec<RateLimit>, String> {
    let rules: Vec<RateLimit> = exchange_info["rateLimits"]
        .as_array()
        .ok_or("Binance exchangeInfo has no rateLimits")?
        .iter()
        .filter_map(parse_rate_limit)
        .collect();
    for kind in [LimitKind::Orders, LimitKind::Weight] {
        if !rules.iter().any(|rule| rule.kind == kind) {
            return Err(format!(
                "Binance exchangeInfo rateLimits has no {kind:?} limit"
            ));
        }
    }
    Ok(rules)
}

fn parse_rate_limit(entry: &Value) -> Option<RateLimit> {
    let kind = match entry["rateLimitType"].as_str()? {
        "ORDERS" => LimitKind::Orders,
        "REQUEST_WEIGHT" => LimitKind::Weight,
        _ => return None,
    };
    let unit_ms = match entry["interval"].as_str()? {
        "SECOND" => 1_000,
        "MINUTE" => MINUTE_MS,
        "HOUR" => 60 * MINUTE_MS,
        "DAY" => 24 * 60 * MINUTE_MS,
        _ => return None,
    };
    let interval_ms = entry["intervalNum"]
        .as_u64()
        .filter(|n| *n > 0)?
        .checked_mul(unit_ms)?;
    let limit = u32::try_from(entry["limit"].as_u64().filter(|n| *n > 0)?).ok()?;
    Some(RateLimit {
        kind,
        interval_ms,
        limit,
    })
}

/// `10s`, `1m`, `1h`, or `1d`.
fn header_interval_ms(text: &str) -> Option<u64> {
    let (digits, unit) = text.split_at_checked(text.len().checked_sub(1)?)?;
    let unit_ms = match unit {
        "s" => 1_000,
        "m" => MINUTE_MS,
        "h" => 60 * MINUTE_MS,
        "d" => 24 * 60 * MINUTE_MS,
        _ => return None,
    };
    digits
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)?
        .checked_mul(unit_ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    const NOW: u64 = 1_700_000_040_000;

    fn exchange_info() -> Value {
        json!({"rateLimits": [
            {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 200},
            {"rateLimitType": "ORDERS", "interval": "MINUTE", "intervalNum": 1, "limit": 1000},
            {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 100},
            {"rateLimitType": "RAW_REQUESTS", "interval": "MINUTE", "intervalNum": 5, "limit": 9}
        ]})
    }

    fn limiter() -> BinanceLimiter {
        BinanceLimiter::new(&parse_rate_limits(&exchange_info()).unwrap())
    }

    /// How many orders of `class` go out in one window.
    fn fill(limiter: &mut BinanceLimiter, class: OrderClass) -> usize {
        let mut sent = 0;
        while limiter
            .admit(class, class == OrderClass::ReduceOnly, NOW)
            .is_ok()
        {
            limiter.order_sent(NOW);
            sent += 1;
        }
        sent
    }

    #[test]
    fn a_filling_window_refuses_the_least_important_first() {
        let mut limiter = limiter();
        assert_eq!(fill(&mut limiter, OrderClass::Passive), 80);
        assert_eq!(fill(&mut limiter, OrderClass::ReduceOnly), 15);
        assert_eq!(fill(&mut limiter, OrderClass::HedgeIoc), 5);
        // The next ten seconds start afresh; the minute's count carries on.
        assert!(
            limiter
                .admit(OrderClass::Passive, false, NOW + 10_000)
                .is_ok()
        );
        assert_eq!(limiter.windows[1].used, 100);
    }

    #[test]
    fn weight_holds_back_resting_orders_only() {
        let mut limiter = limiter();
        for _ in 0..200 {
            limiter.cancel_sent(NOW);
        }
        assert!(limiter.admit(OrderClass::Passive, false, NOW).is_err());
        assert!(limiter.admit(OrderClass::HedgeIoc, false, NOW).is_ok());
        assert!(limiter.admit(OrderClass::ReduceOnly, true, NOW).is_ok());
    }

    #[test]
    fn answers_correct_the_count() {
        let mut limiter = limiter();
        limiter.observe_header("X-MBX-ORDER-COUNT-10S", "80", NOW, NOW + 5);
        assert!(limiter.admit(OrderClass::Passive, false, NOW + 5).is_err());
        // Never down: ours may count what Binance has not seen.
        limiter.observe_header("x-mbx-order-count-10s", "3", NOW, NOW + 6);
        assert!(limiter.admit(OrderClass::Passive, false, NOW + 6).is_err());
        // A count from the last window says nothing about this one.
        limiter.observe_header("x-mbx-order-count-10s", "100", NOW + 9_999, NOW + 10_001);
        assert!(
            limiter
                .admit(OrderClass::Passive, false, NOW + 10_001)
                .is_ok()
        );

        limiter.observe_ws_reply(
            &json!({"id": "1", "status": 200, "rateLimits": [
                {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1,
                 "limit": 200, "count": 160}
            ]}),
            NOW + 10_002,
        );
        assert!(
            limiter
                .admit(OrderClass::Passive, false, NOW + 10_002)
                .is_err()
        );
        limiter.observe_header("x-mbx-used-weight", "5", NOW, NOW);
        limiter.observe_header("x-mbx-used-weight-é", "5", NOW, NOW);
    }

    #[test]
    fn a_429_or_418_stops_new_risk_until_its_time_has_passed() {
        for (reply, held_ms) in [
            (
                json!({"status": 429, "error": {"code": -1003, "msg": ""}}),
                DEFAULT_RETRY_MS,
            ),
            (
                json!({"status": 418, "error": {"code": -1003, "msg": ""}}),
                DEFAULT_BAN_MS,
            ),
            (
                json!({"status": 400, "error": {"code": -1015, "msg": ""}}),
                DEFAULT_RETRY_MS,
            ),
            (
                json!({"status": 429, "error": {"code": -1003, "msg": "",
                       "data": {"serverTime": NOW, "retryAfter": NOW + 7_000}}}),
                7_000,
            ),
        ] {
            let mut limiter = limiter();
            limiter.observe_ws_reply(&reply, NOW);
            let last = NOW + held_ms - 1;
            assert!(
                limiter.admit(OrderClass::Passive, false, last).is_err(),
                "{reply}"
            );
            assert!(
                limiter.admit(OrderClass::HedgeIoc, false, last).is_err(),
                "{reply}"
            );
            // Closing goes on.
            assert!(
                limiter.admit(OrderClass::ReduceOnly, true, last).is_ok(),
                "{reply}"
            );
            assert!(
                limiter.admit(OrderClass::HedgeIoc, true, last).is_ok(),
                "{reply}"
            );
            assert!(
                limiter
                    .admit(OrderClass::Passive, false, NOW + held_ms)
                    .is_ok(),
                "{reply}"
            );
        }
        // A shorter hold does not cut a longer one short.
        let mut limiter = limiter();
        limiter.refused(true, None, NOW);
        limiter.refused(false, Some(1), NOW);
        assert!(limiter.is_held(NOW + DEFAULT_BAN_MS - 1));
    }

    /// Holds that follow each other closely are one streak, timed from the
    /// first; one that comes later than the gap starts another.
    #[test]
    fn holds_that_follow_each_other_are_one_streak() {
        let mut limiter = limiter();
        assert_eq!(limiter.hold_streak_ms(NOW), 0);
        limiter.refused(false, None, NOW);
        assert_eq!(limiter.hold_streak_ms(NOW + 1_000), 1_000);
        // A refusal during the hold extends it.
        limiter.refused(false, None, NOW + 30_000);
        assert_eq!(limiter.hold_streak_ms(NOW + 89_999), 89_999);
        let ended = NOW + 90_000;
        assert_eq!(limiter.hold_streak_ms(ended), 0, "not held any more");
        // Half a minute without an order, then the first one is refused too.
        limiter.refused(false, None, ended + 30_000);
        assert_eq!(limiter.hold_streak_ms(ended + 30_000), 120_000);
        // At the gap it still counts as one; past it, not.
        let ended = ended + 90_000;
        limiter.refused(false, None, ended + LIMITER_HOLD_CHAIN_GAP_MS);
        assert_eq!(
            limiter.hold_streak_ms(ended + LIMITER_HOLD_CHAIN_GAP_MS),
            180_000 + LIMITER_HOLD_CHAIN_GAP_MS
        );
        let ended = ended + LIMITER_HOLD_CHAIN_GAP_MS + DEFAULT_RETRY_MS;
        let later = ended + LIMITER_HOLD_CHAIN_GAP_MS + 1;
        limiter.refused(false, None, later);
        assert_eq!(limiter.hold_streak_ms(later), 0);
        assert_eq!(limiter.hold_streak_ms(later + 5), 5);
    }

    #[test]
    fn new_limits_keep_the_count() {
        let mut limiter = limiter();
        assert_eq!(fill(&mut limiter, OrderClass::Passive), 80);
        let mut info = exchange_info();
        info["rateLimits"][2]["limit"] = json!(200);
        limiter.set_rules(&parse_rate_limits(&info).unwrap());
        assert_eq!(fill(&mut limiter, OrderClass::Passive), 80);
    }

    #[test]
    fn exchange_info_must_give_both_limits() {
        assert!(parse_rate_limits(&json!({})).is_err());
        for missing in ["ORDERS", "REQUEST_WEIGHT"] {
            let mut info = exchange_info();
            info["rateLimits"]
                .as_array_mut()
                .unwrap()
                .retain(|rule| rule["rateLimitType"] != missing);
            assert!(parse_rate_limits(&info).is_err(), "{missing}");
        }
    }

    /// What another crate does with the exported names, by their public path.
    #[test]
    fn the_public_api_parses_reads_and_enforces_limits() {
        use crate::binance::{BinanceLimiter, LimitKind, OrderClass, RateLimit, parse_rate_limits};

        let rules: Vec<RateLimit> = parse_rate_limits(&exchange_info()).unwrap();
        let read: Vec<_> = rules
            .iter()
            .map(|rule| (rule.kind(), rule.interval_ms(), rule.limit()))
            .collect();
        assert_eq!(
            read,
            [
                (LimitKind::Weight, 60_000, 200),
                (LimitKind::Orders, 60_000, 1000),
                (LimitKind::Orders, 10_000, 100),
            ]
        );

        let passive = OrderClass::of(false, false);
        let mut limiter = BinanceLimiter::new(&rules);
        for _ in 0..80 {
            assert_eq!(limiter.admit(passive, false, NOW), Ok(()));
            limiter.order_sent(NOW);
        }
        assert!(limiter.admit(passive, false, NOW).is_err());
        let reduce_only = OrderClass::of(false, true);
        assert_eq!(limiter.admit(reduce_only, true, NOW), Ok(()));
        let hedge = OrderClass::of(true, false);
        assert_eq!(limiter.admit(hedge, false, NOW), Ok(()));

        let mut limiter = BinanceLimiter::new(&rules);
        for _ in 0..160 {
            assert_eq!(limiter.admit(passive, false, NOW), Ok(()));
            limiter.cancel_sent(NOW);
        }
        assert!(limiter.admit(passive, false, NOW).is_err());
    }

    #[test]
    fn every_interval_unit_is_read_in_milliseconds() {
        for (interval, unit_ms) in [
            ("SECOND", 1_000),
            ("MINUTE", 60_000),
            ("HOUR", 3_600_000),
            ("DAY", 86_400_000),
        ] {
            // The last is the longest interval that fits.
            for count in [1, 5, u64::MAX / unit_ms] {
                let mut info = exchange_info();
                info["rateLimits"][2]["interval"] = json!(interval);
                info["rateLimits"][2]["intervalNum"] = json!(count);
                let rules = parse_rate_limits(&info).unwrap();
                let expected_ms = count * unit_ms;
                assert_eq!(rules[2].interval_ms(), expected_ms, "{count} {interval}");
            }
        }
    }

    /// The first two would wrap to a zero-length window.
    #[test]
    fn an_interval_too_long_to_count_is_dropped() {
        for (count, interval) in [
            (1_u64 << 59, "MINUTE"),
            (1_u64 << 61, "SECOND"),
            (u64::MAX, "SECOND"),
        ] {
            let mut info = exchange_info();
            info["rateLimits"][2]["interval"] = json!(interval);
            info["rateLimits"][2]["intervalNum"] = json!(count);
            let rules = parse_rate_limits(&info).unwrap();
            assert_eq!(rules.len(), 2, "{count} {interval}: {rules:?}");

            // With no other order limit, nothing is left to count orders by.
            info["rateLimits"].as_array_mut().unwrap().remove(1);
            let error = parse_rate_limits(&info).unwrap_err();
            assert!(error.contains("no Orders limit"), "{interval}: {error}");
        }
    }

    proptest! {
        /// Whatever was sent and answered, a more important order is never
        /// refused where a less important one would go.
        #[test]
        fn importance_is_never_inverted(
            orders in 0u32..130, cancels in 0u32..250, counted in 0u32..130, held in any::<bool>(),
        ) {
            let mut limiter = limiter();
            for _ in 0..orders { limiter.order_sent(NOW); }
            for _ in 0..cancels { limiter.cancel_sent(NOW); }
            limiter.observe_used(LimitKind::Orders, 10_000, counted, NOW, NOW);
            if held { limiter.refused(false, None, NOW); }
            let passive = limiter.admit(OrderClass::Passive, false, NOW).is_ok();
            let reduce = limiter.admit(OrderClass::ReduceOnly, true, NOW).is_ok();
            let hedge = limiter.admit(OrderClass::HedgeIoc, false, NOW).is_ok();
            prop_assert!(!passive || (reduce && hedge));
            prop_assert!(!reduce || hedge || held);
            prop_assert!(!hedge || !held);
        }
    }
}
