//! Whether the account pays the commission rates it was configured with, without
//! I/O.
//!
//! Startup compares `/fapi/v1/commissionRate` with the configured costs
//! ([`FeeRates::check`]). From then on every fill is checked against them
//! ([`FeeWatch`]): what fills paid above the configured rates adds up, and once
//! it passes the tolerance the session opens nothing more. A fill cheaper than
//! configured does not make up for one that cost too much, so a rebate cannot
//! hide a wrong taker rate.
//!
//! A commission in the quote asset counts as it is and one in the base asset at
//! the fill's price. One in a third asset, such as BNB, waits for that asset's
//! price in the minute of the fill.

use std::collections::{BTreeMap, VecDeque};

/// How far above the configured rate the account may pay by default.
pub const FEE_TOLERANCE_BPS: f64 = 0.1;

const BPS: f64 = 10_000.0;

/// The commission rates a strategy was priced with.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FeeRates {
    maker_bps: f64,
    taker_bps: f64,
    tolerance_bps: f64,
}

impl FeeRates {
    /// Costs in basis points of notional; a rebate is negative.
    pub fn new(maker_bps: f64, taker_bps: f64, tolerance_bps: f64) -> Result<Self, String> {
        if !maker_bps.is_finite() || !taker_bps.is_finite() {
            return Err(format!(
                "commission costs must be finite, got maker {maker_bps} and taker {taker_bps} bps"
            ));
        }
        if !tolerance_bps.is_finite() || tolerance_bps < 0.0 {
            return Err(format!(
                "commission tolerance must not be negative, got {tolerance_bps} bps"
            ));
        }
        Ok(Self {
            maker_bps,
            taker_bps,
            tolerance_bps,
        })
    }

    /// Refuse rates of the account, in basis points, above the configured ones.
    pub(crate) fn check(&self, maker_bps: f64, taker_bps: f64) -> Result<(), String> {
        for (side, actual, configured) in [
            ("maker", maker_bps, self.maker_bps),
            ("taker", taker_bps, self.taker_bps),
        ] {
            // Written so that NaN is refused.
            let within = actual <= configured + self.tolerance_bps + 1e-9;
            if !within {
                return Err(format!(
                    "Binance charges this account {actual} bps {side}, above the configured \
                     {configured} bps (tolerance {} bps)",
                    self.tolerance_bps
                ));
            }
        }
        Ok(())
    }
}

/// One fill's commission as Binance reported it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FillFee<'a> {
    pub(crate) trade_id: u64,
    /// Not finite if it could not be read.
    pub(crate) commission: f64,
    pub(crate) asset: Option<&'a str>,
    pub(crate) price: f64,
    pub(crate) quantity: f64,
    pub(crate) is_maker: bool,
    pub(crate) time_ms: u64,
}

/// A commission in a third asset, waiting for that asset's price.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct UnpricedFee {
    pub(crate) trade_id: u64,
    pub(crate) asset: String,
    pub(crate) amount: f64,
    pub(crate) time_ms: u64,
    notional: f64,
    is_maker: bool,
}

#[derive(Debug)]
pub(crate) struct FeeWatch {
    rates: FeeRates,
    base: String,
    quote: String,
    /// Quote value of every fill checked, and what they paid above the
    /// configured rates.
    notional: f64,
    excess: f64,
    /// What was paid in each asset, as reported.
    paid: BTreeMap<String, f64>,
    unpriced: VecDeque<UnpricedFee>,
    price_problem: Option<String>,
    /// Why nothing more may be opened. Final: the configured costs are wrong,
    /// or cannot be checked.
    stopped: Option<String>,
}

impl FeeWatch {
    pub(crate) fn new(rates: FeeRates, base: &str, quote: &str) -> Self {
        Self {
            rates,
            base: base.to_owned(),
            quote: quote.to_owned(),
            notional: 0.0,
            excess: 0.0,
            paid: BTreeMap::new(),
            unpriced: VecDeque::new(),
            price_problem: None,
            stopped: None,
        }
    }

    pub(crate) fn quote(&self) -> &str {
        &self.quote
    }

    /// Check one fill, seen once.
    pub(crate) fn record(&mut self, fill: FillFee<'_>) {
        let notional = fill.price * fill.quantity;
        if !fill.commission.is_finite() || !notional.is_finite() {
            self.stop(format!(
                "trade {} has no readable commission",
                fill.trade_id
            ));
            return;
        }
        let asset = fill.asset.unwrap_or_default();
        if fill.commission != 0.0 {
            if asset.is_empty() {
                self.stop(format!(
                    "trade {} paid {} in an asset Binance did not name",
                    fill.trade_id, fill.commission
                ));
                return;
            }
            *self.paid.entry(asset.to_ascii_uppercase()).or_default() += fill.commission;
        }
        let in_quote = if fill.commission == 0.0 || asset.eq_ignore_ascii_case(&self.quote) {
            fill.commission
        } else if asset.eq_ignore_ascii_case(&self.base) {
            fill.commission * fill.price
        } else {
            self.unpriced.push_back(UnpricedFee {
                trade_id: fill.trade_id,
                asset: asset.to_ascii_uppercase(),
                amount: fill.commission,
                time_ms: fill.time_ms,
                notional,
                is_maker: fill.is_maker,
            });
            return;
        };
        self.settle(in_quote, notional, fill.is_maker);
    }

    /// The oldest commission still to be priced.
    pub(crate) fn next_unpriced(&self) -> Option<UnpricedFee> {
        self.unpriced.front().cloned()
    }

    /// `fee`, the oldest one waiting, was worth `price` quote per unit when it
    /// was paid.
    pub(crate) fn priced(&mut self, fee: &UnpricedFee, price: f64) {
        if self.unpriced.front() != Some(fee) {
            return;
        }
        self.unpriced.pop_front();
        self.price_problem = None;
        self.settle(fee.amount * price, fee.notional, fee.is_maker);
    }

    /// The oldest commission waiting could not be priced; it will be tried
    /// again, and until then nothing says what the fills cost.
    pub(crate) fn price_failed(&mut self, reason: String) {
        self.price_problem = Some(reason);
    }

    /// Why an order that adds risk may not be sent, or `None` if it may.
    pub(crate) fn refuses_opening(&self) -> Option<String> {
        self.stopped
            .as_ref()
            .or(self.price_problem.as_ref())
            .map(|reason| format!("commission check: {reason}"))
    }

    fn settle(&mut self, paid: f64, notional: f64, is_maker: bool) {
        let rate = if is_maker {
            self.rates.maker_bps
        } else {
            self.rates.taker_bps
        };
        self.notional += notional.abs();
        self.excess += (paid - notional.abs() * rate / BPS).max(0.0);
        // Commissions come rounded, so allow a rounding error beyond the
        // tolerance.
        let allowed = self.notional * self.rates.tolerance_bps / BPS + 1e-8;
        // Written so that NaN stops too.
        let within = self.excess <= allowed;
        if !within {
            let over_bps = self.excess / self.notional * BPS;
            self.stop(format!(
                "fills paid {over_bps:.4} bps above the configured costs over {:.2} {} \
                 (tolerance {} bps, paid {:?})",
                self.notional, self.quote, self.rates.tolerance_bps, self.paid
            ));
        }
    }

    fn stop(&mut self, reason: String) {
        if self.stopped.is_none() {
            eprintln!("Binance: no new risk: {reason}");
            self.stopped = Some(reason);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rates() -> FeeRates {
        FeeRates::new(0.0, 4.0, FEE_TOLERANCE_BPS).unwrap()
    }

    fn watch() -> FeeWatch {
        FeeWatch::new(rates(), "BTC", "USDT")
    }

    /// A taker fill worth 1000 USDT, whose configured cost is 0.4 USDT.
    fn fill(commission: f64, asset: Option<&str>) -> FillFee<'_> {
        FillFee {
            trade_id: 7,
            commission,
            asset,
            price: 50_000.0,
            quantity: 0.02,
            is_maker: false,
            time_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn refuses_account_rates_above_the_configured_ones() {
        rates().check(0.0, 4.0).unwrap();
        rates().check(-0.5, 3.0).unwrap();
        rates().check(0.1, 4.1).unwrap();
        assert!(rates().check(0.11, 4.0).unwrap_err().contains("maker"));
        assert!(rates().check(0.0, 4.11).unwrap_err().contains("taker"));
        assert!(rates().check(f64::NAN, 4.0).is_err());
    }

    #[test]
    fn refuses_costs_that_are_not_numbers() {
        assert!(FeeRates::new(f64::NAN, 4.0, 0.1).is_err());
        assert!(FeeRates::new(0.0, f64::INFINITY, 0.1).is_err());
        assert!(FeeRates::new(0.0, 4.0, -0.1).is_err());
    }

    #[test]
    fn fills_at_the_configured_rate_keep_trading() {
        let mut watch = watch();
        for _ in 0..1000 {
            watch.record(fill(0.4, Some("USDT")));
            watch.record(fill(0.000_008, Some("BTC")));
            watch.record(fill(0.0, None));
        }
        assert_eq!(watch.refuses_opening(), None);
    }

    #[test]
    fn stops_once_fills_cost_more_than_the_tolerance() {
        let mut watch = watch();
        watch.record(fill(0.409, Some("USDT")));
        assert_eq!(watch.refuses_opening(), None);
        watch.record(fill(0.45, Some("USDT")));
        let reason = watch.refuses_opening().unwrap();
        assert!(reason.contains("above the configured"), "{reason}");
        // Cheap fills later do not start it again.
        for _ in 0..1000 {
            watch.record(fill(0.0, None));
        }
        assert!(watch.refuses_opening().is_some());
    }

    #[test]
    fn a_rebate_does_not_hide_a_wrong_taker_rate() {
        let mut watch = watch();
        let rebate = FillFee {
            is_maker: true,
            ..fill(-0.5, Some("USDT"))
        };
        watch.record(rebate);
        watch.record(fill(0.8, Some("USDT")));
        assert!(watch.refuses_opening().is_some());
    }

    #[test]
    fn a_commission_that_cannot_be_read_stops() {
        for bad in [
            fill(f64::NAN, Some("USDT")),
            fill(0.4, None),
            fill(0.4, Some("")),
        ] {
            let mut watch = watch();
            watch.record(bad);
            assert!(watch.refuses_opening().is_some(), "{bad:?}");
        }
    }

    #[test]
    fn a_third_asset_waits_for_its_price() {
        let mut watch = watch();
        watch.record(fill(0.000_6, Some("BNB")));
        assert_eq!(watch.refuses_opening(), None);
        let fee = watch.next_unpriced().unwrap();
        assert_eq!((fee.asset.as_str(), fee.amount), ("BNB", 0.000_6));

        watch.price_failed("no price".to_owned());
        assert!(watch.refuses_opening().is_some());
        watch.priced(&fee, 600.0);
        assert_eq!(watch.next_unpriced(), None);
        assert_eq!(watch.refuses_opening(), None);
        assert_eq!(watch.paid["BNB"], 0.000_6);

        watch.record(fill(0.000_6, Some("BNB")));
        let fee = watch.next_unpriced().unwrap();
        watch.priced(&fee, 900.0);
        assert!(watch.refuses_opening().is_some());
    }
}
