//! Price and size conversions for one Bitget USDT-settled perpetual.
//!
//! Strategy prices are quote per base and quantities are base units; Bitget
//! states both in base units too, so the only conversion is onto the
//! contract's grids. Internally prices count ticks (`priceMultiplier`) and
//! sizes count quantity steps (`quantityMultiplier`) as integers, so fills and
//! remainders add up exactly and every wire string is formatted from an
//! integer with no floating-point drift.
//!
//! Local checks refuse an order before it is sent: off the tick grid
//! (`InvalidPrice`), off the size grid or under `minOrderQty`
//! (`InvalidSize`), and worth less than `minOrderAmount` (`BelowMinimumValue`).

use super::MarketDefinition;
use crate::units::DecimalStep;
use monte_execution::RejectReason;

/// Grid rules of one Bitget contract.
#[derive(Clone, Debug)]
pub struct OrderUnits {
    symbol: String,
    quote: String,
    tick: DecimalStep,
    step: DecimalStep,
    /// Exact decimals of the tick and the step, for the minimum-value check.
    tick_exact: Exact,
    step_exact: Exact,
    /// Minimum order size in steps (`ceil(minOrderQty / step)`, at least 1).
    min_steps: u64,
    /// Minimum order value in quote, when Bitget reports one.
    min_notional: Option<Exact>,
}

/// A non-negative decimal as `num / 10^scale`, exactly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Exact {
    num: u128,
    scale: u32,
}

impl Exact {
    fn parse(text: &str) -> Option<Self> {
        let trimmed = text.trim();
        let (whole, frac) = trimmed.split_once('.').unwrap_or((trimmed, ""));
        let frac = frac.trim_end_matches('0');
        if whole.is_empty()
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || !frac.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let scale = u32::try_from(frac.len()).ok().filter(|&s| s <= 30)?;
        let num = format!("{whole}{frac}").parse::<u128>().ok()?;
        Some(Self { num, scale })
    }

    fn value(self) -> f64 {
        self.num as f64 / 10f64.powi(self.scale as i32)
    }
}

impl OrderUnits {
    pub fn from_definition(definition: &MarketDefinition) -> Result<Self, String> {
        let tick = DecimalStep::parse(&definition.tick_size, "Bitget", "priceMultiplier")?;
        let step = DecimalStep::parse(&definition.qty_step, "Bitget", "quantityMultiplier")?;
        let tick_exact = Exact::parse(&definition.tick_size)
            .ok_or_else(|| format!("invalid Bitget tick {:?}", definition.tick_size))?;
        let step_exact = Exact::parse(&definition.qty_step)
            .ok_or_else(|| format!("invalid Bitget size step {:?}", definition.qty_step))?;
        let min_steps = match definition.min_size.as_deref() {
            Some(min) => step
                .parse_units_ceil(min)
                .map_err(|error| format!("invalid Bitget minOrderQty {min:?}: {error}"))?
                .max(1),
            None => 1,
        };
        let min_notional = match definition.min_notional.as_deref() {
            Some(min) => Some(
                Exact::parse(min)
                    .ok_or_else(|| format!("invalid Bitget minOrderAmount {min:?}"))?,
            ),
            None => None,
        };
        Ok(Self {
            symbol: definition.symbol.clone(),
            quote: definition.quote.clone(),
            tick,
            step,
            tick_exact,
            step_exact,
            min_steps,
            min_notional,
        })
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    pub fn quote(&self) -> &str {
        &self.quote
    }

    /// Base units in one size step.
    pub fn base_step(&self) -> f64 {
        self.step.value()
    }

    /// The smallest order in base units.
    pub fn min_base_quantity(&self) -> f64 {
        self.min_steps as f64 * self.step.value()
    }

    /// The smallest order value in quote, when Bitget has one.
    pub fn min_notional(&self) -> Option<f64> {
        self.min_notional.map(Exact::value)
    }

    /// Check that the configured tick is a positive whole multiple of
    /// Bitget's.
    pub fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        if !tick_size.is_finite() || tick_size <= 0.0 {
            return Err(format!("tick_size {tick_size} must be positive"));
        }
        let ratio = tick_size / self.tick.value();
        let nearest = ratio.round();
        if nearest < 1.0 || (ratio - nearest).abs() > 1e-9 * nearest.max(1.0) {
            return Err(format!(
                "configured tick_size {tick_size} is not a multiple of Bitget {} tick {}",
                self.symbol,
                self.tick.value()
            ));
        }
        Ok(())
    }

    /// `price` in ticks and as wire text, or `InvalidPrice`.
    pub fn price_steps(&self, price: f64) -> Result<(u64, String), RejectReason> {
        self.tick
            .quantize_positive(price, "price")
            .map_err(|error| RejectReason::InvalidPrice(format!("Bitget {}: {error}", self.symbol)))
    }

    /// `quantity` in size steps and as wire text, or `InvalidSize`.
    pub fn quantity_steps(&self, quantity: f64) -> Result<(u64, String), RejectReason> {
        let (steps, text) = self
            .step
            .quantize_positive(quantity, "quantity")
            .map_err(|error| {
                RejectReason::InvalidSize(format!("Bitget {}: {error}", self.symbol))
            })?;
        if steps < self.min_steps {
            return Err(RejectReason::InvalidSize(format!(
                "Bitget {}: quantity {quantity} is below the minimum {}",
                self.symbol,
                self.min_base_quantity()
            )));
        }
        Ok((steps, text))
    }

    /// Refuse an order worth less than Bitget's minimum value, compared
    /// exactly: `ticks * tick * steps * step >= minOrderAmount`.
    pub fn check_min_notional(&self, ticks: u64, steps: u64) -> Result<(), RejectReason> {
        let Some(min) = self.min_notional else {
            return Ok(());
        };
        let value_scale = self.tick_exact.scale + self.step_exact.scale;
        let value = u128::from(ticks)
            .checked_mul(u128::from(steps))
            .and_then(|v| v.checked_mul(self.tick_exact.num))
            .and_then(|v| v.checked_mul(self.step_exact.num));
        let below = match value {
            // Bring both sides to the larger scale.
            Some(value) if value_scale >= min.scale => 10u128
                .checked_pow(value_scale - min.scale)
                .and_then(|f| min.num.checked_mul(f))
                .is_some_and(|min_scaled| value < min_scaled),
            Some(value) => 10u128
                .checked_pow(min.scale - value_scale)
                .and_then(|f| value.checked_mul(f))
                .is_some_and(|value_scaled| value_scaled < min.num),
            // Too large to overflow-check exactly is far above any minimum.
            None => false,
        };
        if below {
            return Err(RejectReason::BelowMinimumValue(format!(
                "Bitget {}: order value {} is below the minimum {}",
                self.symbol,
                self.ticks_to_price(ticks) * self.steps_to_base(steps),
                min.value()
            )));
        }
        Ok(())
    }

    pub fn steps_to_base(&self, steps: u64) -> f64 {
        steps as f64 * self.step.value()
    }

    pub fn signed_steps_to_base(&self, steps: i128) -> f64 {
        steps as f64 * self.step.value()
    }

    pub fn ticks_to_price(&self, ticks: u64) -> f64 {
        ticks as f64 * self.tick.value()
    }

    /// An exact wire quantity (`qty`, `cumExecQty`, `execQty`) in steps; a
    /// quantity off the grid is an error.
    pub fn parse_steps(&self, text: &str) -> Result<u64, String> {
        self.step.parse_units(text)
    }

    /// A signed wire position in steps.
    pub fn parse_signed_steps(&self, text: &str) -> Result<i128, String> {
        self.step.parse_signed_units(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bitget::{Category, DEFINITION_SCHEMA_VERSION};

    pub(crate) fn definition(
        tick: &str,
        step: &str,
        min: Option<&str>,
        notional: Option<&str>,
    ) -> MarketDefinition {
        MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: "BITGET.ETHUSDTP".to_owned(),
            category: Category::Perp,
            symbol: "ETHUSDT".to_owned(),
            base: "ETH".to_owned(),
            quote: "USDT".to_owned(),
            tick_size: tick.to_owned(),
            qty_step: step.to_owned(),
            min_size: min.map(str::to_owned),
            min_notional: notional.map(str::to_owned),
        }
    }

    #[test]
    fn prices_and_sizes_are_exact_on_the_grid_and_refused_off_it() {
        let units =
            OrderUnits::from_definition(&definition("0.01", "0.01", Some("0.01"), Some("5")))
                .unwrap();
        assert_eq!(
            units.price_steps(1410.46).unwrap(),
            (141_046, "1410.46".into())
        );
        assert_eq!(
            units.price_steps(1269.4).unwrap(),
            (126_940, "1269.4".into())
        );
        assert!(matches!(
            units.price_steps(1410.465),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert!(matches!(
            units.price_steps(0.0),
            Err(RejectReason::InvalidPrice(_))
        ));
        assert_eq!(units.quantity_steps(0.03).unwrap(), (3, "0.03".into()));
        assert!(matches!(
            units.quantity_steps(0.015),
            Err(RejectReason::InvalidSize(_))
        ));
        assert_eq!(units.parse_steps("0.07").unwrap(), 7);
        assert_eq!(units.parse_signed_steps("-0.02").unwrap(), -2);
        assert!(units.parse_steps("0.005").is_err());
        assert!((units.steps_to_base(3) - 0.03).abs() < 1e-15);
    }

    #[test]
    fn minimum_size_and_value_are_checked_exactly() {
        let units =
            OrderUnits::from_definition(&definition("0.1", "0.0001", Some("0.0002"), Some("5")))
                .unwrap();
        assert!(matches!(
            units.quantity_steps(0.0001),
            Err(RejectReason::InvalidSize(_))
        ));
        assert_eq!(units.quantity_steps(0.0002).unwrap().0, 2);
        assert!((units.min_base_quantity() - 0.0002).abs() < 1e-15);
        // 25000.0 * 0.0002 = 5.0 exactly: allowed.
        let (ticks, _) = units.price_steps(25_000.0).unwrap();
        assert!(units.check_min_notional(ticks, 2).is_ok());
        // 24999.9 * 0.0002 = 4.99998: refused.
        let (ticks, _) = units.price_steps(24_999.9).unwrap();
        assert!(matches!(
            units.check_min_notional(ticks, 2),
            Err(RejectReason::BelowMinimumValue(_))
        ));
        assert_eq!(units.min_notional(), Some(5.0));
    }

    #[test]
    fn configured_tick_must_be_a_multiple() {
        let units = OrderUnits::from_definition(&definition("0.01", "0.01", None, None)).unwrap();
        assert!(units.check_tick_size(0.01).is_ok());
        assert!(units.check_tick_size(0.05).is_ok());
        assert!(units.check_tick_size(0.015).is_err());
        assert!(units.check_tick_size(0.0).is_err());
        assert!(units.check_min_notional(1, 1).is_ok());
    }
}
