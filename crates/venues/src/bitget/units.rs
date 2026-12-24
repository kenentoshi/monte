//! Price and size grids of one Bitget USDT-settled perpetual.
//!
//! Bitget, like the strategy, states sizes in base units and prices in quote
//! per base. Internally prices count ticks (`priceMultiplier`) and sizes count
//! steps (`quantityMultiplier`) as integers, so fills and remainders add up
//! exactly. An order off either grid, under `minOrderQty`, or worth less than
//! `minOrderAmount` is refused before it is sent; nothing is rounded.

use super::MarketDefinition;
use crate::units::DecimalStep;
use monte_execution::RejectReason;

#[derive(Clone, Debug)]
pub(crate) struct OrderUnits {
    pub(crate) symbol: String,
    pub(crate) quote: String,
    tick: DecimalStep,
    step: DecimalStep,
    /// The smallest order in steps.
    min_steps: u64,
    /// The smallest order value, counted in ticks times steps.
    min_value: u64,
}

impl OrderUnits {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self, String> {
        let tick = DecimalStep::parse(&definition.tick_size, "Bitget", "priceMultiplier")?;
        let step = DecimalStep::parse(&definition.qty_step, "Bitget", "quantityMultiplier")?;
        let least = |grid: &DecimalStep, text: &Option<String>| {
            grid.parse_units_ceil(text.as_deref().unwrap_or("0"))
                .map_err(|error| format!("invalid Bitget order minimum: {error}"))
        };
        Ok(Self {
            symbol: definition.symbol.clone(),
            quote: definition.quote.clone(),
            min_steps: least(&step, &definition.min_size)?,
            min_value: least(&tick.times(&step)?, &definition.min_notional)?,
            tick,
            step,
        })
    }

    /// Check that the configured tick is a whole multiple of Bitget's.
    pub(crate) fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        let checked = self.tick.format_positive(tick_size, "configured tick_size");
        checked
            .map(drop)
            .map_err(|error| format!("Bitget {}: {error}", self.symbol))
    }

    /// An order's price in ticks and as wire text, and its size in steps and as
    /// wire text.
    pub(crate) fn check_order(
        &self,
        price: f64,
        quantity: f64,
    ) -> Result<(u64, String, u64, String), RejectReason> {
        let text = |error: String| format!("Bitget {}: {error}", self.symbol);
        let (ticks, price_text) = self
            .tick
            .quantize_positive(price, "price")
            .map_err(|error| RejectReason::InvalidPrice(text(error)))?;
        let (steps, qty_text) = self
            .step
            .quantize_positive(quantity, "quantity")
            .map_err(|error| RejectReason::InvalidSize(text(error)))?;
        if steps < self.min_steps {
            let error = format!("quantity {quantity} is below minOrderQty");
            return Err(RejectReason::InvalidSize(text(error)));
        }
        if u128::from(ticks) * u128::from(steps) < u128::from(self.min_value) {
            let error = format!("{quantity} at {price} is worth less than minOrderAmount");
            return Err(RejectReason::BelowMinimumValue(text(error)));
        }
        Ok((ticks, price_text, steps, qty_text))
    }

    pub(crate) fn price_text(&self, ticks: u64) -> String {
        self.tick.format_units(ticks)
    }

    pub(crate) fn qty_text(&self, steps: u64) -> String {
        self.step.format_units(steps)
    }

    pub(crate) fn ticks_to_price(&self, ticks: u64) -> f64 {
        ticks as f64 * self.tick.value()
    }

    /// An exact wire price in ticks; one off the grid is an error.
    pub(crate) fn parse_ticks(&self, text: &str) -> Result<u64, String> {
        self.tick.parse_units(text)
    }

    pub(crate) fn steps_to_base(&self, steps: i128) -> f64 {
        steps as f64 * self.step.value()
    }

    /// An exact wire quantity in steps; one off the grid is an error.
    pub(crate) fn parse_steps(&self, text: &str) -> Result<u64, String> {
        self.step.parse_units(text)
    }

    pub(crate) fn parse_signed_steps(&self, text: &str) -> Result<i128, String> {
        self.step.parse_signed_units(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bitget::order_tests::definition;

    /// Off-grid prices and sizes, a size under the minimum, and a value under
    /// it by the last tick are each refused by name.
    #[test]
    fn orders_are_exact_on_the_grid_and_refused_off_it() {
        let mut btc = definition();
        btc.tick_size = "0.1".to_owned();
        btc.qty_step = "0.0001".to_owned();
        btc.min_size = Some("0.0002".to_owned());
        let [eth, btc] = [definition(), btc].map(|d| OrderUnits::from_definition(&d).unwrap());
        for (units, price, quantity, want) in [
            (&eth, 1410.46, 0.03, r#"Ok((141046, "1410.46", 3, "0.03"))"#),
            (&eth, 1410.465, 0.03, "Err(InvalidPrice("),
            (&eth, 0.0, 0.03, "Err(InvalidPrice("),
            (&eth, 1410.46, 0.015, "Err(InvalidSize("),
            (&btc, 25_000.0, 0.0001, "Err(InvalidSize("),
            // Worth 5 exactly, and a tick less.
            (
                &btc,
                25_000.0,
                0.0002,
                r#"Ok((250000, "25000", 2, "0.0002"))"#,
            ),
            (&btc, 24_999.9, 0.0002, "Err(BelowMinimumValue("),
        ] {
            let checked = format!("{:?}", units.check_order(price, quantity));
            assert!(checked.starts_with(want), "{price} {quantity}: {checked}");
        }
        assert_eq!(eth.parse_steps("0.07"), Ok(7));
        assert!(eth.parse_steps("0.005").is_err());
        assert_eq!(eth.parse_signed_steps("-0.02"), Ok(-2));
        for (tick, fits) in [(0.01, true), (0.05, true), (0.015, false), (0.0, false)] {
            assert_eq!(eth.check_tick_size(tick).is_ok(), fits, "{tick}");
        }
    }
}
