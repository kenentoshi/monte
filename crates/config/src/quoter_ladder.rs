//! A Quoter's `ladder`: levels that each have their own offset, size, and
//! maintain band. Config validation and the strategy build both check it
//! here, so they refuse the same ladders.

use crate::actor_config::{ActorConfig, PriceChangeMode, QuoterConfig};
use monte_core::{InstrumentId, SignalId};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

/// One level of a Quoter's `ladder`, innermost first.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LevelConfig {
    /// Edge on top of the side's edge. Each level's is more than the last's.
    pub offset_bps: f64,
    /// The level's size, as a multiple of the Quoter's `quantity`.
    pub qty_mult: f64,
    /// Edge the level's order may lose before it is repriced wider. Never more
    /// than the level inside it: an outer order is not left to go stale.
    pub retreat_bps: f64,
    /// Extra edge the level's order may have before it is repriced tighter.
    pub improve_bps: f64,
    /// Recorded for what pulls levels together; the Quoter does not act on it.
    #[serde(default)]
    pub pull_on: Vec<PullTrigger>,
    /// Prices the level instead of the Quoter's own valuation.
    #[serde(default)]
    pub valuation: Option<SignalId>,
}

/// An event a level is to be pulled on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullTrigger {
    InnerFilled,
    SelfFill,
    Regime,
}

/// Why a Quoter's ladder is refused: the field at fault, and what is wrong.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LadderError {
    pub field: &'static str,
    pub message: String,
}

/// Everything wrong with `quoter`'s ladder; nothing when it has none.
pub fn ladder_errors(quoter: &QuoterConfig, signal_ids: &BTreeSet<SignalId>) -> Vec<LadderError> {
    let Some(ladder) = &quoter.ladder else {
        return Vec::new();
    };
    let mut errors = Vec::new();
    let mut refuse = |field, message: String| errors.push(LadderError { field, message });

    for (field, is_set) in [
        ("num_levels", quoter.num_levels.is_some()),
        ("level_spacing", quoter.level_spacing.is_some()),
    ] {
        if is_set {
            refuse(field, "cannot be combined with ladder".to_owned());
        }
    }
    // A modify names a side, not one of its orders. A submit before the
    // cancel leaves two orders for one level, which no level accounts for.
    let mode = match quoter.price_change_mode {
        PriceChangeMode::CancelThenSubmit | PriceChangeMode::CancelAndSubmit => None,
        PriceChangeMode::SubmitThenCancel => Some("submit_then_cancel"),
        PriceChangeMode::Modify => Some("modify"),
    };
    if let Some(mode) = mode {
        refuse(
            "price_change_mode",
            format!("{mode} is not supported with ladder"),
        );
    }
    if ladder.is_empty() {
        refuse("ladder", "must have at least one level".to_owned());
    }

    for (index, level) in ladder.iter().enumerate() {
        let non_negative = |value: f64| value.is_finite() && value >= 0.0;
        for (name, value) in [
            ("offset_bps", level.offset_bps),
            ("retreat_bps", level.retreat_bps),
            ("improve_bps", level.improve_bps),
        ] {
            if !non_negative(value) {
                refuse(
                    "ladder",
                    format!("[{index}].{name} must be finite and non-negative"),
                );
            }
        }
        if !(level.qty_mult.is_finite() && level.qty_mult > 0.0) {
            refuse(
                "ladder",
                format!("[{index}].qty_mult must be finite and positive"),
            );
        }
        if let Some(valuation) = &level.valuation
            && !signal_ids.contains(valuation)
        {
            refuse(
                "ladder",
                format!("[{index}].valuation is an unknown signal {valuation}"),
            );
        }
    }
    for (index, pair) in ladder.windows(2).enumerate() {
        let (inner, outer) = (&pair[0], &pair[1]);
        if outer.offset_bps <= inner.offset_bps {
            refuse(
                "ladder",
                format!(
                    "[{}].offset_bps must be more than the level inside it",
                    index + 1
                ),
            );
        }
        if outer.retreat_bps > inner.retreat_bps {
            refuse(
                "ladder",
                format!(
                    "[{}].retreat_bps must not be more than the level inside it",
                    index + 1
                ),
            );
        }
    }
    errors
}

/// The Quoters, by index in `actors`, that share their instrument with an
/// earlier one where either has a ladder. Each Quoter reduces the whole
/// position by itself, and a ladder is already every level of its instrument.
/// Quoters that all use `num_levels` may still share one.
pub fn quoters_sharing_a_ladder_instrument(actors: &[ActorConfig]) -> Vec<(usize, LadderError)> {
    let mut quoters: BTreeMap<&InstrumentId, Vec<(usize, &QuoterConfig)>> = BTreeMap::new();
    for (index, actor) in actors.iter().enumerate() {
        if let Some(quoter) = actor.as_quoter() {
            quoters
                .entry(&quoter.instrument)
                .or_default()
                .push((index, quoter));
        }
    }
    quoters
        .into_iter()
        .filter(|(_, quoters)| quoters.iter().any(|(_, quoter)| quoter.ladder.is_some()))
        .flat_map(|(instrument, quoters)| {
            let first = quoters[0].1.id.clone();
            quoters.into_iter().skip(1).map(move |(index, _)| {
                let message = format!(
                    "{instrument} is already quoted by {first}; an instrument with a ladder takes one Quoter"
                );
                (index, LadderError { field: "instrument", message })
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StrategyConfig;

    const GOOD: &str = r#""ladder": [
        {"offset_bps": 0, "qty_mult": 1, "retreat_bps": 2, "improve_bps": 0.5},
        {"offset_bps": 1.5, "qty_mult": 2, "retreat_bps": 2, "improve_bps": 3,
         "pull_on": ["inner_filled", "self_fill", "regime"], "valuation": "Midpoint:own"}
    ]"#;

    fn quoter(id: &str, instrument: &str, fields: &str) -> String {
        let fields = if fields.is_empty() {
            String::new()
        } else {
            format!(", {fields}")
        };
        format!(
            r#"{{"type": "Quoter", "id": "Quoter:{id}", "valuation": "Midpoint:fair",
              "instrument": "{instrument}", "quantity": 1000, "iterations_widen": 50,
              "iterations_max": 100, "baseline_edge_bps": 2, "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25, "prop_maintain": 0.3{fields}}}"#
        )
    }

    /// What loading a strategy with these Quoters reports; empty when it
    /// loads.
    fn load(quoters: &[String]) -> String {
        let json = format!(
            r#"{{
              "actors": [{}],
              "signals": [
                {{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "OKX.MONUSDT"}},
                {{"id": "Midpoint:own", "type": "Midpoint", "instrument": "OKX.MONUSDT"}}
              ],
              "feeds": [
                {{"instrument": "OKX.MONUSDT"}}, {{"instrument": "KURU2.MONUSDC"}},
                {{"instrument": "KURU1.MONUSDC"}}
              ],
              "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
            }}"#,
            quoters.join(",")
        );
        match StrategyConfig::from_json(&json) {
            Ok(_) => String::new(),
            Err(error) => error.to_string(),
        }
    }

    fn load_one(fields: &str) -> String {
        load(&[quoter("q", "KURU2.MONUSDC", fields)])
    }

    #[test]
    fn a_ladder_loads_with_every_field_it_takes() {
        assert_eq!(load_one(GOOD), "");
        let parsed: ActorConfig =
            serde_json::from_str(&quoter("q", "KURU2.MONUSDC", GOOD)).unwrap();
        let ladder = parsed.as_quoter().unwrap().ladder.clone().unwrap();
        assert_eq!(ladder[0].pull_on, []);
        assert_eq!(ladder[0].valuation, None);
        assert_eq!(
            ladder[1],
            LevelConfig {
                offset_bps: 1.5,
                qty_mult: 2.0,
                retreat_bps: 2.0,
                improve_bps: 3.0,
                pull_on: vec![
                    PullTrigger::InnerFilled,
                    PullTrigger::SelfFill,
                    PullTrigger::Regime
                ],
                valuation: Some("Midpoint:own".into()),
            }
        );
        assert_eq!(load_one(""), "", "a Quoter needs no ladder");
    }

    #[test]
    fn a_ladder_is_refused_with_the_fields_it_replaces() {
        // Even at their defaults: given at all, they are taken to be meant.
        for (given, field) in [
            (r#""num_levels": 1"#, "num_levels"),
            (r#""num_levels": 3"#, "num_levels"),
            (r#""level_spacing": 0.05"#, "level_spacing"),
        ] {
            let error = load_one(&format!("{GOOD}, {given}"));
            let expected = format!("Quoter:q.{field}: cannot be combined with ladder");
            assert!(error.contains(&expected), "{given}: {error}");
        }
        for mode in ["submit_then_cancel", "modify"] {
            let error = load_one(&format!(r#"{GOOD}, "price_change_mode": "{mode}""#));
            let expected =
                format!("Quoter:q.price_change_mode: {mode} is not supported with ladder");
            assert!(error.contains(&expected), "{error}");
        }
    }

    #[test]
    fn a_level_outside_its_range_is_refused() {
        let level = |offset: &str, mult: &str, retreat: &str, improve: &str| {
            format!(
                r#"{{"offset_bps": {offset}, "qty_mult": {mult}, "retreat_bps": {retreat}, "improve_bps": {improve}}}"#
            )
        };
        let inner = level("1", "1", "2", "1");
        for (levels, expected) in [
            (String::new(), "ladder: must have at least one level"),
            (
                level("-1", "1", "2", "1"),
                "[0].offset_bps must be finite and non-negative",
            ),
            (
                level("0", "0", "2", "1"),
                "[0].qty_mult must be finite and positive",
            ),
            (
                level("0", "1", "-0.1", "1"),
                "[0].retreat_bps must be finite and non-negative",
            ),
            (
                level("0", "1", "2", "-1"),
                "[0].improve_bps must be finite and non-negative",
            ),
            (
                format!("{inner}, {}", level("1", "1", "2", "1")),
                "[1].offset_bps must be more than the level inside it",
            ),
            (
                format!("{inner}, {}", level("0.5", "1", "2", "1")),
                "[1].offset_bps must be more than the level inside it",
            ),
            (
                format!("{inner}, {}", level("3", "1", "2.5", "1")),
                "[1].retreat_bps must not be more than the level inside it",
            ),
            (
                inner.replace('}', r#", "valuation": "Midpoint:gone"}"#),
                "[0].valuation is an unknown signal Midpoint:gone",
            ),
            (
                inner.replace('}', r#", "typo": 1}"#),
                "unknown field `typo`",
            ),
        ] {
            let error = load_one(&format!(r#""ladder": [{levels}]"#));
            assert!(error.contains(expected), "{levels}: {error}");
        }

        // JSON has no way to write these.
        let ActorConfig::Quoter(mut config) =
            serde_json::from_str(&quoter("q", "KURU2.MONUSDC", GOOD)).unwrap()
        else {
            panic!("expected a Quoter");
        };
        let signals = BTreeSet::from(["Midpoint:own".into()]);
        assert_eq!(ladder_errors(&config, &signals), []);
        for value in [f64::NAN, f64::INFINITY] {
            config.ladder.as_mut().unwrap()[1] = LevelConfig {
                offset_bps: value,
                qty_mult: value,
                retreat_bps: value,
                improve_bps: value,
                pull_on: Vec::new(),
                valuation: None,
            };
            let errors = ladder_errors(&config, &signals);
            for name in ["offset_bps", "qty_mult", "retreat_bps", "improve_bps"] {
                assert!(
                    errors
                        .iter()
                        .any(|error| error.message.starts_with(&format!("[1].{name}"))),
                    "{name}: {errors:?}"
                );
            }
        }
    }

    #[test]
    fn an_instrument_with_a_ladder_takes_one_quoter() {
        let shared = "Quoter:b.instrument: KURU2.MONUSDC is already quoted by Quoter:a";
        let levels = r#""num_levels": 3, "level_spacing": 0.05"#;
        for (first, second) in [(GOOD, ""), ("", GOOD), (GOOD, GOOD), (GOOD, levels)] {
            let error = load(&[
                quoter("a", "KURU2.MONUSDC", first),
                quoter("b", "KURU2.MONUSDC", second),
            ]);
            assert!(error.contains(shared), "{error}");
        }
        // A tight Quoter and a deep one may share an instrument without one,
        // and a ladder does not keep a Quoter off another instrument.
        for (instrument, first, second) in
            [("KURU2.MONUSDC", "", levels), ("KURU1.MONUSDC", GOOD, GOOD)]
        {
            let quoters = [
                quoter("a", "KURU2.MONUSDC", first),
                quoter("b", instrument, second),
            ];
            assert_eq!(load(&quoters), "");
        }
    }
}
