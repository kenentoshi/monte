use super::*;
use monte_actors::ActorOrderStatus;
use monte_core::BookLevel;
use monte_signals::{SignalUpdate, SignalValue};

const INSTRUMENT: &str = "KURU1.MONUSDC";
const FAIR: &str = "Midpoint:fair";
const OWN: &str = "Midpoint:own";

/// At fair value 100 on a 0.01 tick: bids at 99.98 and 99.95, asks at 100.02
/// and 100.05, the outer ones priced off `Midpoint:own`.
const LADDER: &str = r#""ladder": [
    {"offset_bps": 0, "qty_mult": 1, "retreat_bps": 1, "improve_bps": 1},
    {"offset_bps": 3, "qty_mult": 0.5, "retreat_bps": 1, "improve_bps": 1,
     "pull_on": ["inner_filled"], "valuation": "Midpoint:own"}
]"#;

fn quoter(id: &str, fields: &str) -> String {
    format!(
        r#"{{"type": "Quoter", "id": "Quoter:{id}", "valuation": "{FAIR}",
          "instrument": "{INSTRUMENT}", "quantity": 1000, "iterations_widen": 50,
          "iterations_max": 100, "baseline_edge_bps": 2, "prop_skew_entry": 0.5,
          "prop_skew_exit": 0.25, "prop_maintain": 0.3, {fields}}}"#
    )
}

fn strategy_json(quoters: &[String]) -> String {
    format!(
        r#"{{
          "actors": [{}],
          "signals": [
            {{"id": "{FAIR}", "type": "Midpoint", "instrument": "{INSTRUMENT}"}},
            {{"id": "{OWN}", "type": "Midpoint", "instrument": "OKX.MONUSDT"}}
          ],
          "feeds": [{{"instrument": "{INSTRUMENT}"}}, {{"instrument": "OKX.MONUSDT"}}],
          "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
        }}"#,
        quoters.join(",")
    )
}

fn config(quoters: &[String]) -> StrategyConfig {
    StrategyConfig::from_json(&strategy_json(quoters)).unwrap()
}

/// `config` with the last Quoter changed after it was validated, as an
/// embedder that builds a `StrategyConfig` itself may do.
fn changed(quoters: &[String], change: impl FnOnce(&mut QuoterConfig)) -> StrategyConfig {
    let mut config = config(quoters);
    let Some(ActorConfig::Quoter(quoter)) = config.actors.last_mut() else {
        panic!("expected a Quoter");
    };
    change(quoter);
    config
}

fn build_error(config: &StrategyConfig, options: &RuntimeBuildOptions) -> String {
    match StrategyRuntime::from_config(config, options) {
        Err(error @ StrategyBuildError::InvalidField { .. }) => error.to_string(),
        Err(other) => panic!("unexpected error {other}"),
        Ok(_) => panic!("the configuration was accepted"),
    }
}

fn ladder_of(quoter: &mut QuoterConfig) -> &mut Vec<LevelConfig> {
    quoter.ladder.as_mut().unwrap()
}

#[test]
fn the_build_refuses_what_config_validation_does() {
    let options = RuntimeBuildOptions::new(0.01);
    let one = [quoter("a", LADDER)];
    assert!(StrategyRuntime::from_config(&config(&one), &options).is_ok());
    for (config, expected) in [
        (
            changed(&one, |quoter| quoter.num_levels = Some(1)),
            "Quoter:a.num_levels: cannot be combined with ladder",
        ),
        (
            changed(&one, |quoter| quoter.level_spacing = Some(0.05)),
            "Quoter:a.level_spacing: cannot be combined with ladder",
        ),
        (
            changed(&one, |quoter| ladder_of(quoter)[1].retreat_bps = 1.5),
            "Quoter:a.ladder: [1].retreat_bps must not be more than the level inside it",
        ),
        (
            changed(&one, |quoter| ladder_of(quoter)[1].offset_bps = 0.0),
            "Quoter:a.ladder: [1].offset_bps must be more than the level inside it",
        ),
        (
            changed(&one, |quoter| ladder_of(quoter).clear()),
            "Quoter:a.ladder: must have at least one level",
        ),
    ] {
        assert_eq!(build_error(&config, &options), expected);
    }
}

#[test]
fn the_build_refuses_a_second_quoter_beside_a_ladder() {
    let options = RuntimeBuildOptions::new(0.01);
    let plain = r#""num_levels": 3, "level_spacing": 0.05"#;
    let pair = [
        quoter("tight", r#""post_only": true"#),
        quoter("deep", plain),
    ];
    assert!(StrategyRuntime::from_config(&config(&pair), &options).is_ok());

    let with_ladder = changed(&pair, |quoter| {
        let ladder = config(&[self::quoter("a", LADDER)]);
        quoter.num_levels = None;
        quoter.level_spacing = None;
        quoter.ladder = ladder.actors[0].as_quoter().unwrap().ladder.clone();
    });
    assert_eq!(
        build_error(&with_ladder, &options),
        "Quoter:deep.instrument: KURU1.MONUSDC is already quoted by Quoter:tight; an instrument with a ladder takes one Quoter"
    );
}

#[test]
fn every_level_must_be_a_size_the_venue_takes() {
    let config = config(&[quoter("a", LADDER)]);
    let rules = |size_units, min_quantity| {
        RuntimeBuildOptions::new(0.01).with_order_rules(
            INSTRUMENT,
            OrderSizeRules {
                size_units: Some(size_units),
                min_notional: 0.0,
                min_quantity,
            },
        )
    };
    assert!(StrategyRuntime::from_config(&config, &rules(1.0, 500.0)).is_ok());
    // 1000 is whole thousands and over 600; half of it is neither.
    for options in [rules(0.001, 0.0), rules(1.0, 600.0)] {
        assert_eq!(
            build_error(&config, &options),
            "Quoter:a.ladder: [1].qty_mult makes an order of 500, which KURU1.MONUSDC does not take"
        );
    }
}

fn number(value: f64, is_valid: bool) -> SignalSnapshot {
    SignalSnapshot {
        value: SignalValue::Number(value),
        is_valid,
    }
}

fn books() -> BTreeMap<InstrumentId, BookEvent> {
    BTreeMap::from([(
        INSTRUMENT.into(),
        BookEvent::new(
            INSTRUMENT,
            vec![BookLevel::new(99.0, 1000.0)],
            vec![BookLevel::new(101.0, 1000.0)],
        ),
    )])
}

fn runtime(orders: &[(Side, f64, f64)]) -> StrategyRuntime {
    let config = config(&[quoter("a", LADDER)]);
    let mut runtime =
        StrategyRuntime::from_config(&config, &RuntimeBuildOptions::new(0.01)).unwrap();
    runtime.actors[0].resting_orders = orders
        .iter()
        .map(|&(side, price, remaining_quantity)| RestingOrder {
            internal_order_id: format!("at-{price}").into(),
            side,
            price,
            remaining_quantity,
            filled_quantity: 0.0,
            status: ActorOrderStatus::Resting,
            parent_internal_order_id: None,
            modify_group: None,
            queue: None,
        })
        .collect();
    runtime
}

/// Each submit as a price and size, and each cancel as the ID it names.
fn sent(intents: Vec<OrderIntent>) -> Vec<String> {
    intents
        .into_iter()
        .map(|intent| match intent {
            OrderIntent::SubmitLimit {
                price, quantity, ..
            } => format!("{price}x{quantity}"),
            OrderIntent::CancelOrder {
                internal_order_id, ..
            } => format!("cancel {}", internal_order_id.as_str()),
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

#[test]
fn a_change_to_a_levels_valuation_wakes_the_quoter_and_moves_that_level() {
    let runtime = runtime(&[]);
    assert_eq!(
        runtime.actors()[0].level_valuations,
        [None, Some(OWN.into())]
    );
    assert!(
        runtime.actors()[0]
            .valuations()
            .any(|id| id.as_str() == OWN)
    );
    let notifications = [SignalNotification {
        id: OWN.into(),
        update: SignalUpdate {
            value_dirty: true,
            validity_changed: false,
        },
    }];
    assert!(runtime.actor_valuation_notifications_changed(&notifications));
    let values = BTreeMap::from([
        (FAIR.into(), number(100.0, true)),
        (OWN.into(), number(99.9, true)),
    ]);
    // The outer ask, off 99.9, would be inside the first.
    assert_eq!(
        sent(runtime.collect_actor_intents_from_updates(&values, &books(), &notifications, false)),
        ["99.98x1000", "99.85x500", "100.02x1000"]
    );
}

#[test]
fn a_levels_valuation_turning_invalid_cancels_only_that_level() {
    let runtime = runtime(&[
        (Side::Buy, 99.98, 1000.0),
        (Side::Buy, 99.95, 500.0),
        (Side::Sell, 100.02, 1000.0),
        (Side::Sell, 100.05, 500.0),
    ]);
    let notifications = [SignalNotification {
        id: OWN.into(),
        update: SignalUpdate {
            value_dirty: false,
            validity_changed: true,
        },
    }];
    let mut values = BTreeMap::from([
        (FAIR.into(), number(100.0, true)),
        (OWN.into(), number(100.0, true)),
    ]);
    let collect = |values: &BTreeMap<SignalId, SignalSnapshot>| {
        sent(runtime.collect_actor_intents_from_updates(values, &books(), &notifications, false))
    };
    assert_eq!(collect(&values), [""; 0]);
    let outer = ["cancel at-99.95", "cancel at-100.05"];
    values.insert(OWN.into(), number(100.0, false));
    assert_eq!(collect(&values), outer);
    // Not warm yet, it has no snapshot at all.
    values.remove(&SignalId::from(OWN));
    assert_eq!(collect(&values), outer);
}
