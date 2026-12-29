//! Small regressions that need to inspect the run or individual wire updates.
use super::{Plan, check, market::Book, plan::Jump, runtime_config, stream::RecorderStream, world};
use monte_core::Side;

fn restart_plan() -> Plan {
    serde_json::from_str(include_str!("scenarios/order-by-order-restart.json")).unwrap()
}

#[test]
fn silence_after_initial_snapshots_still_runs_the_crash_and_restart() {
    let mut plan = restart_plan();
    plan.run.duration_ms = 30_000;
    plan.market.volatility_bps = 0.0;
    for book in [&mut plan.market.traded, &mut plan.market.reference] {
        book.trade_rate = 0.0;
        book.level_change_rate = 0.0;
    }
    plan.restart.require_submit_after_snapshot = false;
    let run = world::run(&plan, &runtime_config(&plan));
    assert_eq!(run.processes, 2);
    assert!(run.simulated_ns >= plan.run.duration_ms * 1_000_000);
    assert!(run.safety_violations.is_empty());
}

#[test]
fn first_recovery_does_not_cover_a_second_restart_without_a_snapshot() {
    let mut plan = restart_plan();
    plan.crashes_at_ms.push(90_000);
    let run = world::run(&plan, &runtime_config(&plan));
    assert_eq!(run.processes, 3);
    assert_eq!(run.safety_violations.len(), 1);
    assert!(run.safety_violations[0].contains("process 2: no submission"));
}

#[test]
fn a_partial_trade_cannot_restore_a_trimmed_level_but_the_next_delta_can() {
    let mut plan: Plan =
        serde_json::from_str(include_str!("scenarios/trade-replenishment.json")).unwrap();
    plan.market.traded.levels = 35;
    plan.market.traded.level_spacing_bps = 10.0;
    plan.market.traded.level_change_rate = 0.0;
    plan.market.traded.trade_quantity = (250.0, 250.0);
    plan.market.jumps.push(Jump {
        at_ms: 20,
        bps: 200.0,
    });
    check(&plan, false).unwrap();
}

#[test]
fn partial_fills_keep_the_maker_id_and_full_fills_retire_it() {
    for instrument in ["KURU2.MONUSDC", "CRYSTAL.MONUSDC"] {
        let mut stream = RecorderStream::for_instrument(instrument);
        let mut book = Book {
            bids: vec![(1.0, 100.0)],
            asks: vec![(1.1, 100.0)],
        };
        stream.encode_book(instrument, &book, 1);
        let partial = stream
            .maker_fill(instrument, 2, Side::Buy, 1.1, 40.0)
            .unwrap();
        assert_eq!(partial.as_trade_update().unwrap().size, 40.0);
        let maker = partial.as_order_book_update().unwrap();
        assert_eq!(maker.order_qty_after, 60.0);
        book.asks[0].1 = 60.0;
        assert!(stream.encode_book(instrument, &book, 3).updates.is_empty());
        let full = stream
            .maker_fill(instrument, 4, Side::Buy, 1.1, 60.0)
            .unwrap();
        let removed = full.as_order_book_update().unwrap();
        assert_eq!(removed.order_id, maker.order_id);
        assert_eq!(removed.order_qty_after, 0.0);
        assert_eq!(stream.encode_book(instrument, &book, 5).updates.len(), 1);
        let next = stream
            .maker_fill(instrument, 6, Side::Buy, 1.1, 60.0)
            .unwrap();
        assert_ne!(
            next.as_order_book_update().unwrap().order_id,
            maker.order_id
        );
    }
}

#[test]
fn a_buy_can_cross_a_partially_filled_ask_but_not_a_depleted_one() {
    let mut plan: Plan =
        serde_json::from_str(include_str!("scenarios/trade-replenishment.json")).unwrap();
    plan.run.duration_ms = 600;
    plan.market.traded_instrument = "KURU2.MONUSDC".into();
    plan.market.update_interval_ms = (1500, 1500);
    // The first trade buys at the best ask. The Quoter's buy limit lies
    // between that ask and the next one, before any book replenishment.
    plan.market.reference.basis_bps = 6.0;
    plan.market.traded.trade_quantity = (500.0, 500.0);
    assert!(world::run(&plan, &runtime_config(&plan)).fills > 0);
    plan.market.traded.trade_quantity = (1000.0, 1000.0);
    assert_eq!(world::run(&plan, &runtime_config(&plan)).fills, 0);
}
