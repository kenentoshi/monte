use super::*;
use crate::{StrategyMode, StrategyRuntime};
use monte_actors::{
    ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, OrderIntent, OrderSizeRules,
    RestingOrder,
};
use monte_core::{ActorId, BookEvent, BookLevel, SignalId};
use monte_execution::{FillLiquidity, GroupFill, RejectReason};
use monte_signals::{SignalSnapshot, SignalValue};
use proptest::prelude::*;

const PRIMARY: &str = "KURU1.MONUSDC";
const HEDGE: &str = "CRYSTAL.MONUSDC";
const MS: Timestamp = 1_000_000;
const TIMEOUTS: ExposureTimeouts = ExposureTimeouts {
    hedge_ack: 500 * MS,
    unknown_max: 10_000 * MS,
};

fn binding() -> HedgeBinding {
    HedgeBinding {
        primary: PRIMARY.into(),
        hedge: HEDGE.into(),
        primary_unit: 1.0,
        hedge_unit: 1.0,
        primary_step: 0.01,
        hedge_step: 0.01,
    }
}

fn ledger(primary: f64, hedge: f64) -> NetExposure {
    NetExposure::new(binding(), primary, hedge).unwrap()
}

fn order(instrument: &str, id: &str, side: Side, quantity: f64) -> LedgerOrder {
    LedgerOrder {
        instrument: instrument.into(),
        internal_order_id: id.into(),
        side,
        quantity,
        immediate_or_cancel: false,
        replaces: None,
    }
}

fn ioc(instrument: &str, id: &str, side: Side, quantity: f64) -> LedgerOrder {
    LedgerOrder {
        immediate_or_cancel: true,
        ..order(instrument, id, side, quantity)
    }
}

fn fill(id: &str, fill_id: &str, side: Side, quantity: f64) -> OrderEvent {
    OrderEvent::Filled {
        timestamp: 0,
        internal_order_id: id.into(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side,
        price: 100.0,
        quantity,
        fee_quote: 0.0,
        transaction_hash: None,
        left_book: false,
    }
}

fn accepted(id: &str) -> OrderEvent {
    OrderEvent::Accepted {
        timestamp: 0,
        internal_order_id: id.into(),
        venue_order_id: "1".into(),
        transaction_hash: None,
    }
}

fn canceled(id: &str) -> OrderEvent {
    OrderEvent::CancelAccepted {
        timestamp: 0,
        internal_order_id: id.into(),
        transaction_hash: None,
    }
}

fn expired(id: &str) -> OrderEvent {
    OrderEvent::Expired {
        timestamp: 0,
        internal_order_id: id.into(),
        transaction_hash: None,
    }
}

fn rejected(id: &str) -> OrderEvent {
    OrderEvent::Rejected {
        timestamp: 0,
        internal_order_id: id.into(),
        reason: RejectReason::BelowMinimumValue("small".to_owned()),
        transaction_hash: None,
    }
}

fn apply(ledger: &mut NetExposure, instrument: &str, event: OrderEvent) -> LedgerUpdate {
    ledger.apply_order_event(&instrument.into(), &event, 0)
}

fn sided(buy: f64, sell: f64) -> SidedQty {
    SidedQty { buy, sell }
}

fn assert_close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-9, "{actual} != {expected}");
}

fn is_unknown(quality: ExposureQuality, expected: UnknownWhy) -> bool {
    matches!(quality, ExposureQuality::Unknown { why, .. } if why == expected)
}

// Booking orders and fills.

#[test]
fn an_execution_is_booked_once_however_often_it_arrives() {
    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    let first = fill("b1", "exec-1", Side::Buy, 0.4);
    assert_eq!(
        apply(&mut ledger, PRIMARY, first.clone()),
        LedgerUpdate::Applied
    );
    assert_eq!(
        apply(&mut ledger, PRIMARY, first.clone()),
        LedgerUpdate::Duplicate
    );

    // A reconnect replays it, after the order has ended and been resolved.
    ledger.mark_unknown(Leg::Primary, UnknownWhy::PrivateStreamDown, 0);
    apply(&mut ledger, PRIMARY, canceled("b1"));
    assert_eq!(apply(&mut ledger, PRIMARY, first), LedgerUpdate::Duplicate);
    ledger.reconcile(Leg::Primary, 0.4, true, MS);

    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.primary_pos, 0.4);
    assert_eq!(snapshot.primary_working, sided(0.0, 0.0));
    assert_eq!(snapshot.primary_quality, ExposureQuality::Confirmed);

    // Execution IDs are the venue's own, so the other leg can use the same.
    assert!(ledger.register_order(order(HEDGE, "s1", Side::Sell, 1.0), 0));
    assert_eq!(
        apply(&mut ledger, HEDGE, fill("s1", "exec-1", Side::Sell, 0.4)),
        LedgerUpdate::Applied
    );
    assert_eq!(ledger.snapshot().confirmed_net_delta(), 0.0);
}

#[test]
fn an_execution_id_with_other_contents_is_a_mismatch_and_not_booked_again() {
    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    apply(&mut ledger, PRIMARY, fill("b1", "exec-1", Side::Buy, 0.4));
    assert_eq!(
        apply(&mut ledger, PRIMARY, fill("b1", "exec-1", Side::Buy, 0.5)),
        LedgerUpdate::Mismatch(MismatchWhy::FillConflict)
    );
    assert_eq!(ledger.snapshot().primary_pos, 0.4);
    assert_eq!(ledger.snapshot().primary_quality, ExposureQuality::Mismatch);
    assert_eq!(ledger.snapshot().hedge_quality, ExposureQuality::Confirmed);
}

#[test]
fn a_fill_after_the_cancel_moves_the_position_and_not_the_working_quantity() {
    let mut ledger = ledger(1.0, 0.0);
    assert!(ledger.register_order(order(HEDGE, "s1", Side::Sell, 1.0), 0));
    assert!(ledger.register_order(order(HEDGE, "s2", Side::Sell, 0.3), 0));
    apply(&mut ledger, HEDGE, fill("s1", "e1", Side::Sell, 0.25));
    assert_eq!(
        ledger.snapshot().passive_hedge_working_qty,
        sided(0.0, 1.05)
    );
    apply(&mut ledger, HEDGE, canceled("s1"));
    assert_eq!(ledger.snapshot().passive_hedge_working_qty, sided(0.0, 0.3));

    assert_eq!(
        apply(&mut ledger, HEDGE, fill("s1", "e2", Side::Sell, 0.5)),
        LedgerUpdate::Applied
    );
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.hedge_pos, -0.75);
    assert_eq!(snapshot.passive_hedge_working_qty, sided(0.0, 0.3));
    assert_eq!(snapshot.hedge_quality, ExposureQuality::Confirmed);

    // The late fills are still held to the order's quantity.
    assert_eq!(
        apply(&mut ledger, HEDGE, fill("s1", "e3", Side::Sell, 0.5)),
        LedgerUpdate::Mismatch(MismatchWhy::Overfill)
    );
    assert_eq!(ledger.snapshot().hedge_pos, -1.25);
}

#[test]
fn fills_past_the_order_quantity_are_kept_whole_and_are_a_mismatch() {
    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    apply(&mut ledger, PRIMARY, fill("b1", "e1", Side::Buy, 0.8));
    assert_eq!(
        apply(&mut ledger, PRIMARY, fill("b1", "e2", Side::Buy, 0.8)),
        LedgerUpdate::Mismatch(MismatchWhy::Overfill)
    );
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.primary_pos, 1.6);
    assert_eq!(snapshot.primary_working, sided(0.0, 0.0));
    assert_eq!(snapshot.primary_quality, ExposureQuality::Mismatch);
    assert_eq!(
        ledger.mismatch_reason(Leg::Primary),
        Some(MismatchWhy::Overfill)
    );

    // Nothing brings a leg back from it.
    ledger.reconcile(Leg::Primary, 1.6, true, MS);
    assert_eq!(ledger.snapshot().primary_quality, ExposureQuality::Mismatch);
}

/// Fills are summed in floating point, and three of 0.1 are not 0.3.
#[test]
fn rounding_in_the_fills_of_an_order_is_no_overfill() {
    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 0.3), 0));
    for execution in ["e1", "e2", "e3"] {
        assert_eq!(
            apply(&mut ledger, PRIMARY, fill("b1", execution, Side::Buy, 0.1)),
            LedgerUpdate::Applied
        );
    }
    assert_eq!(ledger.snapshot().primary_working, sided(0.0, 0.0));
}

#[test]
fn a_fill_of_an_order_the_ledger_does_not_know_is_booked_and_is_a_mismatch() {
    let mut unknown = ledger(0.0, 0.0);
    assert_eq!(
        apply(&mut unknown, HEDGE, fill("who", "e1", Side::Sell, 0.2)),
        LedgerUpdate::Mismatch(MismatchWhy::UnknownOrder)
    );
    assert_eq!(unknown.snapshot().hedge_pos, -0.2);
    assert_eq!(unknown.snapshot().hedge_quality, ExposureQuality::Mismatch);

    // The order's ID on the other leg does not make it known.
    let mut other_leg = ledger(0.0, 0.0);
    assert!(other_leg.register_order(order(PRIMARY, "s1", Side::Sell, 1.0), 0));
    assert_eq!(
        apply(&mut other_leg, HEDGE, fill("s1", "e1", Side::Sell, 0.2)),
        LedgerUpdate::Mismatch(MismatchWhy::UnknownOrder)
    );
    assert_eq!(other_leg.snapshot().primary_working, sided(0.0, 1.0));

    // Neither does having been one that never went out.
    let mut unsent = ledger(0.0, 0.0);
    assert!(unsent.register_order(order(HEDGE, "s1", Side::Sell, 1.0), 0));
    unsent.release_unsent(&"s1".into());
    assert_eq!(
        apply(&mut unsent, HEDGE, fill("s1", "e1", Side::Sell, 0.2)),
        LedgerUpdate::Mismatch(MismatchWhy::UnknownOrder)
    );

    // A third instrument is not the ledger's to judge.
    let mut third = ledger(0.0, 0.0);
    assert_eq!(
        apply(&mut third, "REF.MONUSDC", fill("x", "e", Side::Buy, 1.0)),
        LedgerUpdate::Ignored
    );
}

#[test]
fn a_fill_that_makes_no_sense_is_a_mismatch() {
    for quantity in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let mut ledger = ledger(0.5, 0.0);
        assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
        assert_eq!(
            apply(&mut ledger, PRIMARY, fill("b1", "e1", Side::Buy, quantity)),
            LedgerUpdate::Mismatch(MismatchWhy::InvalidFill)
        );
        assert_eq!(ledger.snapshot().primary_pos, 0.5);
    }
    let mut wrong_side = ledger(0.5, 0.0);
    assert!(wrong_side.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    assert_eq!(
        apply(&mut wrong_side, PRIMARY, fill("b1", "e1", Side::Sell, 0.1)),
        LedgerUpdate::Mismatch(MismatchWhy::FillConflict)
    );
    assert_eq!(wrong_side.snapshot().primary_pos, 0.4);
}

fn group_fill(fill_id: &str, side: Side, quantity: f64) -> OrderEvent {
    GroupFill {
        candidates: vec!["run|1".into(), "run|2".into()],
        venue_order_id: "77".into(),
        fill_id: fill_id.to_owned(),
        liquidity: FillLiquidity::Passive,
        side,
        price: 100.0,
        quantity,
        fee_quote: 0.0,
        transaction_hash: None,
    }
    .into_event(0)
}

fn reversed(id: &str, fill_id: &str, side: Side, quantity: f64) -> OrderEvent {
    OrderEvent::FillReversed {
        timestamp: 0,
        internal_order_id: id.into(),
        fill_id: fill_id.to_owned(),
        side,
        price: 100.0,
        quantity,
        fee_quote: 0.0,
    }
}

#[test]
fn a_fill_of_one_of_several_orders_is_booked_once_and_is_a_mismatch() {
    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(HEDGE, "run|1", Side::Sell, 1.0), 0));
    let event = group_fill("e1", Side::Sell, 0.2);
    assert_eq!(event.internal_order_id().as_str(), "run|group-77");
    for _ in 0..2 {
        assert_eq!(
            apply(&mut ledger, HEDGE, event.clone()),
            LedgerUpdate::Mismatch(MismatchWhy::UnknownOrder)
        );
        assert_eq!(ledger.snapshot().hedge_pos, -0.2);
        assert_eq!(ledger.snapshot().hedge_quality, ExposureQuality::Mismatch);
    }
    assert_eq!(
        ledger.snapshot().primary_quality,
        ExposureQuality::Confirmed
    );

    // An execution booked before does not leave the leg trusted either.
    let mut booked = self::ledger(0.0, 0.0);
    assert!(booked.register_order(order(HEDGE, "s1", Side::Sell, 1.0), 0));
    apply(&mut booked, HEDGE, fill("s1", "e1", Side::Sell, 0.2));
    assert_eq!(
        apply(&mut booked, HEDGE, event),
        LedgerUpdate::Mismatch(MismatchWhy::UnknownOrder)
    );
    assert_eq!(booked.snapshot().hedge_pos, -0.2);
    assert_eq!(booked.snapshot().hedge_quality, ExposureQuality::Mismatch);
}

#[test]
fn a_reversed_fill_leaves_the_position_once_and_is_a_mismatch() {
    let mut ledger = ledger(0.5, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    apply(&mut ledger, PRIMARY, fill("b1", "e1", Side::Buy, 0.25));
    assert_eq!(ledger.snapshot().primary_pos, 0.75);
    for _ in 0..2 {
        assert_eq!(
            apply(&mut ledger, PRIMARY, reversed("b1", "e1", Side::Buy, 0.25)),
            LedgerUpdate::Mismatch(MismatchWhy::FillReversed)
        );
        assert_eq!(ledger.snapshot().primary_pos, 0.5);
        assert_eq!(ledger.snapshot().primary_quality, ExposureQuality::Mismatch);
    }
    apply(&mut ledger, PRIMARY, fill("b1", "e1", Side::Buy, 0.25));
    assert_eq!(ledger.snapshot().primary_pos, 0.5);

    // The fill can also come after its reversal, or never.
    let mut early = self::ledger(0.5, 0.0);
    assert!(early.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    assert_eq!(
        apply(&mut early, PRIMARY, reversed("b1", "e1", Side::Buy, 0.25)),
        LedgerUpdate::Mismatch(MismatchWhy::FillReversed)
    );
    apply(&mut early, PRIMARY, fill("b1", "e1", Side::Buy, 0.25));
    assert_eq!(early.snapshot().primary_pos, 0.5);
    assert_eq!(early.snapshot().primary_quality, ExposureQuality::Mismatch);
}

#[test]
fn an_order_works_until_the_venue_ends_it() {
    for end in [rejected("o"), canceled("o"), expired("o")] {
        let mut ledger = ledger(0.0, 0.0);
        assert!(ledger.register_order(ioc(HEDGE, "o", Side::Sell, 0.5), 0));
        assert_eq!(ledger.snapshot().ioc_hedge_inflight_qty, sided(0.0, 0.5));
        assert_eq!(ledger.snapshot().passive_hedge_working_qty, sided(0.0, 0.0));
        assert_eq!(
            apply(&mut ledger, HEDGE, end.clone()),
            LedgerUpdate::Applied
        );
        assert_eq!(ledger.snapshot().ioc_hedge_inflight_qty, sided(0.0, 0.0));
        // Once.
        assert_eq!(apply(&mut ledger, HEDGE, end), LedgerUpdate::Ignored);
    }

    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    let mut leaves_dust = fill("b1", "e1", Side::Buy, 0.99);
    if let OrderEvent::Filled { left_book, .. } = &mut leaves_dust {
        *left_book = true;
    }
    apply(&mut ledger, PRIMARY, leaves_dust);
    assert_eq!(ledger.snapshot().primary_working, sided(0.0, 0.0));
}

#[test]
fn an_order_the_ledger_cannot_track_is_refused() {
    let mut ledger = ledger(0.0, 0.0);
    assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    assert!(!ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    apply(&mut ledger, PRIMARY, canceled("b1"));
    assert!(!ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
    assert!(!ledger.register_order(order("REF.MONUSDC", "b2", Side::Buy, 1.0), 0));
    assert!(!ledger.register_order(order(PRIMARY, "b3", Side::Buy, f64::NAN), 0));
    assert!(!ledger.register_order(order(PRIMARY, "b4", Side::Buy, 0.0), 0));
}

/// Until the venue answers a modify both orders are listed, but at most one
/// ends up resting.
#[test]
fn versions_of_a_modified_order_count_as_the_larger() {
    let mut ledger = ledger(0.0, 0.0);
    let version = |id, quantity, replaces: &str| LedgerOrder {
        replaces: Some(replaces.into()),
        ..order(PRIMARY, id, Side::Sell, quantity)
    };
    assert!(ledger.register_order(order(PRIMARY, "s1", Side::Sell, 0.2), 0));
    assert!(ledger.register_order(version("s2", 0.3, "s1"), 0));
    assert!(ledger.register_order(version("s3", 0.3, "s2"), 0));
    assert!(ledger.register_order(order(PRIMARY, "other", Side::Sell, 0.5), 0));
    assert_eq!(ledger.snapshot().primary_working, sided(0.0, 0.8));

    apply(&mut ledger, PRIMARY, canceled("s1"));
    apply(&mut ledger, PRIMARY, canceled("s2"));
    assert_eq!(ledger.snapshot().primary_working, sided(0.0, 0.8));
    apply(
        &mut ledger,
        PRIMARY,
        OrderEvent::AmendCapacity {
            timestamp: 0,
            internal_order_id: "s3".into(),
            remaining: 0.1,
        },
    );
    assert_eq!(ledger.snapshot().primary_working, sided(0.0, 0.6));
}

#[test]
fn worst_abs_counts_every_order_that_can_still_fill() {
    let mut ledger = ledger(1.0, -0.9);
    assert!(ledger.register_order(order(PRIMARY, "p", Side::Sell, 0.2), 0));
    assert!(ledger.register_order(order(HEDGE, "h", Side::Sell, 0.1), 0));
    assert!(ledger.register_order(ioc(HEDGE, "i", Side::Sell, 0.3), 0));
    assert!(ledger.register_order(order(PRIMARY, "b", Side::Buy, 0.05), 0));
    let snapshot = ledger.snapshot();
    assert_close(snapshot.confirmed_net_delta(), 0.1);
    assert_close(snapshot.worst_abs(), 0.5);
}

#[test]
fn legs_in_different_units_add_up_in_the_base_currency() {
    let binding = HedgeBinding {
        hedge_unit: 1000.0,
        hedge_step: 1.0,
        primary_step: 10.0,
        ..binding()
    };
    let mut ledger = NetExposure::new(binding, 5000.0, -4.0).unwrap();
    assert!(ledger.register_order(order(HEDGE, "h", Side::Sell, 1.0), 0));
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.confirmed_net_delta(), 1000.0);
    assert_eq!(snapshot.passive_hedge_working_qty, sided(0.0, 1000.0));
    assert_eq!(snapshot.flat_tolerance, 5.0);
}

// How far the ledger can be trusted.

#[test]
fn a_hedge_order_without_an_answer_makes_the_hedge_unknown() {
    let mut unanswered = ledger(1.0, 0.0);
    assert!(unanswered.register_order(ioc(HEDGE, "i", Side::Sell, 1.0), 0));
    unanswered.tick(500 * MS, &TIMEOUTS);
    assert_eq!(
        unanswered.snapshot().hedge_quality,
        ExposureQuality::Confirmed
    );
    unanswered.tick(500 * MS + 1, &TIMEOUTS);
    assert!(is_unknown(
        unanswered.snapshot().hedge_quality,
        UnknownWhy::HedgeAckTimeout
    ));
    // It may have filled, so there is no net exposure for certain.
    assert_eq!(unanswered.snapshot().certain_delta(), 0.0);
    assert_eq!(unanswered.snapshot().confirmed_net_delta(), 1.0);

    // An acknowledged order may rest for as long as it likes.
    let mut resting = ledger(1.0, 0.0);
    assert!(resting.register_order(order(HEDGE, "h", Side::Sell, 1.0), 0));
    apply(&mut resting, HEDGE, accepted("h"));
    resting.tick(100_000 * MS, &TIMEOUTS);
    assert_eq!(resting.snapshot().hedge_quality, ExposureQuality::Confirmed);
}

#[test]
fn an_unknown_leg_is_confirmed_by_ended_orders_complete_fills_and_the_position() {
    let mut ledger = ledger(1.0, 0.0);
    assert!(ledger.register_order(ioc(HEDGE, "i", Side::Sell, 1.0), 0));
    ledger.mark_unknown(Leg::Hedge, UnknownWhy::SendOutcomeUnknown, 0);
    let unknown = |ledger: &NetExposure| {
        is_unknown(
            ledger.snapshot().hedge_quality,
            UnknownWhy::SendOutcomeUnknown,
        )
    };

    // The position says it filled, which its fills have yet to.
    ledger.reconcile(Leg::Hedge, -0.6, true, MS);
    assert!(unknown(&ledger));
    assert_eq!(ledger.snapshot().hedge_pos, 0.0);

    apply(&mut ledger, HEDGE, fill("i", "e1", Side::Sell, 0.6));
    ledger.reconcile(Leg::Hedge, -0.6, true, 2 * MS);
    assert!(unknown(&ledger));

    apply(&mut ledger, HEDGE, expired("i"));
    ledger.reconcile(Leg::Hedge, -0.6, false, 3 * MS);
    assert!(unknown(&ledger));
    ledger.reconcile(Leg::Hedge, -0.6, true, 4 * MS);
    assert_eq!(ledger.snapshot().hedge_quality, ExposureQuality::Confirmed);
    assert_close(ledger.snapshot().certain_delta(), 0.4);
}

#[test]
fn an_unknown_leg_that_stays_so_is_a_mismatch() {
    let mut slow = ledger(1.0, -1.0);
    slow.mark_unknown(Leg::Hedge, UnknownWhy::PrivateStreamDown, 5);
    slow.mark_unknown(Leg::Hedge, UnknownWhy::HedgeStalled, 5_000 * MS);
    slow.tick(10_000 * MS + 5, &TIMEOUTS);
    assert!(is_unknown(
        slow.snapshot().hedge_quality,
        UnknownWhy::PrivateStreamDown
    ));
    slow.tick(10_000 * MS + 6, &TIMEOUTS);
    assert_eq!(slow.snapshot().hedge_quality, ExposureQuality::Mismatch);
    assert_eq!(
        slow.mismatch_reason(Leg::Hedge),
        Some(MismatchWhy::UnknownTooLong)
    );

    let mut unreadable = ledger(1.0, -1.0);
    unreadable.note_read_failed(Leg::Hedge);
    unreadable.mark_unknown(Leg::Hedge, UnknownWhy::PrivateStreamDown, 0);
    unreadable.note_read_failed(Leg::Hedge);
    unreadable.note_read_failed(Leg::Hedge);
    // Only failures in a row count.
    unreadable.reconcile(Leg::Hedge, -1.0, false, MS);
    unreadable.note_read_failed(Leg::Hedge);
    unreadable.reconcile(Leg::Hedge, f64::NAN, true, MS);
    assert!(is_unknown(
        unreadable.snapshot().hedge_quality,
        UnknownWhy::PrivateStreamDown
    ));
    unreadable.note_read_failed(Leg::Hedge);
    assert_eq!(
        unreadable.mismatch_reason(Leg::Hedge),
        Some(MismatchWhy::ReadsFailed)
    );
}

#[test]
fn a_position_that_differs_is_read_again_and_never_taken_over() {
    // Under half a step is rounding, and an open order may have filled.
    let mut close = ledger(1.0, -1.0);
    close.reconcile(Leg::Hedge, -1.004, true, 0);
    assert_eq!(close.snapshot().hedge_quality, ExposureQuality::Confirmed);
    assert!(close.register_order(order(HEDGE, "h", Side::Sell, 0.5), 0));
    close.reconcile(Leg::Hedge, -1.5, true, 0);
    assert_eq!(close.snapshot().hedge_quality, ExposureQuality::Confirmed);
    close.reconcile(Leg::Hedge, -0.9, true, 0);
    assert!(is_unknown(
        close.snapshot().hedge_quality,
        UnknownWhy::PositionDiffers
    ));

    let differing = || {
        let mut ledger = ledger(1.0, -1.0);
        ledger.reconcile(Leg::Hedge, -0.7, true, 0);
        let snapshot = ledger.snapshot();
        assert!(is_unknown(
            snapshot.hedge_quality,
            UnknownWhy::PositionDiffers
        ));
        assert_eq!(snapshot.hedge_pos, -1.0);
        // Either of the two could be right.
        assert_eq!(snapshot.certain_delta(), 0.0);
        ledger
    };
    let mut recovers = differing();
    recovers.reconcile(Leg::Hedge, -1.0, true, POSITION_RECHECK_NS);
    assert_eq!(
        recovers.snapshot().hedge_quality,
        ExposureQuality::Confirmed
    );

    let mut persists = differing();
    persists.reconcile(Leg::Hedge, -0.7, true, POSITION_RECHECK_NS - 1);
    assert_ne!(persists.snapshot().hedge_quality, ExposureQuality::Mismatch);
    persists.reconcile(Leg::Hedge, -0.7, true, POSITION_RECHECK_NS);
    assert_eq!(
        persists.mismatch_reason(Leg::Hedge),
        Some(MismatchWhy::PositionDiffers)
    );
    assert_eq!(persists.snapshot().hedge_pos, -1.0);
}

#[test]
fn an_unknown_leg_leaves_only_what_is_certain_to_reduce() {
    let disconnected = |primary, hedge, working: Option<(Side, f64)>| {
        let mut ledger = ledger(primary, hedge);
        if let Some((side, quantity)) = working {
            assert!(ledger.register_order(order(HEDGE, "h", side, quantity), 0));
        }
        ledger.mark_unknown(Leg::Hedge, UnknownWhy::PrivateStreamDown, 0);
        ledger.snapshot()
    };
    // The hedge is short 0.03 to 0.04, so the net is long 0.01 to 0.02.
    let snapshot = disconnected(0.05, -0.03, Some((Side::Sell, 0.01)));
    assert_close(snapshot.net_range().lo, 0.01);
    assert_close(snapshot.net_range().hi, 0.02);
    assert_close(snapshot.certain_delta(), 0.01);
    assert_close(snapshot.reducible_position(), 0.01);

    let snapshot = disconnected(0.05, -0.03, None);
    assert_close(snapshot.reducible_position(), 0.02);
    // The primary leg can only add to these.
    assert_eq!(disconnected(0.03, -0.05, None).reducible_position(), 0.0);
    assert_eq!(disconnected(-0.03, 0.05, None).reducible_position(), 0.0);
    // Anywhere from short to long.
    let snapshot = disconnected(0.05, -0.05, Some((Side::Sell, 0.05)));
    assert_eq!(snapshot.certain_delta(), 0.0);
}

#[test]
fn an_order_that_ended_long_ago_is_forgotten() {
    let ended = || {
        let mut ledger = ledger(0.0, 0.0);
        assert!(ledger.register_order(order(PRIMARY, "b1", Side::Buy, 1.0), 0));
        apply(&mut ledger, PRIMARY, canceled("b1"));
        ledger
    };
    let mut kept = ended();
    kept.tick(PRUNED_ORDER_RETENTION_NS - 1, &TIMEOUTS);
    let late = fill("b1", "e1", Side::Buy, 0.1);
    assert_eq!(
        apply(&mut kept, PRIMARY, late.clone()),
        LedgerUpdate::Applied
    );
    let mut forgotten = ended();
    forgotten.tick(PRUNED_ORDER_RETENTION_NS, &TIMEOUTS);
    assert_eq!(
        apply(&mut forgotten, PRIMARY, late),
        LedgerUpdate::Mismatch(MismatchWhy::UnknownOrder)
    );
}

#[test]
fn a_ledger_a_panic_interrupted_has_nothing_certain() {
    let ledger = Arc::new(Mutex::new(ledger(1.0, 0.0)));
    let held = Arc::clone(&ledger);
    std::thread::spawn(move || {
        let _held = held.lock().unwrap();
        panic!("while the ledger is held");
    })
    .join()
    .unwrap_err();
    let snapshot = NetExposureSource::snapshot(&*ledger);
    assert_eq!(snapshot.primary_quality, ExposureQuality::Mismatch);
    assert_eq!(snapshot.hedge_quality, ExposureQuality::Mismatch);
    assert_eq!(snapshot.certain_delta(), 0.0);
    assert_eq!(snapshot.reducible_position(), 0.0);
}

proptest! {
    /// Whatever the orders go on to fill, and however often and in whatever
    /// order the fills arrive, the net exposure stays within what the ledger
    /// said before them, and the fills add up to the same position.
    #[test]
    fn the_ledger_bounds_what_its_orders_can_do(
        start in (-100i32..100, -100i32..100),
        orders in prop::collection::vec(
            (any::<bool>(), any::<bool>(), any::<bool>(), 1i32..50, 0.0f64..=1.0), 1..8),
        arrivals in prop::collection::vec(any::<prop::sample::Index>(), 0..24),
        disconnected in any::<bool>(),
    ) {
        let start = (f64::from(start.0) / 100.0, f64::from(start.1) / 100.0);
        let mut ledger = ledger(start.0, start.1);
        let mut fills = Vec::new();
        for (index, (hedge, buy, immediate, size, share)) in orders.into_iter().enumerate() {
            let id = format!("o{index}");
            let instrument = if hedge { HEDGE } else { PRIMARY };
            let side = if buy { Side::Buy } else { Side::Sell };
            let new = if immediate { ioc } else { order };
            let quantity = f64::from(size) / 100.0;
            prop_assert!(ledger.register_order(new(instrument, &id, side, quantity), 0));
            if quantity * share > 0.0 {
                fills.push((instrument, fill(&id, &id, side, quantity * share)));
            }
        }
        if disconnected {
            ledger.mark_unknown(Leg::Hedge, UnknownWhy::PrivateStreamDown, 0);
            ledger.mark_unknown(Leg::Primary, UnknownWhy::PrivateStreamDown, 0);
        }
        let before = ledger.snapshot();

        let mut expected = start.0 + start.1;
        let mut arrived = std::collections::BTreeSet::new();
        for arrival in arrivals.iter().filter(|_| !fills.is_empty()) {
            let index = arrival.index(fills.len());
            let (instrument, event) = &fills[index];
            let update = apply(&mut ledger, instrument, event.clone());
            if arrived.insert(index) {
                prop_assert_eq!(update, LedgerUpdate::Applied);
                if let OrderEvent::Filled { side, quantity, .. } = event {
                    expected += if *side == Side::Buy { *quantity } else { -quantity };
                }
            } else {
                prop_assert_eq!(update, LedgerUpdate::Duplicate);
            }
            let net = ledger.snapshot().confirmed_net_delta();
            prop_assert!((net - expected).abs() < 1e-9);
            prop_assert!(net.abs() <= before.worst_abs() + 1e-9);
            if disconnected {
                let range = before.net_range();
                prop_assert!(range.lo - 1e-9 <= net && net <= range.hi + 1e-9);
                let certain = before.certain_delta();
                prop_assert!(certain * net >= 0.0 && net.abs() >= certain.abs() - 1e-9);
            }
        }
    }
}

// What the strategy does with it.

fn quoter(instrument: &str, extra: &str) -> String {
    format!(
        r#"{{
          "id": "Quoter:{instrument}", "type": "Quoter", "valuation": "Midpoint:fair",
          "instrument": "{instrument}", "quantity": 1, "iterations_widen": 1,
          "iterations_max": 2, "baseline_edge_bps": 200, "prop_skew_entry": 0.5,
          "prop_skew_exit": 0.25, "prop_maintain": 0.3, "post_only": true{extra}
        }}"#
    )
}

const AGGRESSOR: &str = r#"{
  "id": "Aggressor:a", "type": "Aggressor", "valuation": "Midpoint:fair",
  "instrument": "KURU1.MONUSDC", "quantity": 1, "iterations_max": 100,
  "baseline_edge_bps": 1, "prop_skew_entry": 0.3, "prop_skew_exit": 0.15
}"#;

fn config(actors: &[String], extra: &str) -> StrategyConfig {
    StrategyConfig::from_json(&format!(
        r#"{{
          "actors": [{}],
          "signals": [{{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "{PRIMARY}"}}],
          "feeds": [{{"instrument": "{PRIMARY}"}}, {{"instrument": "{HEDGE}"}}],
          "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}{extra}
        }}"#,
        actors.join(",")
    ))
    .unwrap()
}

fn hedge_options(ledger: NetExposure, max_hedge_short: f64) -> HedgeOptions {
    HedgeOptions {
        source: Arc::new(Mutex::new(ledger)),
        max_hedge_short,
    }
}

fn build(
    actors: &[String],
    mode: StrategyMode,
    primary: f64,
    hedge: f64,
    ledger: Option<NetExposure>,
) -> StrategyRuntime {
    let mut options = RuntimeBuildOptions::new(0.01)
        .with_starting_position(PRIMARY, primary)
        .with_starting_position(HEDGE, hedge);
    options.net_exposure = ledger.map(|ledger| hedge_options(ledger, 10.0));
    let mut runtime = StrategyRuntime::from_config(&config(actors, ""), &options).unwrap();
    runtime.state.mode = mode;
    runtime
}

/// A `cancel_and_submit` Quoter looks again at every refused cancel by itself.
/// This one leaves that to the runtime.
const WAITS_FOR_CANCEL: &str = r#", "price_change_mode": "cancel_then_submit""#;

fn reducing(ledger: &NetExposure) -> StrategyRuntime {
    let snapshot = ledger.snapshot();
    build(
        &[quoter(PRIMARY, WAITS_FOR_CANCEL)],
        StrategyMode::ReducePosition,
        snapshot.primary_pos,
        snapshot.hedge_pos,
        Some(ledger.clone()),
    )
}

fn reducing_single(primary: f64, hedge: f64) -> StrategyRuntime {
    let actors = [quoter(PRIMARY, WAITS_FOR_CANCEL)];
    build(&actors, StrategyMode::ReducePosition, primary, hedge, None)
}

/// A `SubmitLimit`, a `SubmitIoc`, and a `ModifyLimit`.
fn new_orders(instrument: &str, side: Side, quantity: f64) -> [OrderIntent; 3] {
    let actor_id = ActorId::from("Actor:any");
    let instrument = InstrumentId::from(instrument);
    [
        OrderIntent::SubmitLimit {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
            side,
            price: 100.0,
            quantity,
            post_only: true,
        },
        OrderIntent::SubmitIoc {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
            side,
            limit_price: 100.0,
            quantity,
            reduce_only: true,
        },
        OrderIntent::ModifyLimit {
            actor_id,
            instrument,
            side,
            price: 100.0,
            quantity,
        },
    ]
}

/// Whether the gate lets all of [`new_orders`] through, or drops all.
fn passes(runtime: &StrategyRuntime, instrument: &str, side: Side, quantity: f64) -> bool {
    let passed = new_orders(instrument, side, quantity).map(|intent| {
        let gated = runtime.gate_intent(intent.clone(), None);
        assert!(gated.is_none() || gated == Some(intent));
        gated.is_some()
    });
    assert!(passed.iter().all(|&one| one == passed[0]), "{passed:?}");
    passed[0]
}

fn books() -> BTreeMap<InstrumentId, BookEvent> {
    [PRIMARY, HEDGE]
        .map(|instrument| {
            let bids = vec![BookLevel::new(99.0, 1000.0)];
            let asks = vec![BookLevel::new(101.0, 1000.0)];
            (
                InstrumentId::from(instrument),
                BookEvent::new(instrument, bids, asks),
            )
        })
        .into()
}

fn fair_value() -> SignalSnapshot {
    SignalSnapshot {
        value: SignalValue::Number(100.0),
        is_valid: true,
    }
}

/// The side, price, and quantity of each limit order the Actors ask for.
fn quotes(runtime: &StrategyRuntime) -> Vec<(Side, f64, f64)> {
    runtime
        .collect_actor_intents(fair_value(), &books())
        .into_iter()
        .map(|intent| match intent {
            OrderIntent::SubmitLimit {
                side,
                price,
                quantity,
                ..
            } => (side, price, quantity),
            other => panic!("unexpected intent {other:?}"),
        })
        .collect()
}

#[test]
fn a_position_the_hedge_offsets_is_not_worked_off() {
    let locked = reducing(&ledger(1.0, -1.0));
    for side in [Side::Buy, Side::Sell] {
        assert!(!passes(&locked, PRIMARY, side, 1.0), "{side:?}");
        assert!(!passes(&locked, HEDGE, side, 1.0), "{side:?}");
    }
    assert_eq!(quotes(&locked), []);
    let cancels = [
        OrderIntent::Cancel {
            actor_id: "Actor:any".into(),
            instrument: PRIMARY.into(),
            side: Side::Sell,
        },
        OrderIntent::CancelOrder {
            actor_id: "Actor:any".into(),
            instrument: PRIMARY.into(),
            internal_order_id: "s1".into(),
        },
        OrderIntent::CancelAllForActor {
            actor_id: "Actor:any".into(),
            instrument: PRIMARY.into(),
        },
    ];
    for cancel in cancels {
        assert_eq!(locked.gate_intent(cancel.clone(), None), Some(cancel));
    }

    // Without a binding the same positions are each their own.
    let single = reducing_single(1.0, -1.0);
    assert!(passes(&single, PRIMARY, Side::Sell, 1.0));
    assert!(!passes(&single, PRIMARY, Side::Buy, 1.0));
    assert!(passes(&single, HEDGE, Side::Buy, 1.0));
    assert!(!passes(&single, HEDGE, Side::Sell, 1.0));
    let orders = quotes(&single);
    assert_eq!(orders.len(), 1);
    assert_eq!((orders[0].0, orders[0].2), (Side::Sell, 1.0));
}

#[test]
fn an_underhedged_long_is_reduced_on_either_leg() {
    let runtime = reducing(&ledger(1.0, -0.5));
    // The hedge adds to its own short to get there.
    assert!(passes(&runtime, HEDGE, Side::Sell, 0.5));
    assert!(!passes(&runtime, HEDGE, Side::Buy, 0.5));
    assert!(passes(&runtime, PRIMARY, Side::Sell, 0.5));
    assert!(!passes(&runtime, PRIMARY, Side::Buy, 0.5));
    let orders = quotes(&runtime);
    assert_eq!(orders.len(), 1);
    assert_eq!((orders[0].0, orders[0].2), (Side::Sell, 0.5));
}

#[test]
fn an_overhedged_long_is_reduced_on_the_hedge_alone() {
    let snapshot = ledger(0.03, -0.05).snapshot();
    assert_eq!(snapshot.reducible_position(), 0.0);
    let runtime = reducing(&ledger(0.03, -0.05));
    assert!(!passes(&runtime, PRIMARY, Side::Sell, 0.02));
    // This closes some of the net short, but by growing the primary long.
    assert!(!passes(&runtime, PRIMARY, Side::Buy, 0.02));
    assert!(passes(&runtime, HEDGE, Side::Buy, 0.02));
    assert!(!passes(&runtime, HEDGE, Side::Sell, 0.02));
    assert_eq!(quotes(&runtime), []);
}

/// 0.1 and 0.2 add up to 0.30000000000000004, so a hedge of 0.3 leaves a
/// residue whose sign must not open either side.
#[test]
fn a_rounding_residue_is_not_a_net_exposure() {
    for (side, opposite) in [(Side::Buy, Side::Sell), (Side::Sell, Side::Buy)] {
        let sign = if side == Side::Buy { 1.0 } else { -1.0 };
        let mut ledger = ledger(0.0, sign * -0.3);
        assert!(ledger.register_order(order(PRIMARY, "o", side, 0.3), 0));
        for (execution, quantity) in [("e1", 0.1), ("e2", 0.2)] {
            assert_eq!(
                apply(&mut ledger, PRIMARY, fill("o", execution, side, quantity)),
                LedgerUpdate::Applied
            );
        }
        let snapshot = ledger.snapshot();
        assert!(snapshot.confirmed_net_delta() * sign > 0.0);
        assert_eq!(snapshot.effective_position(), 0.0);
        assert_eq!(snapshot.reducible_position(), 0.0);

        let runtime = reducing(&ledger);
        assert!(!passes(&runtime, PRIMARY, opposite, 0.3));
        assert!(!passes(&runtime, PRIMARY, side, 0.3));
        assert!(!passes(&runtime, HEDGE, opposite, 0.3));
        assert!(!passes(&runtime, HEDGE, side, 0.3));
        assert_eq!(quotes(&runtime), []);
    }
}

#[test]
fn an_unknown_hedge_leaves_the_gate_what_is_certain() {
    let mut disconnected = ledger(1.0, -0.5);
    assert!(disconnected.register_order(ioc(HEDGE, "i", Side::Sell, 0.5), 0));
    assert!(passes(&reducing(&disconnected), PRIMARY, Side::Sell, 0.5));
    disconnected.mark_unknown(Leg::Hedge, UnknownWhy::PrivateStreamDown, 0);
    let runtime = reducing(&disconnected);
    assert!(!passes(&runtime, PRIMARY, Side::Sell, 0.5));
    assert!(!passes(&runtime, HEDGE, Side::Sell, 0.5));
    assert_eq!(quotes(&runtime), []);
}

/// A blocked `ModifyOrder` cancels its order, and a refused cancel of an
/// order that no longer reduces risk has the Actor look again.
#[test]
fn resting_orders_are_judged_on_the_net_exposure_too() {
    let resting = RestingOrder {
        internal_order_id: "s1".into(),
        side: Side::Sell,
        price: 101.0,
        remaining_quantity: 0.5,
        filled_quantity: 0.0,
        status: ActorOrderStatus::Resting,
        parent_internal_order_id: None,
        modify_group: None,
        queue: None,
    };
    let actor_id = ActorId::from(format!("Quoter:{PRIMARY}").as_str());
    let modify = OrderIntent::ModifyOrder {
        actor_id: actor_id.clone(),
        instrument: PRIMARY.into(),
        internal_order_id: "s1".into(),
        price: 102.0,
        quantity: 0.5,
        post_only: true,
    };
    let cancel_refused = ActorOrderEvent {
        timestamp: 0,
        venue_ts: None,
        internal_order_id: "s1".into(),
        actor_id,
        instrument: PRIMARY.into(),
        side: Side::Sell,
        status: ActorOrderStatus::Resting,
        remaining_quantity: 0.5,
        filled_quantity: 0.0,
        event: ActorOrderEventKind::CancelRejected {
            reason: "busy".to_owned(),
        },
    };
    let outcome = |mut runtime: StrategyRuntime| {
        runtime.actors_mut()[0].resting_orders = vec![resting.clone()];
        let kept = runtime.gate_intent(modify.clone(), None) == Some(modify.clone());
        let retried = runtime.collect_actor_intents_from_order_events(
            &BTreeMap::from([(SignalId::from("Midpoint:fair"), fair_value())]),
            &books(),
            std::slice::from_ref(&cancel_refused),
            false,
        );
        (kept, !retried.is_empty())
    };
    assert_eq!(outcome(reducing(&ledger(1.0, -1.0))), (false, true));
    assert_eq!(outcome(reducing(&ledger(1.0, -0.5))), (true, false));
    assert_eq!(outcome(reducing_single(1.0, -1.0)), (true, false));
}

#[test]
fn a_quoter_quotes_around_the_net_exposure() {
    let quoted = |primary, hedge, bound: bool, extra| {
        let ledger = bound.then(|| ledger(primary, hedge));
        let actors = [quoter(PRIMARY, extra)];
        quotes(&build(
            &actors,
            StrategyMode::Normal,
            primary,
            hedge,
            ledger,
        ))
    };
    // At `iterations_max` a lone Quoter stops buying; one whose position is
    // offset quotes both sides as if it held nothing.
    assert_eq!(quoted(2.0, -2.0, false, "").len(), 1);
    assert_eq!(quoted(2.0, -2.0, true, ""), quoted(0.0, 0.0, false, ""));
    assert_eq!(quoted(2.0, -1.0, true, ""), quoted(1.0, 0.0, false, ""));

    let levels = r#", "num_levels": 3, "level_spacing": 0.05"#;
    let actors = [quoter(PRIMARY, levels)];
    let reducing = |primary, hedge| {
        let ledger = Some(ledger(primary, hedge));
        let mode = StrategyMode::ReducePosition;
        quotes(&build(&actors, mode, primary, hedge, ledger))
    };
    assert_eq!(reducing(3.0, -3.0), []);
    let orders = reducing(3.0, -1.5);
    assert!(orders.iter().all(|(side, ..)| *side == Side::Sell));
    let sizes: Vec<f64> = orders.iter().map(|(.., quantity)| *quantity).collect();
    assert_eq!(sizes, [1.0, 0.5]);
}

/// The snapshot is in the shared base currency, and an Actor's positions are
/// in units of the instrument it trades.
#[test]
fn an_actor_is_given_positions_in_its_own_units() {
    let binding = HedgeBinding {
        primary_unit: 100.0,
        ..binding()
    };
    let ledger = NetExposure::new(binding, 5.0, -300.0).unwrap();
    let actors = [quoter(
        PRIMARY,
        r#", "num_levels": 3, "level_spacing": 0.05"#,
    )];
    let mode = StrategyMode::ReducePosition;
    let runtime = build(&actors, mode, 5.0, -300.0, Some(ledger));
    let total: f64 = quotes(&runtime).iter().map(|(.., quantity)| quantity).sum();
    assert_eq!(total, 2.0);
}

// Which configurations may hedge.

fn build_error(config: &StrategyConfig, options: &RuntimeBuildOptions) -> (&'static str, String) {
    match StrategyRuntime::from_config(config, options) {
        Err(StrategyBuildError::InvalidField { field, message, .. }) => (field, message),
        Err(other) => panic!("unexpected error {other}"),
        Ok(_) => panic!("the configuration was accepted"),
    }
}

fn hedging(max_hedge_short: f64) -> RuntimeBuildOptions {
    RuntimeBuildOptions::new(0.01)
        .with_net_exposure(hedge_options(ledger(0.0, 0.0), max_hedge_short))
}

#[test]
fn a_strategy_that_hedges_refuses_an_aggressor_and_a_global_position() {
    let single = RuntimeBuildOptions::new(0.01);
    let aggressor = config(&[quoter(PRIMARY, ""), AGGRESSOR.to_owned()], "");
    assert!(StrategyRuntime::from_config(&aggressor, &single).is_ok());
    assert_eq!(build_error(&aggressor, &hedging(1.0)).0, "actors");

    let projector = format!(
        r#", "global_position_projectors": [{{
          "id": "LinearProjector:both", "type": "LinearProjector",
          "instruments": ["{PRIMARY}", "{HEDGE}"], "weights": [1, 1]
        }}]"#
    );
    let projected = config(&[quoter(PRIMARY, "")], &projector);
    assert!(StrategyRuntime::from_config(&projected, &single).is_ok());
    assert_eq!(
        build_error(&projected, &hedging(1.0)).0,
        "global_position_projectors"
    );
}

#[test]
fn a_short_limit_the_hedge_cannot_live_with_is_refused() {
    let limited = config(&[quoter(PRIMARY, "")], r#", "max_short_position": 2"#);
    assert!(StrategyRuntime::from_config(&limited, &hedging(2.0)).is_ok());
    let (field, message) = build_error(&limited, &hedging(2.5));
    assert_eq!(field, "max_short_position");
    assert!(message.contains("2 is under the short of 2.5"), "{message}");

    // The hedge may start shorter than it is said to need.
    let short = hedging(1.0).with_starting_position(HEDGE, -3.0);
    assert_eq!(build_error(&limited, &short).0, "max_short_position");
    let unlimited = config(&[quoter(PRIMARY, "")], "");
    assert!(StrategyRuntime::from_config(&unlimited, &short).is_ok());
    assert_eq!(
        build_error(&unlimited, &hedging(f64::NAN)).0,
        "max_hedge_short"
    );
}

#[test]
fn a_binding_that_does_not_fit_its_instruments_is_refused() {
    let refused = |change: fn(&mut HedgeBinding)| {
        let mut binding = binding();
        change(&mut binding);
        match NetExposure::new(binding, 0.0, 0.0) {
            Err(StrategyBuildError::InvalidField { field, .. }) => field,
            other => panic!("unexpected {other:?}"),
        }
    };
    assert_eq!(
        refused(|binding| binding.hedge = binding.primary.clone()),
        "hedge"
    );
    assert_eq!(
        refused(|binding| binding.primary_unit = 0.0),
        "primary_unit"
    );
    assert_eq!(
        refused(|binding| binding.hedge_step = f64::NAN),
        "hedge_step"
    );
    assert!(NetExposure::new(binding(), f64::NAN, 0.0).is_err());

    let unlimited = config(&[quoter(PRIMARY, "")], "");
    let rules = |size_units| OrderSizeRules {
        size_units: Some(size_units),
        ..OrderSizeRules::default()
    };
    let fits = hedging(1.0).with_order_rules(HEDGE, rules(100.0));
    assert!(StrategyRuntime::from_config(&unlimited, &fits).is_ok());
    let differs = hedging(1.0).with_order_rules(HEDGE, rules(1000.0));
    assert_eq!(build_error(&unlimited, &differs).0, "hedge_step");
}
