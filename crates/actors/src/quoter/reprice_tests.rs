use super::reprice::{ChaseInRoute, SizeDownRoute};
use super::*;
use crate::{InFlightIoc, IterationLimits, OrderSizeRules, StrategyMode};
use monte_core::queue_position::QueueOnAmend;
use monte_core::venue_capabilities::{AmendConfirm, AmendQuantity};
use monte_core::{BookEvent, BookLevel, InternalOrderId};
use monte_signals::{SignalSnapshot, SignalValue};
use std::borrow::Cow;

/// Every setting that could let an amend through, on a venue that allows all
/// of them.
pub(super) const EVERY_AMEND: RepriceRouting = RepriceRouting {
    size_down: SizeDownRoute::AmendIfKeepsQueue,
    chase_in: ChaseInRoute::AmendAllowlisted,
};
pub(super) const KEEPS_QUEUE: AmendCapability = AmendCapability {
    size_down: QueueOnAmend::KeepsQueue,
    price_change: QueueOnAmend::LosesQueue,
    quantity: AmendQuantity::TotalIncludingFilled,
    partial_fill_amend: true,
    reduce_only_amend: false,
    applied_by: AmendConfirm::Ack,
    parent_survives_rejection: true,
};

fn routings() -> impl Iterator<Item = RepriceRouting> {
    [
        SizeDownRoute::Keep,
        SizeDownRoute::CancelThenHold,
        SizeDownRoute::AmendIfKeepsQueue,
    ]
    .into_iter()
    .flat_map(|size_down| {
        [ChaseInRoute::CancelThenHold, ChaseInRoute::AmendAllowlisted].map(|chase_in| {
            RepriceRouting {
                size_down,
                chase_in,
            }
        })
    })
}

fn input(side: Side, old_px: f64, new_px: f64, tick: f64) -> RepriceInput {
    RepriceInput {
        side,
        old_px,
        new_px,
        old_rem: 10.0,
        new_rem: 10.0,
        tick,
        purpose: OrderPurpose::Opening,
        retreat_cooling: false,
    }
}

/// xorshift64*, so a failing case can be found again from its number.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn pick<T: Copy>(&mut self, values: &[T]) -> T {
        values[(self.next() % values.len() as u64) as usize]
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

const UNREADABLE: [f64; 8] = [
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    0.0,
    -0.0,
    -1.0,
    -f64::MIN_POSITIVE,
    f64::MIN,
];

/// The retreat rule written out apart from `classify_reprice`, as the live
/// guard that watches for amended retreats has it.
fn is_retreat(side: Side, old_px: f64, new_px: f64, tick: f64) -> bool {
    let readable = |value: f64| value.is_finite() && value > 0.0;
    if !(readable(old_px) && readable(new_px) && readable(tick)) {
        return true;
    }
    match side {
        Side::Buy => old_px - new_px > 0.5 * tick,
        Side::Sell => new_px - old_px > 0.5 * tick,
    }
}

/// Over random prices, ticks, and quantities, with moves of exactly half a
/// tick, the values either side of that, and values that are no price at all:
/// `classify_reprice` finds every retreat, and no setting, venue, purpose, or
/// fill amends or keeps one.
#[test]
fn no_random_retreat_is_amended() {
    const CASES: usize = 200_000;
    let mut random = Random(0x3851);
    let (mut retreats, mut unreadable, mut half_ticks, mut amends) = (0, 0, 0, 0);
    let capabilities = [
        KEEPS_QUEUE,
        venue_capabilities_for_instrument(&"KALSHI.KXBTC".into()).amend,
        venue_capabilities_for_instrument(&"BINANCE.BTCUSDTP".into()).amend,
        venue_capabilities_for_instrument(&"BITGET.BTCUSDTP".into()).amend,
        venue_capabilities_for_instrument(&"KURU1.MONUSDC".into()).amend,
    ];
    for case in 0..CASES {
        let side = random.pick(&[Side::Buy, Side::Sell]);
        // Powers of two, so that half a tick away is exact in binary.
        let mut tick = random.pick(&[0.015625, 0.125, 0.5, 1.0, 0.01, 0.1]);
        let mut old_px = tick * (1 + random.next() % 1_000_000) as f64;
        let half = random.next().is_multiple_of(4);
        let mut new_px = if half {
            let edge = old_px + random.pick(&[-0.5, 0.5]) * tick;
            random.pick(&[edge, edge.next_up(), edge.next_down()])
        } else {
            old_px + random.pick(&[-1.0, 1.0]) * random.unit() * 3.0 * tick
        };
        let is_unreadable = random.next().is_multiple_of(4);
        if is_unreadable {
            let value = random.pick(&UNREADABLE);
            match random.next() % 3 {
                0 => old_px = value,
                1 => new_px = value,
                _ => tick = value,
            }
        }
        let reprice = RepriceInput {
            old_rem: random.pick(&[1.0, 5.0, 10.0]),
            new_rem: random.pick(&[0.5, 5.0, 10.0, 20.0, f64::NAN, 0.0, -1.0]),
            purpose: random.pick(&[OrderPurpose::Opening, OrderPurpose::Closing]),
            retreat_cooling: random.next().is_multiple_of(2),
            ..input(side, old_px, new_px, tick)
        };
        let kind = classify_reprice(&reprice);
        let retreat = is_retreat(side, old_px, new_px, tick);
        assert_eq!(
            kind == RepriceKind::Retreat,
            retreat,
            "case {case}: {kind:?} for {reprice:?}"
        );
        if is_unreadable {
            unreadable += 1;
            assert_eq!(kind, RepriceKind::Retreat, "case {case}: {reprice:?}");
        }
        retreats += usize::from(retreat);
        half_ticks += usize::from(half && !is_unreadable);

        let filled = random.pick(&[0.0, 0.5, f64::NAN, f64::INFINITY]);
        for capability in &capabilities {
            for routing in routings() {
                let result = route(kind, &reprice, &routing, capability, filled);
                if retreat {
                    assert_eq!(
                        result,
                        RepriceRoute::CancelThenHold,
                        "case {case}: {reprice:?} {routing:?} {capability:?} filled {filled}"
                    );
                }
                if result == RepriceRoute::Amend {
                    amends += 1;
                    assert!(reprice.new_rem > 0.0, "case {case}: {reprice:?}");
                }
            }
        }
    }
    // Each kind of case came up often enough to mean something.
    assert!(retreats > CASES / 3, "{retreats}");
    assert!(unreadable > CASES / 5, "{unreadable}");
    assert!(half_ticks > CASES / 8, "{half_ticks}");
    assert!(amends > CASES / 10, "{amends}");
}

#[test]
fn half_a_tick_is_the_same_price_and_any_more_is_a_move() {
    let (old, tick) = (100.0, 0.5);
    let kind = |side, new_px: f64| classify_reprice(&input(side, old, new_px, tick));
    for (side, retreat, chase) in [(Side::Buy, 99.75, 100.25), (Side::Sell, 100.25, 99.75)] {
        assert_eq!(kind(side, retreat), RepriceKind::Unchanged, "{side:?}");
        assert_eq!(kind(side, chase), RepriceKind::Unchanged, "{side:?}");
    }
    assert_eq!(kind(Side::Buy, 99.75f64.next_down()), RepriceKind::Retreat);
    assert_eq!(kind(Side::Sell, 100.25f64.next_up()), RepriceKind::Retreat);
    assert_eq!(kind(Side::Buy, 100.25f64.next_up()), RepriceKind::ChaseIn);
    assert_eq!(kind(Side::Sell, 99.75f64.next_down()), RepriceKind::ChaseIn);
}

/// A retreat that also asks for less is still a retreat, and one whose price
/// or tick cannot be read is taken for one.
#[test]
fn only_the_price_decides_a_retreat() {
    for new_rem in [1.0, 10.0, 20.0, f64::NAN] {
        let reprice = RepriceInput {
            new_rem,
            ..input(Side::Buy, 100.0, 99.0, 0.5)
        };
        assert_eq!(classify_reprice(&reprice), RepriceKind::Retreat);
    }
    for value in UNREADABLE {
        for side in [Side::Buy, Side::Sell] {
            for reprice in [
                input(side, value, 100.0, 0.5),
                input(side, 100.0, value, 0.5),
                input(side, 100.0, 100.0, value),
            ] {
                assert_eq!(
                    classify_reprice(&reprice),
                    RepriceKind::Retreat,
                    "{reprice:?}"
                );
            }
        }
    }
}

#[test]
fn a_smaller_quantity_is_amended_only_where_that_keeps_the_queue() {
    let smaller = RepriceInput {
        new_rem: 4.0,
        ..input(Side::Sell, 100.0, 100.0, 0.5)
    };
    let kind = classify_reprice(&smaller);
    assert_eq!(kind, RepriceKind::SizeDown);
    let run = |routing: &RepriceRouting, capability: &AmendCapability, filled| {
        route(kind, &smaller, routing, capability, filled)
    };

    assert_eq!(run(&EVERY_AMEND, &KEEPS_QUEUE, 0.0), RepriceRoute::Amend);
    assert_eq!(run(&EVERY_AMEND, &KEEPS_QUEUE, 3.0), RepriceRoute::Amend);
    let loses_queue = AmendCapability {
        size_down: QueueOnAmend::LosesQueue,
        ..KEEPS_QUEUE
    };
    assert_eq!(run(&EVERY_AMEND, &loses_queue, 0.0), RepriceRoute::Keep);
    let untouched_only = AmendCapability {
        partial_fill_amend: false,
        ..KEEPS_QUEUE
    };
    let unknown_quantity = AmendCapability {
        quantity: AmendQuantity::Unknown,
        ..KEEPS_QUEUE
    };
    for capability in [untouched_only, unknown_quantity] {
        assert_eq!(run(&EVERY_AMEND, &capability, 0.0), RepriceRoute::Amend);
        for filled in [3.0, f64::NAN] {
            assert_eq!(run(&EVERY_AMEND, &capability, filled), RepriceRoute::Keep);
        }
    }
    assert_eq!(
        run(&RepriceRouting::default(), &KEEPS_QUEUE, 0.0),
        RepriceRoute::Keep
    );

    // Kept, the order could take the position through zero.
    let closing = RepriceInput {
        purpose: OrderPurpose::Closing,
        ..smaller
    };
    assert_eq!(
        route(kind, &closing, &EVERY_AMEND, &loses_queue, 0.0),
        RepriceRoute::CancelThenHold
    );
}

#[test]
fn a_chase_is_amended_only_when_allowlisted_and_not_cooling() {
    let chase = input(Side::Buy, 100.0, 101.0, 0.5);
    let kind = classify_reprice(&chase);
    assert_eq!(kind, RepriceKind::ChaseIn);
    assert_eq!(
        route(kind, &chase, &EVERY_AMEND, &KEEPS_QUEUE, 0.0),
        RepriceRoute::Amend
    );
    assert_eq!(
        route(kind, &chase, &RepriceRouting::default(), &KEEPS_QUEUE, 0.0),
        RepriceRoute::CancelThenHold
    );
    let cooling = RepriceInput {
        retreat_cooling: true,
        ..chase
    };
    assert_eq!(
        route(kind, &cooling, &EVERY_AMEND, &KEEPS_QUEUE, 0.0),
        RepriceRoute::CancelThenHold
    );
}

fn quoter(instrument: &str) -> Quoter {
    Quoter::new(
        ActorParams::new(
            "Quoter:q1",
            instrument,
            1000.0,
            IterationLimits::quoter(50.0, 100.0, 0.0),
            2.0,
            0.5,
            0.25,
        ),
        0.5,
    )
}

fn resting(side: Side, price: f64, remaining_quantity: f64) -> RestingOrder {
    RestingOrder {
        internal_order_id: InternalOrderId::from(format!("{side:?}-{price}")),
        side,
        price,
        remaining_quantity,
        filled_quantity: 0.0,
        status: ActorOrderStatus::Resting,
        parent_internal_order_id: None,
        modify_group: None,
        queue: None,
    }
}

/// Fair value 100 on a 0.01 tick: the Quoter wants 99.98 and 100.02.
fn intents(quoter: &Quoter, order: &RestingOrder) -> Vec<OrderIntent> {
    let instrument = quoter.params.instrument.clone();
    let context = ActorContext {
        edge_signal: None,
        instrument_position: 0.0,
        net_exposure: None,
        effective_position: 0.0,
        reducible_position: 0.0,
        global_position: None,
        mode: StrategyMode::Normal,
        fair_value: SignalSnapshot {
            value: SignalValue::Number(100.0),
            is_valid: true,
        },
        bid_fair_value: None,
        ask_fair_value: None,
        level_fair_values: Vec::new(),
        book: Cow::Owned(BookEvent::new(
            instrument,
            vec![BookLevel::new(99.0, 1000.0)],
            vec![BookLevel::new(101.0, 1000.0)],
        )),
        tick_size: 0.01,
        order_rules: OrderSizeRules::default(),
        can_cancel_pending_submit: true,
        resting_orders: Cow::Owned(vec![order.clone()]),
        in_flight_ioc: InFlightIoc::default(),
        submits_muted: false,
        side_submits_muted: [false, false],
    };
    let mut intents = Vec::new();
    quoter.quote_side(&context, order.side, 2.0, 2.0, &mut intents);
    intents
}

fn cancel(quoter: &Quoter, order: &RestingOrder) -> OrderIntent {
    OrderIntent::CancelOrder {
        actor_id: quoter.params.id.clone(),
        instrument: quoter.params.instrument.clone(),
        internal_order_id: order.internal_order_id.clone(),
    }
}

fn modify(quoter: &Quoter, order: &RestingOrder, price: f64) -> OrderIntent {
    OrderIntent::ModifyOrder {
        actor_id: quoter.params.id.clone(),
        instrument: quoter.params.instrument.clone(),
        internal_order_id: order.internal_order_id.clone(),
        price,
        quantity: 1000.0,
        post_only: false,
    }
}

/// The quotes sit nearer the market than the Quoter now wants. Whatever the
/// settings and the price change mode, the order goes by its ID, and nothing
/// goes out in its place.
#[test]
fn a_quoter_cancels_a_retreat_under_every_setting() {
    for mode in [
        QuoterPriceChangeMode::Modify,
        QuoterPriceChangeMode::CancelAndSubmit,
        QuoterPriceChangeMode::CancelThenSubmit,
    ] {
        for routing in routings() {
            let mut quoter = quoter("KALSHI.KXBTC").with_reprice_routing(routing);
            quoter.price_change_mode = mode;
            quoter.reprice_routing = Some((routing, KEEPS_QUEUE));
            for (side, price) in [(Side::Buy, 99.995), (Side::Sell, 100.005)] {
                // The Quoter may also want less than is resting.
                for remaining in [1000.0, 1500.0] {
                    let order = resting(side, price, remaining);
                    assert_eq!(
                        intents(&quoter, &order),
                        [cancel(&quoter, &order)],
                        "{mode:?} {routing:?} {side:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn a_quoter_without_routing_still_modifies_by_side() {
    let mut quoter = quoter("KALSHI.KXBTC");
    quoter.price_change_mode = QuoterPriceChangeMode::Modify;
    let order = resting(Side::Buy, 99.995, 1000.0);
    assert_eq!(
        intents(&quoter, &order),
        [OrderIntent::ModifyLimit {
            actor_id: quoter.params.id.clone(),
            instrument: quoter.params.instrument.clone(),
            side: Side::Buy,
            price: 99.98,
            quantity: 1000.0,
        }]
    );
}

#[test]
fn a_quoter_amends_an_allowlisted_chase_by_order_id() {
    let quoter = quoter("KALSHI.KXBTC").with_reprice_routing(EVERY_AMEND);
    let mut order = resting(Side::Buy, 99.0, 1000.0);
    assert_eq!(intents(&quoter, &order), [modify(&quoter, &order, 99.98)]);

    // Until the venue acknowledges it there is nothing to amend.
    order.status = ActorOrderStatus::PendingSubmit;
    assert_eq!(intents(&quoter, &order), []);
}

/// The adapter sends no modify, so the settings cannot ask for one.
#[test]
fn a_quoter_never_amends_on_a_venue_without_modifies() {
    let quoter = quoter("BYBIT.BTCUSDTP").with_reprice_routing(EVERY_AMEND);
    let chase = resting(Side::Buy, 99.0, 1000.0);
    assert_eq!(intents(&quoter, &chase), [cancel(&quoter, &chase)]);
    let smaller = resting(Side::Buy, 99.98, 1500.0);
    assert_eq!(intents(&quoter, &smaller), []);
}

/// The price the modify carries is the one resting, not the Quoter's own
/// result for it, which can differ in the last bits.
#[test]
fn a_quoter_amends_a_smaller_quantity_at_the_resting_price() {
    let mut quoter = quoter("KALSHI.KXBTC");
    quoter.reprice_routing = Some((EVERY_AMEND, KEEPS_QUEUE));
    let price = 99.982;
    let order = resting(Side::Buy, price, 1500.0);
    assert_eq!(intents(&quoter, &order), [modify(&quoter, &order, price)]);

    // The new order of an earlier modify may have fills the Quoter does not
    // see, so a venue that amends only untouched orders is not asked.
    let mut successor = order.clone();
    successor.parent_internal_order_id = Some("parent".into());
    quoter.reprice_routing = Some((
        EVERY_AMEND,
        AmendCapability {
            partial_fill_amend: false,
            ..KEEPS_QUEUE
        },
    ));
    assert_eq!(intents(&quoter, &successor), []);
}
