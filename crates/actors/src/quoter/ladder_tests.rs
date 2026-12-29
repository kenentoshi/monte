use super::reprice_tests::{EVERY_AMEND, KEEPS_QUEUE};
use super::*;
use crate::{InFlightIoc, IterationLimits, OrderSizeRules, StrategyMode};
use monte_core::{BookEvent, BookLevel, InternalOrderId};
use monte_signals::{SignalSnapshot, SignalValue};
use std::borrow::Cow;

const INSTRUMENT: &str = "OKX.BTC-USDT-SWAP";
const EDGE_BPS: f64 = 2.0;

fn level(offset_bps: f64, retreat_bps: f64, improve_bps: f64) -> LevelSpec {
    LevelSpec {
        offset_bps,
        qty_mult: 1.0,
        retreat_bps,
        improve_bps,
        pull_on: PullTriggers::default(),
        valuation: None,
    }
}

/// At fair value 100 on a 0.01 tick: bids at 99.98, 99.95, and 99.90, and
/// asks at 100.02, 100.05, and 100.10.
fn three_levels() -> Vec<LevelSpec> {
    vec![
        level(0.0, 2.0, 0.5),
        level(3.0, 1.0, 2.0),
        level(8.0, 0.5, 4.0),
    ]
}

const BIDS: [f64; 3] = [99.98, 99.95, 99.90];
const ASKS: [f64; 3] = [100.02, 100.05, 100.10];

/// The middle of `three_levels` priced off a signal of its own.
fn middle_has_its_own_valuation() -> Vec<LevelSpec> {
    let mut ladder = three_levels();
    ladder[1].valuation = Some("Midpoint:own".into());
    ladder
}

fn quoter(ladder: Vec<LevelSpec>, mode: QuoterPriceChangeMode) -> Quoter {
    Quoter::with_price_change_mode_prop_improve_and_post_only(
        ActorParams::new(
            "Quoter:q1",
            INSTRUMENT,
            1000.0,
            IterationLimits::quoter(50.0, 100.0, 0.0),
            EDGE_BPS,
            0.5,
            0.25,
        ),
        // Far from any band a level sets, so that using them would show.
        0.99,
        50.0,
        mode,
        false,
    )
    .with_ladder(ladder)
}

fn number(value: f64) -> SignalSnapshot {
    SignalSnapshot {
        value: SignalValue::Number(value),
        is_valid: true,
    }
}

fn context(fair_value: f64) -> ActorContext<'static> {
    ActorContext {
        edge_signal: None,
        instrument_position: 0.0,
        net_exposure: None,
        effective_position: 0.0,
        reducible_position: 0.0,
        global_position: None,
        mode: StrategyMode::Normal,
        fair_value: number(fair_value),
        bid_fair_value: None,
        ask_fair_value: None,
        level_fair_values: Vec::new(),
        book: Cow::Owned(BookEvent::new(
            INSTRUMENT,
            vec![BookLevel::new(90.0, 1000.0)],
            vec![BookLevel::new(110.0, 1000.0)],
        )),
        tick_size: 0.01,
        order_rules: OrderSizeRules::default(),
        can_cancel_pending_submit: true,
        resting_orders: Cow::Owned(Vec::new()),
        in_flight_ioc: InFlightIoc::default(),
        submits_muted: false,
        side_submits_muted: [false, false],
    }
}

fn holding(mut ctx: ActorContext<'static>, position: f64) -> ActorContext<'static> {
    ctx.instrument_position = position;
    ctx.effective_position = position;
    ctx.reducible_position = position;
    ctx
}

fn with_orders(
    mut ctx: ActorContext<'static>,
    side: Side,
    orders: &[(f64, f64)],
) -> ActorContext<'static> {
    ctx.resting_orders = Cow::Owned(
        orders
            .iter()
            .map(|&(price, remaining_quantity)| RestingOrder {
                internal_order_id: InternalOrderId::from(format!("at-{price}")),
                side,
                price,
                remaining_quantity,
                filled_quantity: 0.0,
                status: ActorOrderStatus::Resting,
                parent_internal_order_id: None,
                modify_group: None,
                queue: None,
            })
            .collect(),
    );
    ctx
}

fn full(prices: [f64; 3]) -> [(f64, f64); 3] {
    prices.map(|price| (price, 1000.0))
}

#[derive(Debug, PartialEq)]
enum Sent {
    Cancel(f64),
    Submit(f64, f64),
    Amend(f64, f64, f64),
}
use Sent::{Amend, Cancel, Submit};

/// What the Quoter sends for one side, with each order named by its price.
fn sent(quoter: &Quoter, ctx: &ActorContext, side: Side) -> Vec<Sent> {
    let mut intents = Vec::new();
    quoter.quote_side(ctx, side, EDGE_BPS, EDGE_BPS, &mut intents);
    let price_of = |id: &InternalOrderId| {
        ctx.resting_orders
            .iter()
            .find(|order| &order.internal_order_id == id)
            .expect("an order of the context")
            .price
    };
    intents
        .into_iter()
        .map(|intent| match intent {
            OrderIntent::CancelOrder {
                internal_order_id, ..
            } => Cancel(price_of(&internal_order_id)),
            OrderIntent::SubmitLimit {
                side: submitted,
                price,
                quantity,
                ..
            } => {
                assert_eq!(submitted, side);
                Submit(price, quantity)
            }
            OrderIntent::ModifyOrder {
                internal_order_id,
                price,
                quantity,
                ..
            } => Amend(price_of(&internal_order_id), price, quantity),
            other => panic!("a ladder does not send {other:?}"),
        })
        .collect()
}

const CANCEL_AND_SUBMIT: QuoterPriceChangeMode = QuoterPriceChangeMode::CancelAndSubmit;
const CANCEL_THEN_SUBMIT: QuoterPriceChangeMode = QuoterPriceChangeMode::CancelThenSubmit;

#[test]
fn each_level_has_its_own_offset_and_size() {
    let mut ladder = three_levels();
    ladder[1].qty_mult = 2.5;
    ladder[2].qty_mult = 0.5;
    let quoter = quoter(ladder, CANCEL_AND_SUBMIT);
    for (side, prices) in [(Side::Buy, BIDS), (Side::Sell, ASKS)] {
        assert_eq!(
            sent(&quoter, &context(100.0), side),
            [
                Submit(prices[0], 1000.0),
                Submit(prices[1], 2500.0),
                Submit(prices[2], 500.0),
            ]
        );
        // The ladder at rest is left alone.
        let resting = [(prices[0], 1000.0), (prices[1], 2500.0), (prices[2], 500.0)];
        let ctx = with_orders(context(100.0), side, &resting);
        assert_eq!(sent(&quoter, &ctx, side), []);
    }
}

#[test]
fn a_level_not_a_tick_outside_the_last_one_rests_nothing() {
    // On a 0.05 tick the first two bids round to 99.95, and so do the asks to
    // 100.05.
    let ladder = vec![
        level(0.0, 1.0, 1.0),
        level(1.0, 1.0, 1.0),
        level(8.0, 1.0, 1.0),
    ];
    let quoter = quoter(ladder, CANCEL_AND_SUBMIT);
    let coarse = || ActorContext {
        tick_size: 0.05,
        ..context(100.0)
    };
    for (side, inner, outer) in [(Side::Buy, 99.95, 99.90), (Side::Sell, 100.05, 100.10)] {
        assert_eq!(
            sent(&quoter, &coarse(), side),
            [Submit(inner, 1000.0), Submit(outer, 1000.0)]
        );
        let ctx = with_orders(coarse(), side, &[(inner, 1000.0), (outer, 1000.0)]);
        assert_eq!(sent(&quoter, &ctx, side), []);
        // Two orders at one price, however they came to be, become one.
        let doubled = [(inner, 1000.0), (inner, 1000.0), (outer, 1000.0)];
        let ctx = with_orders(coarse(), side, &doubled);
        assert_eq!(sent(&quoter, &ctx, side), [Cancel(inner)]);
    }
}

#[test]
fn valuations_that_invert_the_levels_never_invert_the_orders() {
    let quoter = quoter(middle_has_its_own_valuation(), CANCEL_AND_SUBMIT);
    let at = |own: f64| ActorContext {
        level_fair_values: vec![None, Some(number(own)), None],
        ..context(100.0)
    };
    // The middle bid at 100.04 would be inside the first, and at 99.81
    // outside the last. The asks mirror it.
    for (side, inverted, wide, wide_price, prices) in [
        (Side::Buy, 100.10, 99.86, 99.81, BIDS),
        (Side::Sell, 99.90, 100.13, 100.19, ASKS),
    ] {
        assert_eq!(
            sent(&quoter, &at(inverted), side),
            [Submit(prices[0], 1000.0), Submit(prices[2], 1000.0)]
        );
        assert_eq!(
            sent(&quoter, &at(wide), side),
            [Submit(prices[0], 1000.0), Submit(wide_price, 1000.0)]
        );
    }
}

#[test]
fn an_order_kept_wide_of_its_price_pushes_the_next_level_out() {
    // The first level's order may drift 5 bps wide, past where the second
    // submits.
    let ladder = vec![level(0.0, 5.0, 5.0), level(2.0, 0.5, 0.5)];
    let quoter = quoter(ladder, CANCEL_AND_SUBMIT);
    let ctx = with_orders(context(100.0), Side::Buy, &[(99.94, 1000.0)]);
    assert_eq!(sent(&quoter, &ctx, Side::Buy), []);
    let ctx = with_orders(context(100.0), Side::Buy, &[(99.97, 1000.0)]);
    assert_eq!(
        sent(&quoter, &ctx, Side::Buy),
        [Submit(99.96, 1000.0)],
        "one tick outside is enough"
    );
}

#[test]
fn a_level_that_filled_is_sent_again_at_its_own_price() {
    // Every order is inside the band of every level, so the first could take
    // the order of the second instead.
    let ladder = vec![
        level(0.0, 9.0, 9.0),
        level(4.0, 9.0, 9.0),
        level(8.0, 9.0, 9.0),
    ];
    for mode in [CANCEL_AND_SUBMIT, CANCEL_THEN_SUBMIT] {
        let quoter = quoter(ladder.clone(), mode);
        let prices = [99.98, 99.94, 99.90];
        for filled in 0..3 {
            let mut orders = full(prices).to_vec();
            let (price, quantity) = orders.remove(filled);
            let ctx = with_orders(context(100.0), Side::Buy, &orders);
            assert_eq!(sent(&quoter, &ctx, Side::Buy), [Submit(price, quantity)]);
        }
    }
}

#[test]
fn each_level_is_repriced_by_its_own_band() {
    // Fair value moves 1.5 bps towards the bids: past what the outer two may
    // lose, but not the first.
    let toward = with_orders(context(99.985), Side::Buy, &full(BIDS));
    // And 1.5 bps away: past what the first may gain, but not the outer two.
    let away = with_orders(context(100.015), Side::Buy, &full(BIDS));
    for (mode, chase) in [
        (
            CANCEL_AND_SUBMIT,
            vec![Cancel(99.98), Submit(99.99, 1000.0)],
        ),
        (CANCEL_THEN_SUBMIT, vec![Cancel(99.98)]),
    ] {
        let quoter = quoter(three_levels(), mode);
        assert_eq!(
            sent(&quoter, &toward, Side::Buy),
            [Cancel(99.95), Cancel(99.90)],
            "a retreat is canceled with nothing in its place: {mode:?}"
        );
        assert_eq!(sent(&quoter, &away, Side::Buy), chase);
    }
}

#[test]
fn a_retreat_is_replaced_once_its_cancel_is_confirmed() {
    for mode in [CANCEL_AND_SUBMIT, CANCEL_THEN_SUBMIT] {
        let quoter = quoter(three_levels(), mode);
        let mut ctx = with_orders(context(99.985), Side::Buy, &full(BIDS));
        let orders = ctx.resting_orders.to_mut();
        orders[1].status = ActorOrderStatus::PendingCancel;
        orders[2].status = ActorOrderStatus::PendingCancel;
        assert_eq!(sent(&quoter, &ctx, Side::Buy), []);

        ctx.resting_orders.to_mut().truncate(1);
        let event = ActorOrderEvent {
            timestamp: 0,
            venue_ts: None,
            internal_order_id: "at-99.9".into(),
            actor_id: "Quoter:q1".into(),
            instrument: INSTRUMENT.into(),
            side: Side::Buy,
            status: ActorOrderStatus::Canceled,
            remaining_quantity: 1000.0,
            filled_quantity: 0.0,
            event: ActorOrderEventKind::CancelAccepted,
        };
        let bids: Vec<f64> = quoter
            .on_order_event(&ctx, &event)
            .iter()
            .filter_map(|intent| match intent {
                OrderIntent::SubmitLimit {
                    side: Side::Buy,
                    price,
                    ..
                } => Some(*price),
                _ => None,
            })
            .collect();
        assert_eq!(bids, [99.93, 99.88], "{mode:?}");
    }
}

#[test]
fn a_routed_ladder_amends_a_level_in_place_and_cancels_a_retreat() {
    let mut quoter = quoter(three_levels(), CANCEL_AND_SUBMIT);
    quoter.reprice_routing = Some((EVERY_AMEND, KEEPS_QUEUE));
    let away = with_orders(context(100.015), Side::Buy, &full(BIDS));
    assert_eq!(
        sent(&quoter, &away, Side::Buy),
        [Amend(99.98, 99.99, 1000.0)]
    );
    let toward = with_orders(context(99.985), Side::Buy, &full(BIDS));
    assert_eq!(
        sent(&quoter, &toward, Side::Buy),
        [Cancel(99.95), Cancel(99.90)]
    );
    // An amend holds up nothing: the level it leaves missing goes out.
    let mut quoter = self::quoter(three_levels(), CANCEL_THEN_SUBMIT);
    quoter.reprice_routing = Some((EVERY_AMEND, KEEPS_QUEUE));
    let short = with_orders(context(100.015), Side::Buy, &full(BIDS)[..2]);
    assert_eq!(
        sent(&quoter, &short, Side::Buy),
        [Amend(99.98, 99.99, 1000.0), Submit(99.91, 1000.0)]
    );
}

#[test]
fn a_level_without_its_valuation_opens_nothing_and_leaves_the_others_alone() {
    let quoter = quoter(middle_has_its_own_valuation(), CANCEL_AND_SUBMIT);
    let invalid = SignalSnapshot {
        is_valid: false,
        ..number(100.0)
    };
    for own in [
        vec![None, Some(invalid), None],
        vec![None, Some(number(f64::NAN)), None],
        vec![None, Some(number(0.0)), None],
        vec![None, None, None],
        Vec::new(),
    ] {
        let flat = || ActorContext {
            level_fair_values: own.clone(),
            ..context(100.0)
        };
        for (side, prices) in [(Side::Buy, BIDS), (Side::Sell, ASKS)] {
            let ctx = with_orders(flat(), side, &full(prices));
            assert_eq!(sent(&quoter, &ctx, side), [Cancel(prices[1])]);
            assert_eq!(
                sent(&quoter, &flat(), side),
                [Submit(prices[0], 1000.0), Submit(prices[2], 1000.0)]
            );
        }

        // Long 1500, the first ask closes 1000, so the middle one still has
        // 500 to close and keeps an order no larger than that. The bids only
        // open.
        let long = || holding(flat(), 1500.0);
        let asks = [(ASKS[0], 1000.0), (ASKS[1], 500.0), (ASKS[2], 1000.0)];
        let ctx = with_orders(long(), Side::Sell, &asks);
        assert_eq!(sent(&quoter, &ctx, Side::Sell), []);
        let ctx = with_orders(long(), Side::Sell, &full(ASKS));
        assert_eq!(
            sent(&quoter, &ctx, Side::Sell),
            [Cancel(ASKS[1]), Submit(ASKS[1], 500.0)]
        );
        let ctx = with_orders(long(), Side::Buy, &full(BIDS));
        assert_eq!(sent(&quoter, &ctx, Side::Buy), [Cancel(BIDS[1])]);
    }
}

#[test]
fn reducing_orders_never_add_up_to_more_than_the_position() {
    let reducing = |position: f64| ActorContext {
        mode: StrategyMode::ReducePosition,
        order_rules: OrderSizeRules {
            size_units: Some(1.0),
            min_notional: 0.0,
            min_quantity: 10.0,
        },
        ..holding(context(100.0), position)
    };
    let mut ladder = three_levels();
    ladder[1].qty_mult = 2.0;
    // The middle level still closes without its own valuation.
    ladder[1].valuation = Some("Midpoint:own".into());
    let quoter = quoter(ladder, CANCEL_AND_SUBMIT);
    for (position, sizes) in [
        (9000.0, vec![1000.0, 2000.0, 1000.0]),
        (3400.5, vec![1000.0, 2000.0, 400.0]),
        (1500.0, vec![1000.0, 500.0]),
        // What is left is under the venue's minimum.
        (1005.0, vec![1000.0]),
        (400.0, vec![400.0]),
    ] {
        for (side, opposite, sign, prices) in [
            (Side::Sell, Side::Buy, 1.0, ASKS),
            (Side::Buy, Side::Sell, -1.0, BIDS),
        ] {
            let submits: Vec<Sent> = prices
                .iter()
                .zip(&sizes)
                .map(|(price, size)| Submit(*price, *size))
                .collect();
            let ctx = reducing(sign * position);
            assert_eq!(sent(&quoter, &ctx, side), submits, "{position}");
            // The side that would grow the position is empty.
            assert_eq!(sent(&quoter, &ctx, opposite), []);
        }
    }

    // The first ask has filled 800 of 1000. What it has left counts against
    // the position, not its full size, so the next level stays.
    let asks = [(ASKS[0], 200.0), (ASKS[1], 500.0)];
    let ctx = with_orders(reducing(700.0), Side::Sell, &asks);
    assert_eq!(sent(&quoter, &ctx, Side::Sell), []);
    // Each level is still held by its own band while reducing.
    let mut ctx = with_orders(
        reducing(1500.0),
        Side::Sell,
        &[(100.02, 1000.0), (100.05, 500.0)],
    );
    ctx.fair_value = number(100.015);
    assert_eq!(sent(&quoter, &ctx, Side::Sell), [Cancel(100.05)]);
}

#[test]
fn a_ladder_waits_for_what_it_cannot_cancel_or_submit() {
    let quoter = quoter(three_levels(), CANCEL_AND_SUBMIT);
    let mut ctx = with_orders(context(100.0), Side::Buy, &[(BIDS[0], 1000.0)]);
    ctx.resting_orders.to_mut()[0].status = ActorOrderStatus::PendingSubmit;
    ctx.can_cancel_pending_submit = false;
    assert_eq!(sent(&quoter, &ctx, Side::Buy), []);
    ctx.can_cancel_pending_submit = true;
    assert_eq!(
        sent(&quoter, &ctx, Side::Buy),
        [Submit(BIDS[1], 1000.0), Submit(BIDS[2], 1000.0)]
    );

    let mut ctx = with_orders(context(100.015), Side::Buy, &full(BIDS));
    ctx.submits_muted = true;
    assert_eq!(sent(&quoter, &ctx, Side::Buy), [Cancel(BIDS[0])]);
}

/// A small deterministic generator, so that a failure repeats.
struct Draw(u64);

impl Draw {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }

    fn tenths(&mut self, bound: u64) -> f64 {
        self.below(bound) as f64 / 10.0
    }
}

/// Whatever rests to begin with, over random ladders, bands, valuations, and
/// positions: what is left after the Quoter acts keeps every rule at once,
/// and with nothing else moving the Quoter soon has nothing more to do.
#[test]
fn a_ladder_keeps_its_rules_from_any_start_and_settles() {
    let mut draw = Draw(0x9E37_79B9_7F4A_7C15);
    for case in 0..20_000 {
        let mut ladder = Vec::new();
        let (mut offset, mut retreat) = (0.0, draw.tenths(60));
        for _ in 0..=draw.below(4) {
            ladder.push(LevelSpec {
                qty_mult: (1 + draw.below(4)) as f64 / 2.0,
                valuation: (draw.below(3) == 0).then(|| "Midpoint:own".into()),
                ..level(offset, retreat, draw.tenths(80))
            });
            offset += 0.1 + draw.tenths(50);
            retreat = (retreat - draw.tenths(20)).max(0.0);
        }
        let side = [Side::Buy, Side::Sell][draw.below(2) as usize];
        let sign = if side == Side::Sell { 1.0 } else { -1.0 };
        let position = sign * draw.below(6000) as f64 * [1.0, -1.0][draw.below(2) as usize];
        let reducible = (sign * position).max(0.0);
        let mut ctx = holding(context(100.0), position);
        ctx.tick_size = [0.01, 0.02, 0.05][draw.below(3) as usize];
        ctx.order_rules.size_units = Some(1.0);
        if draw.below(2) == 0 {
            ctx.mode = StrategyMode::ReducePosition;
        }
        ctx.level_fair_values = ladder
            .iter()
            .map(|level| {
                level.valuation.as_ref()?;
                let own = number(99.9 + draw.tenths(20) / 10.0);
                Some(SignalSnapshot {
                    is_valid: draw.below(3) != 0,
                    ..own
                })
            })
            .collect();
        let mut orders: Vec<(f64, f64)> = (0..draw.below(6))
            .map(|_| {
                let ticks = (100.0 / ctx.tick_size).round() + sign * draw.below(25) as f64;
                (ticks * ctx.tick_size, (1 + draw.below(2500)) as f64)
            })
            .collect();
        let mode = [CANCEL_AND_SUBMIT, CANCEL_THEN_SUBMIT][draw.below(2) as usize];
        let quoter = quoter(ladder.clone(), mode);
        // Every level that may open: with a value, outside `ReducePosition`.
        let opening: f64 = ladder
            .iter()
            .enumerate()
            .filter(|(index, level)| {
                ctx.mode == StrategyMode::Normal
                    && (level.valuation.is_none() || ctx.level_fair_value_number(*index).is_some())
            })
            .map(|(_, level)| 1000.0 * level.qty_mult)
            .sum();

        let mut settled = false;
        for _ in 0..6 {
            // Orders are named by their index here: some share a price.
            let mut now = with_orders(ctx.clone(), side, &orders);
            for (index, order) in now.resting_orders.to_mut().iter_mut().enumerate() {
                order.internal_order_id = index.to_string().into();
            }
            let mut intents = Vec::new();
            quoter.quote_side(&now, side, EDGE_BPS, EDGE_BPS, &mut intents);
            settled = intents.is_empty();
            let mut canceled = Vec::new();
            let mut submitted = Vec::new();
            for intent in &intents {
                match intent {
                    OrderIntent::CancelOrder {
                        internal_order_id, ..
                    } => canceled.push(internal_order_id.as_str().parse::<usize>().unwrap()),
                    OrderIntent::SubmitLimit {
                        price, quantity, ..
                    } => submitted.push((*price, *quantity)),
                    other => panic!("a ladder does not send {other:?}"),
                }
            }
            if mode == CANCEL_THEN_SUBMIT {
                assert!(canceled.is_empty() || submitted.is_empty(), "case {case}");
            }
            orders = orders
                .into_iter()
                .enumerate()
                .filter(|(index, _)| !canceled.contains(index))
                .map(|(_, order)| order)
                .chain(submitted)
                .collect();

            let mut outward: Vec<f64> = orders.iter().map(|(price, _)| sign * price).collect();
            outward.sort_by(f64::total_cmp);
            assert!(
                outward
                    .windows(2)
                    .all(|pair| pair[1] - pair[0] > 0.99 * ctx.tick_size),
                "case {case}: not a tick apart: {orders:?}"
            );
            assert!(orders.len() <= ladder.len(), "case {case}");
            let total: f64 = orders.iter().map(|(_, quantity)| quantity).sum();
            assert!(
                total <= opening + reducible + 1e-6,
                "case {case}: {total} rests, over {opening} to open and {reducible} to close"
            );
            if settled {
                break;
            }
        }
        assert!(settled, "case {case} never settles: {orders:?} {ladder:?}");
    }
}
