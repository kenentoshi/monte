//! A ladder of levels that each have their own offset, size, maintain band,
//! and, where given, valuation.
//!
//! Every cycle the levels are placed from the inside out. A level keeps an
//! order that is inside its band and no larger than its size, and otherwise
//! wants one at its own price. Either way it has to be at least a tick outside
//! the last level placed; a level that is not rests nothing this cycle.
//!
//! An order carries no level, so a level may keep any order that suits it,
//! even one smaller than it asks for, and an order may serve another level
//! after a move. Of the ways to place the levels, the one that keeps the most
//! orders is taken, for their places in the queue; then the one that rests the
//! most levels; then the one whose orders are nearest the prices their levels
//! submit at. So a level that filled is sent again at its own price, rather
//! than taking the order of the level outside it. The orders that leaves
//! resting can all be kept next cycle, so a ladder never replaces what it just
//! sent.
//!
//! A retreat is canceled and nothing goes out in its place until the cancel is
//! confirmed, in every price change mode.
//!
//! While a level's own valuation is invalid the level opens nothing. On the
//! side that reduces the position it still rests what the levels inside it
//! leave to close, priced off the Quoter's own valuation, so losing one
//! signal never takes away a way out.

use monte_core::{Side, SignalId};

use super::levels::side_orders;
use super::reprice::{OrderPurpose, RepriceInput, RepriceKind, RepriceRoute, classify_reprice};
use super::{QuoterPriceChangeMode, active_replacement_status};
use crate::helpers::{edge_bps, round_down_to_tick, round_up_to_tick};
use crate::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, OrderIntent,
    Quoter, RestingOrder, StrategyMode,
};

/// One level of a Quoter's ladder.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelSpec {
    /// Edge on top of the side's edge; increasing from the inside out.
    pub offset_bps: f64,
    /// The level's size, as a multiple of the Quoter's quantity.
    pub qty_mult: f64,
    /// Edge the level's order may lose before it is repriced wider; never
    /// more than the level inside it.
    pub retreat_bps: f64,
    /// Extra edge the level's order may have before it is repriced tighter.
    pub improve_bps: f64,
    /// Recorded for what pulls levels together; the Quoter does not act on it.
    pub pull_on: PullTriggers,
    /// Prices the level instead of the Quoter's own valuation.
    pub valuation: Option<SignalId>,
}

/// The events a level is to be pulled on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PullTriggers {
    /// A level inside this one filled.
    pub inner_filled: bool,
    /// This level filled.
    pub self_fill: bool,
    /// The market regime changed.
    pub regime: bool,
}

/// Where one level wants its order this cycle, before the levels inside it
/// are taken into account.
struct Target {
    fair_value: f64,
    submit_edge_bps: f64,
    retreat_bps: f64,
    improve_bps: f64,
    price: f64,
    quantity: f64,
    /// The level may only rest what reduces the position.
    closing_only: bool,
}

/// An order for one level, in place of `replaces` where that is set.
struct Quote<'o> {
    price: f64,
    quantity: f64,
    replaces: Option<&'o RestingOrder>,
}

/// A way to place the levels so far, as its last level placed and the step
/// before it.
#[derive(Clone, Copy)]
struct Step {
    before: Option<usize>,
    /// `None` where nothing is placed yet.
    placed: Option<Placed>,
    price: f64,
    /// What the levels placed so far can take off the position.
    allocated: f64,
    kept: usize,
    levels: usize,
    /// How far the orders kept are from the edges their levels submit at.
    distance_bps: f64,
}

#[derive(Clone, Copy)]
enum Placed {
    /// An order, as an index into the live ones.
    Kept(usize),
    /// A quantity to send at the step's price.
    Sent(f64),
}

impl Quoter {
    pub(super) fn sync_ladder(
        &self,
        ctx: &ActorContext,
        side: Side,
        ladder: &[LevelSpec],
        fair_value: f64,
        side_edge_bps: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        let targets = self.ladder_targets(ctx, side, ladder, fair_value, side_edge_bps);
        let mut live: Vec<&RestingOrder> = side_orders(ctx, side)
            .filter(|order| active_replacement_status(order.status))
            .collect();
        live.sort_by(|left, right| match side {
            Side::Buy => right.price.total_cmp(&left.price),
            Side::Sell => left.price.total_cmp(&right.price),
        });
        let (mut quotes, leftover) = place_levels(ctx, side, &live, &targets);

        // An order no level kept moves to a level that has none, so that the
        // direction it moves in decides how, or goes.
        let mut leftover = leftover.into_iter();
        for quote in quotes.iter_mut().filter(|quote| quote.replaces.is_none()) {
            quote.replaces = leftover.next();
        }
        let first = intents.len();
        self.cancel_orders(ctx, leftover, intents);
        let muted = ctx.submits_muted_on(side);
        quotes.retain(|quote| match quote.replaces {
            Some(order) => self.replace_level(ctx, order, quote, muted, intents),
            None => true,
        });

        // A submit that cannot be canceled yet, or an order still on its way
        // out, may be for a level that is about to be submitted again.
        let in_flight = side_orders(ctx, side).any(|order| match order.status {
            ActorOrderStatus::PendingSubmit => !ctx.can_cancel_pending_submit,
            ActorOrderStatus::PendingCancel => true,
            _ => false,
        });
        let waiting = self.price_change_mode == QuoterPriceChangeMode::CancelThenSubmit
            && intents[first..]
                .iter()
                .any(|intent| matches!(intent, OrderIntent::CancelOrder { .. }));
        if muted || in_flight || waiting {
            return;
        }
        for quote in &quotes {
            self.submit_limit_side(ctx, side, quote.price, quote.quantity, intents);
        }
    }

    pub(super) fn on_ladder_order_event(
        &self,
        ctx: &ActorContext,
        event: &ActorOrderEvent,
    ) -> Vec<OrderIntent> {
        match event.event {
            ActorOrderEventKind::Accepted | ActorOrderEventKind::CancelAccepted => {
                self.on_signal_update(ctx)
            }
            _ => Vec::new(),
        }
    }

    /// Each level's own price and size; `None` for a level that rests nothing
    /// whatever the others do.
    fn ladder_targets(
        &self,
        ctx: &ActorContext,
        side: Side,
        ladder: &[LevelSpec],
        fair_value: f64,
        side_edge_bps: f64,
    ) -> Vec<Option<Target>> {
        let reduces_position = reducible_quantity(ctx, side) > 0.0;
        ladder
            .iter()
            .enumerate()
            .map(|(level, spec)| {
                let own_fair_value = match spec.valuation {
                    None => Some(fair_value),
                    Some(_) => ctx.level_fair_value_number(level),
                };
                let closing_only =
                    own_fair_value.is_none() || ctx.mode == StrategyMode::ReducePosition;
                if closing_only && !reduces_position {
                    return None;
                }
                let fair_value = own_fair_value.unwrap_or(fair_value);
                let submit_edge_bps = side_edge_bps + spec.offset_bps;
                let price = match side {
                    Side::Buy => round_down_to_tick(
                        fair_value * (1.0 - submit_edge_bps / 10_000.0),
                        ctx.tick_size,
                    ),
                    Side::Sell => round_up_to_tick(
                        fair_value * (1.0 + submit_edge_bps / 10_000.0),
                        ctx.tick_size,
                    ),
                };
                (price > 0.0).then(|| Target {
                    fair_value,
                    submit_edge_bps,
                    retreat_bps: spec.retreat_bps,
                    improve_bps: spec.improve_bps,
                    price,
                    quantity: ctx
                        .order_rules
                        .on_grid(self.params.quantity * spec.qty_mult),
                    closing_only,
                })
            })
            .collect()
    }

    /// Moves `order` towards `quote`, and returns whether the quote is to be
    /// submitted this cycle.
    fn replace_level(
        &self,
        ctx: &ActorContext,
        order: &RestingOrder,
        quote: &Quote,
        muted: bool,
        intents: &mut Vec<OrderIntent>,
    ) -> bool {
        let (kind, reprice_route) = match &self.reprice_routing {
            Some((routing, capability)) => {
                self.reprice_route(ctx, order, quote.price, quote.quantity, routing, capability)
            }
            None => {
                let kind = classify_reprice(&RepriceInput {
                    side: order.side,
                    old_px: order.price,
                    new_px: quote.price,
                    old_rem: order.remaining_quantity,
                    new_rem: quote.quantity,
                    tick: ctx.tick_size,
                    purpose: OrderPurpose::Opening,
                    retreat_cooling: false,
                });
                match kind {
                    RepriceKind::Unchanged | RepriceKind::SizeUp => (kind, RepriceRoute::Keep),
                    RepriceKind::Retreat => (kind, RepriceRoute::CancelThenHold),
                    // The price change mode decides when the new order goes.
                    RepriceKind::SizeDown | RepriceKind::ChaseIn => {
                        self.cancel_orders(ctx, std::iter::once(order), intents);
                        return true;
                    }
                }
            }
        };
        match reprice_route {
            RepriceRoute::Keep => {}
            RepriceRoute::Amend if !muted => {
                self.amend_order(order, kind, quote.price, quote.quantity, intents);
            }
            RepriceRoute::Amend | RepriceRoute::CancelThenHold => {
                self.cancel_orders(ctx, std::iter::once(order), intents);
            }
        }
        false
    }
}

/// How much of the position an order on `side` can close; 0 on the side that
/// grows it.
fn reducible_quantity(ctx: &ActorContext, side: Side) -> f64 {
    match side {
        Side::Buy => (-ctx.reducible_position).max(0.0),
        Side::Sell => ctx.reducible_position.max(0.0),
    }
}

/// Whether an order with `remaining` left is no larger than `quantity`.
fn fits(remaining: f64, quantity: f64) -> bool {
    remaining <= quantity * (1.0 + 1e-9)
}

/// Whether `price` is at least a tick further from the market than `inner`.
fn outside_by_a_tick(side: Side, inner: f64, price: f64, tick: f64) -> bool {
    let outward = match side {
        Side::Buy => inner - price,
        Side::Sell => price - inner,
    };
    // Prices are whole ticks, so half a tick separates none from one.
    outward > 0.5 * tick
}

impl Target {
    /// The most the level may rest once the levels inside it have taken
    /// `allocated` off the position; `None` for nothing.
    fn quantity_after(&self, ctx: &ActorContext, reducible: f64, allocated: f64) -> Option<f64> {
        if !self.closing_only {
            return (self.quantity > 0.0).then_some(self.quantity);
        }
        let left = reducible - allocated;
        // What float residue leaves of the position is not a quantity.
        let quantity = if left <= reducible * 1e-12 {
            0.0
        } else {
            ctx.order_rules.on_grid(self.quantity.min(left))
        };
        (quantity > 0.0).then_some(quantity)
    }

    /// How far `order` is from the edge the level submits at, in bps, while
    /// the level may keep it at its price: its edge is inside the band, or it
    /// rests where a new order would.
    fn keeps(&self, side: Side, order: &RestingOrder, tick: f64) -> Option<f64> {
        let past_submit_bps = edge_bps(side, order.price, self.fair_value) - self.submit_edge_bps;
        let kind = classify_reprice(&RepriceInput {
            side,
            old_px: order.price,
            new_px: self.price,
            old_rem: order.remaining_quantity,
            new_rem: self.quantity,
            tick,
            purpose: OrderPurpose::Opening,
            retreat_cooling: false,
        });
        let kept = match kind {
            RepriceKind::Retreat => past_submit_bps >= -self.retreat_bps,
            RepriceKind::ChaseIn => past_submit_bps <= self.improve_bps,
            RepriceKind::Unchanged | RepriceKind::SizeUp | RepriceKind::SizeDown => true,
        };
        (kept && past_submit_bps.is_finite()).then_some(past_submit_bps.abs())
    }
}

/// Places the levels from the inside out: the quotes for those that need an
/// order, and the live orders none of them kept, both innermost first.
fn place_levels<'o>(
    ctx: &ActorContext,
    side: Side,
    live: &[&'o RestingOrder],
    targets: &[Option<Target>],
) -> (Vec<Quote<'o>>, Vec<&'o RestingOrder>) {
    let reducible = reducible_quantity(ctx, side);
    let mut steps = vec![Step {
        before: None,
        placed: None,
        price: f64::NAN,
        allocated: 0.0,
        kept: 0,
        levels: 0,
        distance_bps: 0.0,
    }];
    // The best way to place the levels so far for each price the last of them
    // can end up at, which is what decides where the rest may go.
    let mut ways = vec![0];
    for target in targets.iter().flatten() {
        let mut next = Vec::new();
        for way in ways {
            let last = steps[way];
            let mut placed_any = false;
            if let Some(quantity) = target.quantity_after(ctx, reducible, last.allocated) {
                let steps_out = |price: f64| {
                    last.placed.is_none()
                        || outside_by_a_tick(side, last.price, price, ctx.tick_size)
                };
                for (index, order) in live.iter().enumerate() {
                    if steps_out(order.price)
                        && fits(order.remaining_quantity, quantity)
                        && let Some(distance_bps) = target.keeps(side, order, ctx.tick_size)
                    {
                        let kept = Step {
                            before: Some(way),
                            placed: Some(Placed::Kept(index)),
                            price: order.price,
                            // What it has filled is already out of the position.
                            allocated: last.allocated + order.remaining_quantity,
                            kept: last.kept + 1,
                            levels: last.levels + 1,
                            distance_bps: last.distance_bps + distance_bps,
                        };
                        offer(kept, &mut next, &mut steps);
                        placed_any = true;
                    }
                }
                if steps_out(target.price) && ctx.order_rules.meets_minimum(quantity, target.price)
                {
                    let sent = Step {
                        before: Some(way),
                        placed: Some(Placed::Sent(quantity)),
                        price: target.price,
                        allocated: last.allocated + quantity,
                        levels: last.levels + 1,
                        ..last
                    };
                    offer(sent, &mut next, &mut steps);
                    placed_any = true;
                }
            }
            // Only a level with nowhere to go is passed over.
            if !placed_any {
                offer(last, &mut next, &mut steps);
            }
        }
        ways = next;
    }

    let mut way = ways.into_iter().reduce(|best, way| {
        if steps[way].beats(&steps[best]) {
            way
        } else {
            best
        }
    });
    let mut quotes = Vec::new();
    let mut released = vec![true; live.len()];
    while let Some(index) = way {
        let step = &steps[index];
        match step.placed {
            Some(Placed::Kept(order)) => released[order] = false,
            Some(Placed::Sent(quantity)) => quotes.push(Quote {
                price: step.price,
                quantity,
                replaces: None,
            }),
            None => {}
        }
        way = step.before;
    }
    quotes.reverse();
    let leftover = live
        .iter()
        .zip(released)
        .filter(|(_, released)| *released)
        .map(|(order, _)| *order)
        .collect();
    (quotes, leftover)
}

impl Step {
    fn beats(&self, other: &Step) -> bool {
        (other.kept, other.levels)
            .cmp(&(self.kept, self.levels))
            .then(self.distance_bps.total_cmp(&other.distance_bps))
            .is_lt()
    }
}

/// Adds `step` to `ways` unless one that ends at its price is at least as good.
fn offer(step: Step, ways: &mut Vec<usize>, steps: &mut Vec<Step>) {
    let same_price = ways.iter().position(|way| steps[*way].price == step.price);
    match same_price {
        Some(position) if !step.beats(&steps[ways[position]]) => return,
        Some(position) => ways[position] = steps.len(),
        None => ways.push(steps.len()),
    }
    steps.push(step);
}
