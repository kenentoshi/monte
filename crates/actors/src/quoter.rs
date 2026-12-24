mod ladder;
#[cfg(test)]
mod ladder_tests;
mod levels;
pub(crate) mod reprice;
#[cfg(test)]
mod reprice_tests;

use monte_core::venue_capabilities::{AmendCapability, venue_capabilities_for_instrument};
use monte_core::{ActorId, Side};

pub use self::ladder::{LevelSpec, PullTriggers};
use self::levels::side_orders;
use self::reprice::{
    OrderPurpose, RepriceInput, RepriceKind, RepriceRoute, RepriceRouting, classify_reprice, route,
};
use crate::helpers::{
    edge_bps, order_quantity, round_down_to_tick, round_up_to_tick, side_allowed, skewed_edges,
    tradable,
};
use crate::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, ActorParams,
    OrderIntent, RestingOrder, order_event_intents, preferred_resting_order,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QuoterPriceChangeMode {
    CancelThenSubmit,
    #[default]
    CancelAndSubmit,
    SubmitThenCancel,
    Modify,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Quoter {
    params: ActorParams,
    prop_maintain: f64,
    prop_improve: f64,
    price_change_mode: QuoterPriceChangeMode,
    post_only: bool,
    num_levels: usize,
    level_spacing: Option<f64>,
    ladder: Option<Vec<LevelSpec>>,
    reprice_routing: Option<(RepriceRouting, AmendCapability)>,
}

impl Quoter {
    pub fn new(params: ActorParams, prop_maintain: f64) -> Self {
        Self::with_price_change_mode_and_post_only(
            params,
            prop_maintain,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        )
    }

    pub fn with_price_change_mode(
        params: ActorParams,
        prop_maintain: f64,
        price_change_mode: QuoterPriceChangeMode,
    ) -> Self {
        Self::with_price_change_mode_and_post_only(params, prop_maintain, price_change_mode, false)
    }

    pub fn with_price_change_mode_and_post_only(
        params: ActorParams,
        prop_maintain: f64,
        price_change_mode: QuoterPriceChangeMode,
        post_only: bool,
    ) -> Self {
        Self::with_price_change_mode_prop_improve_and_post_only(
            params,
            prop_maintain,
            0.0,
            price_change_mode,
            post_only,
        )
    }

    pub fn with_price_change_mode_prop_improve_and_post_only(
        params: ActorParams,
        prop_maintain: f64,
        prop_improve: f64,
        price_change_mode: QuoterPriceChangeMode,
        post_only: bool,
    ) -> Self {
        Self {
            params,
            prop_maintain,
            prop_improve,
            price_change_mode,
            post_only,
            num_levels: 1,
            level_spacing: None,
            ladder: None,
            reprice_routing: None,
        }
    }

    /// Quote `num_levels` orders per side, on prices that are multiples of
    /// `level_spacing` (the tick size when `None`). More than one level needs
    /// a `level_spacing` and a price change mode other than `Modify`; the
    /// strategy build checks both.
    pub fn with_levels(mut self, num_levels: usize, level_spacing: Option<f64>) -> Self {
        self.num_levels = num_levels.max(1);
        self.level_spacing = level_spacing;
        self
    }

    /// Quote the levels of `ladder`, innermost first, in place of
    /// [`Self::with_levels`]. The strategy build checks the levels, and that
    /// the price change mode is `CancelThenSubmit` or `CancelAndSubmit`.
    pub fn with_ladder(mut self, ladder: Vec<LevelSpec>) -> Self {
        self.ladder = Some(ladder);
        self
    }

    /// Choose between keeping, cancelling, and amending the resting order by
    /// which way each reprice moves it, in place of the price change mode.
    /// Without this the price change mode decides alone. It applies to a
    /// single level and to each level of a ladder; the levels of
    /// [`Self::with_levels`] are kept in step by submits and cancels, never
    /// by a modify.
    ///
    /// Nothing is amended on a venue whose adapter sends no modify.
    pub fn with_reprice_routing(mut self, routing: RepriceRouting) -> Self {
        let capabilities = venue_capabilities_for_instrument(&self.params.instrument);
        let routing = if capabilities.allows_modify(self.post_only) {
            routing
        } else {
            routing.without_amends()
        };
        self.reprice_routing = Some((routing, capabilities.amend));
        self
    }

    fn side_allowed(&self, ctx: &ActorContext, side: Side) -> bool {
        side_allowed(
            side,
            &self.params,
            ctx.mode,
            ctx.effective_position,
            ctx.global_position,
            0.0,
        )
    }

    fn price_grid(&self, ctx: &ActorContext) -> f64 {
        self.level_spacing.unwrap_or(ctx.tick_size)
    }
}

impl Actor for Quoter {
    fn id(&self) -> &ActorId {
        &self.params.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.mode.allows_only_cancels() {
            return self.cancel_all();
        }

        if ctx.fair_value_number().is_none() {
            return self.cancel_all();
        }

        let mut intents = Vec::new();
        let edges = skewed_edges(&self.params, ctx.effective_position, ctx.global_position);
        self.quote_side(ctx, Side::Buy, edges.buy_edge_bps, &mut intents);
        self.quote_side(ctx, Side::Sell, edges.sell_edge_bps, &mut intents);
        intents
    }

    fn on_signal_valid_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.fair_value.is_valid {
            Vec::new()
        } else {
            self.cancel_all()
        }
    }

    /// In `SubmitThenCancel`, an acknowledged order cancels the others on
    /// its side. Of several acknowledged together on one side, only the
    /// newest does: each would otherwise cancel the rest, newest included.
    fn on_order_events(&self, ctx: &ActorContext, events: &[&ActorOrderEvent]) -> Vec<OrderIntent> {
        let superseded_ack = |index: usize, event: &ActorOrderEvent| {
            self.num_levels == 1
                && self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel
                && event.event == ActorOrderEventKind::Accepted
                && events[index + 1..].iter().any(|later| {
                    later.event == ActorOrderEventKind::Accepted && later.side == event.side
                })
        };
        order_event_intents(
            self,
            ctx,
            events
                .iter()
                .enumerate()
                .filter(|(index, event)| !superseded_ack(*index, event))
                .map(|(_, event)| *event),
        )
    }

    fn on_order_event(&self, ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent> {
        if self.ladder.is_some() {
            return self.on_ladder_order_event(ctx, event);
        }
        if self.num_levels > 1 {
            return self.on_levels_order_event(ctx, event);
        }
        match event.event {
            // A side no longer allowed, such as at max position, goes through
            // `on_signal_update`, which cancels the acknowledged order too.
            ActorOrderEventKind::Accepted
                if self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel
                    && self.side_allowed(ctx, event.side) =>
            {
                let intents = self.cancel_other_orders_after_ack(ctx, event);
                if intents.is_empty() {
                    self.on_signal_update(ctx)
                } else {
                    intents
                }
            }
            ActorOrderEventKind::Accepted => self.on_signal_update(ctx),
            ActorOrderEventKind::CancelAccepted
                if matches!(
                    self.price_change_mode,
                    QuoterPriceChangeMode::CancelThenSubmit
                        | QuoterPriceChangeMode::SubmitThenCancel
                ) =>
            {
                self.on_signal_update(ctx)
            }
            _ => Vec::new(),
        }
    }
}

impl Quoter {
    /// Quotes one side around its fair value: the side's own valuation
    /// where the Quoter has one, else the Actor's. A side whose valuation is
    /// invalid, or that may not trade, is canceled.
    fn quote_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        edge_bps: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        let fair_value = match ctx.side_fair_value_number(side) {
            Some(fair_value) if self.side_allowed(ctx, side) => fair_value,
            _ => {
                self.cancel_side(ctx, side, intents);
                return;
            }
        };
        if let Some(ladder) = &self.ladder {
            self.sync_ladder(ctx, side, ladder, fair_value, edge_bps, intents);
            return;
        }
        let raw_price = match side {
            Side::Buy => fair_value * (1.0 - edge_bps / 10_000.0),
            Side::Sell => fair_value * (1.0 + edge_bps / 10_000.0),
        };
        if self.num_levels > 1 {
            self.sync_levels(ctx, side, raw_price, edge_bps, intents);
            return;
        }
        let price = match side {
            Side::Buy => round_down_to_tick(raw_price, self.price_grid(ctx)),
            Side::Sell => round_up_to_tick(raw_price, self.price_grid(ctx)),
        };
        if !(price > 0.0) {
            self.cancel_side(ctx, side, intents);
            return;
        }
        let quantity = tradable(
            order_quantity(
                side,
                self.params.quantity,
                ctx.mode,
                ctx.reducible_position,
                &ctx.order_rules,
            ),
            price,
            &ctx.order_rules,
        );
        self.sync_limit_side(ctx, side, price, quantity, edge_bps, intents);
    }

    fn cancel_all(&self) -> Vec<OrderIntent> {
        vec![OrderIntent::CancelAllForActor {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
        }]
    }

    fn sync_limit_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        submit_edge_bps: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if desired_quantity <= 0.0 {
            self.cancel_side(ctx, side, intents);
            return;
        }

        if self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel {
            if let Some(desired_order) =
                desired_resting_order(ctx, side, desired_price, desired_quantity)
            {
                if replacement_is_live(desired_order.status) {
                    self.cancel_stale_orders(ctx, side, desired_price, desired_quantity, intents);
                }
                return;
            }
            if has_pending_submit(ctx, side) {
                return;
            }
        }

        let resting = preferred_resting_order(&ctx.resting_orders, side);
        let Some(resting) = resting else {
            self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            return;
        };
        if resting.status == ActorOrderStatus::PendingSubmit && !ctx.can_cancel_pending_submit {
            return;
        }

        let Some(fair_value) = ctx.side_fair_value_number(side) else {
            self.cancel_side(ctx, side, intents);
            return;
        };

        let resting_edge_bps = edge_bps(side, resting.price, fair_value);
        let (cancel_outward_edge_bps, cancel_inward_edge_bps) =
            self.maintain_band_bps(submit_edge_bps);
        if resting_edge_bps < cancel_outward_edge_bps
            || (resting_edge_bps > cancel_inward_edge_bps
                && improves_quote(side, resting.price, desired_price))
            || resting.remaining_quantity > desired_quantity
        {
            self.reprice_side(
                ctx,
                side,
                resting,
                desired_price,
                desired_quantity,
                intents,
            );
        }
    }

    /// `(cancel_outward_edge_bps, cancel_inward_edge_bps)` around
    /// `submit_edge_bps`. For positive edges, the band scales with
    /// `submit_edge_bps`; for zero, near-zero float residue, or negative edges
    /// (aggressive exit skew), the band width scales with `baseline_edge_bps`
    /// so it never inverts or collapses to zero.
    pub(super) fn maintain_band_bps(&self, submit_edge_bps: f64) -> (f64, f64) {
        const ZERO_EDGE_EPSILON: f64 = 1e-9;
        if submit_edge_bps > ZERO_EDGE_EPSILON {
            (
                submit_edge_bps * (1.0 - self.prop_maintain),
                submit_edge_bps * (1.0 + self.prop_improve),
            )
        } else {
            let scale = self.params.baseline_edge_bps.abs();
            (
                submit_edge_bps - scale * self.prop_maintain,
                submit_edge_bps + scale * self.prop_improve,
            )
        }
    }

    /// Cancels every cancelable order on `side`. A side can hold more than
    /// one order even with a single level, such as a replacement and the
    /// order it replaces.
    fn cancel_side(&self, ctx: &ActorContext, side: Side, intents: &mut Vec<OrderIntent>) {
        self.cancel_orders(ctx, side_orders(ctx, side), intents);
    }

    fn cancel_orders<'a>(
        &self,
        ctx: &ActorContext,
        orders: impl Iterator<Item = &'a RestingOrder>,
        intents: &mut Vec<OrderIntent>,
    ) {
        for order in orders {
            if cancelable_resting_status(order.status, ctx.can_cancel_pending_submit) {
                intents.push(OrderIntent::CancelOrder {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    internal_order_id: order.internal_order_id.clone(),
                });
            }
        }
    }

    fn reprice_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        resting: &RestingOrder,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if !(self.post_only && post_only_price_crosses_book(ctx, side, desired_price))
            && same_grid_value(resting.price, desired_price)
            && same_grid_value(resting.remaining_quantity, desired_quantity)
        {
            return;
        }
        // A new order cannot go out, and the old one is at a price the
        // strategy has moved away from, so it goes.
        if ctx.submits_muted_on(side) {
            self.cancel_side(ctx, side, intents);
            return;
        }
        if let Some((routing, capability)) = &self.reprice_routing {
            self.reprice_routed(
                ctx,
                resting,
                desired_price,
                desired_quantity,
                routing,
                capability,
                intents,
            );
            return;
        }
        match self.price_change_mode {
            QuoterPriceChangeMode::CancelThenSubmit => {
                intents.push(OrderIntent::Cancel {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side,
                });
            }
            QuoterPriceChangeMode::CancelAndSubmit => {
                intents.push(OrderIntent::Cancel {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side,
                });
                self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            }
            QuoterPriceChangeMode::SubmitThenCancel => {
                if self.post_only && post_only_price_crosses_book(ctx, side, desired_price) {
                    intents.push(OrderIntent::Cancel {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                    });
                } else {
                    self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
                }
            }
            QuoterPriceChangeMode::Modify => {
                if self.post_only && post_only_price_crosses_book(ctx, side, desired_price) {
                    intents.push(OrderIntent::Cancel {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                    });
                } else {
                    intents.push(OrderIntent::ModifyLimit {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                        price: desired_price,
                        quantity: desired_quantity,
                    });
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reprice_routed(
        &self,
        ctx: &ActorContext,
        resting: &RestingOrder,
        desired_price: f64,
        desired_quantity: f64,
        routing: &RepriceRouting,
        capability: &AmendCapability,
        intents: &mut Vec<OrderIntent>,
    ) {
        let side = resting.side;
        let (kind, reprice_route) = self.reprice_route(
            ctx,
            resting,
            desired_price,
            desired_quantity,
            routing,
            capability,
        );
        match reprice_route {
            RepriceRoute::Keep => {}
            RepriceRoute::CancelThenHold => self.cancel_side(ctx, side, intents),
            RepriceRoute::Amend => {
                self.amend_order(resting, kind, desired_price, desired_quantity, intents);
            }
        }
    }

    /// Which way the new quote moves `resting`, and what to do about it. A
    /// post-only order is never amended to a price that crosses the book.
    fn reprice_route(
        &self,
        ctx: &ActorContext,
        resting: &RestingOrder,
        desired_price: f64,
        desired_quantity: f64,
        routing: &RepriceRouting,
        capability: &AmendCapability,
    ) -> (RepriceKind, RepriceRoute) {
        let side = resting.side;
        let reduces_position = match side {
            Side::Buy => ctx.effective_position < 0.0,
            Side::Sell => ctx.effective_position > 0.0,
        };
        let input = RepriceInput {
            side,
            old_px: resting.price,
            new_px: desired_price,
            old_rem: resting.remaining_quantity,
            new_rem: desired_quantity,
            tick: ctx.tick_size,
            purpose: if reduces_position {
                OrderPurpose::Closing
            } else {
                OrderPurpose::Opening
            },
            retreat_cooling: false,
        };
        // The new order of a modify starts with no fills of its own, though
        // the order at the venue may have some from before.
        let filled = if resting.parent_internal_order_id.is_some() {
            f64::NAN
        } else {
            resting.filled_quantity
        };
        let kind = classify_reprice(&input);
        let reprice_route = match route(kind, &input, routing, capability, filled) {
            RepriceRoute::Amend
                if self.post_only && post_only_price_crosses_book(ctx, side, desired_price) =>
            {
                RepriceRoute::CancelThenHold
            }
            other => other,
        };
        (kind, reprice_route)
    }

    fn amend_order(
        &self,
        resting: &RestingOrder,
        kind: RepriceKind,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        // Only an order the venue has acknowledged can be amended by its ID;
        // the next cycle looks again.
        if resting.status != ActorOrderStatus::Resting {
            return;
        }
        intents.push(OrderIntent::ModifyOrder {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
            internal_order_id: resting.internal_order_id.clone(),
            // A smaller quantity keeps its place only at the exact price.
            price: if kind == RepriceKind::SizeDown {
                resting.price
            } else {
                desired_price
            },
            quantity: desired_quantity,
            post_only: self.post_only,
        });
    }

    fn cancel_stale_orders(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        for order in ctx.resting_orders.iter().filter(|order| {
            order.side == side
                && !same_quote(order, desired_price, desired_quantity)
                && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
        }) {
            intents.push(OrderIntent::CancelOrder {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                internal_order_id: order.internal_order_id.clone(),
            });
        }
    }

    fn cancel_other_orders_after_ack(
        &self,
        ctx: &ActorContext,
        event: &ActorOrderEvent,
    ) -> Vec<OrderIntent> {
        ctx.resting_orders
            .iter()
            .filter(|order| {
                order.side == event.side
                    && order.internal_order_id != event.internal_order_id
                    && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
            })
            .map(|order| OrderIntent::CancelOrder {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                internal_order_id: order.internal_order_id.clone(),
            })
            .collect()
    }

    fn submit_limit_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        price: f64,
        quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if self.post_only && post_only_price_crosses_book(ctx, side, price) {
            return;
        }
        intents.push(OrderIntent::SubmitLimit {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
            side,
            price,
            quantity,
            post_only: self.post_only,
        });
    }
}

fn post_only_price_crosses_book(ctx: &ActorContext, side: Side, price: f64) -> bool {
    match side {
        Side::Buy => ctx
            .book
            .best_ask()
            .map(|level| price >= level.price)
            .unwrap_or(false),
        Side::Sell => ctx
            .book
            .best_bid()
            .map(|level| price <= level.price)
            .unwrap_or(false),
    }
}

fn desired_resting_order<'c>(
    ctx: &'c ActorContext<'_>,
    side: Side,
    desired_price: f64,
    desired_quantity: f64,
) -> Option<&'c RestingOrder> {
    ctx.resting_orders.iter().find(|order| {
        order.side == side
            && same_quote(order, desired_price, desired_quantity)
            && active_replacement_status(order.status)
    })
}

// Absolute tolerances can swallow an entire tick on small-price instruments.
fn same_grid_value(a: f64, b: f64) -> bool {
    (a - b).abs() <= 4.0 * f64::EPSILON * a.abs().max(b.abs())
}

fn same_quote(order: &RestingOrder, desired_price: f64, desired_quantity: f64) -> bool {
    nearly_equal(order.price, desired_price)
        && nearly_equal(order.remaining_quantity, desired_quantity)
}

fn nearly_equal(left: f64, right: f64) -> bool {
    (left - right).abs() <= 1e-9
}

fn has_pending_submit(ctx: &ActorContext, side: Side) -> bool {
    ctx.resting_orders
        .iter()
        .any(|order| order.side == side && order.status == ActorOrderStatus::PendingSubmit)
}

fn active_replacement_status(status: ActorOrderStatus) -> bool {
    matches!(
        status,
        ActorOrderStatus::PendingSubmit | ActorOrderStatus::Resting
    )
}

fn replacement_is_live(status: ActorOrderStatus) -> bool {
    status == ActorOrderStatus::Resting
}

fn cancelable_resting_status(status: ActorOrderStatus, can_cancel_pending_submit: bool) -> bool {
    match status {
        ActorOrderStatus::PendingSubmit => can_cancel_pending_submit,
        ActorOrderStatus::Resting => true,
        ActorOrderStatus::PendingCancel
        | ActorOrderStatus::Filled
        | ActorOrderStatus::Canceled
        | ActorOrderStatus::Rejected
        | ActorOrderStatus::Expired => false,
    }
}

fn improves_quote(side: Side, resting_price: f64, desired_price: f64) -> bool {
    match side {
        Side::Buy => desired_price > resting_price,
        Side::Sell => desired_price < resting_price,
    }
}
