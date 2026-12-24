//! Which way a new quote moves from the resting order, and whether the order
//! may be changed in place to follow it.
//!
//! [`classify_reprice`] is the one place that decides the direction of a
//! reprice. A retreat, which moves away from the market, is always
//! [`RepriceRoute::CancelThenHold`]: until a modify applies, the old order
//! stays on the book at the price the strategy wants to leave, and it can be
//! refused. No setting changes that.

use monte_core::Side;
use monte_core::queue_position::QueueOnAmend;
use monte_core::venue_capabilities::{AmendCapability, AmendQuantity};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepriceKind {
    /// A lower buy or a higher sell by more than half a tick, whatever the
    /// quantity does. A price or tick that cannot be read counts as one.
    Retreat,
    /// The same price, to within half a tick, for less.
    SizeDown,
    /// The same price, to within half a tick, for more.
    SizeUp,
    /// A higher buy or a lower sell by more than half a tick.
    ChaseIn,
    Unchanged,
}

/// What the order does to the position when it fills.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderPurpose {
    Opening,
    /// It reduces the position, so one larger than asked for could reverse it.
    Closing,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RepriceInput {
    pub side: Side,
    pub old_px: f64,
    pub new_px: f64,
    /// What the resting order has left.
    pub old_rem: f64,
    /// What should rest instead.
    pub new_rem: f64,
    pub tick: f64,
    pub purpose: OrderPurpose,
    /// The strategy is holding back after a retreat, so it does not chase.
    pub retreat_cooling: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepriceRoute {
    /// Leave the order as it is.
    Keep,
    /// Cancel the order, and submit nothing in its place in the same cycle.
    CancelThenHold,
    /// Change the order in place.
    Amend,
}

/// What to do with a smaller quantity at the same price.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SizeDownRoute {
    #[default]
    Keep,
    CancelThenHold,
    /// Amend where that keeps the queue position, else keep the order.
    AmendIfKeepsQueue,
}

/// What to do with a price nearer the market.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChaseInRoute {
    #[default]
    CancelThenHold,
    /// Amend. Set it only for a venue whose amends have been verified and are
    /// working.
    AmendAllowlisted,
}

/// The settings [`route`] takes. A retreat has none: it is not configurable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepriceRouting {
    pub size_down: SizeDownRoute,
    pub chase_in: ChaseInRoute,
}

impl RepriceRouting {
    /// The same settings with every amend taken out, for a venue whose
    /// adapter sends none.
    pub(super) fn without_amends(self) -> Self {
        Self {
            size_down: match self.size_down {
                SizeDownRoute::AmendIfKeepsQueue => SizeDownRoute::Keep,
                other => other,
            },
            chase_in: ChaseInRoute::CancelThenHold,
        }
    }
}

fn readable(value: f64) -> bool {
    value.is_finite() && value > 0.0
}

/// How the new quote differs from the resting order. Only the prices and the
/// tick decide whether it is a retreat.
pub fn classify_reprice(input: &RepriceInput) -> RepriceKind {
    if !(readable(input.old_px) && readable(input.new_px) && readable(input.tick)) {
        return RepriceKind::Retreat;
    }
    let (outward, inward) = match input.side {
        Side::Buy => (input.old_px - input.new_px, input.new_px - input.old_px),
        Side::Sell => (input.new_px - input.old_px, input.old_px - input.new_px),
    };
    let half_tick = 0.5 * input.tick;
    if outward > half_tick {
        RepriceKind::Retreat
    } else if inward > half_tick {
        RepriceKind::ChaseIn
    } else if input.new_rem == input.old_rem {
        RepriceKind::Unchanged
    } else if input.new_rem > input.old_rem {
        RepriceKind::SizeUp
    } else {
        // Smaller, or not a number, which `route` cancels.
        RepriceKind::SizeDown
    }
}

/// What to do about a reprice of `kind`.
///
/// `filled` is what the order at the venue has filled so far; pass
/// `f64::NAN` when that is not known, and the order is treated as partially
/// filled. `input.purpose` and `input.retreat_cooling` only ever make the
/// result more cautious.
pub fn route(
    kind: RepriceKind,
    input: &RepriceInput,
    routing: &RepriceRouting,
    capability: &AmendCapability,
    filled: f64,
) -> RepriceRoute {
    match kind {
        RepriceKind::Retreat => RepriceRoute::CancelThenHold,
        RepriceKind::Unchanged | RepriceKind::SizeUp => RepriceRoute::Keep,
        // Nothing that can rest was asked for.
        RepriceKind::SizeDown | RepriceKind::ChaseIn if !readable(input.new_rem) => {
            RepriceRoute::CancelThenHold
        }
        RepriceKind::SizeDown => match routing.size_down {
            SizeDownRoute::CancelThenHold => RepriceRoute::CancelThenHold,
            SizeDownRoute::AmendIfKeepsQueue
                if capability.size_down == QueueOnAmend::KeepsQueue
                    && fills_allow_amend(capability, filled) =>
            {
                RepriceRoute::Amend
            }
            // The order would stay larger than the position it closes.
            _ if input.purpose == OrderPurpose::Closing => RepriceRoute::CancelThenHold,
            SizeDownRoute::Keep | SizeDownRoute::AmendIfKeepsQueue => RepriceRoute::Keep,
        },
        RepriceKind::ChaseIn => match routing.chase_in {
            ChaseInRoute::AmendAllowlisted
                if !input.retreat_cooling && fills_allow_amend(capability, filled) =>
            {
                RepriceRoute::Amend
            }
            ChaseInRoute::AmendAllowlisted | ChaseInRoute::CancelThenHold => {
                RepriceRoute::CancelThenHold
            }
        },
    }
}

/// Whether an order that has filled `filled` can be amended. What a modify's
/// quantity counts only matters once something has filled.
fn fills_allow_amend(capability: &AmendCapability, filled: f64) -> bool {
    filled == 0.0
        || (capability.partial_fill_amend && capability.quantity != AmendQuantity::Unknown)
}
