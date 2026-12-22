//! What an `order` action says of its whole batch, its `grouping`: that its
//! orders stand alone, or the priority fee rate they all pay.
//!
//! [Priority fees](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/priority-fees)
//! are charged from the account's undelegated staking balance, in HYPE: an IOC
//! pays on what it fills, a post-only order on what it rests, as it is placed
//! and whether or not it fills. No fill message reports them: they are not in
//! a fill's `fee`, and a node writes an IOC's as `priorityGas` in its own
//! `user_fills` file. A `priorityGas` in a fill here would be ignored, as any
//! field this adapter does not read.

use crate::hyperliquid::MarketKind;
use crate::hyperliquid::wire::Wire;
use monte_execution::{RejectReason, SubmitOrderRequest};
use std::num::NonZeroU64;

/// The highest rate the venue takes: all of the notional.
const MAX_PRIORITY_FEE_RATE: u64 = 100_000_000;

/// An `order` action's `grouping`. Orders of different groupings cannot share
/// an action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Grouping {
    /// `"na"`: no priority fee.
    Na,
    /// `{"p": rate}`: every order pays this fraction of its notional, in units
    /// of 1e-8.
    Priority(NonZeroU64),
}

impl Grouping {
    /// The grouping `request`, sent as `tif` on a market of `kind`, needs, or
    /// why the venue would not take its priority fee.
    pub(super) fn of(
        request: &SubmitOrderRequest,
        kind: MarketKind,
        tif: &str,
    ) -> Result<Self, RejectReason> {
        let Some(rate) = request.priority_fee() else {
            return Ok(Self::Na);
        };
        let refused = |why: &str| {
            Err(RejectReason::InvalidOrder(format!(
                "a Hyperliquid order with priority_fee_rate {rate} {why}"
            )))
        };
        if rate.get() > MAX_PRIORITY_FEE_RATE {
            return refused("is over the maximum of 100000000, 100%");
        }
        match kind {
            MarketKind::Perp | MarketKind::Spot => {}
            MarketKind::Outcome => return refused("cannot be on a HIP-4 outcome"),
        }
        match (tif, request.reduce_only) {
            ("Ioc", _) | ("Alo", false) => Ok(Self::Priority(rate)),
            ("Alo", true) => refused("cannot be both post-only and reduce_only"),
            _ => refused("must be an IOC or post-only"),
        }
    }

    pub(super) fn wire(self) -> Wire {
        match self {
            Self::Na => Wire::StaticStr("na"),
            Self::Priority(rate) => Wire::Map(vec![("p", Wire::UInt(rate.get()))]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};

    /// Every kind of market, time in force, `reduce_only` and rate: the venue
    /// takes a priority fee of up to 100% on an IOC, or on a post-only order
    /// that is not reduce-only, and on no HIP-4 outcome.
    #[test]
    fn a_priority_fee_follows_the_venues_rules() {
        let kinds = [MarketKind::Perp, MarketKind::Spot, MarketKind::Outcome];
        for kind in kinds {
            for tif in ["Alo", "Gtc", "Ioc"] {
                for reduce_only in [false, true] {
                    let grouping = |priority_fee_rate| {
                        let request = SubmitOrderRequest {
                            timestamp: 1,
                            internal_order_id: InternalOrderId::from("order"),
                            actor_id: ActorId::from("Quoter:q"),
                            instrument: InstrumentId::from("HYPERLIQUID.BTCUSDCP"),
                            side: Side::Buy,
                            order_type: OrderType::Limit,
                            time_in_force: TimeInForce::Gtc,
                            price: 1.0,
                            quantity: 1.0,
                            post_only: tif == "Alo",
                            reference_price: None,
                            reduce_only,
                            priority_fee_rate,
                        };
                        Grouping::of(&request, kind, tif)
                    };
                    let case = format!("{kind:?} {tif} reduce_only={reduce_only}");
                    for none in [None, Some(0)] {
                        assert_eq!(grouping(none), Ok(Grouping::Na), "{case}");
                    }
                    let refusal = match (kind, tif, reduce_only) {
                        (MarketKind::Outcome, _, _) => Some("cannot be on a HIP-4 outcome"),
                        (_, "Gtc", _) => Some("must be an IOC or post-only"),
                        (_, "Alo", true) => Some("cannot be both post-only and reduce_only"),
                        _ => None,
                    };
                    for rate in [1, 80_000, MAX_PRIORITY_FEE_RATE] {
                        let want = refusal.map_or(
                            Ok(Grouping::Priority(NonZeroU64::new(rate).unwrap())),
                            |why| {
                                Err(RejectReason::InvalidOrder(format!(
                                    "a Hyperliquid order with priority_fee_rate {rate} {why}"
                                )))
                            },
                        );
                        assert_eq!(grouping(Some(rate)), want, "{case} {rate}");
                    }
                    for rate in [MAX_PRIORITY_FEE_RATE + 1, u64::MAX] {
                        let refused = grouping(Some(rate)).unwrap_err();
                        assert!(
                            matches!(&refused, RejectReason::InvalidOrder(text)
                                if text.contains("over the maximum")),
                            "{case} {rate}: {refused:?}"
                        );
                    }
                }
            }
        }
    }
}
