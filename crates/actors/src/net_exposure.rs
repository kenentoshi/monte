//! What an Actor sees of the net exposure of a strategy that hedges one
//! instrument on another. The ledger behind it is `monte_strategy`'s
//! `NetExposure`.

use monte_core::Timestamp;

/// Quantity that can still fill, per side; neither is negative.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SidedQty {
    pub buy: f64,
    pub sell: f64,
}

/// Why a leg's position is not known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnknownWhy {
    /// The venue has not answered a hedge order in time.
    HedgeAckTimeout,
    /// An order may or may not have reached the venue.
    SendOutcomeUnknown,
    /// The private stream that reports fills is down.
    PrivateStreamDown,
    /// The net exposure stayed unhedged for too long.
    HedgeStalled,
    /// The venue's position is not the one the fills add up to.
    PositionDiffers,
}

/// How far a leg's position can be trusted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExposureQuality {
    Confirmed,
    Unknown {
        since: Timestamp,
        why: UnknownWhy,
    },
    /// The fills do not add up, which only an operator can resolve.
    Mismatch,
}

/// The lowest and highest a position can be.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PositionRange {
    pub lo: f64,
    pub hi: f64,
}

impl PositionRange {
    pub fn exactly(position: f64) -> Self {
        Self {
            lo: position,
            hi: position,
        }
    }

    /// The part of the position that is there wherever in the range it is: 0
    /// when the range reaches 0, else the end nearer 0.
    pub fn certain(&self) -> f64 {
        if self.lo > 0.0 {
            self.lo
        } else if self.hi < 0.0 {
            self.hi
        } else {
            0.0
        }
    }
}

/// Both legs of a hedged strategy at one moment, in the base currency they
/// share.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NetExposureSnapshot {
    pub primary_pos: f64,
    pub hedge_pos: f64,
    /// Every primary order that can still fill, including one whose cancel
    /// the venue has not confirmed.
    pub primary_working: SidedQty,
    /// The same for the hedge's orders that may rest.
    pub passive_hedge_working_qty: SidedQty,
    /// The hedge's IOC orders the venue has not ended.
    pub ioc_hedge_inflight_qty: SidedQty,
    pub primary_quality: ExposureQuality,
    pub hedge_quality: ExposureQuality,
    /// Where each leg's position can be: exactly `primary_pos` and
    /// `hedge_pos` while the leg is `Confirmed`.
    pub primary_range: PositionRange,
    pub hedge_range: PositionRange,
    /// A position nearer 0 than this is 0. Positions are running sums of
    /// fills in floating point, so legs that offset each other exactly leave
    /// a residue, whose sign means nothing.
    pub flat_tolerance: f64,
}

impl NetExposureSnapshot {
    /// The two legs' positions, summed. Orders still working count for
    /// nothing, and neither does how far the positions can be trusted.
    pub fn confirmed_net_delta(&self) -> f64 {
        self.primary_pos + self.hedge_pos
    }

    /// The largest the net exposure can get if any of the working orders
    /// fill.
    pub fn worst_abs(&self) -> f64 {
        let net = self.confirmed_net_delta();
        let working = |side: fn(&SidedQty) -> f64| {
            side(&self.primary_working)
                + side(&self.passive_hedge_working_qty)
                + side(&self.ioc_hedge_inflight_qty)
        };
        (net + working(|quantity| quantity.buy))
            .abs()
            .max((net - working(|quantity| quantity.sell)).abs())
    }

    /// Where the net exposure can be.
    pub fn net_range(&self) -> PositionRange {
        PositionRange {
            lo: self.primary_range.lo + self.hedge_range.lo,
            hi: self.primary_range.hi + self.hedge_range.hi,
        }
    }

    /// The net exposure there is for certain: the confirmed net delta while
    /// both legs are `Confirmed`.
    pub fn certain_delta(&self) -> f64 {
        self.or_flat(self.net_range().certain())
    }

    /// The primary leg's position there is for certain.
    pub fn certain_primary(&self) -> f64 {
        self.or_flat(self.primary_range.certain())
    }

    /// See [`crate::ActorContext::effective_position`].
    pub fn effective_position(&self) -> f64 {
        self.certain_delta()
    }

    /// See [`crate::ActorContext::reducible_position`].
    pub fn reducible_position(&self) -> f64 {
        let net = self.certain_delta();
        let primary = self.certain_primary();
        if net * primary > 0.0 {
            net.signum() * net.abs().min(primary.abs())
        } else {
            0.0
        }
    }

    fn or_flat(&self, position: f64) -> f64 {
        if position.abs() < self.flat_tolerance {
            0.0
        } else {
            position
        }
    }
}
