//! The one ledger of what a strategy that hedges one instrument on another
//! holds on both.
//!
//! Whoever admits and sends the orders owns the [`NetExposure`] and feeds it
//! every order and every order event; the strategy reads it through a
//! [`NetExposureSource`]. All of its numbers come from one snapshot, so a
//! position and the net exposure it is compared with are never from two
//! different moments. A strategy with no [`HedgeBinding`] has no ledger.

use crate::{RuntimeBuildOptions, StrategyBuildError};
pub use monte_actors::{ExposureQuality, NetExposureSnapshot, PositionRange, SidedQty, UnknownWhy};
use monte_config::{ActorConfig, StrategyConfig};
use monte_core::{InstrumentId, InternalOrderId, Side, Timestamp};
use monte_execution::{OrderEvent, PRUNED_ORDER_RETENTION_NS};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

/// How long after a position reading differs from the ledger one that still
/// does settles it.
pub const POSITION_RECHECK_NS: Timestamp = 1_000_000_000;

/// Reads that may fail in a row before a leg's position is given up on.
pub const MAX_FAILED_READS: u32 = 3;

/// Which instrument hedges which, and what a unit of each is worth in the
/// base currency they share.
#[derive(Clone, Debug, PartialEq)]
pub struct HedgeBinding {
    pub primary: InstrumentId,
    pub hedge: InstrumentId,
    /// Base currency per unit of the instrument: 1000 for a contract on a
    /// thousand of it.
    pub primary_unit: f64,
    pub hedge_unit: f64,
    /// The venue's size step, in units of the instrument.
    pub primary_step: f64,
    pub hedge_step: f64,
}

impl HedgeBinding {
    pub fn leg_of(&self, instrument: &InstrumentId) -> Option<Leg> {
        if *instrument == self.primary {
            Some(Leg::Primary)
        } else if *instrument == self.hedge {
            Some(Leg::Hedge)
        } else {
            None
        }
    }

    /// Base currency per unit of the leg's instrument.
    pub fn unit(&self, leg: Leg) -> f64 {
        match leg {
            Leg::Primary => self.primary_unit,
            Leg::Hedge => self.hedge_unit,
        }
    }

    fn step(&self, leg: Leg) -> f64 {
        match leg {
            Leg::Primary => self.primary_step,
            Leg::Hedge => self.hedge_step,
        }
    }

    /// Half the finer leg's step, in base currency: less than either leg can
    /// trade.
    fn flat_tolerance(&self) -> f64 {
        0.5 * (self.primary_step * self.primary_unit).min(self.hedge_step * self.hedge_unit)
    }

    fn validate(&self) -> Result<(), StrategyBuildError> {
        if self.primary == self.hedge {
            return Err(invalid(
                "hedge",
                format!("{} cannot hedge itself", self.primary),
            ));
        }
        for (field, value) in [
            ("primary_unit", self.primary_unit),
            ("hedge_unit", self.hedge_unit),
            ("primary_step", self.primary_step),
            ("hedge_step", self.hedge_step),
        ] {
            if !(value.is_finite() && value > 0.0) {
                return Err(invalid(
                    field,
                    format!("must be positive and finite, got {value}"),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leg {
    Primary,
    Hedge,
}

/// An order about to be sent, for [`NetExposure::register_order`].
#[derive(Clone, Debug, PartialEq)]
pub struct LedgerOrder {
    pub instrument: InstrumentId,
    pub internal_order_id: InternalOrderId,
    pub side: Side,
    /// In units of the instrument.
    pub quantity: f64,
    pub immediate_or_cancel: bool,
    /// For the new order of a modify, the order it replaces. At most one of
    /// them ends up resting, so the two count as the larger.
    pub replaces: Option<InternalOrderId>,
}

/// Why a leg's fills do not add up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MismatchWhy {
    /// An order filled for more than its quantity.
    Overfill,
    /// A fill of an order the ledger was never told of, or has forgotten.
    UnknownOrder,
    /// A fill whose side is not its order's, or whose execution ID came
    /// before with another side or quantity.
    FillConflict,
    /// A fill whose quantity is not a positive number.
    InvalidFill,
    /// The venue took back a fill it had reported.
    FillReversed,
    /// The venue's position still differs from the ledger's on a recheck.
    PositionDiffers,
    /// The leg stayed `Unknown` for too long.
    UnknownTooLong,
    /// Reading the venue's position failed too many times in a row.
    ReadsFailed,
}

/// What [`NetExposure::apply_order_event`] made of an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerUpdate {
    Applied,
    /// An execution the ledger already has.
    Duplicate,
    /// It says nothing about either leg.
    Ignored,
    /// The leg is now `Mismatch`. A fill is still in its position, unless it
    /// has no usable quantity, contradicts one that is, or was reversed.
    Mismatch(MismatchWhy),
}

/// How long the ledger waits, in nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExposureTimeouts {
    /// For the venue to answer a hedge order, or to end an IOC one.
    pub hedge_ack: Timestamp,
    /// For an `Unknown` leg to be resolved.
    pub unknown_max: Timestamp,
}

#[derive(Clone, Debug)]
struct Order {
    leg: Leg,
    side: Side,
    immediate_or_cancel: bool,
    quantity: f64,
    filled: f64,
    /// The first of the versions modifies made of the order.
    root: Option<InternalOrderId>,
    sent_at: Timestamp,
    acknowledged: bool,
    /// Open when the leg became `Unknown`, so what it filled since may not
    /// have been reported.
    in_doubt: bool,
}

impl Order {
    fn remaining(&self) -> f64 {
        (self.quantity - self.filled).max(0.0)
    }

    /// Fills are summed in floating point, so an order's can miss its
    /// quantity by a few ulps either way.
    fn slack(&self) -> f64 {
        f64::EPSILON.max(self.quantity.abs() * 1e-12)
    }
}

#[derive(Clone, Debug)]
struct LegState {
    /// Every fill summed onto the starting position, in units of the
    /// instrument.
    position: f64,
    quality: ExposureQuality,
    mismatch: Option<MismatchWhy>,
    /// Fills may be missing, so a matching position alone does not make the
    /// leg `Confirmed` again.
    needs_fills: bool,
    /// The last position the venue gave, while it differs from `position`.
    differing_reading: Option<f64>,
    differs_since: Option<Timestamp>,
    failed_reads: u32,
}

impl LegState {
    fn new(position: f64) -> Self {
        Self {
            position,
            quality: ExposureQuality::Confirmed,
            mismatch: None,
            needs_fills: false,
            differing_reading: None,
            differs_since: None,
            failed_reads: 0,
        }
    }

    fn set_mismatch(&mut self, why: MismatchWhy) {
        self.quality = ExposureQuality::Mismatch;
        self.mismatch.get_or_insert(why);
    }
}

/// Positions, working orders, and how far both can be trusted, for the two
/// legs of a [`HedgeBinding`]. Every method leaves the three consistent.
#[derive(Clone, Debug)]
pub struct NetExposure {
    binding: HedgeBinding,
    primary: LegState,
    hedge: LegState,
    /// Orders that can still fill.
    open: BTreeMap<InternalOrderId, Order>,
    /// Orders that ended, kept a while for a fill that arrives late.
    ended: BTreeMap<InternalOrderId, Order>,
    ended_at: VecDeque<(Timestamp, InternalOrderId)>,
    /// Every execution booked, with its signed quantity. Kept for the
    /// session: a reconnect can replay any of them.
    executions: BTreeMap<(InstrumentId, String), f64>,
}

impl NetExposure {
    /// Starting positions are in units of their instrument.
    pub fn new(
        binding: HedgeBinding,
        primary_position: f64,
        hedge_position: f64,
    ) -> Result<Self, StrategyBuildError> {
        binding.validate()?;
        for (field, position) in [
            ("primary_position", primary_position),
            ("hedge_position", hedge_position),
        ] {
            if !position.is_finite() {
                return Err(invalid(field, format!("{position} is not finite")));
            }
        }
        Ok(Self {
            binding,
            primary: LegState::new(primary_position),
            hedge: LegState::new(hedge_position),
            open: BTreeMap::new(),
            ended: BTreeMap::new(),
            ended_at: VecDeque::new(),
            executions: BTreeMap::new(),
        })
    }

    pub fn binding(&self) -> &HedgeBinding {
        &self.binding
    }

    /// Counts an order as working. It has to be called before the order is
    /// sent; an order it returns `false` for must not be.
    #[must_use]
    pub fn register_order(&mut self, order: LedgerOrder, now: Timestamp) -> bool {
        let Some(leg) = self.binding.leg_of(&order.instrument) else {
            return false;
        };
        let id = order.internal_order_id;
        if !is_quantity(order.quantity)
            || self.open.contains_key(&id)
            || self.ended.contains_key(&id)
        {
            return false;
        }
        let root = order.replaces.map(|parent| {
            self.order(&parent)
                .and_then(|order| order.root.clone())
                .unwrap_or(parent)
        });
        self.open.insert(
            id,
            Order {
                leg,
                side: order.side,
                immediate_or_cancel: order.immediate_or_cancel,
                quantity: order.quantity,
                filled: 0.0,
                root,
                sent_at: now,
                acknowledged: false,
                in_doubt: false,
            },
        );
        true
    }

    /// Takes back an order that never left the process. One that may have is
    /// [`UnknownWhy::SendOutcomeUnknown`] instead.
    pub fn release_unsent(&mut self, id: &InternalOrderId) {
        self.open.remove(id);
    }

    /// Books what a venue reported about an order on `instrument`.
    pub fn apply_order_event(
        &mut self,
        instrument: &InstrumentId,
        event: &OrderEvent,
        now: Timestamp,
    ) -> LedgerUpdate {
        let Some(leg) = self.binding.leg_of(instrument) else {
            return LedgerUpdate::Ignored;
        };
        let id = event.internal_order_id();
        if let OrderEvent::Filled {
            fill_id,
            side,
            quantity,
            left_book,
            ..
        } = event
        {
            let execution = (instrument.clone(), fill_id.clone());
            return self.apply_fill(leg, id, execution, *side, *quantity, *left_book, now);
        }
        // Neither of these two is for an order the ledger can look up, and
        // after either one the leg's working orders are not certain.
        if let OrderEvent::GroupFill { fill, .. } = event {
            let execution = (instrument.clone(), fill.fill_id.clone());
            let update = self.apply_fill(leg, id, execution, fill.side, fill.quantity, false, now);
            return match update {
                LedgerUpdate::Mismatch(_) => update,
                _ => self.mismatch(leg, MismatchWhy::UnknownOrder),
            };
        }
        if let OrderEvent::FillReversed { fill_id, .. } = event {
            // Leaving a zero behind keeps a repeat of the fill or of its
            // reversal from moving the position again.
            let execution = (instrument.clone(), fill_id.clone());
            let booked = self.executions.insert(execution, 0.0).unwrap_or(0.0);
            self.leg_mut(leg).position -= booked;
            return self.mismatch(leg, MismatchWhy::FillReversed);
        }
        let Some(order) = self.open.get_mut(id).filter(|order| order.leg == leg) else {
            return LedgerUpdate::Ignored;
        };
        match event {
            OrderEvent::Accepted { .. } => order.acknowledged = true,
            OrderEvent::Rejected { .. }
            | OrderEvent::CancelAccepted { .. }
            | OrderEvent::Expired { .. } => self.end(id, now),
            OrderEvent::AmendCapacity { remaining, .. } if remaining.is_finite() => {
                // It only ever takes from the order.
                order.quantity = order.quantity.min(order.filled + remaining.max(0.0));
                if order.remaining() <= order.slack() {
                    self.end(id, now);
                }
            }
            // The order can still fill what it could before.
            OrderEvent::CancelRejected { .. }
            | OrderEvent::AmendCapacity { .. }
            | OrderEvent::Filled { .. }
            | OrderEvent::GroupFill { .. }
            | OrderEvent::FillReversed { .. } => {
                return LedgerUpdate::Ignored;
            }
        }
        LedgerUpdate::Applied
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fill(
        &mut self,
        leg: Leg,
        id: &InternalOrderId,
        execution: (InstrumentId, String),
        side: Side,
        quantity: f64,
        left_book: bool,
        now: Timestamp,
    ) -> LedgerUpdate {
        if !is_quantity(quantity) {
            return self.mismatch(leg, MismatchWhy::InvalidFill);
        }
        let signed = match side {
            Side::Buy => quantity,
            Side::Sell => -quantity,
        };
        if let Some(booked) = self.executions.get(&execution) {
            return if *booked == signed {
                LedgerUpdate::Duplicate
            } else {
                self.mismatch(leg, MismatchWhy::FillConflict)
            };
        }
        self.executions.insert(execution, signed);
        // The venue says it traded, so it is in the position whatever is
        // wrong with it.
        self.leg_mut(leg).position += signed;

        let is_open = self.open.contains_key(id);
        let order = if is_open {
            self.open.get_mut(id)
        } else {
            self.ended.get_mut(id)
        };
        let Some(order) = order.filter(|order| order.leg == leg) else {
            return self.mismatch(leg, MismatchWhy::UnknownOrder);
        };
        if order.side != side {
            return self.mismatch(leg, MismatchWhy::FillConflict);
        }
        order.filled += quantity;
        let overfilled = order.filled > order.quantity + order.slack();
        let filled = order.remaining() <= order.slack();
        if is_open && (left_book || filled) {
            self.end(id, now);
        }
        if overfilled {
            return self.mismatch(leg, MismatchWhy::Overfill);
        }
        LedgerUpdate::Applied
    }

    /// Stops trusting a leg's position until [`Self::reconcile`] confirms
    /// it. While it is `Unknown` its hedge must not be sent again.
    pub fn mark_unknown(&mut self, leg: Leg, why: UnknownWhy, now: Timestamp) {
        let state = self.leg_mut(leg);
        match state.quality {
            ExposureQuality::Mismatch => return,
            ExposureQuality::Unknown { .. } => {}
            ExposureQuality::Confirmed => {
                state.quality = ExposureQuality::Unknown { since: now, why };
                state.failed_reads = 0;
            }
        }
        if why != UnknownWhy::PositionDiffers {
            state.needs_fills = true;
            for order in self.open.values_mut().filter(|order| order.leg == leg) {
                order.in_doubt = true;
            }
        }
    }

    /// Applies the timeouts, and forgets orders that ended long ago.
    pub fn tick(&mut self, now: Timestamp, timeouts: &ExposureTimeouts) {
        let overdue = self.open.values().any(|order| {
            order.leg == Leg::Hedge
                && (order.immediate_or_cancel || !order.acknowledged)
                && now.saturating_sub(order.sent_at) > timeouts.hedge_ack
        });
        if overdue && self.hedge.quality == ExposureQuality::Confirmed {
            self.mark_unknown(Leg::Hedge, UnknownWhy::HedgeAckTimeout, now);
        }
        for leg in [Leg::Primary, Leg::Hedge] {
            if let ExposureQuality::Unknown { since, .. } = self.leg(leg).quality
                && now.saturating_sub(since) > timeouts.unknown_max
            {
                self.leg_mut(leg).set_mismatch(MismatchWhy::UnknownTooLong);
            }
        }
        while let Some((at, _)) = self.ended_at.front()
            && at.saturating_add(PRUNED_ORDER_RETENTION_NS) <= now
        {
            if let Some((_, id)) = self.ended_at.pop_front() {
                self.ended.remove(&id);
            }
        }
    }

    /// Compares the position the venue gave, in units of the instrument,
    /// with the ledger's. `fills_complete` says the leg's fills have been
    /// read back to before it became `Unknown`, and applied.
    ///
    /// The reading never replaces the ledger's position: a difference has to
    /// be explained by fills, or the leg ends up `Mismatch`.
    pub fn reconcile(&mut self, leg: Leg, reading: f64, fills_complete: bool, now: Timestamp) {
        if !reading.is_finite() {
            self.note_read_failed(leg);
            return;
        }
        // An order still open may have filled at the venue already.
        let working = self.working(leg, |_| true);
        let difference = reading - self.leg(leg).position;
        let unexplained = (difference - working.buy).max(-working.sell - difference);
        let matches = unexplained < 0.5 * self.binding.step(leg);
        let in_doubt = self
            .open
            .values()
            .any(|order| order.leg == leg && order.in_doubt);

        let state = self.leg_mut(leg);
        state.failed_reads = 0;
        if state.quality == ExposureQuality::Mismatch {
            return;
        }
        if matches {
            state.differing_reading = None;
            state.differs_since = None;
            if !in_doubt && (fills_complete || !state.needs_fills) {
                state.quality = ExposureQuality::Confirmed;
                state.needs_fills = false;
            }
            return;
        }
        state.differing_reading = Some(reading);
        let since = *state.differs_since.get_or_insert(now);
        if state.quality == ExposureQuality::Confirmed {
            self.mark_unknown(leg, UnknownWhy::PositionDiffers, now);
        } else if now.saturating_sub(since) >= POSITION_RECHECK_NS
            && (fills_complete || !state.needs_fills)
        {
            state.set_mismatch(MismatchWhy::PositionDiffers);
        }
    }

    /// Counts a failed attempt to read an `Unknown` leg back.
    pub fn note_read_failed(&mut self, leg: Leg) {
        let state = self.leg_mut(leg);
        if matches!(state.quality, ExposureQuality::Unknown { .. }) {
            state.failed_reads += 1;
            if state.failed_reads >= MAX_FAILED_READS {
                state.set_mismatch(MismatchWhy::ReadsFailed);
            }
        }
    }

    /// Why the leg is `Mismatch`, if it is.
    pub fn mismatch_reason(&self, leg: Leg) -> Option<MismatchWhy> {
        self.leg(leg).mismatch
    }

    pub fn snapshot(&self) -> NetExposureSnapshot {
        let position = |leg| self.leg(leg).position * self.binding.unit(leg);
        NetExposureSnapshot {
            primary_pos: position(Leg::Primary),
            hedge_pos: position(Leg::Hedge),
            primary_working: self.working_in_base(Leg::Primary, |_| true),
            passive_hedge_working_qty: self
                .working_in_base(Leg::Hedge, |order| !order.immediate_or_cancel),
            ioc_hedge_inflight_qty: self
                .working_in_base(Leg::Hedge, |order| order.immediate_or_cancel),
            primary_quality: self.primary.quality,
            hedge_quality: self.hedge.quality,
            primary_range: self.range_in_base(Leg::Primary),
            hedge_range: self.range_in_base(Leg::Hedge),
            flat_tolerance: self.binding.flat_tolerance(),
        }
    }

    /// Where the leg's position can be. A leg that is not `Confirmed` may
    /// have filled any of its open orders, and may be where the venue last
    /// said rather than where the fills add up to.
    fn range_in_base(&self, leg: Leg) -> PositionRange {
        let unit = self.binding.unit(leg);
        let state = self.leg(leg);
        if state.quality == ExposureQuality::Confirmed {
            return PositionRange::exactly(state.position * unit);
        }
        let working = self.working(leg, |_| true);
        let reading = state.differing_reading.unwrap_or(state.position);
        PositionRange {
            lo: (state.position.min(reading) - working.sell) * unit,
            hi: (state.position.max(reading) + working.buy) * unit,
        }
    }

    fn working_in_base(&self, leg: Leg, wanted: impl Fn(&Order) -> bool) -> SidedQty {
        let unit = self.binding.unit(leg);
        let working = self.working(leg, wanted);
        SidedQty {
            buy: working.buy * unit,
            sell: working.sell * unit,
        }
    }

    /// What the leg's open orders can still fill, in units of the
    /// instrument. It is summed afresh each time, so it goes back to exactly
    /// 0. Versions of one order count as the largest of them.
    fn working(&self, leg: Leg, wanted: impl Fn(&Order) -> bool) -> SidedQty {
        let orders = || {
            self.open
                .iter()
                .filter(|(_, order)| order.leg == leg && wanted(order))
        };
        let modified = orders().any(|(_, order)| order.root.is_some());
        let mut working = SidedQty::default();
        for (id, order) in orders() {
            let root = order.root.as_ref().unwrap_or(id);
            let counted_as_larger = modified
                && orders().any(|(other_id, other)| {
                    other.root.as_ref().unwrap_or(other_id) == root
                        && (other.remaining() > order.remaining()
                            || (other.remaining() == order.remaining() && other_id > id))
                });
            if !counted_as_larger {
                match order.side {
                    Side::Buy => working.buy += order.remaining(),
                    Side::Sell => working.sell += order.remaining(),
                }
            }
        }
        working
    }

    fn end(&mut self, id: &InternalOrderId, now: Timestamp) {
        if let Some(order) = self.open.remove(id) {
            self.ended.insert(id.clone(), order);
            self.ended_at.push_back((now, id.clone()));
        }
    }

    fn order(&self, id: &InternalOrderId) -> Option<&Order> {
        self.open.get(id).or_else(|| self.ended.get(id))
    }

    fn mismatch(&mut self, leg: Leg, why: MismatchWhy) -> LedgerUpdate {
        self.leg_mut(leg).set_mismatch(why);
        LedgerUpdate::Mismatch(why)
    }

    fn leg(&self, leg: Leg) -> &LegState {
        match leg {
            Leg::Primary => &self.primary,
            Leg::Hedge => &self.hedge,
        }
    }

    fn leg_mut(&mut self, leg: Leg) -> &mut LegState {
        match leg {
            Leg::Primary => &mut self.primary,
            Leg::Hedge => &mut self.hedge,
        }
    }
}

fn is_quantity(quantity: f64) -> bool {
    quantity.is_finite() && quantity > 0.0
}

/// Read-only access to the ledger, which its owner may keep behind a lock
/// along with state of its own.
pub trait NetExposureSource: Send + Sync + fmt::Debug {
    fn binding(&self) -> HedgeBinding;
    fn snapshot(&self) -> NetExposureSnapshot;
}

impl NetExposureSource for Mutex<NetExposure> {
    fn binding(&self) -> HedgeBinding {
        self.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .binding
            .clone()
    }

    /// A panic while the ledger was held may have left an update half done,
    /// so nothing in it is certain any more.
    fn snapshot(&self) -> NetExposureSnapshot {
        let anywhere = PositionRange {
            lo: f64::NEG_INFINITY,
            hi: f64::INFINITY,
        };
        match self.lock() {
            Ok(ledger) => ledger.snapshot(),
            Err(poisoned) => NetExposureSnapshot {
                primary_quality: ExposureQuality::Mismatch,
                hedge_quality: ExposureQuality::Mismatch,
                primary_range: anywhere,
                hedge_range: anywhere,
                ..poisoned.into_inner().snapshot()
            },
        }
    }
}

/// Makes a strategy hedge: [`RuntimeBuildOptions::net_exposure`].
#[derive(Clone, Debug)]
pub struct HedgeOptions {
    pub source: Arc<dyn NetExposureSource>,
    /// The largest short the hedge can need, in units of the hedge
    /// instrument. `max_short_position` limits each instrument by itself, so
    /// one smaller than this would refuse the hedge of a long.
    pub max_hedge_short: f64,
}

impl PartialEq for HedgeOptions {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.source, &other.source) && self.max_hedge_short == other.max_hedge_short
    }
}

/// A runtime's hedge, checked against the rest of its configuration.
#[derive(Debug)]
pub(crate) struct BoundHedge {
    pub(crate) binding: HedgeBinding,
    pub(crate) source: Arc<dyn NetExposureSource>,
}

impl BoundHedge {
    pub(crate) fn build(
        hedge: &HedgeOptions,
        config: &StrategyConfig,
        options: &RuntimeBuildOptions,
    ) -> Result<Self, StrategyBuildError> {
        let binding = hedge.source.binding();
        binding.validate()?;
        for (index, actor) in config.actors.iter().enumerate() {
            if matches!(actor, ActorConfig::Aggressor(_)) {
                return Err(invalid(
                    "actors",
                    format!(
                        "actors[{index}] is an Aggressor, which trades on the instrument \
                         position alone and would undo the hedge"
                    ),
                ));
            }
        }
        if !config.global_position_projectors.is_empty() {
            return Err(invalid(
                "global_position_projectors",
                "the net exposure already includes the hedge, and a global position would count \
                 it twice"
                    .to_owned(),
            ));
        }
        for leg in [Leg::Primary, Leg::Hedge] {
            let (instrument, field) = match leg {
                Leg::Primary => (&binding.primary, "primary_step"),
                Leg::Hedge => (&binding.hedge, "hedge_step"),
            };
            let size_units = options
                .order_rules
                .get(instrument)
                .and_then(|rules| rules.size_units);
            if let Some(size_units) = size_units
                && (binding.step(leg) * size_units - 1.0).abs() > 1e-9
            {
                return Err(invalid(
                    field,
                    format!(
                        "{} is not {instrument}'s size step of {}",
                        binding.step(leg),
                        1.0 / size_units
                    ),
                ));
            }
        }
        if !(hedge.max_hedge_short.is_finite() && hedge.max_hedge_short >= 0.0) {
            return Err(invalid(
                "max_hedge_short",
                format!(
                    "must be finite and not negative, got {}",
                    hedge.max_hedge_short
                ),
            ));
        }
        let starting_short = options
            .starting_positions
            .get(&binding.hedge)
            .map_or(0.0, |position| -position);
        let largest_short = hedge.max_hedge_short.max(starting_short);
        if let Some(limit) = config.max_short_position
            && limit < largest_short
        {
            return Err(invalid(
                "max_short_position",
                format!(
                    "{limit} is under the short of {largest_short} the hedge on {} can need, so \
                     its sells would be refused",
                    binding.hedge
                ),
            ));
        }
        Ok(Self {
            binding,
            source: Arc::clone(&hedge.source),
        })
    }
}

fn invalid(field: &'static str, message: String) -> StrategyBuildError {
    StrategyBuildError::InvalidField {
        owner: "net_exposure".to_owned(),
        field,
        message,
    }
}

#[cfg(test)]
#[path = "net_exposure_tests.rs"]
mod tests;
