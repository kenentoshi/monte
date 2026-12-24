//! The order state's side of a session with several connections: which request
//! goes out on which, and what becomes of those on one that fell silent or was
//! lost.
//!
//! Whether an order is reduce-only never changes, so it alone decides a
//! placement's connection. The side that brings the position to zero does
//! change, with every fill, and only orders the queue. A modify, which no
//! reduce-only order takes, goes out like a placement on the primary
//! connection, so none overtakes its order's placement.

use super::{BitgetOrders, CancelState, Frame, InFlight, InFlightEntry, MAX_IN_FLIGHT, Now, Order};
use std::fmt;

/// Request frames only cancels and reduce-only placements may have in flight.
const URGENT_IN_FLIGHT_RESERVE: usize = 24;
/// Placements that are not reduce-only in flight at once, at most.
pub(crate) const MAX_PRIMARY_PLACE_IN_FLIGHT: usize = MAX_IN_FLIGHT - URGENT_IN_FLIGHT_RESERVE;
/// Orders read back over REST at once when a connection falls silent or is
/// lost. Bitget limits `order-info`, an order it refuses to read three times
/// running sends the whole session to recovery, and most need no read: the
/// pushes come over another connection.
const READS_AT_ONCE: usize = 4;

/// The connections that carry requests. A session with just one counts all of
/// them as on `Primary`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TradeLane {
    /// Placements that are not reduce-only, and modifies.
    Primary,
    /// Cancels and reduce-only placements.
    Urgent,
}

impl fmt::Display for TradeLane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Primary => "primary",
            Self::Urgent => "urgent",
        })
    }
}

/// Which placement to write, and on which connection: there is no way to put
/// one that is not reduce-only on the urgent one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SubmitRoute {
    ReduceOnly(TradeLane),
    /// On the primary connection: one on the side that brings the position to
    /// zero first, then, if `allow_opening`, the oldest.
    Ordinary {
        allow_opening: bool,
    },
}

impl InFlight {
    fn client_oids(&self) -> &[String] {
        match self {
            Self::Place(cloid) | Self::Cancel(cloid) => std::slice::from_ref(cloid),
            Self::BatchCancel(cloids) => cloids,
            Self::Modify { client_oid, .. } => std::slice::from_ref(client_oid),
        }
    }
}

impl BitgetOrders {
    fn next_reduce_only(&self) -> Option<usize> {
        self.queued_position(|order| order.reduce_only)
    }

    fn next_ordinary_toward_zero(&self) -> Option<usize> {
        self.queued_position(|order| !order.reduce_only && self.is_toward_zero(order))
    }

    fn next_ordinary(&self) -> Option<usize> {
        self.queued_position(|order| !order.reduce_only)
    }

    fn queued_position(&self, wanted: impl Fn(&Order) -> bool) -> Option<usize> {
        let mut queued = self.queued_submits.iter();
        queued.position(|cloid| self.orders.get(cloid).is_some_and(&wanted))
    }

    pub(crate) fn has_queued_reduce_only(&self) -> bool {
        self.next_reduce_only().is_some()
    }

    /// Whether the next placement that is not reduce-only is on the side that
    /// brings the position to zero, if any is queued: those that are go first.
    pub(crate) fn next_ordinary_reduces(&self) -> Option<bool> {
        self.next_ordinary()?;
        Some(self.next_ordinary_toward_zero().is_some())
    }

    /// The next queued placement or modify `route` takes, as a frame.
    pub(crate) fn build_submit_on(&mut self, route: SubmitRoute, now: Now) -> Option<Frame> {
        let (at, lane) = match route {
            SubmitRoute::ReduceOnly(lane) => (self.next_reduce_only()?, lane),
            SubmitRoute::Ordinary { allow_opening } => {
                let toward_zero = self.next_ordinary_toward_zero();
                let oldest = || allow_opening.then(|| self.next_ordinary()).flatten();
                (toward_zero.or_else(oldest)?, TradeLane::Primary)
            }
        };
        self.build_submit_at(at, lane, now)
    }

    /// Placements that are not reduce-only, and modifies, awaiting their answer.
    pub(crate) fn primary_places_in_flight(&self) -> usize {
        let requests = self.in_flight.values();
        requests.filter(|request| request.is_primary_place).count()
    }

    pub(crate) fn in_flight_on(&self, lane: TradeLane) -> usize {
        let requests = self.in_flight.values();
        requests.filter(|request| request.lane == lane).count()
    }

    /// Refuse every queued placement that is not reduce-only, and every queued
    /// modify: their connection cannot take them, and by the time one can their
    /// prices are old.
    pub(crate) fn reject_queued_ordinary(&mut self, why: &str, now: Now) {
        self.now = now;
        let is_ordinary = |cloid: &&String| {
            let order = self.orders.get(*cloid);
            order.is_some_and(|order| !order.reduce_only)
        };
        let ordinary: Vec<String> = self
            .queued_submits
            .iter()
            .filter(is_ordinary)
            .cloned()
            .collect();
        for cloid in ordinary {
            self.refuse_queued(&cloid, why);
        }
    }

    /// When the oldest request still unanswered on `lane` was sent, those
    /// aside that were in flight when the lane was last found silent.
    pub(crate) fn unanswered_since(&self, lane: TradeLane) -> Option<u64> {
        let requests = self.in_flight.values();
        let waiting = requests.filter(|request| request.lane == lane && !request.probed);
        waiting.map(|request| request.sent_mono_ms).min()
    }

    /// `lane` has not answered for `silence_ms`. Whether it still works is
    /// asked once for everything in flight on it: none of that raises the
    /// alarm again. What is that late is read back, a few orders at most, and
    /// the rest left to the watchdog. Placements keep waiting for their
    /// answer; the urgent lane's cancels are taken back to be sent again, on
    /// whichever lane is now the better one.
    pub(crate) fn suspect_lane(&mut self, lane: TradeLane, silence_ms: u64, now: Now) {
        self.now = now;
        let mut late: Vec<(u64, String)> = Vec::new();
        for request in self.in_flight.values_mut() {
            if request.lane != lane || request.probed {
                continue;
            }
            request.probed = true;
            if request.sent_mono_ms + silence_ms <= now.mono_ms {
                let cloids = request.kind.client_oids().iter().cloned();
                late.extend(cloids.map(|cloid| (request.sent_mono_ms, cloid)));
            }
        }
        self.read_back_oldest(late);
        if lane == TradeLane::Urgent {
            self.take_back_cancels(lane);
        }
    }

    /// `lane` is gone, and with it the answers to what is in flight on it. Its
    /// cancels go again on the other one. A placement or a modify is never sent
    /// twice: it stays unconfirmed until a push or a read tells, the oldest
    /// being read back now and the others by the watchdog, a placement once five
    /// seconds old. A modify answered on it but not seen to apply is in doubt
    /// as well.
    pub(crate) fn lose_lane(&mut self, lane: TradeLane, now: Now) {
        self.now = now;
        self.take_back_cancels(lane);
        let mut unconfirmed: Vec<(u64, String)> = Vec::new();
        self.in_flight.retain(|_, request| match &request.kind {
            InFlight::Place(cloid)
            | InFlight::Modify {
                client_oid: cloid, ..
            } if request.lane == lane => {
                unconfirmed.push((request.sent_mono_ms, cloid.clone()));
                false
            }
            _ => true,
        });
        if lane == TradeLane::Primary {
            self.doubt_lost_amends();
        }
        self.read_back_oldest(unconfirmed);
    }

    /// Read back the [`READS_AT_ONCE`] of `orders` sent first.
    fn read_back_oldest(&mut self, mut orders: Vec<(u64, String)>) {
        orders.sort_unstable();
        for (_, cloid) in orders.iter().take(READS_AT_ONCE) {
            if let Some(order) = self.orders.get_mut(cloid) {
                order.watch.look_up(self.now, true);
            }
        }
    }

    /// Queue again every cancel in flight on `lane`, ahead of its answer.
    fn take_back_cancels(&mut self, lane: TradeLane) {
        let mut cancels: Vec<(u64, InFlightEntry)> = Vec::new();
        let is_cancel = |_: &String, request: &mut InFlightEntry| {
            let is_cancel = matches!(request.kind, InFlight::Cancel(_) | InFlight::BatchCancel(_));
            request.lane == lane && is_cancel
        };
        for (id, request) in self.in_flight.extract_if(is_cancel) {
            cancels.push((id.parse().unwrap_or(u64::MAX), request));
        }
        cancels.sort_unstable_by_key(|(id, _)| *id);
        for (_, request) in &cancels {
            for cloid in request.kind.client_oids() {
                if let Some(order) = self.orders.get_mut(cloid)
                    && matches!(order.cancel.state, CancelState::Sent(_))
                {
                    order.cancel.recovery_retry = true;
                    self.requeue_cancel(cloid, false);
                }
            }
        }
    }
}
