//! What the order-entry worker knew of its orders as it stopped, for whoever
//! takes the position over.
//!
//! The strategy's side knows its orders by internal ID. The `clientOid`s
//! Bitget knows them by, when each was sent, and which fills were counted are
//! the worker's alone, and lost with it. The worker writes them here before it
//! reports its fatal error, so a venue seen unhealthy has its snapshot; one
//! without a snapshot died before it could write one.

use monte_core::{InternalOrderId, VenueOrderId};
use std::collections::HashSet;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// One order the worker had not seen end.
#[derive(Clone, Debug, PartialEq)]
pub struct TrackedOrder {
    pub internal_order_id: InternalOrderId,
    /// The ID Bitget takes for the order in REST reads and cancels. `None`
    /// only for a request the worker never took up.
    pub client_oid: Option<String>,
    pub venue_order_id: Option<VenueOrderId>,
    /// Whether Bitget ever reported the order placed. One that was cannot
    /// later be unknown to Bitget.
    pub accepted: bool,
    /// When its placement was written, or `None` if it never was: Bitget
    /// cannot have such an order. An [`Instant`], not the milliseconds the
    /// worker counts from its own start, so its age is right against any
    /// clock it is compared with.
    pub sent_at: Option<Instant>,
    /// Filled quantity in base units, of the fills counted.
    pub filled_qty: f64,
}

impl TrackedOrder {
    /// A request the worker never took up.
    pub(crate) fn never_sent(internal_order_id: InternalOrderId) -> Self {
        Self {
            internal_order_id,
            client_oid: None,
            venue_order_id: None,
            accepted: false,
            sent_at: None,
            filled_qty: 0.0,
        }
    }

    /// How long before `now` the placement was written.
    pub fn sent_ago(&self, now: Instant) -> Option<Duration> {
        self.sent_at.map(|at| now.saturating_duration_since(at))
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct OrderSnapshot {
    /// Every order that had not ended.
    pub orders: Vec<TrackedOrder>,
    /// The `execId` of each fill counted, whose event the strategy has been
    /// sent: a fill read back over REST is new only if it is not here.
    pub seen_exec_ids: HashSet<String>,
}

/// Where the worker leaves its [`OrderSnapshot`]; see the module docs.
#[derive(Debug, Default)]
pub struct OrderSnapshotHandle(Mutex<Option<OrderSnapshot>>);

impl OrderSnapshotHandle {
    fn lock(&self) -> MutexGuard<'_, Option<OrderSnapshot>> {
        // Each write is one assignment or push, so a poisoned lock still
        // guards a whole snapshot.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the worker left, or `None` while it trades and after it died
    /// without writing one.
    pub fn read(&self) -> Option<OrderSnapshot> {
        self.lock().clone()
    }

    /// The worker's part: replace what is here with `snapshot`.
    pub fn write(&self, snapshot: OrderSnapshot) {
        *self.lock() = Some(snapshot);
    }

    /// Add requests that reached the worker after it wrote its snapshot.
    pub(crate) fn add_never_sent(&self, ids: impl IntoIterator<Item = InternalOrderId>) {
        if let Some(snapshot) = self.lock().as_mut() {
            snapshot
                .orders
                .extend(ids.into_iter().map(TrackedOrder::never_sent));
        }
    }
}
