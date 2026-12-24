use crate::RejectReason;
use monte_core::{InternalOrderId, Side, Timestamp, VenueOrderId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillLiquidity {
    Passive,
    Aggressive,
    Unknown,
}

#[derive(Clone, Debug, PartialEq)]
pub enum OrderEvent {
    Accepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        venue_order_id: VenueOrderId,
        transaction_hash: Option<String>,
    },
    Rejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: RejectReason,
        transaction_hash: Option<String>,
    },
    CancelAccepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
    CancelRejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: RejectReason,
        transaction_hash: Option<String>,
    },
    Filled {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        fill_id: String,
        liquidity: FillLiquidity,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        /// The transaction the trade happened in, on an on-chain venue.
        transaction_hash: Option<String>,
        /// The venue reports the order left the book with this fill, so no
        /// more fills will come. The order is filled even if the quantities
        /// leave a remainder: a venue can drop an untradeable dust remainder
        /// rather than fill it.
        left_book: bool,
    },
    Expired {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
    /// What the new order of a modify can still fill, from an adapter that
    /// counts it (`VenueCapabilities::reports_amend_capacity`): the total the
    /// modify asked for, less every fill the order had by the time the modify
    /// applied. It comes after the new order's `Accepted`. It only ever takes
    /// from the order; one with nothing left has ended. The venue's time of it,
    /// when it has one, is when the modify took effect in the book: an adapter
    /// that learned of the modify first, and of that time later, sends it again.
    AmendCapacity {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        remaining: f64,
    },
}

impl OrderEvent {
    pub fn internal_order_id(&self) -> &InternalOrderId {
        match self {
            Self::Accepted {
                internal_order_id, ..
            }
            | Self::Rejected {
                internal_order_id, ..
            }
            | Self::CancelAccepted {
                internal_order_id, ..
            }
            | Self::CancelRejected {
                internal_order_id, ..
            }
            | Self::Filled {
                internal_order_id, ..
            }
            | Self::Expired {
                internal_order_id, ..
            }
            | Self::AmendCapacity {
                internal_order_id, ..
            } => internal_order_id,
        }
    }

    pub fn timestamp(&self) -> Timestamp {
        match self {
            Self::Accepted { timestamp, .. }
            | Self::Rejected { timestamp, .. }
            | Self::CancelAccepted { timestamp, .. }
            | Self::CancelRejected { timestamp, .. }
            | Self::Filled { timestamp, .. }
            | Self::Expired { timestamp, .. }
            | Self::AmendCapacity { timestamp, .. } => *timestamp,
        }
    }

    pub fn set_timestamp(&mut self, timestamp: Timestamp) {
        match self {
            Self::Accepted { timestamp: at, .. }
            | Self::Rejected { timestamp: at, .. }
            | Self::CancelAccepted { timestamp: at, .. }
            | Self::CancelRejected { timestamp: at, .. }
            | Self::Filled { timestamp: at, .. }
            | Self::Expired { timestamp: at, .. }
            | Self::AmendCapacity { timestamp: at, .. } => *at = timestamp,
        }
    }
}
