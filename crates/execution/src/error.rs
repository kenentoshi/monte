use crate::{OrderStatus, RejectReason};
use monte_core::{InternalOrderId, Side};
use std::fmt;

#[derive(Clone, Debug, PartialEq)]
pub enum OrderManagerError {
    InvalidOrder {
        field: &'static str,
        message: String,
    },
    UnknownOrder(InternalOrderId),
    PrunedOrderFill {
        internal_order_id: InternalOrderId,
        fill_id: String,
        side: Side,
        price: f64,
        quantity: f64,
    },
    MultipleOrderErrors(Vec<OrderManagerError>),
    InvalidTransition {
        internal_order_id: InternalOrderId,
        status: OrderStatus,
        event: &'static str,
    },
}

impl fmt::Display for OrderManagerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOrder { field, message } => {
                write!(f, "invalid order field {field}: {message}")
            }
            Self::UnknownOrder(internal_order_id) => {
                write!(f, "unknown order {internal_order_id}")
            }
            Self::PrunedOrderFill {
                internal_order_id,
                fill_id,
                side,
                price,
                quantity,
            } => {
                write!(
                    f,
                    "fill received for pruned order {internal_order_id} (fill_id={fill_id}, {side:?} {quantity} @ {price}); reconciliation required"
                )
            }
            Self::MultipleOrderErrors(errors) => {
                for (index, error) in errors.iter().enumerate() {
                    if index != 0 {
                        f.write_str("; ")?;
                    }
                    error.fmt(f)?;
                }
                Ok(())
            }
            Self::InvalidTransition {
                internal_order_id,
                status,
                event,
            } => {
                write!(
                    f,
                    "cannot apply {event} to order {internal_order_id} in status {status:?}"
                )
            }
        }
    }
}

impl std::error::Error for OrderManagerError {}

/// What kind of fatal error stopped a venue, for a caller that must decide
/// what is still safe to do with the position. Set where the error is raised;
/// nothing reads it out of the message.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FatalKind {
    /// The venue could not be reached, or did not answer in time: what it
    /// holds is unknown, but nothing says it differs from our state.
    Transport,
    /// The account holds an order or a fill this strategy did not place:
    /// someone else trades it.
    ForeignOrder,
    /// The venue reported a position other than the one our fills add up
    /// to. A position that could not be read is [`Self::Transport`].
    PositionMismatch,
    /// The venue liquidated or deleveraged the account.
    Liquidation,
    #[default]
    Other,
}

impl FatalKind {
    /// Whether our own view of the position can no longer be acted on: an
    /// order sized from it could open or flip a position.
    pub fn position_untrusted(self) -> bool {
        match self {
            Self::ForeignOrder | Self::PositionMismatch | Self::Liquidation => true,
            Self::Transport | Self::Other => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionError {
    message: String,
    /// What a venue that refuses a request with this error reports it as,
    /// where the error says.
    reject: Option<RejectReason>,
    fatal_kind: FatalKind,
}

impl ExecutionError {
    pub fn new(message: impl Into<String>) -> Self {
        Self::fatal(FatalKind::Other, message)
    }

    /// An error that stops the venue for a reason of `kind`.
    pub fn fatal(kind: FatalKind, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            reject: None,
            fatal_kind: kind,
        }
    }

    /// What kind of error this is, if it stopped the venue.
    pub fn fatal_kind(&self) -> FatalKind {
        self.fatal_kind
    }

    /// An error that refuses a request for `reason`.
    pub fn rejecting(reason: RejectReason) -> Self {
        Self {
            message: reason.to_string(),
            reject: Some(reason),
            fatal_kind: FatalKind::Other,
        }
    }

    /// This error, refusing its request as `reason` makes of its message.
    pub fn rejecting_as(self, reason: impl FnOnce(String) -> RejectReason) -> Self {
        Self {
            fatal_kind: self.fatal_kind,
            ..Self::rejecting(reason(self.message))
        }
    }

    /// This error refusing its request as `reason` makes of its message,
    /// unless it already says what it refuses it as.
    pub fn or_rejecting_as(self, reason: impl FnOnce(String) -> RejectReason) -> Self {
        match self.reject {
            Some(_) => self,
            None => self.rejecting_as(reason),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// What a venue that refuses a request with this error reports: the
    /// reason it was given, else an error the venue reported.
    pub fn reject_reason(&self) -> RejectReason {
        self.reject
            .clone()
            .unwrap_or_else(|| RejectReason::VenueError(self.message.clone()))
    }
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

impl std::error::Error for ExecutionError {}

/// A failed batch may already have queued some requests. Keep their action
/// records until timing arrives. Locally completed requests (such as suppressed
/// cancels) also belong in `sent_internal_order_ids`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchSendError<E = ExecutionError> {
    pub error: E,
    pub sent_internal_order_ids: Vec<InternalOrderId>,
}

impl<E> From<E> for BatchSendError<E> {
    fn from(error: E) -> Self {
        Self {
            error,
            sent_internal_order_ids: Vec::new(),
        }
    }
}
