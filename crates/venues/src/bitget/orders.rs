//! The order state behind Bitget order entry, with no I/O: strategy requests
//! in, private websocket frames out; trade replies, `order` and `fill` pushes,
//! and REST reads in, order events out.
//!
//! Each order gets a `clientOid` (`bg_<16 hex of the run>_<sequence>`, at
//! most 29 ASCII characters) before it is sent, so a cancel can name it before
//! Bitget answers the placement.
//!
//! The order manager's state is mirrored by two flags. `om_cancel_pending` is
//! set while the manager holds the order in `PendingCancel`,
//! `PendingSubmitAndCancel`, or `PendingFill`; `om_pending_fill` while it holds
//! it in `PendingFill` (after `CancelRejected { OrderAlreadyFilled }`). A
//! cancelled order ends with `CancelAccepted` only while `om_cancel_pending`
//! is set and with `Expired` otherwise, so no ending is an invalid transition.
//!
//! An order ends once Bitget reported it `filled` or `cancelled` on the
//! `order` channel (or in `order-info`) **and** the fills counted on the
//! `fill` channel add up to its `cumExecQty` exactly. Fewer wait; more are
//! fatal. Ended orders are kept for [`ENDED_RETENTION_MS`] so late or
//! duplicate pushes from a second connection are recognised; every ending
//! goes through [`BitgetOrders::end_order`], which drops whatever was still
//! queued, retried, or awaited for the order. Scans of open orders walk
//! [`BitgetOrders::active`], never the ended ones kept.
//!
//! A request with no reply is awaited for [`SENT_TIMEOUT_MS`]; then the
//! watchdog reads the order instead, and the request no longer counts as in
//! flight.

mod events;
mod replies;
mod settle;

pub(crate) use events::FillRow;
pub use replies::is_order_not_found_code;
pub(crate) use replies::{CodeKind, Loose, code_kind};
pub(crate) use settle::{OrderRow, QueryKind, QueryRequest, RecoveryStep, RestOutcome};

use super::order_snapshot::{OrderSnapshot, TrackedOrder};
use super::units::OrderUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{
    InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::{
    CancelOrderRequest, ExecutionError, FatalKind, OrderEvent, PRUNED_ORDER_RETENTION_NS,
    RejectReason, ReplaceOrderRequest, SubmitOrderRequest,
};
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

/// Orders a websocket `batch-cancel` frame names at most.
pub(crate) const MAX_BATCH_CANCEL: usize = 20;
/// Request frames awaiting a reply at once.
pub(crate) const MAX_IN_FLIGHT: usize = 64;
/// Bitget's `clientOid` limit as this adapter writes it.
pub(crate) const MAX_CLIENT_OID_LEN: usize = 29;
/// An unanswered request is looked up over REST after this.
pub(crate) const SENT_TIMEOUT_MS: u64 = 5_000;
/// An acknowledged `post_only`/`ioc` placement or cancel with no push.
pub(crate) const PUSH_TIMEOUT_MS: u64 = 2_000;
/// `order-info` saying "does not exist" is not believed sooner than this
/// after the placement was sent.
pub(crate) const NOT_FOUND_GRACE_MS: u64 = 5_000;
/// Anything unresolved this long goes to recovery.
pub(crate) const ESCALATE_MS: u64 = 15_000;
/// How long ended orders and their fill IDs are kept.
pub(crate) const ENDED_RETENTION_MS: u64 = 5 * PRUNED_ORDER_RETENTION_NS / 1_000_000;
/// Backoff between REST reads and cancel retries of one order.
pub(crate) const BACKOFF_MS: [u64; 4] = [250, 500, 1_000, 2_000];
/// Consecutive failed REST reads of one order before recovery.
pub(crate) const MAX_QUERY_FAILURES: u32 = 3;
/// The websocket `category` of USDT-settled perpetuals.
pub(crate) const WS_CATEGORY: &str = "usdt-futures";
/// Orders (ended ones kept for [`ENDED_RETENTION_MS`] included), fill IDs,
/// and open orders the maps and the scan list hold before they first grow.
/// Growing one moves every entry into freshly faulted memory on the
/// order-entry thread, in front of every cancel: about 12 ms for the
/// orders, 1.7 ms for the fill IDs, and 1.3 ms for a set of open orders at
/// 14,336 entries in the release benchmark. Reserved up front, the memory is
/// faulted in a page at a time instead, a few microseconds each.
const RESERVED_ORDERS: usize = 16_384;

/// One step's wall-clock and monotonic time.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Now {
    pub(crate) wall: Timestamp,
    pub(crate) mono_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tif {
    Gtc,
    PostOnly,
    Ioc,
}

impl Tif {
    fn wire(self) -> &'static str {
        match self {
            Self::Gtc => "gtc",
            Self::PostOnly => "post_only",
            Self::Ioc => "ioc",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CancelState {
    None,
    /// Waiting for the next flush.
    Queued,
    /// Refused as sent ahead of its placement: sent again at the placement's
    /// acknowledgment or first push.
    Deferred,
    Sent {
        at_ms: u64,
    },
    Acked {
        at_ms: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EndKind {
    Filled,
    Cancelled,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Ending {
    pub(crate) venue_filled_steps: u64,
    pub(crate) at: Stamp,
    pub(crate) since_ms: u64,
    pub(crate) updated_ms: Option<u64>,
}

/// What the watchdog wants read over REST for one order.
#[derive(Clone, Debug, Default)]
pub(crate) struct Watch {
    pub(crate) info_due_ms: Option<u64>,
    pub(crate) fills_due_ms: Option<u64>,
    pub(crate) in_flight: bool,
    pub(crate) attempt: usize,
    pub(crate) failures: u32,
    /// Since when something about the order has been unresolved.
    pub(crate) since_ms: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct Order {
    pub(crate) internal_order_id: InternalOrderId,
    pub(crate) client_oid: String,
    pub(crate) order_id: Option<String>,
    pub(crate) side: Side,
    pub(crate) tif: Tif,
    /// Sent as `reduceOnly`: Bitget lets it only reduce the position.
    pub(crate) reduce_only: bool,
    pub(crate) price_text: String,
    pub(crate) quantity_steps: u64,
    pub(crate) qty_text: String,
    /// The `Submit` is taken but not yet written.
    pub(crate) submit_queued: bool,
    pub(crate) sent_at_ms: Option<u64>,
    /// Written, with no acknowledgment or push yet.
    pub(crate) placing: bool,
    pub(crate) placing_acked_at_ms: Option<u64>,
    pub(crate) accepted: bool,
    pub(crate) cancel: CancelState,
    /// The strategy's cancel has not been timed yet (first send times it).
    pub(crate) cancel_untimed: bool,
    pub(crate) om_cancel_pending: bool,
    pub(crate) om_pending_fill: bool,
    pub(crate) om_pending_fill_since_ms: Option<u64>,
    pub(crate) cancel_early: bool,
    pub(crate) cancel_early_retried: bool,
    /// When to send a cancel again after a definite cancel error.
    pub(crate) cancel_retry_due_ms: Option<u64>,
    pub(crate) cancel_retry_attempt: usize,
    /// Send this order's next cancel on its own, not in a batch.
    pub(crate) single_cancel: bool,
    pub(crate) filled_steps: u64,
    pub(crate) exec_ids: Vec<String>,
    pub(crate) ending: Option<Ending>,
    pub(crate) terminal: bool,
    pub(crate) ended_at_ms: Option<u64>,
    pub(crate) terminal_updated_ms: Option<u64>,
    pub(crate) watch: Watch,
}

/// A fill whose fee Bitget has not reported yet: booked once a push or REST
/// read carries its `feeDetail`.
#[derive(Clone, Debug)]
pub(crate) struct PendingFeeFill {
    pub(crate) client_oid: String,
    pub(crate) steps: u64,
    pub(crate) since_ms: u64,
}

/// What a request frame carried, keyed by its `id`.
#[derive(Clone, Debug)]
pub(crate) enum InFlight {
    Place(String),
    Cancel(String),
    BatchCancel(Vec<String>),
}

/// Which of an order's requests in flight to stop waiting for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unanswered {
    Placement,
    Cancels,
    All,
}

/// A private websocket frame ready to write, and the strategy requests whose
/// timing it carries.
#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) text: String,
    pub(crate) requests: Vec<InternalOrderId>,
}

/// What became of a strategy cancel.
#[derive(Debug)]
pub(crate) enum CancelOutcome {
    /// Queued for the next flush.
    Queued,
    /// Its `Submit` was never written: both answered locally.
    AbortedBeforeSend(VenueEvent),
    /// Already being cancelled or ending: nothing more is sent.
    Covered,
    Refused(RejectReason),
}

#[derive(Serialize)]
struct TradeFrame<'a, A> {
    op: &'static str,
    id: &'a str,
    topic: &'static str,
    category: &'static str,
    args: A,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlaceArgs<'a> {
    symbol: &'a str,
    side: &'static str,
    order_type: &'static str,
    qty: &'a str,
    price: &'a str,
    time_in_force: &'static str,
    reduce_only: &'static str,
    client_oid: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CancelArgs<'a> {
    symbol: &'a str,
    client_oid: &'a str,
}

pub(crate) struct BitgetOrders {
    pub(crate) instrument: InstrumentId,
    pub(crate) units: OrderUnits,
    run_id: u64,
    next_sequence: u64,
    next_request: u64,
    /// Orders by `clientOid`, ended ones included until pruned.
    pub(crate) orders: HashMap<String, Order>,
    /// The `clientOid` of every order not ended, and of ended ones with a
    /// REST read due or in flight (dropped at the next watchdog tick once
    /// idle), each once: the session loop's scans are as long as this, not
    /// `orders`. A vector, so a scan reads its entries and nothing else.
    pub(crate) active: Vec<String>,
    pub(crate) by_internal: HashMap<InternalOrderId, String>,
    pub(crate) queued_submits: VecDeque<String>,
    pub(crate) queued_cancels: VecDeque<String>,
    pub(crate) in_flight: HashMap<String, InFlight>,
    pub(crate) seen_exec_ids: HashSet<String>,
    pub(crate) pending_fee_fills: HashMap<String, PendingFeeFill>,
    /// Signed position in size steps the fills add up to.
    pub(crate) position_steps: i128,
    needs_recovery: Option<String>,
    ended: VecDeque<(u64, String)>,
}

impl BitgetOrders {
    pub(crate) fn new(instrument: InstrumentId, units: OrderUnits, run_id: u64) -> Self {
        Self {
            instrument,
            units,
            run_id,
            next_sequence: 1,
            next_request: 1,
            orders: HashMap::with_capacity(RESERVED_ORDERS),
            active: Vec::with_capacity(RESERVED_ORDERS),
            by_internal: HashMap::with_capacity(RESERVED_ORDERS),
            queued_submits: VecDeque::new(),
            queued_cancels: VecDeque::new(),
            in_flight: HashMap::new(),
            seen_exec_ids: HashSet::with_capacity(RESERVED_ORDERS),
            pending_fee_fills: HashMap::new(),
            position_steps: 0,
            needs_recovery: None,
            ended: VecDeque::new(),
        }
    }

    pub(crate) fn units(&self) -> &OrderUnits {
        &self.units
    }

    pub(crate) fn position_steps(&self) -> i128 {
        self.position_steps
    }

    pub(crate) fn set_position_steps(&mut self, steps: i128) {
        self.position_steps = steps;
    }

    pub(crate) fn take_needs_recovery(&mut self) -> Option<String> {
        self.needs_recovery.take()
    }

    pub(crate) fn recover(&mut self, reason: String) {
        if self.needs_recovery.is_none() {
            self.needs_recovery = Some(reason);
        }
    }

    /// The orders not ended, from [`Self::active`].
    pub(crate) fn open_orders(&self) -> impl Iterator<Item = &Order> {
        self.active
            .iter()
            .filter_map(|cloid| self.orders.get(cloid))
            .filter(|order| !order.terminal)
    }

    /// What is known of every order not ended, and every fill counted, for
    /// whoever takes the position over. `epoch` is the moment [`Now::mono_ms`]
    /// counts from; the snapshot carries real times, never those counts.
    pub(crate) fn snapshot(&self, epoch: Instant) -> OrderSnapshot {
        OrderSnapshot {
            orders: self
                .open_orders()
                .map(|order| TrackedOrder {
                    internal_order_id: order.internal_order_id.clone(),
                    client_oid: Some(order.client_oid.clone()),
                    venue_order_id: order.order_id.as_deref().map(VenueOrderId::from),
                    accepted: order.accepted,
                    sent_at: order.sent_at_ms.map(|ms| epoch + Duration::from_millis(ms)),
                    filled_qty: self.units.steps_to_base(order.filled_steps),
                })
                .collect(),
            seen_exec_ids: self.seen_exec_ids.clone(),
        }
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        self.open_orders().next().is_some()
    }

    pub(crate) fn in_flight_len(&self) -> usize {
        self.in_flight.len()
    }

    pub(crate) fn has_queued_work(&self) -> bool {
        !self.queued_submits.is_empty() || !self.queued_cancels.is_empty()
    }

    /// Whether a request for `id` still waits to be written.
    pub(crate) fn is_queued(&self, id: &InternalOrderId) -> bool {
        self.by_internal
            .get(id)
            .and_then(|cloid| self.orders.get(cloid))
            .is_some_and(|order| {
                order.submit_queued || (order.cancel_untimed && order.cancel == CancelState::Queued)
            })
    }

    /// No request, acknowledgment, ending, or fee is outstanding: the
    /// session may move to a new connection.
    pub(crate) fn is_quiescent(&self) -> bool {
        self.in_flight.is_empty()
            && self.pending_fee_fills.is_empty()
            && self.open_orders().all(|order| {
                !order.placing
                    && (order.accepted || order.placing_acked_at_ms.is_none())
                    && !matches!(
                        order.cancel,
                        CancelState::Acked { .. } | CancelState::Sent { .. }
                    )
                    && order.ending.is_none()
                    && !order.watch.in_flight
            })
    }

    fn next_client_oid(&mut self) -> Option<String> {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        let cloid = format!("bg_{:016x}_{sequence}", self.run_id);
        (cloid.len() <= MAX_CLIENT_OID_LEN).then_some(cloid)
    }

    fn next_request_id(&mut self) -> String {
        let id = self.next_request;
        self.next_request += 1;
        id.to_string()
    }

    /// Validate `request` and queue it for the next flush.
    pub(crate) fn prepare_submit(
        &mut self,
        request: SubmitOrderRequest,
    ) -> Result<(), RejectReason> {
        if request.instrument != self.instrument {
            return Err(RejectReason::InvalidOrder(format!(
                "wrong instrument {} for Bitget {}",
                request.instrument, self.instrument
            )));
        }
        if self.by_internal.contains_key(&request.internal_order_id) {
            return Err(RejectReason::InvalidOrder(format!(
                "duplicate order id {}",
                request.internal_order_id
            )));
        }
        let tif = match (request.order_type, request.time_in_force, request.post_only) {
            (OrderType::Ioc, _, true) | (_, TimeInForce::Ioc, true) => {
                return Err(RejectReason::InvalidOrder(
                    "an IOC order cannot be post-only".to_owned(),
                ));
            }
            (OrderType::Ioc | OrderType::Limit, TimeInForce::Ioc, false) => Tif::Ioc,
            (OrderType::Limit, TimeInForce::Gtc, true) => Tif::PostOnly,
            (OrderType::Limit, TimeInForce::Gtc, false) => Tif::Gtc,
            (order_type, tif, _) => {
                return Err(RejectReason::InvalidOrder(format!(
                    "Bitget adapter does not support {order_type:?} with {tif:?}"
                )));
            }
        };
        let (price_ticks, price_text) = self.units.price_steps(request.price)?;
        let (quantity_steps, qty_text) = self.units.quantity_steps(request.quantity)?;
        self.units.check_min_notional(price_ticks, quantity_steps)?;
        let Some(client_oid) = self.next_client_oid() else {
            return Err(RejectReason::InvalidOrder(
                "Bitget clientOid sequence exhausted for this run".to_owned(),
            ));
        };
        self.by_internal
            .insert(request.internal_order_id.clone(), client_oid.clone());
        self.orders.insert(
            client_oid.clone(),
            Order {
                internal_order_id: request.internal_order_id,
                client_oid: client_oid.clone(),
                order_id: None,
                side: request.side,
                tif,
                reduce_only: request.reduce_only,
                price_text,
                quantity_steps,
                qty_text,
                submit_queued: true,
                sent_at_ms: None,
                placing: false,
                placing_acked_at_ms: None,
                accepted: false,
                cancel: CancelState::None,
                cancel_untimed: false,
                om_cancel_pending: false,
                om_pending_fill: false,
                om_pending_fill_since_ms: None,
                cancel_early: false,
                cancel_early_retried: false,
                cancel_retry_due_ms: None,
                cancel_retry_attempt: 0,
                single_cancel: false,
                filled_steps: 0,
                exec_ids: Vec::new(),
                ending: None,
                terminal: false,
                ended_at_ms: None,
                terminal_updated_ms: None,
                watch: Watch::default(),
            },
        );
        self.active.push(client_oid.clone());
        self.queued_submits.push_back(client_oid);
        Ok(())
    }

    /// The adapter sends no modify (`ModifySupport::Unsupported`): a replace
    /// leaves the parent resting and refuses the new order.
    pub(crate) fn prepare_replace(
        &self,
        request: &ReplaceOrderRequest,
        now: Now,
    ) -> Vec<VenueEvent> {
        request
            .replacement()
            .rejected(
                now.wall,
                RejectReason::InvalidOrder("Bitget adapter does not modify orders".to_owned()),
                None,
            )
            .into_iter()
            .map(VenueEvent::local)
            .collect()
    }

    /// Take a strategy cancel.
    pub(crate) fn prepare_cancel(
        &mut self,
        request: &CancelOrderRequest,
        now: Now,
    ) -> CancelOutcome {
        let Some(cloid) = self.by_internal.get(&request.internal_order_id).cloned() else {
            return CancelOutcome::Refused(RejectReason::OrderNotLive(
                "Bitget order not found for cancel".to_owned(),
            ));
        };
        let Some(order) = self.orders.get_mut(&cloid) else {
            return CancelOutcome::Refused(RejectReason::OrderNotLive(
                "Bitget order not found for cancel".to_owned(),
            ));
        };
        if order.terminal {
            return CancelOutcome::Covered;
        }
        if order.submit_queued {
            // Never written: drop it and answer both locally.
            self.end_order(&cloid, now, None);
            return CancelOutcome::AbortedBeforeSend(VenueEvent::local(
                OrderEvent::CancelAccepted {
                    timestamp: now.wall,
                    internal_order_id: request.internal_order_id.clone(),
                    transaction_hash: None,
                },
            ));
        }
        if order.om_cancel_pending || order.ending.is_some() {
            // Its ending answers the manager: `CancelAccepted` if cancelled.
            order.om_cancel_pending = true;
            return CancelOutcome::Covered;
        }
        order.om_cancel_pending = true;
        order.cancel_untimed = true;
        order.cancel = CancelState::Queued;
        self.queued_cancels.push_back(cloid);
        CancelOutcome::Queued
    }

    /// Cancels ready to write.
    pub(crate) fn ready_cancels(&self) -> usize {
        self.queued_cancels
            .iter()
            .filter(|cloid| {
                self.orders
                    .get(*cloid)
                    .is_some_and(|order| order.cancel == CancelState::Queued && !order.terminal)
            })
            .count()
    }

    /// Whether the next ready cancel must go on its own (its batch failed).
    pub(crate) fn next_cancel_is_single(&self) -> bool {
        self.queued_cancels
            .iter()
            .filter_map(|cloid| self.orders.get(cloid))
            .find(|order| order.cancel == CancelState::Queued && !order.terminal)
            .is_some_and(|order| order.single_cancel)
    }

    /// Whether the next request to write is one a frame cap keeps its
    /// reserve for: a cancel, or a placement that reduces the position.
    pub(crate) fn next_is_urgent(&self) -> bool {
        self.ready_cancels() > 0 || self.next_placement_reduces() == Some(true)
    }

    /// Whether the next placement to write reduces the position, if any is
    /// queued: those that do go first.
    pub(crate) fn next_placement_reduces(&self) -> Option<bool> {
        if self.queued_submits.is_empty() {
            return None;
        }
        Some(self.queued_submits.iter().any(|cloid| {
            self.orders
                .get(cloid)
                .is_some_and(|order| self.reduces_position(order))
        }))
    }

    fn take_ready_cancels(&mut self, max: usize, now: Now) -> (Vec<String>, Vec<InternalOrderId>) {
        let mut cloids = Vec::new();
        let mut requests = Vec::new();
        while cloids.len() < max {
            let Some(cloid) = self.queued_cancels.pop_front() else {
                break;
            };
            let Some(order) = self.orders.get_mut(&cloid) else {
                continue;
            };
            if order.cancel != CancelState::Queued || order.terminal || cloids.contains(&cloid) {
                continue;
            }
            order.cancel = CancelState::Sent { at_ms: now.mono_ms };
            order.cancel_early = order.placing && !order.accepted;
            order.single_cancel = false;
            if std::mem::take(&mut order.cancel_untimed) {
                requests.push(order.internal_order_id.clone());
            }
            cloids.push(cloid);
        }
        (cloids, requests)
    }

    /// The next ready cancel as a `cancel-order` frame.
    pub(crate) fn build_single_cancel(&mut self, now: Now) -> Option<Frame> {
        let (cloids, requests) = self.take_ready_cancels(1, now);
        let cloid = cloids.into_iter().next()?;
        let id = self.next_request_id();
        let text = encode(&TradeFrame {
            op: "trade",
            id: &id,
            topic: "cancel-order",
            category: WS_CATEGORY,
            args: [CancelArgs {
                symbol: self.units.symbol(),
                client_oid: &cloid,
            }],
        });
        self.in_flight.insert(id, InFlight::Cancel(cloid));
        Some(Frame { text, requests })
    }

    /// Up to `max` ready cancels as one `batch-cancel` frame.
    pub(crate) fn build_batch_cancel(&mut self, max: usize, now: Now) -> Option<Frame> {
        let (cloids, requests) = self.take_ready_cancels(max.min(MAX_BATCH_CANCEL), now);
        if cloids.is_empty() {
            return None;
        }
        let id = self.next_request_id();
        let args: Vec<CancelArgs<'_>> = cloids
            .iter()
            .map(|cloid| CancelArgs {
                symbol: self.units.symbol(),
                client_oid: cloid,
            })
            .collect();
        let text = encode(&TradeFrame {
            op: "trade",
            id: &id,
            topic: "batch-cancel",
            category: WS_CATEGORY,
            args,
        });
        self.in_flight.insert(id, InFlight::BatchCancel(cloids));
        Some(Frame { text, requests })
    }

    fn reduces_position(&self, order: &Order) -> bool {
        order.reduce_only
            || match order.side {
                Side::Buy => self.position_steps < 0,
                Side::Sell => self.position_steps > 0,
            }
    }

    /// The next queued placement as a `place-order` frame: one that reduces
    /// the position first, then (if `allow_opening`) the oldest.
    pub(crate) fn build_submit(&mut self, allow_opening: bool, now: Now) -> Option<Frame> {
        let position = self.queued_submits.iter().position(|cloid| {
            self.orders
                .get(cloid)
                .is_some_and(|order| self.reduces_position(order))
        });
        let at = match position {
            Some(at) => at,
            None if allow_opening && !self.queued_submits.is_empty() => 0,
            None => return None,
        };
        let cloid = self.queued_submits.remove(at)?;
        let id = self.next_request_id();
        let order = self.orders.get_mut(&cloid)?;
        order.submit_queued = false;
        order.placing = true;
        order.sent_at_ms = Some(now.mono_ms);
        let text = encode(&TradeFrame {
            op: "trade",
            id: &id,
            topic: "place-order",
            category: WS_CATEGORY,
            args: [PlaceArgs {
                symbol: self.units.symbol(),
                side: side_text(order.side),
                order_type: "limit",
                qty: &order.qty_text,
                price: &order.price_text,
                time_in_force: order.tif.wire(),
                reduce_only: if order.reduce_only { "yes" } else { "no" },
                client_oid: &cloid,
            }],
        });
        let requests = vec![order.internal_order_id.clone()];
        self.in_flight.insert(id, InFlight::Place(cloid));
        Some(Frame { text, requests })
    }

    /// `batch-cancel` frames naming every open order, for a shutdown.
    pub(crate) fn cancel_all_frames(&mut self, now: Now) -> Vec<Frame> {
        let mut open = Vec::new();
        for cloid in &self.active {
            let Some(order) = self.orders.get_mut(cloid) else {
                continue;
            };
            if order.terminal || order.submit_queued {
                continue;
            }
            if matches!(order.cancel, CancelState::None | CancelState::Deferred) {
                order.cancel = CancelState::Queued;
                order.om_cancel_pending = true;
            }
            if order.cancel == CancelState::Queued {
                open.push(cloid.clone());
            }
        }
        self.queued_cancels = open.into();
        let mut frames = Vec::new();
        while let Some(frame) = self.build_batch_cancel(MAX_BATCH_CANCEL, now) {
            frames.push(frame);
        }
        frames
    }

    /// A lost connection: refuse every unwritten placement, forget requests
    /// in flight, and let recovery cancel and settle the rest.
    pub(crate) fn clear_on_disconnect(&mut self, now: Now) -> Vec<VenueEvent> {
        let mut events = Vec::new();
        for cloid in std::mem::take(&mut self.queued_submits) {
            let Some(order) = self.orders.get(&cloid) else {
                continue;
            };
            events.push(VenueEvent::local(OrderEvent::Rejected {
                timestamp: now.wall,
                internal_order_id: order.internal_order_id.clone(),
                reason: RejectReason::NotSent("Bitget connection lost".to_owned()),
                transaction_hash: None,
            }));
            self.end_order(&cloid, now, None);
        }
        self.queued_cancels.clear();
        self.in_flight.clear();
        // Ended orders were reset as they ended.
        for cloid in &self.active {
            if let Some(order) = self.orders.get_mut(cloid) {
                order.cancel = CancelState::None;
                order.cancel_untimed = false;
                order.cancel_retry_due_ms = None;
                order.watch = Watch::default();
            }
        }
        events
    }

    /// Queue another cancel of an order the manager still holds cancelling.
    pub(crate) fn requeue_cancel(&mut self, cloid: &str, single: bool) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.terminal || order.ending.is_some() || !order.om_cancel_pending {
            return;
        }
        if order.cancel != CancelState::Queued {
            order.cancel = CancelState::Queued;
            self.queued_cancels.push_back(cloid.to_owned());
        }
        order.single_cancel |= single;
        order.cancel_retry_due_ms = None;
    }

    /// Send a deferred cancel now that its placement is acknowledged.
    pub(crate) fn retry_deferred_cancel(&mut self, cloid: &str) {
        let deferred = self
            .orders
            .get(cloid)
            .is_some_and(|order| order.cancel == CancelState::Deferred && !order.placing);
        if deferred {
            if let Some(order) = self.orders.get_mut(cloid) {
                order.cancel_early = false;
            }
            self.requeue_cancel(cloid, false);
        }
    }

    pub(crate) fn pending_fee_steps(&self, cloid: &str) -> u64 {
        self.pending_fee_fills
            .values()
            .filter(|pending| pending.client_oid == cloid)
            .map(|pending| pending.steps)
            .sum()
    }

    /// End `cloid` if Bitget reported it ended and the fills add up exactly.
    pub(crate) fn try_finish(
        &mut self,
        cloid: &str,
        now: Now,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        let pending = self.pending_fee_steps(cloid);
        let Some(order) = self.orders.get(cloid) else {
            return Ok(());
        };
        let Some(ending) = order.ending else {
            return Ok(());
        };
        if order.filled_steps + pending > ending.venue_filled_steps {
            return Err(ExecutionError::new(format!(
                "Bitget order {} ({cloid}) counted {} filled steps, more than the {} Bitget reported",
                order.internal_order_id,
                order.filled_steps + pending,
                ending.venue_filled_steps
            )));
        }
        if pending > 0 || order.filled_steps < ending.venue_filled_steps {
            return Ok(());
        }
        if order.filled_steps < order.quantity_steps {
            let event = if order.om_cancel_pending {
                OrderEvent::CancelAccepted {
                    timestamp: ending.at.timestamp(),
                    internal_order_id: order.internal_order_id.clone(),
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: ending.at.timestamp(),
                    internal_order_id: order.internal_order_id.clone(),
                    transaction_hash: None,
                }
            };
            events.push(ending.at.event(event));
        }
        self.end_order(cloid, now, ending.updated_ms);
        Ok(())
    }

    /// Mark `cloid` ended: nothing more is queued, retried, read, or awaited
    /// for it (its requests in flight are forgotten, so a late reply is
    /// ignored), and it is kept for [`ENDED_RETENTION_MS`]. `updated_ms` is
    /// Bitget's time of the ending, when it gave one.
    pub(crate) fn end_order(&mut self, cloid: &str, now: Now, updated_ms: Option<u64>) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        let was_queued = std::mem::take(&mut order.submit_queued);
        order.terminal = true;
        order.placing = false;
        order.ending = None;
        order.ended_at_ms = Some(now.mono_ms);
        order.terminal_updated_ms = updated_ms;
        order.cancel = CancelState::None;
        order.cancel_untimed = false;
        order.cancel_retry_due_ms = None;
        order.om_pending_fill = false;
        order.om_pending_fill_since_ms = None;
        order.watch = Watch::default();
        if was_queued {
            self.queued_submits.retain(|queued| queued != cloid);
        }
        self.queued_cancels.retain(|queued| queued != cloid);
        self.forget_requests(cloid, Unanswered::All);
        self.ended.push_back((now.mono_ms, cloid.to_owned()));
    }

    /// Stop waiting for `which` of `cloid`'s requests in flight: a reply
    /// that still comes is ignored, and the order's state is read instead.
    pub(crate) fn forget_requests(&mut self, cloid: &str, which: Unanswered) {
        let placement = which != Unanswered::Cancels;
        let cancels = which != Unanswered::Placement;
        self.in_flight.retain(|_, request| match request {
            InFlight::Place(of) => !(placement && of == cloid),
            InFlight::Cancel(of) => !(cancels && of == cloid),
            InFlight::BatchCancel(of) => {
                if cancels {
                    of.retain(|queued| queued != cloid);
                }
                !of.is_empty()
            }
        });
    }

    /// Forget orders ended more than [`ENDED_RETENTION_MS`] ago.
    pub(crate) fn prune(&mut self, now: Now) {
        while let Some((ended_ms, _)) = self.ended.front() {
            if ended_ms + ENDED_RETENTION_MS > now.mono_ms {
                break;
            }
            let Some((_, cloid)) = self.ended.pop_front() else {
                break;
            };
            if let Some(order) = self.orders.remove(&cloid) {
                self.by_internal.remove(&order.internal_order_id);
                for exec_id in &order.exec_ids {
                    self.seen_exec_ids.remove(exec_id);
                }
            }
        }
    }
}

pub(crate) fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

fn encode<T: Serialize>(frame: &T) -> String {
    // Serializing these plain structs of strings cannot fail.
    serde_json::to_string(frame).unwrap_or_default()
}

pub(crate) fn fatal(message: String) -> ExecutionError {
    ExecutionError::new(message)
}

/// A fatal error that says what is wrong with the account itself.
pub(crate) fn account_fatal(kind: FatalKind, message: String) -> ExecutionError {
    ExecutionError::fatal(kind, message)
}
