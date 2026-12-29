//! The order state behind Bitget order entry, with no I/O: strategy requests
//! in, private websocket frames out; answers, pushes, and REST reads in
//! ([`updates`]), order events out.
//!
//! Each order gets a `clientOid` (`bg_<16 hex of the run>_<sequence>`) before
//! it is sent, so a cancel can name it before Bitget answers the placement.
//!
//! An order ends once Bitget reported it `filled` or `cancelled` **and** the
//! fills counted add up to its `cumExecQty` exactly. Fewer wait; more are
//! fatal. A cancelled order ends with `CancelAccepted` while the order manager
//! holds it cancelling and with `Expired` otherwise, so no ending is an invalid
//! transition. Ended orders are kept a while to recognise late or duplicate
//! pushes; scans walk [`BitgetOrders::active`], never the ended ones kept.
//!
//! A modify keeps the order's `clientOid` and changes which internal order it
//! stands for: see [`amend`].

/// Return a fatal error: the session stops and sweeps its orders.
macro_rules! bail {
    ($($text:tt)*) => {
        return Err(ExecutionError::new(format!($($text)*)))
    };
}

/// Return a fatal error that says what is wrong with the account itself
/// ([`monte_execution::FatalKind`]): the session stops, and sweeps nothing if
/// the account is not ours alone or not what our fills add up to.
macro_rules! bail_account {
    ($kind:ident, $($text:tt)*) => {
        return Err(ExecutionError::fatal(
            monte_execution::FatalKind::$kind,
            format!($($text)*),
        ))
    };
}

/// `Err` is fatal.
type Checked<T = ()> = Result<T, ExecutionError>;

mod amend;
mod lanes;
mod updates;

pub(crate) use lanes::{MAX_PRIMARY_PLACE_IN_FLIGHT, SubmitRoute, TradeLane};
pub use updates::is_order_not_found_code;
pub(crate) use updates::{CodeKind, LaneConnError, OrderRead, code_kind, scalar};

use self::amend::{AmendInFlight, AmendRow, QueuedAmend};
use super::live::pacer::RequestClass;
use super::order_snapshot::{OrderSnapshot, TrackedOrder};
use super::pacing_stats::PacingStats;
use super::units::OrderUnits;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{
    InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::{
    ExecutionError, OrderEvent, PRUNED_ORDER_RETENTION_NS, RejectReason, SubmitOrderRequest,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// Orders a websocket `batch-cancel` frame names at most.
pub(crate) const MAX_BATCH_CANCEL: usize = 20;
/// Request frames awaiting an answer at once.
pub(crate) const MAX_IN_FLIGHT: usize = 64;
/// After this without an answer a request, and after the shorter without a push
/// an acknowledged one, is looked up over REST.
const SENT_TIMEOUT_MS: u64 = 5_000;
const PUSH_TIMEOUT_MS: u64 = 2_000;
/// "Does not exist" is not believed sooner than this after the placement was
/// sent: Bitget's reads can lag.
pub(crate) const NOT_FOUND_GRACE_MS: u64 = 5_000;
/// Anything unresolved this long, or failing to be read this often, goes to
/// recovery.
const ESCALATE_MS: u64 = 15_000;
const MAX_READ_FAILURES: u32 = 3;
/// Between REST reads, and cancel retries, of one order.
const BACKOFF_MS: [u64; 4] = [250, 500, 1_000, 2_000];
/// How long ended orders and their fill IDs are kept.
const ENDED_RETENTION_MS: u64 = 5 * PRUNED_ORDER_RETENTION_NS / 1_000_000;
const WS_CATEGORY: &str = "usdt-futures";
/// Orders and fill IDs the maps hold before they first grow: growing one moves
/// every entry in front of the next cancel, about 12 ms at 14,336 orders.
const RESERVED_ORDERS: usize = 16_384;

/// One step's wall-clock and monotonic time.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Now {
    pub(crate) wall: Timestamp,
    pub(crate) mono_ms: u64,
}

/// Bitget's self-trade prevention (`stpMode`). It works among the orders of one
/// main account and its sub-accounts, and only where both orders state a mode;
/// the taking order's says which are cancelled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BitgetStpMode {
    /// Placements leave `stpMode` out.
    #[default]
    None,
    CancelTaker,
    CancelMaker,
    CancelBoth,
}

impl BitgetStpMode {
    /// What goes at the end of a placement's JSON.
    fn placement_field(self) -> &'static str {
        match self {
            Self::None => "",
            Self::CancelTaker => r#","stpMode":"cancel_taker""#,
            Self::CancelMaker => r#","stpMode":"cancel_maker""#,
            Self::CancelBoth => r#","stpMode":"cancel_both""#,
        }
    }
}

/// The mode each kind of placement states. A placement's JSON is written from
/// [`Self::of`], so whoever needs to know what the orders really say asks the
/// same.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BitgetStpModes {
    /// Of a placement that may take liquidity.
    pub taking: BitgetStpMode,
    pub post_only: BitgetStpMode,
}

impl BitgetStpModes {
    pub const fn of(self, post_only: bool) -> BitgetStpMode {
        if post_only {
            self.post_only
        } else {
            self.taking
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tif {
    Gtc,
    PostOnly,
    Ioc,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum CancelState {
    #[default]
    None,
    /// Waiting for the next flush.
    Queued,
    /// Overtook its placement: sent again once that is answered or pushed.
    Deferred,
    /// Written, or taken by Bitget, at this time.
    Sent(u64),
    Acked(u64),
}

#[derive(Default)]
struct Cancel {
    state: CancelState,
    /// When it was last queued.
    queued_at_ms: u64,
    /// The strategy's cancel that has not been timed yet (its first send
    /// does), by the order it named.
    untimed: Option<InternalOrderId>,
    /// Sent before the placement was answered.
    early: bool,
    early_retried: bool,
    /// When to send it again after a definite error.
    retry_due_ms: Option<u64>,
    retries: usize,
    /// Send the next one on its own: its batch was refused.
    single: bool,
    /// Sent again after its connection was lost or went silent, which may
    /// have taken the first: "does not exist" then says nothing of a fill.
    /// Kept until the order ends.
    recovery_retry: bool,
}

/// When the watchdog reads an order back over REST.
#[derive(Default)]
struct Watch {
    due_ms: Option<u64>,
    in_flight: bool,
    /// When the read in flight was started.
    started_ms: Option<u64>,
    /// The order itself is in doubt, not just its fills.
    doubtful: bool,
    attempt: usize,
    failures: u32,
    /// Since when something about the order has been unresolved.
    since_ms: Option<u64>,
}

pub(super) struct Order {
    /// The order it stands for now: a modify that applies changes it.
    internal_order_id: InternalOrderId,
    /// The one it was placed as.
    root: InternalOrderId,
    order_id: Option<String>,
    side: Side,
    price: f64,
    tif: Tif,
    /// Sent as `reduceOnly`: Bitget lets it only reduce the position.
    reduce_only: bool,
    /// What `place-order` sends of it, until it is sent.
    placement: String,
    /// The price and total size Bitget has it at, as far as is known.
    price_ticks: u64,
    quantity_steps: u64,
    /// When its placement was queued.
    queued_at_ms: u64,
    /// `None` until the placement is written.
    sent_at_ms: Option<u64>,
    /// Written, with no answer or push yet.
    placing: bool,
    acked_at_ms: Option<u64>,
    accepted: bool,
    /// An IOC or fully filled order still needs its terminal order update.
    awaiting_end_ms: Option<u64>,
    cancel: Cancel,
    /// The order manager holds the order cancelling.
    om_cancel_pending: bool,
    /// The cancel asked for named the order this one replaced, so the manager
    /// does not hold this one cancelling.
    cancel_named_parent: bool,
    /// Since when it holds it in `PendingFill`, after `OrderAlreadyFilled`.
    om_pending_fill_ms: Option<u64>,
    filled_steps: u64,
    exec_ids: Vec<String>,
    /// Fills whose fee Bitget has not reported yet, booked once it has:
    /// `execId`, steps, and since when.
    unpriced: Vec<(String, u64, u64)>,
    /// The filled steps Bitget last reported, and since when.
    reported_steps: u64,
    reported_ms: u64,
    /// When Bitget reported it ended, until its fills add up to that.
    ending: Option<Stamp>,
    terminal: bool,
    /// Bitget's time of the ending, when it gave one.
    ended_updated_ms: Option<u64>,
    /// The latest of Bitget's times for a state of it.
    row_updated_ms: Option<u64>,
    watch: Watch,
    /// A modify taken and not written yet.
    queued_amend: Option<QueuedAmend>,
    /// The last modify written, kept once it is resolved.
    amend: Option<AmendInFlight>,
    /// The new order of a modify that never applied, refused as the order ends.
    child_gone: Option<InternalOrderId>,
    /// The order manager was told it ended: a modify left it nothing to fill.
    om_settled: bool,
}

impl Order {
    fn unsent(&self) -> bool {
        self.sent_at_ms.is_none() && !self.terminal
    }

    /// Whether it may rest: any but an IOC.
    fn rests(&self) -> bool {
        self.tif != Tif::Ioc
    }

    /// Since when its placement, or else its modify, waits to be written: a
    /// modify from when it was asked for, however long the order has rested.
    fn waits_since_ms(&self) -> Option<u64> {
        if self.unsent() {
            return Some(self.queued_at_ms);
        }
        self.queued_amend.as_ref().map(|amend| amend.queued_at_ms)
    }

    /// Filled steps, those of fills still short of their fee included.
    fn counted_steps(&self) -> u64 {
        let unpriced = self.unpriced.iter().map(|fill| fill.1);
        self.filled_steps + unpriced.sum::<u64>()
    }

    /// A cancel is written, its order not ended yet.
    fn cancelling(&self) -> bool {
        matches!(
            self.cancel.state,
            CancelState::Sent(_) | CancelState::Acked(_)
        )
    }

    fn cancel_ready(&self) -> bool {
        self.cancel.state == CancelState::Queued && !self.terminal
    }

    fn name(&mut self, order_id: &str) {
        if !order_id.is_empty() {
            self.order_id = Some(order_id.to_owned());
        }
    }
}

/// What a request frame carried, keyed by its `id`.
pub(super) enum InFlight {
    Place(String),
    Cancel(String),
    BatchCancel(Vec<String>),
    Modify {
        request_id: String,
        client_oid: String,
    },
}

/// A request frame written and not answered yet.
pub(super) struct InFlightEntry {
    pub(super) kind: InFlight,
    /// The connection it was written on.
    lane: TradeLane,
    /// A placement that is not reduce-only, or a modify.
    is_primary_place: bool,
    sent_mono_ms: u64,
    /// Its connection was found silent, and checked, while this waited: it is
    /// no reason to check again.
    probed: bool,
}

/// A websocket frame ready to write, and the strategy requests whose timing it
/// carries. The pacer counted the orders it names before it was built.
pub(crate) struct Frame {
    pub(crate) text: String,
    pub(crate) ids: Vec<InternalOrderId>,
}

pub(crate) struct BitgetOrders {
    instrument: InstrumentId,
    stp: BitgetStpModes,
    pub(crate) units: OrderUnits,
    /// The time of the input at hand.
    now: Now,
    run_id: u64,
    next_sequence: u64,
    next_request: u64,
    /// Orders by `clientOid`, ended ones included until pruned.
    pub(super) orders: HashMap<String, Order>,
    /// The `clientOid` of every order not ended, or with a REST read due or in
    /// flight: the session loop's scans are as long as this, not as `orders`.
    pub(super) active: Vec<String>,
    pub(super) by_internal: HashMap<InternalOrderId, String>,
    /// Orders with a placement or a modify to write.
    queued_submits: VecDeque<String>,
    queued_cancels: VecDeque<String>,
    pub(super) in_flight: HashMap<String, InFlightEntry>,
    pub(super) seen_exec_ids: HashSet<String>,
    /// The signed position in size steps the fills add up to.
    pub(crate) position_steps: i128,
    /// Why the session must reconcile with Bitget, when it must.
    pub(crate) needs_recovery: Option<String>,
    ended: VecDeque<(u64, String)>,
    events: Vec<VenueEvent>,
    /// How many cancels Bitget refused for having overtaken their placement.
    pub(crate) early_cancel_overtakes: u64,
    /// What the pacing did to the queued requests.
    pub(crate) pacing: PacingStats,
    /// How often the connection modifies go out on was lost.
    conn_epoch: u32,
    /// Orders whose modify's outcome was unknown when last looked at.
    doubted_amends: Vec<String>,
}

impl BitgetOrders {
    pub(crate) fn new(
        instrument: InstrumentId,
        units: OrderUnits,
        run_id: u64,
        stp: BitgetStpModes,
    ) -> Self {
        Self {
            instrument,
            stp,
            units,
            now: Now::default(),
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
            position_steps: 0,
            needs_recovery: None,
            ended: VecDeque::new(),
            events: Vec::new(),
            early_cancel_overtakes: 0,
            pacing: PacingStats::default(),
            conn_epoch: 0,
            doubted_amends: Vec::new(),
        }
    }

    /// The order events since the last call.
    pub(crate) fn take_events(&mut self) -> Vec<VenueEvent> {
        std::mem::take(&mut self.events)
    }

    /// The orders not ended, with their `clientOid`.
    pub(crate) fn open_orders(&self) -> impl Iterator<Item = (&String, &Order)> {
        self.active
            .iter()
            .filter_map(|cloid| Some((cloid, self.orders.get(cloid)?)))
            .filter(|(_, order)| !order.terminal)
    }

    pub(crate) fn has_open_orders(&self) -> bool {
        self.open_orders().next().is_some()
    }

    /// The `clientOid`, and `orderId` once known, of every order not ended
    /// whose placement was written: those Bitget may have.
    pub(crate) fn written_orders(&self) -> impl Iterator<Item = (&str, Option<&str>)> {
        let written = self.open_orders().filter(|(_, order)| !order.unsent());
        written.map(|(cloid, order)| (cloid.as_str(), order.order_id.as_deref()))
    }

    /// What is known of every order not ended, and every fill counted, for
    /// whoever takes the position over. `epoch` is the moment [`Now::mono_ms`]
    /// counts from; the snapshot carries real times, never those counts. The new
    /// order of a modify not seen to apply is listed as never sent: Bitget has
    /// one order, under the entry of the order modified.
    pub(crate) fn snapshot(&self, epoch: Instant) -> OrderSnapshot {
        let tracked = |(cloid, order): (&String, &Order)| TrackedOrder {
            internal_order_id: order.internal_order_id.clone(),
            client_oid: Some(cloid.clone()),
            venue_order_id: order.order_id.as_deref().map(VenueOrderId::from),
            accepted: order.accepted,
            sent_at: order.sent_at_ms.map(|ms| epoch + Duration::from_millis(ms)),
            filled_qty: self.units.steps_to_base(i128::from(order.filled_steps)),
        };
        let children = self.open_orders().filter_map(|(_, order)| {
            let child = order.pending_child()?;
            Some(TrackedOrder::never_sent(child.clone()))
        });
        OrderSnapshot {
            orders: self.open_orders().map(tracked).chain(children).collect(),
            seen_exec_ids: self.seen_exec_ids.clone(),
        }
    }

    pub(crate) fn has_queued_work(&self) -> bool {
        !self.queued_submits.is_empty() || !self.queued_cancels.is_empty()
    }

    /// Whether a request for `id` still waits to be written.
    pub(crate) fn is_queued(&self, id: &InternalOrderId) -> bool {
        let cancels = |order: &Order| order.cancel.untimed.as_ref() == Some(id);
        let cloid = self.by_internal.get(id);
        let Some(order) = cloid.and_then(|cloid| self.orders.get(cloid)) else {
            // The new order of a modify taken back, whose cancel still goes out.
            return self.queued_cancel_orders().any(cancels);
        };
        let is_child = |amend: &QueuedAmend| amend.child == *id;
        order.unsent()
            || order.queued_amend.as_ref().is_some_and(is_child)
            || (cancels(order) && order.cancel_ready())
    }

    /// A placement may still reach the book after an empty REST sweep.
    pub(super) fn has_unconfirmed_placement(&self) -> bool {
        self.open_orders()
            .any(|(_, order)| !order.unsent() && !order.accepted)
    }

    /// Nothing is pending: the session may move to a new connection.
    pub(crate) fn is_quiescent(&self) -> bool {
        let is_quiet = |order: &Order| {
            !order.cancelling()
                && !order.placing
                && (order.accepted || order.acked_at_ms.is_none())
                && order.awaiting_end_ms.is_none()
                && order.ending.is_none()
                && order.unpriced.is_empty()
                && !order.is_amending()
                && !order.watch.in_flight
        };
        self.in_flight.is_empty()
            && !self.has_queued_work()
            && self.open_orders().all(|(_, order)| is_quiet(order))
    }

    /// Queue a strategy placement for the next flush, or refuse it.
    pub(crate) fn submit(&mut self, request: SubmitOrderRequest, now: Now) {
        self.now = now;
        let id = request.internal_order_id.clone();
        if let Err(reason) = self.try_submit(request) {
            let event = rejected(Stamp::Local(now.wall), &id, reason);
            self.events.push(event);
        }
    }

    fn try_submit(&mut self, request: SubmitOrderRequest) -> Result<(), RejectReason> {
        let invalid = |text: String| Err(RejectReason::InvalidOrder(text));
        let (id, instrument) = (request.internal_order_id, request.instrument);
        if instrument != self.instrument {
            return invalid(format!("Bitget does not trade {instrument} here"));
        }
        if self.by_internal.contains_key(&id) {
            return invalid(format!("duplicate order id {id}"));
        }
        let tif = match (request.order_type, request.time_in_force, request.post_only) {
            (OrderType::Ioc, _, true) | (_, TimeInForce::Ioc, true) => {
                return invalid("an IOC order cannot be post-only".to_owned());
            }
            (OrderType::Ioc | OrderType::Limit, TimeInForce::Ioc, false) => Tif::Ioc,
            (OrderType::Limit, TimeInForce::Gtc, true) => Tif::PostOnly,
            (OrderType::Limit, TimeInForce::Gtc, false) => Tif::Gtc,
            (kind, tif, _) => {
                return invalid(format!("Bitget adapter does not support {kind:?} {tif:?}"));
            }
        };
        if self.is_side_doubted(request.side) {
            let reason = "a Bitget modify on the same side is being read back".to_owned();
            return Err(RejectReason::NotSent(reason));
        }
        let checked = self.units.check_order(request.price, request.quantity);
        let (price_ticks, price, quantity_steps, qty) = checked?;
        let cloid = format!("bg_{:016x}_{}", self.run_id, self.next_sequence);
        let side = match request.side {
            Side::Buy => "buy",
            Side::Sell => "sell",
        };
        let time_in_force = match tif {
            Tif::Gtc => "gtc",
            Tif::PostOnly => "post_only",
            Tif::Ioc => "ioc",
        };
        let reduce_only = if request.reduce_only { "yes" } else { "no" };
        let stp = self.stp.of(tif == Tif::PostOnly).placement_field();
        // Like every value Bitget is sent, plain ASCII with nothing to escape.
        let placement = format!(
            r#"{{"symbol":"{}","side":"{side}","orderType":"limit","qty":"{qty}","price":"{price}","timeInForce":"{time_in_force}","reduceOnly":"{reduce_only}","clientOid":"{cloid}"{stp}}}"#,
            self.units.symbol
        );
        self.next_sequence += 1;
        let order = Order {
            internal_order_id: id.clone(),
            root: id.clone(),
            order_id: None,
            side: request.side,
            price: request.price,
            tif,
            reduce_only: request.reduce_only,
            placement,
            price_ticks,
            quantity_steps,
            queued_at_ms: self.now.mono_ms,
            sent_at_ms: None,
            placing: false,
            acked_at_ms: None,
            accepted: false,
            awaiting_end_ms: None,
            cancel: Cancel::default(),
            om_cancel_pending: false,
            cancel_named_parent: false,
            om_pending_fill_ms: None,
            filled_steps: 0,
            exec_ids: Vec::new(),
            unpriced: Vec::new(),
            reported_steps: 0,
            reported_ms: 0,
            ending: None,
            terminal: false,
            ended_updated_ms: None,
            row_updated_ms: None,
            watch: Watch::default(),
            queued_amend: None,
            amend: None,
            child_gone: None,
            om_settled: false,
        };
        self.by_internal.insert(id, cloid.clone());
        self.orders.insert(cloid.clone(), order);
        self.active.push(cloid.clone());
        self.queued_submits.push_back(cloid);
        Ok(())
    }

    /// Take a strategy cancel: queue it, answer it at once, or leave that to
    /// the ending of an order already cancelling or ending.
    pub(crate) fn cancel(&mut self, id: &InternalOrderId, now: Now) {
        self.now = now;
        let at = Stamp::Local(now.wall);
        let cloid = self.by_internal.get(id).cloned().unwrap_or_default();
        let Some(order) = self.orders.get_mut(&cloid) else {
            let reason = RejectReason::OrderNotLive("Bitget order not found for cancel".to_owned());
            self.events.push(cancel_rejected(at, id, reason));
            return;
        };
        if order.terminal {
            return;
        }
        if order.unsent() {
            // Never written: drop it and answer both locally.
            self.end_order(&cloid, None);
            self.events.push(cancel_accepted(at, id));
            return;
        }
        // A modify not written yet is not sent for an order about to go.
        self.drop_queued_amend(&cloid, None);
        let Some(order) = self.orders.get_mut(&cloid) else {
            return;
        };
        order.note_cancel(id);
        let covered = order.om_cancel_pending || order.ending.is_some();
        order.om_cancel_pending = true;
        if !covered {
            order.cancel.untimed = Some(id.clone());
            order.cancel.state = CancelState::Queued;
            order.cancel.queued_at_ms = now.mono_ms;
            self.queued_cancels.push_back(cloid);
        }
    }

    /// Put the queued cancels that matter most first, for when the pacing lets
    /// only some of them go: those of orders that reduce the position, which a
    /// protective IOC may be waiting for, in the order they were asked for;
    /// then those of opening orders, the best priced of each side first, as
    /// the nearest to the touch.
    pub(crate) fn rank_cancels(&mut self) {
        if self.queued_cancels.len() < 2 {
            return;
        }
        let mut ranked = VecDeque::with_capacity(self.queued_cancels.len());
        let (mut buys, mut sells) = (Vec::new(), Vec::new());
        for cloid in std::mem::take(&mut self.queued_cancels) {
            match self.orders.get(&cloid) {
                None => {}
                Some(order) if self.reduces(order) => ranked.push_back(cloid),
                Some(order) => match order.side {
                    Side::Buy => buys.push((order.price, cloid)),
                    Side::Sell => sells.push((order.price, cloid)),
                },
            }
        }
        buys.sort_by(|a, b| b.0.total_cmp(&a.0));
        sells.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (mut buys, mut sells) = (buys.into_iter(), sells.into_iter());
        loop {
            let level = [buys.next(), sells.next()];
            if level.iter().all(Option::is_none) {
                break;
            }
            ranked.extend(level.into_iter().flatten().map(|(_, cloid)| cloid));
        }
        self.queued_cancels = ranked;
    }

    fn queued_cancel_orders(&self) -> impl Iterator<Item = &Order> {
        self.queued_cancels
            .iter()
            .filter_map(|cloid| self.orders.get(cloid))
            .filter(|order| order.cancel_ready())
    }

    pub(crate) fn ready_cancels(&self) -> usize {
        // A refused batch retries individually, even behind fresh cancels.
        let mut ready = self.queued_cancel_orders();
        match ready.next() {
            None => 0,
            Some(order) if order.cancel.single => 1,
            Some(_) => 1 + ready.take_while(|order| !order.cancel.single).count(),
        }
    }

    /// Whether `order` is on the side that brings the position to zero.
    fn is_toward_zero(&self, order: &Order) -> bool {
        match order.side {
            Side::Buy => self.position_steps < 0,
            Side::Sell => self.position_steps > 0,
        }
    }

    /// Whether `order` reduces the position: one sent as `reduceOnly`, or one
    /// on the side that brings the position to zero.
    fn reduces(&self, order: &Order) -> bool {
        order.reduce_only || self.is_toward_zero(order)
    }

    /// The oldest queued placement that reduces the position.
    fn next_reducing(&self) -> Option<usize> {
        let mut queued = self.queued_submits.iter();
        queued.position(|cloid| {
            let order = self.orders.get(cloid);
            order.is_some_and(|order| self.reduces(order))
        })
    }

    /// The oldest queued placement or modify that does not, and since when it
    /// has waited.
    fn oldest_opening(&self) -> Option<(&String, u64)> {
        self.queued_submits.iter().find_map(|cloid| {
            let order = self.orders.get(cloid)?;
            let since_ms = order.waits_since_ms()?;
            (!self.reduces(order)).then_some((cloid, since_ms))
        })
    }

    /// Since when it has waited.
    pub(crate) fn oldest_opening_ms(&self) -> Option<u64> {
        self.oldest_opening().map(|(_, since_ms)| since_ms)
    }

    /// Give it up, held back by our own rate limit for `waited`: known never
    /// to have been sent. The order of a modify rests on as it was.
    pub(crate) fn drop_oldest_opening(&mut self, waited: Duration, now: Now) {
        self.now = now;
        let Some((cloid, _)) = self.oldest_opening() else {
            return;
        };
        let cloid = cloid.clone();
        let waited = waited.as_millis();
        let text = format!("dropped after waiting {waited} ms on our own Bitget order rate cap");
        self.refuse_unwritten(&cloid, RejectReason::LocalPacerDropped(text));
        self.pacing.dropped_openings += 1;
    }

    /// Refuse the placement or modify [`Self::build_submit`] would write next,
    /// which our own rate limit holds back: known never to have been sent. An
    /// IOC is kept, and the answer then `false`.
    pub(crate) fn refuse_next_held(&mut self, allow_opening: bool, now: Now) -> bool {
        let at = self.next_reducing().or(allow_opening.then_some(0));
        let next = at.and_then(|at| self.queued_submits.get(at)).cloned();
        let Some(cloid) = next.filter(|cloid| self.orders.get(cloid).is_some_and(Order::rests))
        else {
            return false;
        };
        self.refuse_held(&cloid, now);
        true
    }

    /// [`Self::refuse_next_held`] for every queued placement and modify of a
    /// class that is `held`, but for openings that are locked anyway.
    pub(crate) fn refuse_all_held(
        &mut self,
        mut held: impl FnMut(RequestClass) -> bool,
        openings_locked: bool,
        now: Now,
    ) {
        let queued = self.queued_submits.iter();
        let refused = queued.filter(|cloid| {
            self.orders.get(*cloid).is_some_and(|order| {
                let reduces = self.reduces(order);
                let waits = !order.rests() || (openings_locked && !reduces);
                !waits && held(RequestClass::of_placement(reduces))
            })
        });
        for cloid in refused.cloned().collect::<Vec<_>>() {
            self.refuse_held(&cloid, now);
        }
    }

    fn refuse_held(&mut self, cloid: &str, now: Now) {
        self.now = now;
        let Some(order) = self.orders.get(cloid) else {
            return;
        };
        let (reduces, amends) = (self.reduces(order), !order.unsent());
        let (what, dropped) = match (amends, reduces) {
            (true, _) => ("amend", &mut self.pacing.dropped_fail_fast_amends),
            (_, true) => ("reduce", &mut self.pacing.dropped_fail_fast_reducings),
            _ => ("open", &mut self.pacing.dropped_fail_fast_openings),
        };
        *dropped += 1;
        let text = format!("fail_fast {what}: held back by our own Bitget order rate cap");
        self.refuse_unwritten(cloid, RejectReason::LocalPacerDropped(text));
    }

    /// The class of the next request to write, if any is queued.
    pub(crate) fn next_class(&self) -> Option<RequestClass> {
        if self.ready_cancels() > 0 {
            return Some(RequestClass::EscapeCancel);
        }
        self.next_placement_reduces()
            .map(RequestClass::of_placement)
    }

    /// Whether the next placement to write reduces the position, if any is
    /// queued: those that do go first.
    pub(crate) fn next_placement_reduces(&self) -> Option<bool> {
        let queued = !self.queued_submits.is_empty();
        queued.then(|| self.next_reducing().is_some())
    }

    /// The frame that sends `request`, its `args` one order each.
    fn frame(&mut self, request: InFlightEntry, args: &str, ids: Vec<InternalOrderId>) -> Frame {
        let topic = match &request.kind {
            InFlight::Place(_) => "place-order",
            InFlight::Cancel(_) => "cancel-order",
            InFlight::BatchCancel(_) => "batch-cancel",
            InFlight::Modify { .. } => "modify-order",
        };
        let id = self.next_request;
        self.next_request += 1;
        let text = format!(
            r#"{{"op":"trade","id":"{id}","topic":"{topic}","category":"{WS_CATEGORY}","args":[{args}]}}"#
        );
        self.in_flight.insert(id.to_string(), request);
        Frame { text, ids }
    }

    /// Up to `max` ready cancels as one frame: `cancel-order` when `max` is
    /// one, else `batch-cancel`.
    pub(crate) fn build_cancel(&mut self, max: usize, now: Now) -> Option<Frame> {
        self.build_cancel_on(TradeLane::Primary, max, now)
    }

    /// [`Self::build_cancel`], to be written on `lane`.
    pub(crate) fn build_cancel_on(
        &mut self,
        lane: TradeLane,
        max: usize,
        now: Now,
    ) -> Option<Frame> {
        let (mut cloids, mut requests) = (Vec::new(), Vec::new());
        let mut args = String::with_capacity(64 * max.min(MAX_BATCH_CANCEL));
        while cloids.len() < max.min(MAX_BATCH_CANCEL) {
            let Some(cloid) = self.queued_cancels.pop_front() else {
                break;
            };
            let order = self.orders.get_mut(&cloid);
            let Some(order) = order.filter(|order| order.cancel_ready()) else {
                continue;
            };
            let waited_ms = now.mono_ms.saturating_sub(order.cancel.queued_at_ms);
            self.pacing.cancel_waited(waited_ms);
            order.cancel.state = CancelState::Sent(now.mono_ms);
            order.cancel.early = order.placing && !order.accepted;
            order.cancel.single = false;
            requests.extend(order.cancel.untimed.take());
            let (comma, symbol) = (if args.is_empty() { "" } else { "," }, &self.units.symbol);
            let _ = write!(
                args,
                r#"{comma}{{"symbol":"{symbol}","clientOid":"{cloid}"}}"#
            );
            cloids.push(cloid);
        }
        let kind = match max {
            1 => InFlight::Cancel(cloids.pop()?),
            _ if cloids.is_empty() => return None,
            _ => InFlight::BatchCancel(cloids),
        };
        let request = InFlightEntry {
            kind,
            lane,
            is_primary_place: false,
            sent_mono_ms: now.mono_ms,
            probed: false,
        };
        Some(self.frame(request, &args, requests))
    }

    /// The next queued placement as a `place-order` frame: one that reduces
    /// the position first, then (if `allow_opening`) the oldest.
    pub(crate) fn build_submit(&mut self, allow_opening: bool, now: Now) -> Option<Frame> {
        let at = self.next_reducing().or(allow_opening.then_some(0))?;
        self.build_submit_at(at, TradeLane::Primary, now)
    }

    /// The queued placement or modify at `at` as a frame to be written on
    /// `lane`.
    fn build_submit_at(&mut self, at: usize, lane: TradeLane, now: Now) -> Option<Frame> {
        let cloid = self.queued_submits.remove(at)?;
        let order = self.orders.get_mut(&cloid)?;
        if !order.unsent() {
            return self.build_amend(cloid, lane, now);
        }
        order.placing = true;
        order.sent_at_ms = Some(now.mono_ms);
        let ids = vec![order.internal_order_id.clone()];
        let args = std::mem::take(&mut order.placement);
        let request = InFlightEntry {
            is_primary_place: !order.reduce_only,
            kind: InFlight::Place(cloid),
            lane,
            sent_mono_ms: now.mono_ms,
            probed: false,
        };
        Some(self.frame(request, &args, ids))
    }

    /// `batch-cancel` frames naming every open order, for a shutdown.
    pub(crate) fn cancel_all_frames(&mut self, now: Now) -> Vec<Frame> {
        self.now = now;
        for cloid in self.active.clone() {
            self.drop_queued_amend(&cloid, None);
            if let Some(order) = self.orders.get_mut(&cloid)
                && !order.unsent()
                && !order.cancelling()
            {
                order.om_cancel_pending = true;
                order.note_cancel_of_all();
                self.requeue_cancel(&cloid, false);
            }
        }
        std::iter::from_fn(|| self.build_cancel(self.ready_cancels(), now)).collect()
    }

    /// A lost connection: refuse what was not written, and leave the rest to
    /// recovery.
    pub(crate) fn clear_on_disconnect(&mut self, now: Now) {
        self.now = now;
        for cloid in std::mem::take(&mut self.queued_submits) {
            self.refuse_queued(&cloid, "Bitget connection lost");
        }
        self.queued_cancels.clear();
        self.in_flight.clear();
        for cloid in &self.active {
            if let Some(order) = self.orders.get_mut(cloid) {
                order.cancel = Cancel::default();
                order.watch = Watch::default();
            }
        }
        self.doubt_lost_amends();
    }

    /// Refuse the queued placement or modify of `cloid` as not sent.
    fn refuse_queued(&mut self, cloid: &str, why: &str) {
        self.refuse_unwritten(cloid, RejectReason::NotSent(why.to_owned()));
    }

    /// Refuse the queued placement or modify of `cloid`, never written. A
    /// modify's order rests on.
    fn refuse_unwritten(&mut self, cloid: &str, reason: RejectReason) {
        if self.orders.get(cloid).is_some_and(Order::unsent) {
            self.reject(cloid, reason, Stamp::Local(self.now.wall), None);
        } else {
            self.drop_queued_amend(cloid, Some(reason));
        }
    }

    /// Queue another cancel of an order the manager still holds cancelling.
    fn requeue_cancel(&mut self, cloid: &str, single: bool) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.terminal || order.ending.is_some() || !order.om_cancel_pending {
            return;
        }
        order.cancel.single |= single;
        order.cancel.retry_due_ms = None;
        if order.cancel.state != CancelState::Queued {
            order.cancel.state = CancelState::Queued;
            order.cancel.queued_at_ms = self.now.mono_ms;
            self.queued_cancels.push_back(cloid.to_owned());
        }
    }

    fn recover(&mut self, reason: String) {
        self.needs_recovery.get_or_insert(reason);
    }

    /// End `cloid` if Bitget reported it ended and the fills add up exactly.
    fn try_finish(&mut self, cloid: &str) -> Checked {
        let order = self.orders.get(cloid);
        let Some((order, at)) = order.and_then(|order| Some((order, order.ending?))) else {
            return Ok(());
        };
        let id = &order.internal_order_id;
        let (counted, reported) = (order.counted_steps(), order.reported_steps);
        if counted > reported {
            bail!("Bitget order {id} filled {counted} steps, more than the {reported} reported");
        }
        if order.filled_steps < reported {
            return Ok(());
        }
        if order.filled_steps < order.quantity_steps && !order.om_settled {
            let cancelling = order.om_cancel_pending && !order.cancel_named_parent;
            self.events.push(if cancelling {
                cancel_accepted(at, id)
            } else {
                at.event(OrderEvent::Expired {
                    timestamp: at.timestamp(),
                    internal_order_id: id.clone(),
                    transaction_hash: None,
                })
            });
        }
        if let Some(child) = &order.child_gone {
            self.events
                .push(rejected(at, child, RejectReason::ReplacedOrderGone));
        }
        let updated = order.ended_updated_ms;
        self.end_order(cloid, updated);
        Ok(())
    }

    /// End `cloid` with a refusal.
    fn reject(&mut self, cloid: &str, reason: RejectReason, at: Stamp, updated_ms: Option<u64>) {
        if let Some(order) = self.orders.get(cloid) {
            let event = rejected(at, &order.internal_order_id, reason);
            self.events.push(event);
            self.end_order(cloid, updated_ms);
        }
    }

    /// Mark `cloid` ended, at Bitget's `updated_ms` when it gave one: nothing
    /// more is queued, retried, read, or awaited for it.
    fn end_order(&mut self, cloid: &str, updated_ms: Option<u64>) {
        let Some(order) = self.orders.get_mut(cloid) else {
            return;
        };
        if order.unsent() || order.queued_amend.is_some() {
            self.queued_submits.retain(|queued| queued != cloid);
        }
        let children = [order.child_gone.take(), order.pending_child().cloned()];
        for child in children.into_iter().flatten() {
            self.by_internal.remove(&child);
        }
        order.queued_amend = None;
        order.terminal = true;
        order.placing = false;
        order.ending = None;
        order.unpriced.clear();
        order.ended_updated_ms = updated_ms;
        order.cancel = Cancel::default();
        order.om_pending_fill_ms = None;
        order.watch = Watch::default();
        self.queued_cancels.retain(|queued| queued != cloid);
        self.forget_requests(cloid, true, true);
        self.ended.push_back((self.now.mono_ms, cloid.to_owned()));
    }

    /// Stop waiting for answers about `cloid`: one that still comes is ignored.
    fn forget_requests(&mut self, cloid: &str, placement: bool, cancels: bool) {
        self.in_flight.retain(|_, request| match &mut request.kind {
            InFlight::Place(of) => !placement || of != cloid,
            InFlight::Cancel(of) => !cancels || of != cloid,
            InFlight::BatchCancel(of) => {
                of.retain(|of| !cancels || of != cloid);
                !of.is_empty()
            }
            InFlight::Modify { client_oid, .. } => !(placement && cancels) || client_oid != cloid,
        });
    }

    /// Forget orders ended more than [`ENDED_RETENTION_MS`] ago.
    fn prune(&mut self) {
        let old = |ended: &mut (u64, String)| ended.0 + ENDED_RETENTION_MS <= self.now.mono_ms;
        while let Some((_, cloid)) = self.ended.pop_front_if(old) {
            if let Some(order) = self.orders.remove(&cloid) {
                self.by_internal.remove(&order.internal_order_id);
                for exec_id in &order.exec_ids {
                    self.seen_exec_ids.remove(exec_id);
                }
            }
        }
    }
}

fn rejected(at: Stamp, id: &InternalOrderId, reason: RejectReason) -> VenueEvent {
    at.event(OrderEvent::Rejected {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        reason,
        transaction_hash: None,
    })
}

fn cancel_accepted(at: Stamp, id: &InternalOrderId) -> VenueEvent {
    at.event(OrderEvent::CancelAccepted {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        transaction_hash: None,
    })
}

fn cancel_rejected(at: Stamp, id: &InternalOrderId, reason: RejectReason) -> VenueEvent {
    at.event(OrderEvent::CancelRejected {
        timestamp: at.timestamp(),
        internal_order_id: id.clone(),
        reason,
        transaction_hash: None,
    })
}
