//! Order entry off the strategy thread, shared by every venue whose I/O blocks
//! (Crystal's RPC) or runs async (HelloTrade's websocket).
//!
//! The venue's own client runs on a worker thread. [`WorkerVenue`] is the
//! strategy's side: it only enqueues requests and drains events, so the
//! strategy never waits on the network. The worker reports order events as
//! they arrive, when each request went out, and, at most once, a fatal error
//! that latches the venue unhealthy. Every report wakes the live loop
//! (`live_wake`), so it is taken without waiting for market data, and each
//! event carries when the worker had it as its `answer_observed_ts`.
//!
//! The strategy holds each action record until the worker times its request,
//! so the record carries the send times. A worker must therefore time every
//! request, including one nothing is sent for, or its record is never
//! written; [`UntimedRequests`] keeps that account for a worker that queues
//! requests before sending them.

use crate::evm::gas_spent::GasSpent;
use monte_core::{
    ActionLifecycleTimestamps, InternalOrderId, ResponseLifecycleTimestamps, Timestamp,
};
use monte_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest, TimedActionLifecycle, TimedOrderEvent, VenueTime,
    live_wake,
};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

/// Requests queued ahead of the worker; a full queue is an error, never a block.
pub(crate) const COMMAND_CAPACITY: usize = 1024;

/// A request for the worker. Dropping the [`WorkerVenue`] closes the queue,
/// which tells the worker to stop.
pub(crate) enum WorkerCommand {
    Submit(SubmitOrderRequest),
    Replace(ReplaceOrderRequest),
    Cancel(CancelOrderRequest),
    /// A graceful shutdown's cancels for one instrument, for the venue's
    /// cancel-all. A venue without one handles each as a [`Self::Cancel`].
    CancelAll(Vec<CancelOrderRequest>),
}

impl WorkerCommand {
    /// The orders the strategy's action records for this request are keyed
    /// by: for a replace, the new order.
    pub(crate) fn internal_order_ids(&self) -> Vec<&InternalOrderId> {
        match self {
            Self::Submit(request) => vec![&request.internal_order_id],
            Self::Replace(request) => vec![&request.submit.internal_order_id],
            Self::Cancel(request) => vec![&request.internal_order_id],
            Self::CancelAll(requests) => requests
                .iter()
                .map(|request| &request.internal_order_id)
                .collect(),
        }
    }

    /// The events the order manager expects when the venue refuses this
    /// request before sending it. A refused replace leaves the parent resting
    /// and rejects the new order.
    pub(crate) fn rejected(&self, timestamp: Timestamp, reason: RejectReason) -> Vec<OrderEvent> {
        match self {
            Self::Submit(request) => vec![OrderEvent::Rejected {
                timestamp,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }],
            Self::Replace(request) => request
                .replacement()
                .rejected(timestamp, reason, None)
                .into(),
            Self::Cancel(request) => vec![OrderEvent::CancelRejected {
                timestamp,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            }],
            Self::CancelAll(requests) => requests
                .iter()
                .map(|request| OrderEvent::CancelRejected {
                    timestamp,
                    internal_order_id: request.internal_order_id.clone(),
                    reason: reason.clone(),
                    transaction_hash: None,
                })
                .collect(),
        }
    }
}

/// The events the order manager expects when a venue refuses a flattened
/// [`monte_execution::OrderRequest`] before sending it.
pub(crate) fn reject_order_request(
    request: &monte_execution::OrderRequest,
    timestamp: Timestamp,
    reason: RejectReason,
) -> Vec<OrderEvent> {
    match request {
        monte_execution::OrderRequest::Submit(req) => vec![OrderEvent::Rejected {
            timestamp,
            internal_order_id: req.internal_order_id.clone(),
            reason,
            transaction_hash: None,
        }],
        monte_execution::OrderRequest::Cancel(req) => vec![OrderEvent::CancelRejected {
            timestamp,
            internal_order_id: req.internal_order_id.clone(),
            reason,
            transaction_hash: None,
        }],
        monte_execution::OrderRequest::Replace(req) => {
            req.replacement().rejected(timestamp, reason, None).into()
        }
    }
}

pub(crate) enum QueueError {
    Full,
    Disconnected,
}

/// The worker's inbound queue, as the strategy thread fills it: a std channel
/// for a blocking worker, a tokio channel for an async one.
pub(crate) trait CommandQueue: Send {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError>;
}

impl CommandQueue for SyncSender<WorkerCommand> {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        self.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => QueueError::Full,
            TrySendError::Disconnected(_) => QueueError::Disconnected,
        })
    }
}

impl CommandQueue for tokio::sync::mpsc::Sender<WorkerCommand> {
    fn try_push(&self, command: WorkerCommand) -> Result<(), QueueError> {
        use tokio::sync::mpsc::error::TrySendError;
        self.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => QueueError::Full,
            TrySendError::Closed(_) => QueueError::Disconnected,
        })
    }
}

/// An order event and the venue's own time for it, where the venue gave
/// one: the time in its message off chain, the block's time on chain. It
/// becomes the response's `venue_ts`, which never holds our clock. An event
/// built from a plain `OrderEvent` has none: a local refusal, a lost
/// connection, a state read back over REST without a time.
#[derive(Clone, Debug, PartialEq)]
pub struct VenueEvent {
    pub event: OrderEvent,
    pub venue_ts: Option<Timestamp>,
    /// The venue's time for the event comes later, as a [`VenueTime`] the
    /// worker reports with [`WorkerOutput::venue_time`].
    pub venue_ts_follows: bool,
}

impl VenueEvent {
    /// `event`, whose timestamp is the venue's own time.
    pub fn venue(event: OrderEvent) -> Self {
        let venue_ts = Some(event.timestamp());
        Self {
            event,
            venue_ts,
            venue_ts_follows: false,
        }
    }

    /// `event`, stamped with our clock: the venue gave no time for it.
    pub fn local(event: OrderEvent) -> Self {
        Self {
            event,
            venue_ts: None,
            venue_ts_follows: false,
        }
    }

    /// `event`, stamped with our clock, whose venue time the venue sends in
    /// a later message: the worker owes a [`VenueTime`] for it.
    pub fn venue_time_follows(event: OrderEvent) -> Self {
        Self {
            event,
            venue_ts: None,
            venue_ts_follows: true,
        }
    }
}

impl From<OrderEvent> for VenueEvent {
    fn from(event: OrderEvent) -> Self {
        Self::local(event)
    }
}

/// When the venue did something: its own time, where its message gave one,
/// or else ours when the message came. Only the venue's goes into a
/// response's `venue_ts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stamp {
    Venue(Timestamp),
    Local(Timestamp),
}

impl Stamp {
    /// The venue's time in milliseconds, `ms`, or ours, `now`, if it gave
    /// none.
    pub(crate) fn from_ms(ms: Option<u64>, now: Timestamp) -> Self {
        ms.filter(|&ms| ms > 0)
            .map_or(Self::Local(now), |ms| Self::Venue(ms * 1_000_000))
    }

    /// The venue's time in microseconds, `us`, or ours, `now`, if it gave
    /// none.
    pub(crate) fn from_us(us: Option<u64>, now: Timestamp) -> Self {
        us.filter(|&us| us > 0)
            .map_or(Self::Local(now), |us| Self::Venue(us * 1_000))
    }

    pub(crate) fn timestamp(self) -> Timestamp {
        match self {
            Self::Venue(timestamp) | Self::Local(timestamp) => timestamp,
        }
    }

    /// `event`, stamped with this time, as a [`VenueEvent`].
    pub(crate) fn event(self, event: OrderEvent) -> VenueEvent {
        match self {
            Self::Venue(_) => VenueEvent::venue(event),
            Self::Local(_) => VenueEvent::local(event),
        }
    }
}

/// What a worker reports back to the strategy thread.
#[derive(Clone)]
pub(crate) struct WorkerOutput {
    events: Sender<TimedOrderEvent>,
    timings: Sender<TimedActionLifecycle>,
    venue_times: Sender<VenueTime>,
    fatal: Sender<ExecutionError>,
    stopped: bool,
}

impl WorkerOutput {
    /// Report `event`, stamped with now as the moment the venue's answer was
    /// seen: a sync send's return, a log poll's find, an API reply. A plain
    /// `OrderEvent` carries no venue time; see [`VenueEvent`].
    pub(crate) fn emit(&self, event: impl Into<VenueEvent>) {
        self.send_event(event.into(), now_timestamp_ns());
        live_wake::wake();
    }

    /// Report `events`, all seen now, with one wake.
    pub(crate) fn emit_all<E: Into<VenueEvent>>(&self, events: impl IntoIterator<Item = E>) {
        let observed = now_timestamp_ns();
        for event in events {
            self.send_event(event.into(), observed);
        }
        live_wake::wake();
    }

    fn send_event(&self, event: VenueEvent, observed: Timestamp) {
        let timing = ResponseLifecycleTimestamps {
            answer_observed_ts: Some(observed),
            venue_ts: event.venue_ts,
            ..ResponseLifecycleTimestamps::default()
        };
        let _ = self.events.send(TimedOrderEvent {
            event: event.event,
            timing,
            venue_ts_follows: event.venue_ts_follows,
        });
    }

    /// Report the venue's time for a response reported with
    /// `venue_ts_follows`, or `None` once none will come. Each such
    /// response gets exactly one, before any later event of its order.
    pub(crate) fn venue_time(
        &self,
        internal_order_id: InternalOrderId,
        venue_ts: Option<Timestamp>,
    ) {
        let _ = self.venue_times.send(VenueTime {
            internal_order_id,
            venue_ts,
        });
        live_wake::wake();
    }

    /// Report when the request for `internal_order_id` went out. Every
    /// request must be timed, one answered without a send with default
    /// timing, or its action record is never written.
    pub(crate) fn time(
        &self,
        internal_order_id: InternalOrderId,
        timing: ActionLifecycleTimestamps,
    ) {
        let _ = self
            .timings
            .send(TimedActionLifecycle::new(internal_order_id, timing));
        // A deferred action record is written when its timing is taken.
        live_wake::wake();
    }

    /// Time `command`'s requests, answered without a send.
    pub(crate) fn answered_locally(&self, command: &WorkerCommand) {
        for internal_order_id in command.internal_order_ids() {
            self.time(
                internal_order_id.clone(),
                ActionLifecycleTimestamps::default(),
            );
        }
    }

    /// Report `fatal` and stop acting on requests. Only the first is reported.
    pub(crate) fn stop(&mut self, fatal: ExecutionError) {
        if !self.stopped {
            self.stopped = true;
            let _ = self.fatal.send(fatal);
            live_wake::wake();
        }
    }

    /// Set once a fatal is reported; the worker then only drains commands.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped
    }
}

/// The requests a worker has taken but not timed, one entry each, oldest
/// first: those it has queued to send. Each is timed when it goes out, or
/// with default timing as soon as nothing will be sent for it.
#[derive(Default)]
pub(crate) struct UntimedRequests {
    untimed: Vec<InternalOrderId>,
}

impl UntimedRequests {
    /// Account for `command`'s requests, taken from the strategy.
    pub(crate) fn take(&mut self, command: &WorkerCommand) {
        self.untimed
            .extend(command.internal_order_ids().into_iter().cloned());
    }

    /// Account for a single request ID taken from the strategy.
    pub(crate) fn take_id(&mut self, internal_order_id: InternalOrderId) {
        self.untimed.push(internal_order_id);
    }

    /// Time a single previously taken request with default timing when nothing
    /// was sent for it (e.g. signing failed before the network write).
    pub(crate) fn not_sent(&mut self, output: &WorkerOutput, internal_order_id: &InternalOrderId) {
        let Some(at) = self.untimed.iter().position(|id| id == internal_order_id) else {
            return;
        };
        self.untimed.remove(at);
        output.time(
            internal_order_id.clone(),
            ActionLifecycleTimestamps::default(),
        );
    }

    /// Time the requests a send carried, oldest first: it started at
    /// `started` and returned at `done`, `None` when it failed. An ID not
    /// taken, such as a replace's cancel of its old order, is skipped.
    pub(crate) fn sent<'a>(
        &mut self,
        output: &WorkerOutput,
        requests: impl IntoIterator<Item = &'a InternalOrderId>,
        started: Timestamp,
        done: Option<Timestamp>,
    ) {
        for internal_order_id in requests {
            let Some(at) = self.untimed.iter().position(|id| id == internal_order_id) else {
                continue;
            };
            self.untimed.remove(at);
            output.time(
                internal_order_id.clone(),
                ActionLifecycleTimestamps {
                    send_start_ts: Some(started),
                    send_done_ts: done,
                    ..ActionLifecycleTimestamps::default()
                },
            );
        }
    }

    /// Time with default timing every request `is_queued` says nothing will
    /// be sent for: refused, already covered by a request sent, or settled
    /// before it went out.
    pub(crate) fn settle(
        &mut self,
        output: &WorkerOutput,
        is_queued: impl Fn(&InternalOrderId) -> bool,
    ) {
        if self.untimed.is_empty() {
            return;
        }
        let (queued, unsent): (Vec<_>, Vec<_>) = std::mem::take(&mut self.untimed)
            .into_iter()
            .partition(|internal_order_id| is_queued(internal_order_id));
        self.untimed = queued;
        for internal_order_id in unsent {
            output.time(internal_order_id, ActionLifecycleTimestamps::default());
        }
    }

    /// Time every request still untimed with default timing: the worker is
    /// stopping and will send none of them.
    pub(crate) fn drain(&mut self, output: &WorkerOutput) {
        self.settle(output, |_| false);
    }
}

/// A venue whose client runs on its own thread. See the module docs.
pub struct WorkerVenue {
    name: &'static str,
    /// Reports on the worker's own channels what the strategy's side answers
    /// without it.
    local: WorkerOutput,
    /// `None` only while dropping, so the worker sees the queue close.
    commands: Option<Box<dyn CommandQueue>>,
    events: Receiver<TimedOrderEvent>,
    timings: Receiver<TimedActionLifecycle>,
    venue_times: Receiver<VenueTime>,
    fatal: Receiver<ExecutionError>,
    health: Option<ExecutionError>,
    /// What the worker's sends have spent on gas; zero on a venue without gas.
    gas_spent: GasSpent,
    worker: Option<JoinHandle<()>>,
}

impl WorkerVenue {
    /// Start `run` on a thread named `thread_name`. `commands` is the sending
    /// half of the queue `run` reads from; `name` labels errors and logs.
    pub(crate) fn spawn(
        name: &'static str,
        thread_name: &str,
        commands: impl CommandQueue + 'static,
        run: impl FnOnce(WorkerOutput) + Send + 'static,
    ) -> Result<Self, ExecutionError> {
        let (event_tx, events) = mpsc::channel();
        let (timing_tx, timings) = mpsc::channel();
        let (venue_time_tx, venue_times) = mpsc::channel();
        let (fatal_tx, fatal) = mpsc::channel();
        let output = WorkerOutput {
            events: event_tx,
            timings: timing_tx,
            venue_times: venue_time_tx,
            fatal: fatal_tx,
            stopped: false,
        };
        let local = output.clone();
        let worker = thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || run(output))
            .map_err(|_| ExecutionError::new(format!("cannot start the {name} venue thread")))?;
        Ok(Self {
            name,
            local,
            commands: Some(Box::new(commands)),
            events,
            timings,
            venue_times,
            fatal,
            health: None,
            gas_spent: GasSpent::default(),
            worker: Some(worker),
        })
    }

    /// Report `gas_spent`, which the worker's sends add to.
    pub(crate) fn with_gas_spent(mut self, gas_spent: GasSpent) -> Self {
        self.gas_spent = gas_spent;
        self
    }

    /// What the worker's sends have spent on gas so far.
    pub fn gas_spent(&self) -> &GasSpent {
        &self.gas_spent
    }

    /// The venue's name, e.g. `Crystal`.
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn enqueue(&mut self, command: WorkerCommand) -> Result<(), ExecutionError> {
        self.check_health()?;
        let Some(commands) = &self.commands else {
            return Err(self.error("venue thread has stopped"));
        };
        commands.try_push(command).map_err(|error| match error {
            QueueError::Full => self.error("request queue is full"),
            QueueError::Disconnected => self.error("venue thread has stopped"),
        })
    }

    fn error(&self, message: &str) -> ExecutionError {
        ExecutionError::new(format!("{} {message}", self.name))
    }

    /// Queue `command`, which places an order, unless the venue's adapter
    /// would drop something the order asks for (`refusal`, from
    /// [`SubmitOrderRequest::refusal`]): then answer it here, before the
    /// adapter sees it. Every worker venue passes this check, so an adapter
    /// that reads neither `reduce_only` nor `priority_fee_rate` never gets an
    /// order that sets it.
    fn enqueue_order(
        &mut self,
        refusal: Option<RejectReason>,
        command: WorkerCommand,
    ) -> Result<(), ExecutionError> {
        let Some(reason) = refusal else {
            return self.enqueue(command);
        };
        self.check_health()?;
        self.local
            .emit_all(command.rejected(now_timestamp_ns(), reason));
        self.local.answered_locally(&command);
        Ok(())
    }
}

impl ExecutionVenue for WorkerVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue_order(request.refusal(), WorkerCommand::Submit(request))
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue_order(request.submit.refusal(), WorkerCommand::Replace(request))
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.enqueue(WorkerCommand::Cancel(request))
    }

    /// One command, so the worker can send the venue's cancel-all; a worker
    /// whose venue has none sends each cancel.
    fn cancel_all(&mut self, cancels: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        if cancels.is_empty() {
            return Ok(());
        }
        self.enqueue(WorkerCommand::CancelAll(cancels))
            .map_err(BatchSendError::from)
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.try_iter().map(|timed| timed.event).collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.events.try_iter().collect()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        true
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.timings.try_iter().collect()
    }

    fn poll_venue_times(&mut self) -> Vec<VenueTime> {
        self.venue_times.try_iter().collect()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if self.health.is_none() {
            // Read first: a worker reports its fatal before it finishes. One
            // that finished without any, as by a panic, trades no more either.
            let finished = self.worker.as_ref().is_some_and(JoinHandle::is_finished);
            self.health = self
                .fatal
                .try_recv()
                .ok()
                .or_else(|| finished.then(|| self.error("venue thread has stopped")));
        }
        self.health.clone().map_or(Ok(()), Err)
    }
}

impl Drop for WorkerVenue {
    fn drop(&mut self) {
        self.commands = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(crate) fn now_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

/// Wait for `count` action timings from `venue`, and say for each whose it
/// is and whether it was sent: with a start and a later answer, or with
/// neither. Half a send fails the test.
#[cfg(test)]
pub(crate) fn wait_for_timings(
    venue: &mut impl ExecutionVenue,
    count: usize,
) -> Vec<(String, bool)> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut timings = Vec::new();
    while timings.len() < count {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out; timings so far: {timings:?}"
        );
        timings.extend(venue.poll_action_lifecycle_timestamps());
        thread::sleep(std::time::Duration::from_millis(2));
    }
    timings
        .iter()
        .map(|timed| {
            let timing = &timed.timing;
            let sent = match (timing.send_start_ts, timing.send_done_ts) {
                (Some(start), Some(done)) => {
                    assert!(start <= done, "{timing:?}");
                    true
                }
                (None, None) => false,
                _ => panic!("half a send: {timing:?}"),
            };
            (timed.internal_order_id.as_str().to_owned(), sent)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce};
    use monte_execution::FatalKind;

    fn submit(internal_order_id: &str) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(internal_order_id),
            actor_id: ActorId::from("test"),
            instrument: InstrumentId::from("TEST.TEST"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 1.0,
            quantity: 1.0,
            post_only: true,
            reference_price: None,
            reduce_only: false,
            priority_fee_rate: None,
        }
    }

    /// The worker times each request it handles; the strategy side reports
    /// those timings and holds action records for them.
    #[test]
    fn timings_from_the_worker_reach_the_strategy() {
        let (commands, command_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
        let venue = WorkerVenue::spawn("Test", "test-venue", commands, move |output| {
            while let Ok(command) = command_rx.recv() {
                let timing = ActionLifecycleTimestamps {
                    send_start_ts: Some(7),
                    ..ActionLifecycleTimestamps::default()
                };
                output.time(command.internal_order_ids()[0].clone(), timing);
            }
        })
        .unwrap();
        let mut venue = venue;
        assert!(venue.defers_action_records_until_timing());

        venue.submit(submit("a")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let timings = loop {
            let timings = venue.poll_action_lifecycle_timestamps();
            if !timings.is_empty() {
                break timings;
            }
            assert!(std::time::Instant::now() < deadline, "no timing");
            thread::sleep(std::time::Duration::from_millis(2));
        };

        assert_eq!(timings.len(), 1);
        assert_eq!(timings[0].internal_order_id.as_str(), "a");
        assert_eq!(timings[0].timing.send_start_ts, Some(7));
    }

    /// Each event carries when the worker had it, through the timed poll the
    /// strategy uses.
    #[test]
    fn events_carry_when_the_worker_saw_them() {
        let (commands, command_rx) = mpsc::sync_channel::<WorkerCommand>(COMMAND_CAPACITY);
        let mut venue = WorkerVenue::spawn("Test", "test-venue", commands, move |output| {
            while let Ok(command) = command_rx.recv() {
                output.emit(OrderEvent::Rejected {
                    timestamp: 1,
                    internal_order_id: command.internal_order_ids()[0].clone(),
                    reason: RejectReason::NotSent("test".to_owned()),
                    transaction_hash: None,
                });
            }
        })
        .unwrap();
        let before = now_timestamp_ns();
        venue.submit(submit("a")).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let events = loop {
            let events = venue.poll_with_timing();
            if !events.is_empty() {
                break events;
            }
            assert!(std::time::Instant::now() < deadline, "no event");
            thread::sleep(std::time::Duration::from_millis(2));
        };
        let observed = events[0].timing.answer_observed_ts.expect("observed");
        assert!(observed >= before && observed <= now_timestamp_ns());
    }

    /// A worker that panicked reported nothing, yet its venue is no longer
    /// healthy; one that reported its fatal keeps that error.
    #[test]
    fn a_worker_that_died_without_a_fatal_is_unhealthy() {
        for report in [false, true] {
            let (commands, command_rx) = mpsc::sync_channel::<WorkerCommand>(COMMAND_CAPACITY);
            let mut venue =
                WorkerVenue::spawn("Test", "test-venue", commands, move |mut output| {
                    let _ = command_rx.recv();
                    if report {
                        output.stop(ExecutionError::fatal(FatalKind::ForeignOrder, "reported"));
                    }
                    std::panic::resume_unwind(Box::new("worker died"));
                })
                .unwrap();
            assert!(venue.check_health().is_ok());
            venue.submit(submit("a")).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let error = loop {
                if let Err(error) = venue.check_health() {
                    break error;
                }
                assert!(std::time::Instant::now() < deadline, "still healthy");
                thread::sleep(std::time::Duration::from_millis(2));
            };
            if report {
                assert_eq!(error.message(), "reported");
                assert_eq!(error.fatal_kind(), FatalKind::ForeignOrder);
            } else {
                assert!(error.message().contains("has stopped"), "{error}");
            }
            assert_eq!(venue.check_health(), Err(error));
        }
    }

    /// An order that offers a priority fee, and a replace by one, is refused
    /// before the worker of a venue that sends none, and timed; the others, a
    /// rate of zero among them, go on.
    #[test]
    fn a_priority_fee_reaches_only_a_venue_that_sends_it() {
        let (commands, command_rx) = mpsc::sync_channel::<WorkerCommand>(COMMAND_CAPACITY);
        let (seen_tx, seen) = mpsc::channel();
        let mut venue = WorkerVenue::spawn("Test", "test-venue", commands, move |_output| {
            while let Ok(command) = command_rx.recv() {
                let _ = seen_tx.send(command.internal_order_ids()[0].as_str().to_owned());
            }
        })
        .unwrap();
        let order = |id: &str, instrument: &str, rate| SubmitOrderRequest {
            instrument: InstrumentId::from(instrument),
            priority_fee_rate: rate,
            ..submit(id)
        };
        let refusing = [
            "BINANCE.BTCUSDTP",
            "BITGET.BTCUSDTP",
            "BYBIT.BTCUSDTP",
            "COINBASE.BTCUSD",
            "CRYSTAL.MONUSDC",
            "HELLOTRADE.BTCUSDP",
            "HYPERLIQUID.OUTCOME.71338_YES",
            "KRAKEN.BTCUSD",
            "LIGHTER.BTCUSDP",
            "OKX.BTCUSDTP",
        ];
        for instrument in refusing {
            venue
                .submit(order(instrument, instrument, Some(1)))
                .unwrap();
            venue
                .submit(order(&format!("{instrument} at zero"), instrument, Some(0)))
                .unwrap();
        }
        venue
            .replace(ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 1,
                    internal_order_id: InternalOrderId::from("parent"),
                    venue_order_id: None,
                    actor_id: ActorId::from("test"),
                    instrument: InstrumentId::from("OKX.BTCUSDTP"),
                    side: Side::Buy,
                },
                submit: order("child", "OKX.BTCUSDTP", Some(1)),
            })
            .unwrap();
        venue
            .submit(order("paying", "HYPERLIQUID.BTCUSDCP", Some(80_000)))
            .unwrap();

        let mut parents = Vec::new();
        let refused: Vec<String> = venue
            .poll()
            .into_iter()
            .filter_map(|event| match event {
                OrderEvent::Rejected {
                    internal_order_id,
                    reason: RejectReason::InvalidOrder(text),
                    ..
                } => {
                    assert!(
                        text.starts_with("priority_fee_rate unsupported on venue"),
                        "{text}"
                    );
                    Some(internal_order_id.as_str().to_owned())
                }
                OrderEvent::CancelRejected {
                    internal_order_id, ..
                } => {
                    parents.push(internal_order_id.as_str().to_owned());
                    None
                }
                event => panic!("{event:?}"),
            })
            .collect();
        let mut want = refusing.map(str::to_owned).to_vec();
        want.push("child".to_owned());
        assert_eq!(refused, want);
        assert_eq!(parents, ["parent"]);
        let timings = wait_for_timings(&mut venue, want.len());
        assert_eq!(
            timings,
            want.into_iter().map(|id| (id, false)).collect::<Vec<_>>()
        );
        drop(venue);
        let mut sent: Vec<String> = refusing.map(|id| format!("{id} at zero")).to_vec();
        sent.push("paying".to_owned());
        assert_eq!(seen.iter().collect::<Vec<_>>(), sent);
    }

    /// A reduce-only order, and a replace by one, is refused before the
    /// worker of a venue that sends no such orders, and timed; an ordinary
    /// order, and a reduce-only one on a venue that sends them, goes on.
    #[test]
    fn a_reduce_only_order_reaches_only_a_venue_that_sends_them() {
        let (commands, command_rx) = mpsc::sync_channel::<WorkerCommand>(COMMAND_CAPACITY);
        let (seen_tx, seen) = mpsc::channel();
        let mut venue = WorkerVenue::spawn("Test", "test-venue", commands, move |_output| {
            while let Ok(command) = command_rx.recv() {
                let _ = seen_tx.send(command.internal_order_ids()[0].as_str().to_owned());
            }
        })
        .unwrap();
        let order = |id: &str, instrument: &str, reduce_only| SubmitOrderRequest {
            instrument: InstrumentId::from(instrument),
            reduce_only,
            ..submit(id)
        };
        venue
            .submit(order("refused", "BINANCE.BTCUSDT", true))
            .unwrap();
        venue
            .replace(ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 1,
                    internal_order_id: InternalOrderId::from("parent"),
                    venue_order_id: None,
                    actor_id: ActorId::from("test"),
                    instrument: InstrumentId::from("OKX.BTCUSDTP"),
                    side: Side::Buy,
                },
                submit: order("refused-child", "OKX.BTCUSDTP", true),
            })
            .unwrap();
        venue
            .submit(order("plain", "BINANCE.BTCUSDTP", false))
            .unwrap();
        venue
            .submit(order("reducing", "BITGET.BTCUSDTP", true))
            .unwrap();
        venue
            .submit(order("reducing-2", "BINANCE.BTCUSDTP", true))
            .unwrap();
        venue
            .replace(ReplaceOrderRequest {
                cancel: CancelOrderRequest {
                    timestamp: 1,
                    internal_order_id: InternalOrderId::from("parent-2"),
                    venue_order_id: None,
                    actor_id: ActorId::from("test"),
                    instrument: InstrumentId::from("HYPERLIQUID.XYZ.ANTUSDCP"),
                    side: Side::Buy,
                },
                submit: order("reducing-3", "HYPERLIQUID.XYZ.ANTUSDCP", true),
            })
            .unwrap();
        let refused: Vec<String> = venue
            .poll()
            .into_iter()
            .filter_map(|event| match event {
                OrderEvent::Rejected {
                    internal_order_id,
                    reason: RejectReason::InvalidOrder(text),
                    ..
                } => {
                    assert!(
                        text.starts_with("reduce_only unsupported on venue"),
                        "{text}"
                    );
                    Some(internal_order_id.as_str().to_owned())
                }
                _ => None,
            })
            .collect();
        assert_eq!(refused, ["refused", "refused-child"]);
        assert_eq!(
            wait_for_timings(&mut venue, 2),
            [
                ("refused".to_owned(), false),
                ("refused-child".to_owned(), false)
            ]
        );
        let wait = std::time::Duration::from_secs(5);
        assert_eq!(seen.recv_timeout(wait).unwrap(), "plain");
        assert_eq!(seen.recv_timeout(wait).unwrap(), "reducing");
        assert_eq!(seen.recv_timeout(wait).unwrap(), "reducing-2");
        assert_eq!(seen.recv_timeout(wait).unwrap(), "reducing-3");
        drop(venue);
        assert!(seen.recv().is_err(), "a refused order reached the worker");
    }
}
