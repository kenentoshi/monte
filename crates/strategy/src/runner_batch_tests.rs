use super::*;
use crate::RuntimeBuildOptions;
use monte_config::StrategyConfig;
use monte_core::{OrderType, Side, TimeInForce};
use monte_execution::{
    BatchSendError, CancelOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
};
use monte_post_trade::{
    ActionType, BboRecord, DecisionContextRecord, InMemoryPostTradeSink, PostTradeRecord,
    RecordStrategyMode,
};
use monte_signals::SignalRegistry;

#[derive(Default)]
struct PartialVenue {
    timings: Vec<TimedActionLifecycle>,
    unhealthy: bool,
    /// Take every batch whole instead of failing its sell side.
    accepts: bool,
}

impl ExecutionVenue for PartialVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        std::mem::take(&mut self.timings)
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if self.unhealthy {
            return Err(ExecutionError::new("venue failed"));
        }
        Ok(())
    }
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        if self.accepts {
            return Ok(());
        }
        // The buy-side transaction is queued; the sell-side transaction fails.
        Err(BatchSendError {
            error: ExecutionError::new("sell queue full"),
            sent_internal_order_ids: requests
                .iter()
                .filter(|r| r.side() == Side::Buy)
                .map(|r| r.internal_order_id().clone())
                .collect(),
        })
    }
}

/// A Quoter on `KURU1.MONUSDC` priced from `REF.MONUSDC`.
fn engine() -> StrategyEngine {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:runner",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU1.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU1.MONUSDC"
            },
            {
              "instrument": "REF.MONUSDC"
            }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner"),
        &SignalRegistry::with_builtins(),
    )
    .unwrap()
}

/// The record a Quoter on `KURU1.MONUSDC` writes for `request`.
fn action_record(request: &OrderRequest) -> ActionRecord {
    ActionRecord::from_order_request(
        request,
        DecisionContextRecord {
            strategy_id: "Strategy:runner".into(),
            prod_strategy_id: 0,
            actor_type: "Quoter".into(),
            strategy_mode: RecordStrategyMode::Normal,
            position_instr: 0.0,
            fair_value_signal_id: "Midpoint:fair".into(),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: None,
                best_bid_quantity: None,
                best_ask_price: None,
                best_ask_quantity: None,
            },
            top_level_signals: Vec::new(),
        },
    )
}

#[test]
fn partial_batch_failure_preserves_both_legs_until_timing_arrives() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let mut requests = Vec::new();
    for (side, old, new) in [
        (Side::Buy, "buy-old", "buy-new"),
        (Side::Sell, "sell-old", "sell-new"),
    ] {
        requests.push(OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 1,
            internal_order_id: old.into(),
            venue_order_id: Some(old.into()),
            actor_id: "Quoter:runner".into(),
            instrument: "KURU1.MONUSDC".into(),
            side,
        }));
        requests.push(OrderRequest::Submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: new.into(),
            actor_id: "Quoter:runner".into(),
            instrument: "KURU1.MONUSDC".into(),
            side,
            price: 100.0,
            quantity: 1.0,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
            reference_price: None,
            reduce_only: false,
            priority_fee_rate: None,
        }));
    }
    // Successful IDs are not a prefix of the input.
    requests.swap(1, 2);
    let records: Vec<_> = requests.iter().map(action_record).collect();
    let error = runner
        .send_requests_and_write_action_records(&requests, &records)
        .unwrap_err();
    assert!(
        matches!(error, StrategyRunnerError::Venue(error) if error.message() == "sell queue full")
    );
    assert_eq!(runner.pending_action_records.len(), 2);
    for id in ["buy-old", "buy-new"] {
        assert!(
            runner
                .pending_action_records
                .contains_key(&InternalOrderId::from(id))
        );
    }
    assert!(runner.post_trade_sink.records().is_empty());
    // Even a stray timing for an unsent request must not resurrect its record.
    for id in ["buy-old", "buy-new", "sell-new"] {
        runner.venue.timings.push(TimedActionLifecycle::new(
            id.into(),
            ActionLifecycleTimestamps {
                send_start_ts: Some(10),
                send_done_ts: Some(20),
                ..Default::default()
            },
        ));
    }
    // The venue failing after it timed the sends must not lose their records.
    runner.venue.unhealthy = true;
    assert!(runner.poll_venue().is_err());
    assert!(runner.pending_action_records.is_empty());
    let written = runner.post_trade_sink.records();
    assert_eq!(written.len(), 2);
    for (record, id) in written.iter().zip(["buy-old", "buy-new"]) {
        let PostTradeRecord::Action(record) = record else {
            panic!("expected action")
        };
        assert_eq!(record.internal_order_id.as_ref().unwrap().as_str(), id);
        assert_eq!(record.lifecycle_timestamps.send_done_ts, Some(20));
    }
}

/// A cancel can wait for its timing beside the submit of the same order, as
/// when the order goes out behind a batch in flight and the strategy cancels
/// it before then. Each keeps its own record, and the venue's timings, which
/// come in the order it sent them, go to the submit first.
#[test]
fn a_submit_and_its_cancel_both_wait_for_timing() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..PartialVenue::default()
        },
        InMemoryPostTradeSink::new(),
    );
    let submit = OrderRequest::Submit(SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: "a".into(),
        actor_id: "Quoter:runner".into(),
        instrument: "KURU1.MONUSDC".into(),
        side: Side::Buy,
        price: 100.0,
        quantity: 1.0,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        post_only: true,
        reference_price: None,
        reduce_only: false,
        priority_fee_rate: None,
    });
    let cancel = OrderRequest::Cancel(CancelOrderRequest {
        timestamp: 2,
        internal_order_id: "a".into(),
        venue_order_id: None,
        actor_id: "Quoter:runner".into(),
        instrument: "KURU1.MONUSDC".into(),
        side: Side::Buy,
    });
    for request in [&submit, &cancel] {
        runner
            .send_requests_and_write_action_records(
                std::slice::from_ref(request),
                &[action_record(request)],
            )
            .unwrap();
    }
    assert!(runner.post_trade_sink.records().is_empty());
    for start in [10, 30] {
        runner.venue.timings.push(TimedActionLifecycle::new(
            "a".into(),
            ActionLifecycleTimestamps {
                send_start_ts: Some(start),
                ..Default::default()
            },
        ));
    }
    runner.poll_venue().unwrap();
    assert!(runner.pending_action_records.is_empty());
    let written: Vec<_> = runner
        .post_trade_sink
        .records()
        .iter()
        .map(|record| {
            let PostTradeRecord::Action(record) = record else {
                panic!("expected action")
            };
            (
                record.action_type,
                record.lifecycle_timestamps.send_start_ts,
            )
        })
        .collect();
    assert_eq!(
        written,
        [
            (ActionType::Submit, Some(10)),
            (ActionType::Cancel, Some(30))
        ]
    );
}

/// Counts how often the runner reads the venue's action timings.
#[derive(Default)]
struct CountingVenue {
    timing_reads: usize,
}

impl ExecutionVenue for CountingVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.timing_reads += 1;
        Vec::new()
    }
}

/// The live loop polls the venue at least twice per market-data message, and
/// nearly every poll finds nothing; such a poll reads the timings once.
#[test]
fn a_poll_with_no_events_reads_timings_once() {
    let mut runner = StrategyRunner::new(
        engine(),
        CountingVenue::default(),
        InMemoryPostTradeSink::new(),
    );

    assert!(runner.poll_venue().unwrap().is_empty());
    assert_eq!(runner.venue.timing_reads, 1);

    let (fair_values, books) = (BTreeMap::new(), BTreeMap::new());
    assert!(
        runner
            .poll_venue_with_context(&fair_values, &books)
            .unwrap()
            .is_empty()
    );
    assert_eq!(runner.venue.timing_reads, 2);
}

/// A venue that reports accepts' venue times after the accepts.
#[derive(Default)]
struct VenueTimesVenue {
    times: Vec<monte_execution::VenueTime>,
}

impl ExecutionVenue for VenueTimesVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn poll_venue_times(&mut self) -> Vec<monte_execution::VenueTime> {
        std::mem::take(&mut self.times)
    }
}

/// Keeps each response written, with its timing.
#[derive(Default)]
struct ResponseSink {
    responses: Vec<(OrderEvent, ResponseLifecycleTimestamps)>,
}

impl PostTradeSink for ResponseSink {
    type Error = std::convert::Infallible;

    fn write_record(&mut self, _: PostTradeRecord) -> Result<(), Self::Error> {
        Ok(())
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        _: Option<&monte_post_trade::FillRecord>,
        _: u64,
        _: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        self.responses.push((event.clone(), timing));
        Ok(())
    }
}

fn response_cycle(event: OrderEvent) -> StrategyEngineOrderEventCycle {
    StrategyEngineOrderEventCycle {
        response_order_event: Some(event.clone()),
        applied_order_event: Some(event),
        metrics: None,
        response_bbo: None,
        order_intents: Vec::new(),
        order_requests: Vec::new(),
        action_records: Vec::new(),
        fill_record: None,
    }
}

fn accepted(id: &str) -> OrderEvent {
    OrderEvent::Accepted {
        timestamp: 1,
        internal_order_id: id.into(),
        venue_order_id: "77".into(),
        transaction_hash: None,
    }
}

/// An accept whose venue time follows is applied at once, but its record
/// waits for the venue time, and is written with it.
#[test]
fn an_accept_record_waits_for_its_venue_time() {
    let mut runner = StrategyRunner::new(
        engine(),
        VenueTimesVenue::default(),
        ResponseSink::default(),
    );
    runner
        .handle_order_event_cycle_outputs_with_timing(
            &response_cycle(accepted("a")),
            ResponseLifecycleTimestamps::default(),
            true,
        )
        .unwrap();
    assert!(runner.post_trade_sink.responses.is_empty());
    runner.venue.times.push(monte_execution::VenueTime {
        internal_order_id: "a".into(),
        venue_ts: Some(5),
    });
    runner.poll_venue().unwrap();
    assert!(runner.pending_venue_time_responses.is_empty());
    assert!(matches!(
        runner.post_trade_sink.responses.as_slice(),
        [(OrderEvent::Accepted { .. }, timing)] if timing.venue_ts == Some(5)
    ));
}

/// An order's records stay in order: an accept still waiting for its venue
/// time is written, without one, before a later response of its order.
#[test]
fn a_waiting_accept_record_goes_before_its_orders_next_response() {
    let mut runner = StrategyRunner::new(
        engine(),
        VenueTimesVenue::default(),
        ResponseSink::default(),
    );
    runner
        .handle_order_event_cycle_outputs_with_timing(
            &response_cycle(accepted("a")),
            ResponseLifecycleTimestamps::default(),
            true,
        )
        .unwrap();
    let cancelled = OrderEvent::CancelAccepted {
        timestamp: 2,
        internal_order_id: "a".into(),
        transaction_hash: None,
    };
    runner
        .handle_order_event_cycle_outputs_with_timing(
            &response_cycle(cancelled),
            ResponseLifecycleTimestamps {
                venue_ts: Some(2),
                ..Default::default()
            },
            false,
        )
        .unwrap();
    assert!(matches!(
        runner.post_trade_sink.responses.as_slice(),
        [(OrderEvent::Accepted { .. }, accept_timing), (OrderEvent::CancelAccepted { .. }, _)]
            if accept_timing.venue_ts.is_none()
    ));
    assert!(runner.pending_venue_time_responses.is_empty());
}

#[test]
fn failed_send_batch_reverts_unsent_orders_so_shutdown_cancels_them() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    // Seed resting buy and sell orders.
    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 10.0,
                    post_only: true,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 101.0,
                    quantity: 10.0,
                    post_only: true,
                },
            ],
            1,
        )
        .unwrap();
    let buy_old = seeded[0].internal_order_id().clone();
    let sell_old = seeded[1].internal_order_id().clone();
    for (id, venue_id) in [(&buy_old, "v-buy"), (&sell_old, "v-sell")] {
        runner
            .engine
            .order_manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 2,
                internal_order_id: id.clone(),
                venue_order_id: venue_id.into(),
                transaction_hash: None,
            })
            .unwrap();
    }

    // Cancel and re-submit both sides; PartialVenue queues buy and fails sell.
    let requests = runner
        .engine
        .order_manager
        .apply_intents(
            [
                OrderIntent::Cancel {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.5,
                    quantity: 10.0,
                    post_only: true,
                },
                OrderIntent::Cancel {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                },
                OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side: Side::Sell,
                    price: 100.5,
                    quantity: 10.0,
                    post_only: true,
                },
            ],
            3,
        )
        .unwrap();
    let buy_new = requests[1].internal_order_id().clone();
    let sell_new = requests[3].internal_order_id().clone();
    let records: Vec<_> = requests.iter().map(action_record).collect();

    runner.engine.resting_orders_dirty = false;
    let err = runner
        .send_requests_and_write_action_records(&requests, &records)
        .unwrap_err();
    assert!(matches!(err, StrategyRunnerError::Venue(_)));

    // Sent buy leg stays in flight; unsent sell leg is rolled back.
    assert_eq!(
        runner.engine.order_manager.live_order(&buy_old).unwrap().status,
        OrderStatus::PendingCancel
    );
    assert_eq!(
        runner.engine.order_manager.live_order(&buy_new).unwrap().status,
        OrderStatus::PendingSubmit
    );
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&sell_old)
            .unwrap()
            .status,
        OrderStatus::Resting
    );
    assert!(runner.engine.order_manager.live_order(&sell_new).is_none());
    assert!(runner.engine.resting_orders_dirty);

    // Graceful shutdown must now include the reverted sell order (and buy_new,
    // which is PendingSubmit and cancelable by internal order ID).
    runner.venue.accepts = true;
    let shutdown_cycle = runner.request_shutdown_cancels(4).unwrap();
    let canceled_ids: Vec<_> = shutdown_cycle
        .order_requests
        .iter()
        .map(|r| r.internal_order_id().clone())
        .collect();
    assert!(canceled_ids.contains(&sell_old));
    assert!(!canceled_ids.contains(&sell_new));
    assert!(!canceled_ids.contains(&buy_old));
}

#[test]
fn failed_shutdown_cancels_reverts_unsent_cancels_for_retry() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Sell,
                price: 101.0,
                quantity: 10.0,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let sell_id = seeded[0].internal_order_id().clone();
    runner
        .engine
        .order_manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: sell_id.clone(),
            venue_order_id: "v-sell".into(),
            transaction_hash: None,
        })
        .unwrap();

    // First shutdown cancel fails (PartialVenue rejects sell); order must revert to Resting.
    assert!(runner.request_shutdown_cancels(3).is_err());
    assert_eq!(
        runner.engine.order_manager.live_order(&sell_id).unwrap().status,
        OrderStatus::Resting
    );

    // Retry succeeds and cancels the sell order.
    runner.venue.accepts = true;
    let retry_cycle = runner.request_shutdown_cancels(4).unwrap();
    assert_eq!(retry_cycle.order_requests.len(), 1);
    assert_eq!(retry_cycle.order_requests[0].internal_order_id(), &sell_id);
    assert_eq!(
        runner.engine.order_manager.live_order(&sell_id).unwrap().status,
        OrderStatus::PendingCancel
    );
}

/// A venue that splits a `Replace` and reports the parent cancel as sent while
/// failing the child submit (as Kuru can).
struct SplitReplaceCancelSentVenue;

impl ExecutionVenue for SplitReplaceCancelSentVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let sent_internal_order_ids = requests
            .iter()
            .filter_map(|request| match request {
                OrderRequest::Replace(replace) => Some(replace.cancel.internal_order_id.clone()),
                _ => None,
            })
            .collect();
        Err(BatchSendError {
            error: ExecutionError::new("submit leg failed"),
            sent_internal_order_ids,
        })
    }
}

#[test]
fn partial_split_replace_keeps_sent_parent_cancel_and_reverts_only_child() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        SplitReplaceCancelSentVenue,
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.0,
                quantity: 10.0,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let parent_id = seeded[0].internal_order_id().clone();
    runner
        .engine
        .order_manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: parent_id.clone(),
            venue_order_id: "v-1".into(),
            transaction_hash: None,
        })
        .unwrap();

    let requests = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
            }],
            3,
        )
        .unwrap();
    let child_id = requests[0].internal_order_id().clone();
    let records: Vec<_> = requests.iter().map(action_record).collect();

    assert!(
        runner
            .send_requests_and_write_action_records(&requests, &records)
            .is_err()
    );
    // Child submit is removed and parent.replaced_by is cleared, while parent
    // stays PendingCancel because its cancel leg was already sent.
    assert!(runner.engine.order_manager.live_order(&child_id).is_none());
    let parent = runner.engine.order_manager.live_order(&parent_id).unwrap();
    assert_eq!(parent.status, OrderStatus::PendingCancel);
    assert_eq!(parent.replaced_by, None);
}

struct FailingPostTradeSink;

impl PostTradeSink for FailingPostTradeSink {
    type Error = &'static str;

    fn write_record(&mut self, _: PostTradeRecord) -> Result<(), Self::Error> {
        Err("disk full")
    }

    fn write_order_response_with_timing(
        &mut self,
        _: &OrderEvent,
        _: Option<&monte_post_trade::FillRecord>,
        _: u64,
        _: Option<BboRecord>,
        _: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        Err("disk full")
    }
}

#[test]
fn post_trade_write_failure_before_send_reverts_unsent_order_requests() {
    use monte_actors::OrderIntent;
    use monte_execution::OrderStatus;

    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue {
            accepts: true,
            ..PartialVenue::default()
        },
        FailingPostTradeSink,
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");

    let seeded = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::SubmitLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.0,
                quantity: 10.0,
                post_only: true,
            }],
            1,
        )
        .unwrap();
    let order_id = seeded[0].internal_order_id().clone();
    runner
        .engine
        .order_manager
        .apply_order_event(OrderEvent::Accepted {
            timestamp: 2,
            internal_order_id: order_id.clone(),
            venue_order_id: "v-1".into(),
            transaction_hash: None,
        })
        .unwrap();
    let cancel_requests = runner
        .engine
        .order_manager
        .apply_intents(
            [OrderIntent::Cancel {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
            }],
            3,
        )
        .unwrap();
    let mut cycle = response_cycle(accepted("other"));
    cycle.order_requests = cancel_requests;

    let err = runner
        .handle_order_event_cycle_outputs_with_timing(
            &cycle,
            ResponseLifecycleTimestamps::default(),
            false,
        )
        .unwrap_err();
    assert!(matches!(err, StrategyRunnerError::PostTrade("disk full")));
    assert_eq!(
        runner
            .engine
            .order_manager
            .live_order(&order_id)
            .unwrap()
            .status,
        OrderStatus::Resting
    );
}

/// Takes the first of the shutdown's requests, then fails.
#[derive(Default)]
struct ShutdownVenue {
    requests: Vec<OrderRequest>,
}

impl ExecutionVenue for ShutdownVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn send_shutdown_cancels(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        self.requests = requests.to_vec();
        Err(BatchSendError {
            error: ExecutionError::new("connection lost"),
            sent_internal_order_ids: vec![requests[0].internal_order_id().clone()],
        })
    }
}

/// A shutdown cancels what rests, a modify's new order included, and modifies
/// nothing. Each cancel is registered before the venue sees any: one that went
/// out before the send failed keeps its record.
#[test]
fn a_shutdown_registers_its_cancels_before_it_sends_them_and_never_modifies() {
    use monte_actors::OrderIntent;

    let mut runner = StrategyRunner::new(
        engine(),
        ShutdownVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let actor = monte_core::ActorId::from("Quoter:runner");
    let instrument = InstrumentId::from("KURU1.MONUSDC");
    let manager = &mut runner.engine.order_manager;
    let accept = |manager: &mut monte_execution::OrderManager, id: &InternalOrderId| {
        manager
            .apply_order_event(OrderEvent::Accepted {
                timestamp: 2,
                internal_order_id: id.clone(),
                venue_order_id: format!("v-{id}").as_str().into(),
                transaction_hash: None,
            })
            .unwrap();
    };
    let mut resting = Vec::new();
    for (side, price) in [(Side::Buy, 99.0), (Side::Sell, 101.0), (Side::Sell, 102.0)] {
        let seeded = manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: actor.clone(),
                    instrument: instrument.clone(),
                    side,
                    price,
                    quantity: 10.0,
                    post_only: true,
                }],
                1,
            )
            .unwrap();
        let id = seeded[0].internal_order_id().clone();
        accept(manager, &id);
        resting.push(id);
    }
    // The bid's modify applied; its new order is what rests now.
    let modify = manager
        .apply_intents(
            [OrderIntent::ModifyLimit {
                actor_id: actor.clone(),
                instrument: instrument.clone(),
                side: Side::Buy,
                price: 99.5,
                quantity: 10.0,
            }],
            3,
        )
        .unwrap();
    let [OrderRequest::Replace(replace)] = modify.as_slice() else {
        panic!("expected a replace, got {modify:?}");
    };
    for event in replace.replacement().accepted(4, "v-new".into(), None) {
        manager.apply_order_event(event).unwrap();
    }
    resting[0] = replace.submit.internal_order_id.clone();

    assert!(runner.request_shutdown_cancels(5).is_err());

    let requests = &runner.venue.requests;
    assert!(
        requests
            .iter()
            .all(|request| matches!(request, OrderRequest::Cancel(_))),
        "{requests:?}"
    );
    let mut cancelled: Vec<_> = requests
        .iter()
        .map(|request| request.internal_order_id().clone())
        .collect();
    let sent = cancelled[0].clone();
    cancelled.sort();
    resting.sort();
    assert_eq!(cancelled, resting);
    // The send returned an error, so only what was registered before it is here.
    assert_eq!(
        runner.pending_action_records.keys().collect::<Vec<_>>(),
        [&sent]
    );
    assert_eq!(
        runner.pending_action_records[&sent][0].action_type,
        ActionType::Cancel
    );
}
