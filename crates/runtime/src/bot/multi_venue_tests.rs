use super::*;
use super::live::{between_messages, shut_down, tests::quoting_strategy_runtime};
use monte_venues::bitget::DcpLease;
use std::sync::{Arc, Mutex, Weak};

const KURU2: &str = "KURU2.CBBTCUSDC";
const CRYSTAL: &str = "CRYSTAL.WBTCUSDC";

/// A venue that records each batch it is sent and answers from outside the
/// loop, as a worker thread does.
#[derive(Clone, Default)]
struct FakeVenue(
    Arc<Mutex<FakeVenueState>>,
    #[expect(dead_code, reason = "only held, so that `connected` sees it drop")] Option<Arc<()>>,
);

#[derive(Default)]
struct FakeVenueState {
    batches: Vec<Vec<InternalOrderId>>,
    submitted: Vec<InternalOrderId>,
    canceled: Vec<InternalOrderId>,
    events: Vec<OrderEvent>,
    failure: Option<ExecutionError>,
    /// Refuse every batch, having sent nothing.
    refuse_batches: bool,
    defers: bool,
    /// Held by what `slot` made last: gone once the run has closed it.
    connection: Weak<()>,
}

impl FakeVenue {
    fn state(&self) -> std::sync::MutexGuard<'_, FakeVenueState> {
        self.0.lock().unwrap()
    }

    fn slot(&self, label: &'static str) -> LiveVenueSlot {
        let connection = Arc::new(());
        self.state().connection = Arc::downgrade(&connection);
        LiveVenueSlot::Wrapped {
            venue: Box::new(Self(Arc::clone(&self.0), Some(connection))),
            label: label.to_owned(),
            gas_spent_mon: None,
        }
    }

    /// Whether the run still holds the venue it was given.
    fn connected(&self) -> bool {
        self.state().connection.strong_count() > 0
    }

    /// Accept every order submitted so far.
    fn accept_all(&self) {
        let mut state = self.state();
        let accepted = state
            .submitted
            .iter()
            .enumerate()
            .map(|(index, id)| OrderEvent::Accepted {
                timestamp: now_timestamp_ns(),
                internal_order_id: id.clone(),
                venue_order_id: VenueOrderId::from(format!("{id}-{index}")),
                transaction_hash: None,
            })
            .collect::<Vec<_>>();
        state.events.extend(accepted);
    }
}

impl ExecutionVenue for FakeVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.state().submitted.push(request.internal_order_id);
        Ok(())
    }

    /// Every cancel succeeds at once, as a venue's acknowledgement.
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let mut state = self.state();
        state.events.push(OrderEvent::CancelAccepted {
            timestamp: now_timestamp_ns(),
            internal_order_id: request.internal_order_id.clone(),
            transaction_hash: None,
        });
        state.canceled.push(request.internal_order_id);
        Ok(())
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        if self.state().refuse_batches {
            return Err(ExecutionError::new("rpc down").into());
        }
        self.state().batches.push(
            requests
                .iter()
                .map(|request| request.internal_order_id().clone())
                .collect(),
        );
        for request in requests {
            self.send(request.clone())?;
        }
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        std::mem::take(&mut self.state().events)
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.state().defers
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.state().failure.clone().map_or(Ok(()), Err)
    }
}

fn submit(instrument: &str, id: &str) -> OrderRequest {
    OrderRequest::Submit(SubmitOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from(id),
        actor_id: monte_core::ActorId::from("Quoter:q"),
        instrument: InstrumentId::from(instrument),
        side: monte_core::Side::Buy,
        price: 1.0,
        quantity: 1.0,
        order_type: monte_core::OrderType::Limit,
        time_in_force: monte_core::TimeInForce::Gtc,
        post_only: true,
        reference_price: None,
        reduce_only: false,
        priority_fee_rate: None,
    })
}

fn ids(values: &[&str]) -> Vec<InternalOrderId> {
    values.iter().map(|id| InternalOrderId::from(*id)).collect()
}

fn two_venues(kuru2: &FakeVenue, crystal: &FakeVenue) -> MultiLiveVenue {
    MultiLiveVenue::new(vec![
        (InstrumentId::from(KURU2), kuru2.slot("kuru")),
        (InstrumentId::from(CRYSTAL), crystal.slot("crystal")),
    ])
    .unwrap()
}

/// Each venue is sent only its own requests, as one batch in the order the
/// strategy made them, so KURU2 can still pack a cycle into one transaction.
#[test]
fn a_batch_reaches_each_venue_as_its_own_batch_in_order() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = two_venues(&kuru2, &crystal);

    venue
        .send_batch(&[
            submit(KURU2, "k1"),
            submit(CRYSTAL, "p1"),
            submit(KURU2, "k2"),
            submit(CRYSTAL, "p2"),
        ])
        .unwrap();
    venue.send_batch(&[submit(CRYSTAL, "p3")]).unwrap();

    assert_eq!(kuru2.state().batches, vec![ids(&["k1", "k2"])]);
    assert_eq!(
        crystal.state().batches,
        vec![ids(&["p1", "p2"]), ids(&["p3"])]
    );
    assert_eq!(venue.venue_label(), "kuru+crystal");
}

/// One venue refusing its batch does not keep the other's from going out,
/// and the error names every request that did, so the runner keeps their
/// records.
#[test]
fn a_refused_batch_still_sends_the_other_venues_requests() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    kuru2.state().refuse_batches = true;
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue
        .send_batch(&[submit(KURU2, "k1"), submit(CRYSTAL, "p1")])
        .unwrap_err();

    assert_eq!(error.error.message(), "rpc down");
    assert_eq!(error.sent_internal_order_ids, ids(&["p1"]));
    assert_eq!(crystal.state().batches, vec![ids(&["p1"])]);
}

/// A cycle on one instrument reaches its venue as it came, and the other
/// venue is sent nothing, not an empty batch. A failure passes through with
/// the venue's own account of what went out.
#[test]
fn a_one_instrument_cycle_reaches_only_its_venue() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = two_venues(&kuru2, &crystal);

    venue
        .send_batch(&[submit(CRYSTAL, "p1"), submit(CRYSTAL, "p2")])
        .unwrap();
    venue.send_batch(&[]).unwrap();

    assert_eq!(crystal.state().batches, vec![ids(&["p1", "p2"])]);
    assert!(kuru2.state().batches.is_empty());

    crystal.state().refuse_batches = true;
    let error = venue.send_batch(&[submit(CRYSTAL, "p3")]).unwrap_err();
    assert_eq!(error.error.message(), "rpc down");
    assert!(error.sent_internal_order_ids.is_empty());
}

/// When the second venue refuses its part of a mixed cycle, the first
/// venue's requests are still named as sent.
#[test]
fn a_later_venues_failure_names_the_earlier_venues_requests_as_sent() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    crystal.state().refuse_batches = true;
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue
        .send_batch(&[
            submit(CRYSTAL, "p1"),
            submit(KURU2, "k1"),
            submit(KURU2, "k2"),
        ])
        .unwrap_err();

    assert_eq!(error.sent_internal_order_ids, ids(&["k1", "k2"]));
}

/// A request for an instrument no venue trades is refused, not guessed at.
#[test]
fn a_request_for_an_untraded_instrument_is_refused() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue
        .send_batch(&[submit(KURU2, "k1"), submit("CRYSTAL.MONUSDC", "c1")])
        .unwrap_err();

    assert!(
        error
            .error
            .message()
            .contains("no venue trades CRYSTAL.MONUSDC")
    );
    assert!(kuru2.state().batches.is_empty(), "nothing is sent");
}

#[test]
fn each_instrument_has_one_venue_and_venues_agree_on_action_timing() {
    let (a, b) = (FakeVenue::default(), FakeVenue::default());
    let error = MultiLiveVenue::new(vec![
        (InstrumentId::from(KURU2), a.slot("a")),
        (InstrumentId::from(KURU2), b.slot("b")),
    ])
    .err()
    .unwrap();
    assert!(
        error.to_string().contains("traded by two venues"),
        "{error}"
    );

    b.state().defers = true;
    let error = MultiLiveVenue::new(vec![
        (InstrumentId::from(KURU2), a.slot("a")),
        (InstrumentId::from(CRYSTAL), b.slot("b")),
    ])
    .err()
    .unwrap();
    assert!(error.to_string().contains("action timing"), "{error}");
}

/// A failed venue is named, so the operator knows which one stopped the run.
#[test]
fn a_venue_failure_names_the_venue() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    crystal.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    let mut venue = two_venues(&kuru2, &crystal);

    let error = venue.check_health().unwrap_err();

    assert_eq!(error.message(), "crystal: nonce moved under the venue");
}

/// One venue alone fails its shutdown as it always has: nothing else is left
/// to drain.
#[test]
fn one_venue_alone_still_fails_its_shutdown() {
    let kuru2 = FakeVenue::default();
    kuru2.state().failure = Some(ExecutionError::new("worker died"));
    let mut venue =
        MultiLiveVenue::new(vec![(InstrumentId::from(KURU2), kuru2.slot("kuru"))]).unwrap();

    venue.begin_shutdown();

    assert_eq!(venue.check_health().unwrap_err().message(), "worker died");
    assert!(venue.failed_venues().is_empty());
}

/// The strategy quotes on both venues, one venue's worker dies, and the run
/// stops: the other venue's quotes are still canceled, and the shutdown fails
/// naming the venue that left its orders resting.
#[test]
fn a_failed_venue_does_not_keep_the_others_quotes_resting_at_shutdown() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    let mut runtime = quoting_strategy_runtime(
        two_venue_config_json(),
        two_venues(&kuru2, &crystal),
        &[KURU2, CRYSTAL, "COINBASE.BTCUSD"],
    );
    let comms = strategy_control::StrategyComms::offline("Strategy:test");
    let mut stats = ShadowLiveStats::default();
    let kuru2_quotes = kuru2.state().submitted.clone();
    let crystal_quotes = crystal.state().submitted.clone();
    assert!(
        !kuru2_quotes.is_empty() && !crystal_quotes.is_empty(),
        "both venues quote"
    );
    kuru2.accept_all();
    crystal.accept_all();
    between_messages(&mut runtime, &comms, &mut stats).unwrap();
    assert_eq!(
        runtime.open_order_count(),
        kuru2_quotes.len() + crystal_quotes.len()
    );

    crystal.state().failure = Some(ExecutionError::new("nonce moved under the venue"));
    let error = between_messages(&mut runtime, &comms, &mut stats).unwrap_err();

    let mut canceled = kuru2.state().canceled.clone();
    canceled.sort();
    let mut expected = kuru2_quotes.clone();
    expected.sort();
    assert_eq!(canceled, expected, "every KURU2 quote is canceled");
    assert!(
        crystal.state().canceled.is_empty(),
        "the failed venue is sent nothing"
    );
    assert_eq!(runtime.open_order_count(), crystal_quotes.len());
    let message = error.to_string();
    assert!(
        message.contains("crystal: nonce moved under the venue"),
        "{message}"
    );
    assert!(
        message.contains("graceful shutdown failed")
            && message.contains("failed_venues=[crystal(nonce moved under the venue)]"),
        "{message}"
    );
}

/// The live strategy's config across both venues: what `live_runtime` builds
/// the strategy from, with each venue's key named.
fn two_venue_config_json() -> &'static str {
    r#"
    {
      "strategy_id": "Strategy:test",
      "venues": [
        {
          "type": "Kuru2",
          "instrument": "KURU2.CBBTCUSDC",
          "tick_size": 0.1,
          "market_address": "0xmarket",
          "order_entry": "direct",
          "private_key_env": "KURU2_PRIVATE_KEY"
        },
        {
          "type": "Crystal",
          "instrument": "CRYSTAL.WBTCUSDC",
          "tick_size": 0.1,
          "market_address": "0xcrystal",
          "deposited_balances": false,
          "private_key_env": "CRYSTAL_PRIVATE_KEY"
        }
      ],
      "strategy": {
        "actors": [
          {
            "id": "Quoter:kuru2",
            "type": "Quoter",
            "valuation": "Midpoint:fair",
            "instrument": "KURU2.CBBTCUSDC",
            "quantity": 0.0002,
            "iterations_widen": 4,
            "iterations_max": 6,
            "baseline_edge_bps": 4,
            "prop_skew_entry": 0.15,
            "prop_skew_exit": 0.05,
            "prop_maintain": 0.4,
            "post_only": true,
            "price_change_mode": "cancel_and_submit"
          },
          {
            "id": "Quoter:crystal",
            "type": "Quoter",
            "valuation": "Midpoint:fair",
            "instrument": "CRYSTAL.WBTCUSDC",
            "quantity": 0.0002,
            "iterations_widen": 4,
            "iterations_max": 6,
            "baseline_edge_bps": 5,
            "prop_skew_entry": 0.15,
            "prop_skew_exit": 0.075,
            "prop_maintain": 0.2,
            "post_only": true,
            "price_change_mode": "modify"
          }
        ],
        "signals": [
          {"id": "Midpoint:fair", "type": "Midpoint", "instrument": "COINBASE.BTCUSD"}
        ],
        "feeds": [
          {"instrument": "KURU2.CBBTCUSDC"},
          {"instrument": "CRYSTAL.WBTCUSDC"},
          {"instrument": "COINBASE.BTCUSD"}
        ],
        "pnl_mark_signal": "Midpoint:fair",
        "pnl_monitor_params": {
          "drawdown_reduce": 10,
          "drawdown_shutdown": 20
        }
      }
    }
    "#
}

/// A two-venue strategy validates and dry-runs with neither venue reachable
/// nor either key set.
#[test]
fn a_two_venue_config_validates_and_dry_runs_offline() {
    let dir = crate::bot::tests::test_dir("multi-venue-dry-run");
    let mut runtime: serde_json::Value = serde_json::from_str(two_venue_config_json()).unwrap();
    let strategy = runtime.as_object_mut().unwrap().remove("strategy").unwrap();
    let (config, strategy_path) = (dir.join("runtime.json"), dir.join("strategy.json"));
    fs::write(&config, runtime.to_string()).unwrap();
    fs::write(&strategy_path, strategy.to_string()).unwrap();
    for (mode, expected) in [
        ("--validate-only", "valid runtime config"),
        ("--dry-run", "dry-run runtime assembled"),
    ] {
        let output = crate::bot::run([
            "--config".to_owned(),
            config.to_string_lossy().into_owned(),
            "--strategy".to_owned(),
            strategy_path.to_string_lossy().into_owned(),
            mode.to_owned(),
        ])
        .unwrap();
        assert!(output.starts_with(expected), "{mode}: {output}");
    }
}

/// Two key names holding one key are judged as one key: a KURU2 venue
/// through Relay sends no transaction, so it may share Crystal's key, while a
/// direct one would take Crystal's nonces and is refused before startup.
#[test]
fn venues_sharing_a_key_are_refused_only_where_their_nonces_collide() {
    // A well-known test key, never funded.
    const KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    // Names only this test reads.
    unsafe {
        std::env::set_var("MULTI_VENUE_TEST_KEY_A", KEY);
        std::env::set_var("MULTI_VENUE_TEST_KEY_B", KEY);
    }
    let config = |order_entry: &str| {
        let json = two_venue_config_json()
            .replace("KURU2_PRIVATE_KEY", "MULTI_VENUE_TEST_KEY_A")
            .replace("CRYSTAL_PRIVATE_KEY", "MULTI_VENUE_TEST_KEY_B")
            .replace(
                r#""order_entry": "direct""#,
                &format!(r#""order_entry": "{order_entry}", "account_id": 12"#),
            );
        RuntimeConfig::from_json(&json).unwrap()
    };

    refuse_shared_signers(&config("relay")).unwrap();
    let error = refuse_shared_signers(&config("direct"))
        .unwrap_err()
        .to_string();

    assert!(
        error.contains(
            "Kuru2 (MULTI_VENUE_TEST_KEY_A) and Crystal (MULTI_VENUE_TEST_KEY_B) sign with the \
             same key"
        ),
        "{error}"
    );
}

/// Two Bitget perpetuals of one strategy whose API keys trade `uids`, on a fake
/// REST API that names each key's account and keeps every request line.
fn two_bitget_venues(uids: [&'static str; 2]) -> (RuntimeConfig, Arc<Mutex<Vec<String>>>) {
    use serde_json::json;
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let rest_url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let lines = BufReader::new(stream.try_clone().unwrap()).lines();
            let head = lines.map(Result::unwrap);
            let head: Vec<_> = head.take_while(|line| !line.is_empty()).collect();
            let second = head.join("\n").contains(": BITGET_TEST_KEY_1");
            seen.lock().unwrap().push(head[0].clone());
            let account = json!({"uid": uids[usize::from(second)]});
            let body = json!({"code": "00000", "data": account}).to_string();
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n", body.len());
            let _ = write!(stream, "{head}Connection: close\r\n\r\n{body}");
        }
    });
    let venue = |n: usize, symbol: &str| {
        let key = format!("BITGET_TEST_KEY_{n}");
        // Names only these tests read.
        unsafe { std::env::set_var(&key, &key) };
        json!({"type": "Bitget", "instrument": format!("BITGET.{symbol}P"), "symbol": symbol,
               "tick_size": 0.1, "leverage": 5, "set_leverage_at_startup": true,
               "rest_url": rest_url, "api_key_env": key, "api_secret_env": key,
               "api_passphrase_env": key})
    };
    let json = two_venue_config_json()
        .replace(KURU2, "BITGET.ETHUSDTP")
        .replace(CRYSTAL, "BITGET.BTCUSDTP")
        .replace(r#""modify""#, r#""cancel_and_submit""#);
    let mut config: serde_json::Value = serde_json::from_str(&json).unwrap();
    config["venues"] = json!([venue(0, "ETHUSDT"), venue(1, "BTCUSDT")]);
    let config = RuntimeConfig::from_json(&config.to_string());
    (config.unwrap(), requests)
}

/// All Bitget sees is each key's account read: no leverage is set, no order
/// cancelled, and no dead-man switch armed.
#[test]
fn two_bitget_venues_on_one_account_are_refused_before_either_changes_anything() {
    let reads = ["GET /api/v3/account/settings HTTP/1.1"; 2];
    let (config, requests) = two_bitget_venues(["shared", "shared"]);
    let sink = RuntimePostTradeSink::disconnected();
    let signals = monte_signals::SignalRegistry::with_builtins();
    let error = live_runtime(&config, sink, 0, &signals, false, None).err();
    let error = error.expect("refused").to_string();
    assert!(error.contains("2 Bitget venues trade one account (shared)"));
    assert_eq!(*requests.lock().unwrap(), reads);

    let (config, requests) = two_bitget_venues(["one", "two"]);
    refuse_shared_signers(&config).unwrap();
    assert_eq!(*requests.lock().unwrap(), reads);
}

/// Records each method called on it, all 14 of [`ExecutionVenue`], and
/// answers each in a way only it would.
#[derive(Clone, Default)]
struct EveryMethod(Arc<Mutex<Vec<&'static str>>>);

impl EveryMethod {
    fn saw(&self, method: &'static str) {
        self.0.lock().unwrap().push(method);
    }
}

impl ExecutionVenue for EveryMethod {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.saw("submit");
        Err(ExecutionError::new("submit"))
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.saw("cancel");
        Err(ExecutionError::new("cancel"))
    }
    fn replace(&mut self, _: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.saw("replace");
        Err(ExecutionError::new("replace"))
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        self.saw("poll");
        Vec::new()
    }
    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.saw("poll_with_timing");
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        self.saw("defers_action_records_until_timing");
        true
    }
    fn events_seen_at_their_timestamp(&self) -> bool {
        self.saw("events_seen_at_their_timestamp");
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.saw("poll_action_lifecycle_timestamps");
        Vec::new()
    }
    fn poll_venue_times(&mut self) -> Vec<monte_execution::VenueTime> {
        self.saw("poll_venue_times");
        Vec::new()
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.saw("check_health");
        Err(ExecutionError::fatal(
            monte_execution::FatalKind::Liquidation,
            "check_health",
        ))
    }
    fn send(&mut self, _: OrderRequest) -> Result<(), ExecutionError> {
        self.saw("send");
        Err(ExecutionError::new("send"))
    }
    fn cancel_all(&mut self, _: Vec<CancelOrderRequest>) -> Result<(), BatchSendError> {
        self.saw("cancel_all");
        Err(ExecutionError::new("cancel_all").into())
    }
    fn send_shutdown_cancels(&mut self, _: &[OrderRequest]) -> Result<(), BatchSendError> {
        self.saw("send_shutdown_cancels");
        Err(ExecutionError::new("send_shutdown_cancels").into())
    }
    fn send_batch(&mut self, _: &[OrderRequest]) -> Result<(), BatchSendError> {
        self.saw("send_batch");
        Err(ExecutionError::new("send_batch").into())
    }
}

/// A wrapped venue gets every call as it was made, none turned into others
/// by a default, and its answer comes back.
#[test]
fn a_wrapped_venue_is_passed_all_fourteen_methods() {
    let inner = EveryMethod::default();
    let slot = LiveVenueSlot::Wrapped {
        venue: Box::new(inner.clone()),
        label: "wrapped".to_owned(),
        gas_spent_mon: Some(Arc::new(|| 1.5)),
    };
    let mut venue = MultiLiveVenue::new(vec![(InstrumentId::from(CRYSTAL), slot)]).unwrap();
    assert_eq!(venue.venue_label(), "wrapped");
    assert_eq!(venue.gas_spent_mon(), 1.5);
    let OrderRequest::Submit(order) = submit(CRYSTAL, "o") else {
        unreachable!()
    };
    let cancel = CancelOrderRequest {
        timestamp: 1,
        internal_order_id: InternalOrderId::from("o"),
        venue_order_id: None,
        actor_id: order.actor_id.clone(),
        instrument: order.instrument.clone(),
        side: order.side,
    };
    let replace = ReplaceOrderRequest {
        cancel: cancel.clone(),
        submit: order.clone(),
    };
    let batch = [OrderRequest::Cancel(cancel.clone())];
    inner.0.lock().unwrap().clear();

    let mut expected = Vec::new();
    let mut check = |method: &'static str, answered: bool| {
        assert!(answered, "{method}: not the venue's own answer");
        expected.push(method);
        assert_eq!(*inner.0.lock().unwrap(), expected);
    };
    let said = |result: Result<(), ExecutionError>, text: &str| {
        result.is_err_and(|error| error.message() == text)
    };
    let batch_said = |result: Result<(), BatchSendError>, text: &str| {
        result.is_err_and(|error| error.error.message() == text)
    };
    check("submit", said(venue.submit(order.clone()), "submit"));
    check("cancel", said(venue.cancel(cancel.clone()), "cancel"));
    check("replace", said(venue.replace(replace), "replace"));
    check("poll", venue.poll().is_empty());
    check("poll_with_timing", venue.poll_with_timing().is_empty());
    check(
        "defers_action_records_until_timing",
        venue.defers_action_records_until_timing(),
    );
    check(
        "events_seen_at_their_timestamp",
        venue.events_seen_at_their_timestamp(),
    );
    check(
        "poll_action_lifecycle_timestamps",
        venue.poll_action_lifecycle_timestamps().is_empty(),
    );
    check("poll_venue_times", venue.poll_venue_times().is_empty());
    let health = venue.check_health().unwrap_err();
    check(
        "check_health",
        health.fatal_kind() == monte_execution::FatalKind::Liquidation,
    );
    check("send", said(venue.send(batch[0].clone()), "send"));
    check(
        "cancel_all",
        batch_said(venue.cancel_all(vec![cancel]), "cancel_all"),
    );
    check(
        "send_shutdown_cancels",
        batch_said(venue.send_shutdown_cancels(&batch), "send_shutdown_cancels"),
    );
    check("send_batch", batch_said(venue.send_batch(&batch), "send_batch"));

    // A method added to the trait must be passed on here and by every
    // wrapper, so adding one fails until this test knows it.
    let source = include_str!("../../../execution/src/venue.rs");
    let body = source.split_once("pub trait ExecutionVenue {").unwrap().1;
    let body = body.split_once("\n}\n").unwrap().0;
    let mut declared: Vec<&str> = body
        .lines()
        .filter_map(|line| line.strip_prefix("    fn ")?.split_once('(').map(|(name, _)| name))
        .collect();
    assert_eq!(declared.len(), 14, "{declared:?}");
    declared.sort_unstable();
    expected.sort_unstable();
    assert_eq!(declared, expected);
}

/// With several venues a failure keeps its kind, not only its text.
#[test]
fn a_named_venue_failure_keeps_its_kind() {
    let (kuru2, crystal) = (FakeVenue::default(), FakeVenue::default());
    crystal.state().failure = Some(ExecutionError::fatal(
        monte_execution::FatalKind::ForeignOrder,
        "not ours",
    ));
    let error = two_venues(&kuru2, &crystal).check_health().unwrap_err();
    assert_eq!(error.message(), "crystal: not ours");
    assert_eq!(error.fatal_kind(), monte_execution::FatalKind::ForeignOrder);
}

/// Hooks run one venue, and not KURU2: either is refused before any venue is
/// built, so neither key is read.
#[test]
fn hooks_refuse_kuru2_and_several_venues_before_building_any() {
    struct NoHooks;
    impl LiveExtensionHooks for NoHooks {
        fn on_takeover_flatten(
            &mut self,
            _: &mut dyn ExecutionVenue,
            _: &TakeoverContext,
        ) -> TakeoverOutcome {
            unreachable!("nothing runs")
        }
    }
    let host = HookHost::new(Box::new(NoHooks));
    for (json, why) in [
        (two_venue_config_json(), "runs one venue, not 2"),
        (
            crate::bot::tests::runtime_config_json(),
            "cannot stand in front of KURU2",
        ),
    ] {
        let error = live_runtime(
            &RuntimeConfig::from_json(json).unwrap(),
            RuntimePostTradeSink::disconnected(),
            0,
            &monte_signals::SignalRegistry::with_builtins(),
            false,
            Some(&host),
        )
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains(why), "{error}");
    }
}

/// Hooks that take two venues over, each on its own. The takeover runs `act`.
type OnDual = Box<dyn FnMut([TakeoverVenue<'_>; 2]) -> TakeoverOutcome + Send>;

struct Dual {
    act: OnDual,
    ticks: Arc<Mutex<Vec<LiveStatusSnapshot>>>,
}

impl LiveExtensionHooks for Dual {
    fn on_hook_tick(&mut self, ctx: &HookTickContext) -> HookAction {
        self.ticks.lock().unwrap().push(ctx.snapshot.clone());
        HookAction::Continue
    }

    fn on_takeover_flatten(
        &mut self,
        _: &mut dyn ExecutionVenue,
        _: &TakeoverContext,
    ) -> TakeoverOutcome {
        unreachable!("two venues are taken over together")
    }

    fn dual_takeover(&mut self) -> Option<&mut dyn DualTakeover> {
        Some(self)
    }
}

impl DualTakeover for Dual {
    fn on_dual_takeover(&mut self, venues: [TakeoverVenue<'_>; 2]) -> TakeoverOutcome {
        (self.act)(venues)
    }
}

fn dual(act: impl FnMut([TakeoverVenue<'_>; 2]) -> TakeoverOutcome + Send + 'static) -> Dual {
    Dual {
        act: Box::new(act),
        ticks: Arc::default(),
    }
}

/// Two venues trade under hooks only if these declare that they can stop each
/// on its own. More than two, or KURU2 among them, never do. Refused before
/// any venue is built, and one venue needs no declaration.
#[test]
fn two_hooked_venues_need_a_declared_dual_takeover() {
    let config = RuntimeConfig::from_json(two_venue_config_json()).unwrap();
    let kuru2 = config.venues[0].clone();
    let worker = config.venues[1].clone();
    let of = |venues: &[&VenueConfig]| {
        let mut config = config.clone();
        config.venues = venues.iter().map(|venue| (*venue).clone()).collect();
        config
    };
    let one = of(&[&worker]);
    let two = of(&[&worker, &worker]);
    let three = of(&[&worker, &worker, &worker]);
    let refused = |config: &RuntimeConfig, dual: bool| {
        check_hooked_venues(config, dual).err().map(|error| error.to_string())
    };
    assert!(refused(&two, false).unwrap().contains("runs one venue, not 2"));
    assert_eq!(refused(&two, true), None);
    for dual in [false, true] {
        assert_eq!(refused(&one, dual), None);
        for with_kuru2 in [of(&[&kuru2]), of(&[&kuru2, &worker]), of(&[&worker, &kuru2])] {
            let why = refused(&with_kuru2, dual).unwrap();
            let expected = if dual || with_kuru2.venues.len() == 1 {
                "cannot stand in front of KURU2"
            } else {
                "runs one venue, not 2"
            };
            assert!(why.contains(expected), "{why}");
        }
    }
    assert!(refused(&three, false).unwrap().contains("runs one venue, not 3"));
    assert!(refused(&three, true).unwrap().contains("runs at most two venues, not 3"));

    // The declaration is read from the hooks themselves.
    let host = HookHost::new(Box::new(dual(|_| unreachable!("nothing runs"))));
    let start = |config: &RuntimeConfig| {
        live_runtime(
            config,
            RuntimePostTradeSink::disconnected(),
            0,
            &monte_signals::SignalRegistry::with_builtins(),
            false,
            Some(&host),
        )
        .err()
        .unwrap()
        .to_string()
    };
    assert!(start(&three).contains("runs at most two venues, not 3"));
    // Past the hooks' check, on to the key this test does not set.
    let next = start(&two);
    assert!(!next.contains("this bot's extension"), "{next}");
}

const FEEDS: [&str; 3] = [KURU2, CRYSTAL, "COINBASE.BTCUSD"];

/// A run of two hooked venues with quotes resting on both.
struct DualRun {
    /// In config order.
    venues: [FakeVenue; 2],
    quotes: [Vec<InternalOrderId>; 2],
    leases: [Arc<DcpLease>; 2],
    host: SharedHooks,
    runtime: LiveRuntime<MultiLiveVenue>,
    stats: ShadowLiveStats,
    comms: strategy_control::StrategyComms,
}

impl DualRun {
    fn new(venues: [FakeVenue; 2], hooks: Dual) -> Self {
        let [first, second] = &venues;
        let mut runtime =
            quoting_strategy_runtime(two_venue_config_json(), two_venues(first, second), &FEEDS);
        let host = HookHost::new(Box::new(hooks));
        host.start_live();
        let leases = [(); 2].map(|()| Arc::new(DcpLease::default()));
        let limits = |min_notional| TakeoverLimits {
            qty_step: 0.01,
            min_notional,
            max_order_quantity: 2.0,
            max_order_notional: 500.0,
            tick_size: 0.1,
        };
        let handles = |lease: &Arc<DcpLease>| LiveVenueHandles {
            dcp_lease: Some(Arc::clone(lease)),
            order_snapshot: None,
        };
        let mut extension = LiveExtension::new(
            SharedHooks::clone(&host),
            InstrumentId::from(KURU2),
            handles(&leases[0]),
            limits(1.0),
        );
        extension.add_venue(InstrumentId::from(CRYSTAL), handles(&leases[1]), limits(2.0));
        runtime.extension = Some(extension);
        let quotes = [first, second].map(|venue| venue.state().submitted.clone());
        assert!(quotes.iter().all(|quotes| !quotes.is_empty()), "both venues quote");
        for venue in &venues {
            venue.accept_all();
        }
        let mut run = Self {
            venues,
            quotes,
            leases,
            host,
            runtime,
            stats: ShadowLiveStats::default(),
            comms: strategy_control::StrategyComms::offline("Strategy:test"),
        };
        run.between().unwrap();
        run
    }

    fn between(&mut self) -> Result<Option<String>, CliError> {
        between_messages(&mut self.runtime, &self.comms, &mut self.stats)
    }
}

fn sorted(mut ids: Vec<InternalOrderId>) -> Vec<InternalOrderId> {
    ids.sort();
    ids
}

/// A fatal error on either venue stops the strategy and hands both over. The
/// other venue's connection is still up: it takes the cancels of its own
/// orders and answers each, and closes only after the takeover.
#[test]
fn a_fatal_error_on_one_venue_leaves_the_others_connection_to_the_takeover() {
    for dead in [0usize, 1] {
        let venues = [FakeVenue::default(), FakeVenue::default()];
        let takeovers = Arc::new(Mutex::new(Vec::new()));
        let hooks = {
            let (venues, takeovers) = (venues.clone(), Arc::clone(&takeovers));
            dual(move |both| {
                // The run's own handle on a venue, dropped as it closes.
                let connected = [0, 1].map(|index| venues[index].connected());
                let sent = [0, 1].map(|index| venues[index].state().batches.len());
                let mut answered = Vec::new();
                let mut contexts = Vec::new();
                for TakeoverVenue {
                    ctx,
                    venue,
                    failure,
                } in both
                {
                    assert_eq!(failure.is_none(), ctx.venue_alive);
                    if ctx.venue_alive {
                        for order in &ctx.open_orders {
                            venue
                                .cancel(CancelOrderRequest {
                                    timestamp: 1,
                                    internal_order_id: order.internal_order_id.clone(),
                                    venue_order_id: order.venue_order_id.clone(),
                                    actor_id: monte_core::ActorId::from("takeover"),
                                    instrument: order.instrument.clone(),
                                    side: order.side,
                                })
                                .unwrap();
                        }
                        venue.check_health().unwrap();
                        answered.extend(venue.poll().into_iter().map(|event| match event {
                            OrderEvent::CancelAccepted {
                                internal_order_id, ..
                            } => internal_order_id,
                            other => panic!("{other:?}"),
                        }));
                    }
                    contexts.push((ctx, failure));
                }
                takeovers
                    .lock()
                    .unwrap()
                    .push((connected, sent, sorted(answered), contexts));
                TakeoverOutcome {
                    is_flat: false,
                    exit_code: ExitCode::FAILURE,
                    keep_dcp_armed: true,
                }
            })
        };
        let mut run = DualRun::new(venues, hooks);
        let alive = 1 - dead;
        let sent = [0, 1].map(|index| run.venues[index].state().batches.len());
        run.venues[dead].state().failure = Some(ExecutionError::fatal(
            monte_execution::FatalKind::ForeignOrder,
            "not ours",
        ));
        let error = run.between().unwrap_err().to_string();
        assert!(error.contains("not ours"), "{error}");

        let takeovers = takeovers.lock().unwrap();
        let [(connected, sent_by_then, answered, contexts)] = takeovers.as_slice() else {
            panic!("{} takeovers", takeovers.len());
        };
        assert_eq!(*connected, [true, true], "closed before the takeover");
        assert_eq!(*sent_by_then, sent, "the strategy sent more after the failure");
        assert_eq!(*answered, sorted(run.quotes[alive].clone()), "cancels answered");
        assert!(run.venues[dead].state().canceled.is_empty());

        for (index, (ctx, failure)) in contexts.iter().enumerate() {
            assert_eq!(ctx.instrument.as_str(), [KURU2, CRYSTAL][index]);
            assert_eq!(ctx.min_notional, [1.0, 2.0][index]);
            assert!(Arc::ptr_eq(ctx.dcp_lease.as_ref().unwrap(), &run.leases[index]));
            let open = ctx.open_orders.iter().map(|order| order.internal_order_id.clone());
            assert_eq!(sorted(open.collect()), sorted(run.quotes[index].clone()));
            assert_eq!(ctx.venue_alive, index == alive);
            assert_eq!(
                failure.as_ref().map(ExecutionError::message),
                (index == dead).then_some("not ours")
            );
        }
        // Only the count of the venue that failed is in doubt.
        assert_eq!(contexts[dead].0.trigger, TakeoverTrigger::PositionUntrusted);
        assert_eq!(contexts[alive].0.trigger, TakeoverTrigger::VenueFatal);
        assert!(error.contains("trigger=PositionUntrusted flat=false"), "{error}");

        // Closed once it was done, with both switches left to run out.
        assert!(run.venues.iter().all(|venue| !venue.connected()));
        assert!(run.leases.iter().all(|lease| lease.is_revoked()));
        assert_eq!(run.host.exit_code(&Err(error)), Some(ExitCode::FAILURE));
    }
}

/// One stop, such as a signal, ends both, and a clean end leaves the leases to
/// what the takeover permitted.
#[test]
fn a_dual_takeover_that_ends_flat_keeps_what_it_permitted() {
    let hooks = dual(|both| {
        for taken in &both {
            assert!(taken.ctx.venue_alive && taken.failure.is_none());
            assert_eq!(taken.ctx.trigger, TakeoverTrigger::SettleStop);
        }
        both[0].ctx.dcp_lease.as_ref().unwrap().permit_disarm();
        TakeoverOutcome {
            is_flat: true,
            exit_code: ExitCode::SUCCESS,
            keep_dcp_armed: false,
        }
    });
    let mut run = DualRun::new(Default::default(), hooks);
    let summary = shut_down(
        &mut run.runtime,
        &mut run.stats,
        "signal",
        TakeoverTrigger::SettleStop,
    )
    .unwrap();
    assert!(summary.contains("trigger=SettleStop flat=true"), "{summary}");
    assert_eq!(run.leases.each_ref().map(|lease| lease.can_disarm()), [true, false]);
    assert!(run.leases.iter().all(|lease| !lease.is_revoked()));
}

/// A takeover that panics with one venue in hand counts as flat on neither.
#[test]
fn a_dual_takeover_that_panics_leaves_both_switches_armed() {
    let hooks = dual(|both| {
        for taken in &both {
            taken.ctx.dcp_lease.as_ref().unwrap().permit_disarm();
        }
        panic!("halfway")
    });
    let mut run = DualRun::new(Default::default(), hooks);
    let error = shut_down(
        &mut run.runtime,
        &mut run.stats,
        "signal",
        TakeoverTrigger::SettleStop,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("flat=false"), "{error}");
    assert!(run.leases.iter().all(|lease| !lease.can_disarm()));
}

/// The hooks tick for each venue with its own numbers, and a pass touches both
/// leases.
#[test]
fn a_dual_run_ticks_for_each_venue_and_touches_both_leases() {
    let hooks = dual(|_| unreachable!("nothing stops it"));
    let ticks = Arc::clone(&hooks.ticks);
    let mut run = DualRun::new(Default::default(), hooks);
    let leases = [(); 2].map(|()| Arc::new(DcpLease::new(Duration::from_millis(100))));
    let extension = run.runtime.extension.as_mut().unwrap();
    for (venue, lease) in extension.venues.iter_mut().zip(&leases) {
        venue.handles.dcp_lease = Some(Arc::clone(lease));
    }
    std::thread::sleep(Duration::from_millis(110));
    assert!(leases.iter().all(|lease| !lease.is_valid(Instant::now())));
    assert_eq!(run.runtime.run_hooks(7), None);
    assert!(leases.iter().all(|lease| lease.is_valid(Instant::now())));

    let ticks = ticks.lock().unwrap();
    let seen: Vec<_> = ticks
        .iter()
        .map(|snapshot| (snapshot.instrument.as_str(), snapshot.open_orders))
        .collect();
    assert_eq!(
        seen,
        [(KURU2, run.quotes[0].len()), (CRYSTAL, run.quotes[1].len())]
    );
}
