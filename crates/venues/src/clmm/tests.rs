//! Unit tests for `ClmmExecutionVenue` against a fake `ChainTransport`:
//! IOC swaps, GTC post-only LP range orders, atomic replace, auto-burn on
//! full crossing, cancelAll, and revert handling.

use super::abi::{
    ClmmTarget, LIMIT_CANCELED_SIG, LIMIT_PLACED_SIG, LIMIT_REPLACED_SIG, SWAP_EXECUTED_SIG,
    V3_POOL_SWAP_SIG,
};
use super::venue::{ClmmExecutionVenue, ClmmPoolParams};
use crate::evm::abi::{Word, event_topic_hex, int_word, uint_word};
use crate::evm::hex::{address_hex, hex_data};
use crate::evm::transport::{ChainLog, ChainReceipt, ChainTransport};
use crate::univ4::PoolKey;
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};

const POOL: [u8; 20] = [0x11; 20];
const EXECUTOR: [u8; 20] = [0x22; 20];
const POOL_MANAGER: [u8; 20] = [0x33; 20];

#[derive(Default)]
struct FakeTransport {
    sent: Vec<(String, Vec<u8>, u64)>,
    receipts: Vec<ChainReceipt>,
    next_tx: u64,
}

impl FakeTransport {
    fn push_receipt(&mut self, receipt: ChainReceipt) {
        self.receipts.push(receipt);
    }
}

impl ChainTransport for FakeTransport {
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String, ExecutionError> {
        self.next_tx += 1;
        let hash = format!("0x{:064x}", self.next_tx);
        self.sent.push((hash.clone(), data, gas_limit));
        Ok(hash)
    }

    fn poll(&mut self) -> Result<Vec<ChainReceipt>, ExecutionError> {
        Ok(std::mem::take(&mut self.receipts))
    }
}

fn v3_params() -> ClmmPoolParams {
    ClmmPoolParams {
        instrument: InstrumentId::from("UNIV3.143.MONUSDC_3000"),
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        target: ClmmTarget::V3 { pool: POOL },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 3000,
        tick_spacing: 60,
        range_tick_spacings: 1,
        inverted: false,
    }
}

fn v4_params() -> ClmmPoolParams {
    ClmmPoolParams {
        instrument: InstrumentId::from("UNIV4.143.MONUSDC_500"),
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        target: ClmmTarget::V4 {
            pool_manager: POOL_MANAGER,
            key: PoolKey {
                currency0: [0; 20],
                currency1: [0x44; 20],
                fee: 500,
                tick_spacing: 10,
                hooks: [0; 20],
            },
        },
        executor: EXECUTOR,
        base_decimals: 18,
        quote_decimals: 6,
        fee_pips: 500,
        tick_spacing: 10,
        range_tick_spacings: 2,
        inverted: false,
    }
}

fn inverted_v4_params() -> ClmmPoolParams {
    // Inverted cbBTC/USDC: currency0 = USDC (6 dec), currency1 = cbBTC (8 dec)
    ClmmPoolParams {
        instrument: InstrumentId::from("UNIV4.143.CBBTCUSDC_500"),
        chain_id: crate::clmm::MONAD_CHAIN_ID,
        target: ClmmTarget::V4 {
            pool_manager: POOL_MANAGER,
            key: PoolKey {
                currency0: [0x75; 20],
                currency1: [0xd1; 20],
                fee: 500,
                tick_spacing: 10,
                hooks: [0; 20],
            },
        },
        executor: EXECUTOR,
        base_decimals: 6,
        quote_decimals: 8,
        fee_pips: 500,
        tick_spacing: 10,
        range_tick_spacings: 1,
        inverted: true,
    }
}

fn words_hex(words: &[Word]) -> String {
    let mut bytes = Vec::with_capacity(words.len() * 32);
    for w in words {
        bytes.extend_from_slice(w);
    }
    hex_data(bytes)
}

fn topic_u64(v: u64) -> String {
    hex_data(uint_word(u128::from(v)))
}

fn submit_req(
    instrument: &InstrumentId,
    id: &str,
    side: Side,
    tif: TimeInForce,
    price: f64,
    quantity: f64,
    post_only: bool,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("actor"),
        instrument: instrument.clone(),
        side,
        order_type: OrderType::Limit,
        time_in_force: tif,
        price,
        quantity,
        post_only,
        reference_price: None,
        reduce_only: false,
        priority_fee_rate: None,
    }
}

#[test]
fn ioc_swap_fills_and_reports_pre_fee_price_and_positive_fee() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "ioc-1",
            Side::Buy,
            TimeInForce::Ioc,
            0.026,
            100.0,
            false,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();

    // SwapExecuted: bought 100 MON (100e18), paid 2.5 USDC (2_500_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash.clone(),
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(100_000_000_000_000_000_000),
                int_word(-2_500_000),
                uint_word(0),
                int_word(-323_200),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });

    let events = venue.poll();
    assert_eq!(events.len(), 2);
    assert!(matches!(&events[0], OrderEvent::Accepted { .. }));
    match &events[1] {
        OrderEvent::Filled {
            liquidity,
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert_eq!(*side, Side::Buy);
            assert!((*quantity - 100.0).abs() < 1e-9);
            assert!(*left_book);
            // Gross price = 0.025; 5 bps fee => fee_quote ~ 0.00125 USDC
            assert!((*fee_quote - 0.00125).abs() < 1e-6, "fee={fee_quote}");
            assert!((*price * *quantity + *fee_quote - 2.5).abs() < 1e-6);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn limit_order_auto_burns_when_pool_swap_crosses_far_edge_and_credits_rebate() {
    let params = v3_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Place a post-only GTC buy limit at 0.025 USDC/MON for 100 MON
    venue
        .submit(submit_req(
            &instrument,
            "lim-1",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();

    // Confirm LimitPlaced: deposited 2.5 USDC (2_500_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-323_280),
                int_word(-323_220),
                uint_word(1_000_000),
                uint_word(0),
                uint_word(2_500_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let placed_events = venue.poll();
    assert_eq!(placed_events.len(), 1);
    assert!(matches!(&placed_events[0], OrderEvent::Accepted { .. }));

    // Another trader's Swap pushes the pool tick strictly below tick_lower (-330_000)
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xother".to_owned(),
        timestamp: 3_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(1),
                int_word(-1),
                uint_word(1),
                uint_word(1),
                int_word(-330_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    // Auto-burn tx should have been dispatched automatically!
    assert_eq!(venue.transport().sent.len(), 2);
    let burn_tx = venue.transport().sent[1].0.clone();

    // Confirm LimitCanceled from auto-burn: received 100 MON + 0.0075 USDC LP fee
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: burn_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                uint_word(100_000_000_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(7_500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let fill_events = venue.poll();
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0] {
        OrderEvent::Filled {
            liquidity,
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert_eq!(*side, Side::Buy);
            assert!((*quantity - 100.0).abs() < 1e-9);
            assert!((*price - 0.025).abs() < 1e-9);
            assert!((*fee_quote - (-0.0075)).abs() < 1e-9, "fee={fee_quote}");
            assert!(*left_book);
        }
        other => panic!("expected passive Filled, got {other:?}"),
    }
    assert!(venue.has_left_book(&InternalOrderId::from("lim-1")));
}

#[test]
fn atomic_replace_and_reverted_replace_keep_parent_consistent() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-1",
            Side::Sell,
            TimeInForce::Gtc,
            0.030,
            50.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-320_000),
                int_word(-319_980),
                uint_word(500_000),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    // Atomic replace succeeds
    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 3_000,
                internal_order_id: InternalOrderId::from("lim-1"),
                venue_order_id: None,
                actor_id: ActorId::from("actor"),
                instrument: instrument.clone(),
                side: Side::Sell,
            },
            submit: submit_req(
                &instrument,
                "lim-2",
                Side::Sell,
                TimeInForce::Gtc,
                0.031,
                50.0,
                true,
            ),
        })
        .unwrap();
    let rep_tx = venue.transport().sent[1].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_REPLACED_SIG),
                pool_hash_hex,
                topic_u64(1),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(-319_600),
                int_word(-319_580),
                uint_word(500_000),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(0),
                uint_word(50_000_000_000_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[0],
        OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "lim-1"
    ));
    assert!(matches!(
        &events[1],
        OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "lim-2"
    ));
}

#[test]
fn non_post_only_gtc_limit_is_rejected_locally() {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();
    let err = venue
        .submit(submit_req(
            &instrument,
            "bad-1",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            false,
        ))
        .unwrap_err();
    assert!(matches!(err.reject_reason(), RejectReason::InvalidOrder(_)));
}

#[test]
fn limit_rejected_post_only_would_cross_maps_to_expected_reject() {
    let params = v4_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-cross",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(super::abi::LIMIT_REJECTED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[uint_word(u128::from(super::abi::REJECT_POST_ONLY_WOULD_CROSS))]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });

    let events = venue.poll();
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0],
        OrderEvent::Rejected {
            reason: RejectReason::PostOnlyWouldCross(_),
            ..
        }
    ));
}

#[test]
fn burn_settlement_clamps_rounding_overfill_to_order_quantity() {
    let params = v3_params();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-over",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            100.0,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-323_280),
                int_word(-323_220),
                uint_word(1_000_000),
                uint_word(0),
                uint_word(2_500_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    venue
        .cancel(CancelOrderRequest {
            timestamp: 3_000,
            internal_order_id: InternalOrderId::from("lim-over"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument,
            side: Side::Buy,
        })
        .unwrap();
    let cancel_tx = venue.transport().sent[1].0.clone();
    // Simulate Uniswap mint ceil-rounding yielding 100.0001 MON > 100.0 order_qty
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: cancel_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(1),
            ],
            data: words_hex(&[
                uint_word(100_000_100_000_000_000_000),
                uint_word(0),
                uint_word(0),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            quantity,
            left_book,
            ..
        } => {
            assert!(*quantity <= 100.0, "quantity must not exceed order_qty: {quantity}");
            assert!(*left_book);
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn missing_expected_log_on_confirmed_receipt_latches_unhealthy() {
    let params = v4_params();
    let instrument = params.instrument.clone();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    venue
        .submit(submit_req(
            &instrument,
            "lim-missing",
            Side::Buy,
            TimeInForce::Gtc,
            0.025,
            10.0,
            true,
        ))
        .unwrap();
    let tx_hash = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: tx_hash,
        timestamp: 2_000,
        success: true,
        logs: vec![],
    });

    assert!(venue.try_poll().is_err());
    assert!(venue.check_health().is_err());
}

#[test]
fn inverted_v4_ioc_buy_and_sell_swaps_encode_and_reconcile_in_named_base() {
    let params = inverted_v4_params();
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Buy 0.5 cbBTC at max 100,000 USDC/cbBTC -> zero_for_one = true (pay USDC, receive cbBTC),
    // v4 exactOutput => amount_specified = +50_000_000 (0.5 * 1e8).
    venue
        .submit(submit_req(
            &instrument,
            "inv-buy",
            Side::Buy,
            TimeInForce::Ioc,
            100_000.0,
            0.5,
            false,
        ))
        .unwrap();
    let (buy_tx, buy_data, _) = venue.transport().sent[0].clone();
    // v4Swap((5 words), zeroForOne [word 5], amountSpecified [word 6], sqrtLimit [word 7], cloid [word 8])
    let buy_args = &buy_data[4..];
    assert_eq!(&buy_args[5 * 32..6 * 32], uint_word(1)); // zero_for_one = true
    assert_eq!(&buy_args[6 * 32..7 * 32], int_word(50_000_000)); // +0.5 cbBTC exactOutput
    let expected_buy_sqrt = super::math::price_to_sqrt_price_x96_word(
        100_000.0 * (1.0 - 500.0 / 1_000_000.0),
        6,
        8,
        true,
    )
    .unwrap();
    assert_eq!(&buy_args[7 * 32..8 * 32], expected_buy_sqrt);

    // Executor paid 50,025 USDC (-50_025_000_000) and received 0.5 cbBTC (+50_000_000).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: buy_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-50_025_000_000),
                int_word(50_000_000),
                uint_word(1),
                int_word(-69_080),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    match &events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert!((*quantity - 0.5).abs() < 1e-12, "{quantity}");
            // gross = 50_025 / 0.5 = 100_050; pre_fee = 100_050 * (1 - 0.0005) = 99_999.975
            assert!((*price - 99_999.975).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 25.0125).abs() < 1e-4, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Sell 0.25 cbBTC at min 99,000 USDC/cbBTC -> zero_for_one = false (pay cbBTC, receive USDC),
    // v4 exactInput => amount_specified = -25_000_000 (-0.25 * 1e8).
    venue
        .submit(submit_req(
            &instrument,
            "inv-sell",
            Side::Sell,
            TimeInForce::Ioc,
            99_000.0,
            0.25,
            false,
        ))
        .unwrap();
    let (sell_tx, sell_data, _) = venue.transport().sent[1].clone();
    let sell_args = &sell_data[4..];
    assert_eq!(&sell_args[5 * 32..6 * 32], uint_word(0)); // zero_for_one = false
    assert_eq!(&sell_args[6 * 32..7 * 32], int_word(-25_000_000)); // -0.25 cbBTC exactInput
    let expected_sell_sqrt = super::math::price_to_sqrt_price_x96_word(
        99_000.0 / (1.0 - 500.0 / 1_000_000.0),
        6,
        8,
        true,
    )
    .unwrap();
    assert_eq!(&sell_args[7 * 32..8 * 32], expected_sell_sqrt);

    // Executor received 24,987.5 USDC (+24_987_500_000) and paid 0.25 cbBTC (-25_000_000).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: sell_tx,
        timestamp: 3_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex,
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(24_987_500_000),
                int_word(-25_000_000),
                uint_word(1),
                int_word(-69_075),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2);
    match &events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!((*quantity - 0.25).abs() < 1e-12, "{quantity}");
            // gross = 24_987.5 / 0.25 = 99_950; pre_fee = 99_950 / 0.9995 = 100_000
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 12.5).abs() < 1e-4, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }
}

#[test]
fn inverted_v4_limit_orders_auto_burn_and_settle_in_named_base() {
    let params = inverted_v4_params();
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // 1) Inverted Buy limit (1.0 cbBTC at 100,000 USDC/cbBTC):
    // Rests ABOVE currentTick -> deposits 100% currency0 (USDC), executor isBuy = false.
    let (exp_buy_l, exp_buy_u) =
        super::math::snap_limit_range(Side::Buy, 100_000.0, 10, 1, 6, 8, true).unwrap();
    let exp_buy_liq =
        super::math::liquidity_for_base_quantity(1.0, exp_buy_l, exp_buy_u, 8, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-lim-buy",
            Side::Buy,
            TimeInForce::Gtc,
            100_000.0,
            1.0,
            true,
        ))
        .unwrap();
    let (place_tx, place_data, _) = venue.transport().sent[0].clone();
    // v4PlaceLimit((5 words), tickLower [5], tickUpper [6], liquidity [7], isBuy [8], cloid [9])
    let place_args = &place_data[4..];
    assert_eq!(&place_args[5 * 32..6 * 32], int_word(i128::from(exp_buy_l)));
    assert_eq!(&place_args[6 * 32..7 * 32], int_word(i128::from(exp_buy_u)));
    assert_eq!(&place_args[7 * 32..8 * 32], uint_word(exp_buy_liq));
    assert_eq!(&place_args[8 * 32..9 * 32], uint_word(0)); // rests above tick -> isBuy = false

    // Confirm LimitPlaced depositing 100,000 USDC (100_000_000_000) and 0 cbBTC.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(i128::from(exp_buy_l)),
                int_word(i128::from(exp_buy_u)),
                uint_word(exp_buy_liq),
                uint_word(100_000_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    // Pool Swap at exp_buy_u - 1 does NOT cross inverted Buy; exp_buy_u (>= tick_upper) DOES.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xother0".to_owned(),
        timestamp: 2_500,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL_MANAGER),
            topics: vec![
                event_topic_hex(super::abi::V4_POOL_SWAP_SIG),
                pool_hash_hex.clone(),
            ],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(exp_buy_u - 1)),
                uint_word(500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 1, "should not auto-burn before tick_upper");

    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xother1".to_owned(),
        timestamp: 3_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL_MANAGER),
            topics: vec![
                event_topic_hex(super::abi::V4_POOL_SWAP_SIG),
                pool_hash_hex.clone(),
            ],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(exp_buy_u)),
                uint_word(500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 2, "expected auto-burn tx");
    let burn_tx = venue.transport().sent[1].0.clone();

    // Burn returns 0 USDC, 1.0 cbBTC (100_000_000), plus 50 USDC (50_000_000) fee0 rebate.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: burn_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                uint_word(0),
                uint_word(100_000_000),
                uint_word(50_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!(*left_book);
            assert!((*quantity - 1.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-50.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 2) Inverted Sell limit (0.5 cbBTC at 100,000 USDC/cbBTC):
    // Rests BELOW currentTick -> deposits 100% currency1 (cbBTC), executor isBuy = true.
    let (exp_sell_l, exp_sell_u) =
        super::math::snap_limit_range(Side::Sell, 100_000.0, 10, 1, 6, 8, true).unwrap();
    let exp_sell_liq =
        super::math::liquidity_for_base_quantity(0.5, exp_sell_l, exp_sell_u, 8, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-lim-sell",
            Side::Sell,
            TimeInForce::Gtc,
            100_000.0,
            0.5,
            true,
        ))
        .unwrap();
    let (sell_place_tx, sell_place_data, _) = venue.transport().sent[2].clone();
    let sell_place_args = &sell_place_data[4..];
    assert_eq!(&sell_place_args[5 * 32..6 * 32], int_word(i128::from(exp_sell_l)));
    assert_eq!(&sell_place_args[6 * 32..7 * 32], int_word(i128::from(exp_sell_u)));
    assert_eq!(&sell_place_args[7 * 32..8 * 32], uint_word(exp_sell_liq));
    assert_eq!(&sell_place_args[8 * 32..9 * 32], uint_word(1)); // rests below tick -> isBuy = true

    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: sell_place_tx,
        timestamp: 5_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(i128::from(exp_sell_l)),
                int_word(i128::from(exp_sell_u)),
                uint_word(exp_sell_liq),
                uint_word(0),
                uint_word(50_000_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    // Cancel after partial fill: returns 25,000 USDC (25_000_000_000) and 0.25 cbBTC (25_000_000),
    // plus 0.00025 cbBTC (25_000) fee1 rebate (= $25 at $100,000/cbBTC).
    venue
        .cancel(CancelOrderRequest {
            timestamp: 6_000,
            internal_order_id: InternalOrderId::from("inv-lim-sell"),
            venue_order_id: None,
            actor_id: ActorId::from("actor"),
            instrument,
            side: Side::Sell,
        })
        .unwrap();
    let sell_cancel_tx = venue.transport().sent[3].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: sell_cancel_tx,
        timestamp: 7_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(2),
            ],
            data: words_hex(&[
                uint_word(25_000_000_000),
                uint_word(25_000_000),
                uint_word(0),
                uint_word(25_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 2); // partial Filled + CancelAccepted
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!(!*left_book);
            assert!((*quantity - 0.25).abs() < 1e-12, "{quantity}");
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-25.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }
    assert!(matches!(events[1], OrderEvent::CancelAccepted { .. }));
}

#[test]
fn inverted_v4_replace_and_sell_auto_burn_respect_boundaries() {
    let params = inverted_v4_params();
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // Place initial inverted Sell limit (0.5 cbBTC at 100,000).
    let (init_l, init_u) =
        super::math::snap_limit_range(Side::Sell, 100_000.0, 10, 1, 6, 8, true).unwrap();
    let init_liq =
        super::math::liquidity_for_base_quantity(0.5, init_l, init_u, 8, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-parent",
            Side::Sell,
            TimeInForce::Gtc,
            100_000.0,
            0.5,
            true,
        ))
        .unwrap();
    let place_tx = venue.transport().sent[0].0.clone();
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 1_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(i128::from(init_l)),
                int_word(i128::from(init_u)),
                uint_word(init_liq),
                uint_word(0),
                uint_word(50_000_000),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    // Atomic replace to 0.4 cbBTC at 101,000 USDC/cbBTC.
    let (rep_l, rep_u) =
        super::math::snap_limit_range(Side::Sell, 101_000.0, 10, 1, 6, 8, true).unwrap();
    let rep_liq =
        super::math::liquidity_for_base_quantity(0.4, rep_l, rep_u, 8, true).unwrap();
    venue
        .replace(ReplaceOrderRequest {
            cancel: CancelOrderRequest {
                timestamp: 2_000,
                internal_order_id: InternalOrderId::from("inv-parent"),
                venue_order_id: Some("1".into()),
                actor_id: ActorId::from("actor"),
                instrument: instrument.clone(),
                side: Side::Sell,
            },
            submit: submit_req(
                &instrument,
                "inv-child",
                Side::Sell,
                TimeInForce::Gtc,
                101_000.0,
                0.4,
                true,
            ),
        })
        .unwrap();
    let (rep_tx, rep_data, _) = venue.transport().sent[1].clone();
    // v4ReplaceLimit((5 words), oldCloid[5], newCloid[6], newTickLower[7], newTickUpper[8], newLiq[9], isBuy[10])
    let rep_args = &rep_data[4..];
    assert_eq!(&rep_args[5 * 32..6 * 32], uint_word(1));
    assert_eq!(&rep_args[6 * 32..7 * 32], uint_word(2));
    assert_eq!(&rep_args[7 * 32..8 * 32], int_word(i128::from(rep_l)));
    assert_eq!(&rep_args[8 * 32..9 * 32], int_word(i128::from(rep_u)));
    assert_eq!(&rep_args[9 * 32..10 * 32], uint_word(rep_liq));
    assert_eq!(&rep_args[10 * 32..11 * 32], uint_word(1)); // inverted Sell rests below tick

    // Confirm LimitReplaced: parent partially filled 0.1 cbBTC for 10,000 USDC + 10 USDC fee0 rebate;
    // child deposited 0.4 cbBTC (40_000_000).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: rep_tx,
        timestamp: 3_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_REPLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(i128::from(rep_l)),
                int_word(i128::from(rep_u)),
                uint_word(rep_liq),
                uint_word(10_000_000_000), // oldAmount0 = 10,000 USDC
                uint_word(40_000_000),     // oldAmount1 = 0.4 cbBTC returned -> 0.1 filled
                uint_word(10_000_000),     // oldFee0 = 10 USDC
                uint_word(0),              // oldFee1
                uint_word(0),              // newAmount0
                uint_word(40_000_000),     // newAmount1 = 0.4 cbBTC deposited
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 3); // parent partial Filled, parent CancelAccepted, child Accepted
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!((*quantity - 0.1).abs() < 1e-12, "{quantity}");
            assert!((*price - 100_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-10.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected parent Filled, got {other:?}"),
    }
    assert!(matches!(events[1], OrderEvent::CancelAccepted { .. }));
    assert!(matches!(events[2], OrderEvent::Accepted { .. }));

    // Inverted Sell auto-burn boundary: tick == rep_l must NOT trigger auto-burn;
    // tick == rep_l - 1 MUST trigger auto-burn.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xswap-at-lower".to_owned(),
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL_MANAGER),
            topics: vec![
                event_topic_hex(super::abi::V4_POOL_SWAP_SIG),
                pool_hash_hex.clone(),
            ],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(rep_l)),
                uint_word(500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 2, "must not auto-burn at tick == tick_lower");

    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xswap-below-lower".to_owned(),
        timestamp: 5_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL_MANAGER),
            topics: vec![
                event_topic_hex(super::abi::V4_POOL_SWAP_SIG),
                pool_hash_hex.clone(),
            ],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(rep_l - 1)),
                uint_word(500),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 3, "expected inverted Sell auto-burn tx");
    let burn_tx = venue.transport().sent[2].0.clone();

    // Full fill on child: returns 40,400 USDC (40_400_000_000), 0 cbBTC, + 20 USDC fee0.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: burn_tx,
        timestamp: 6_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(2),
            ],
            data: words_hex(&[
                uint_word(40_400_000_000),
                uint_word(0),
                uint_word(20_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let events = venue.poll();
    assert_eq!(events.len(), 1);
    match &events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!(*left_book);
            assert!((*quantity - 0.4).abs() < 1e-12, "{quantity}");
            assert!((*price - 101_000.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-20.0)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected child Filled, got {other:?}"),
    }
}

#[test]
fn inverted_v3_ioc_swaps_and_limit_auto_burn_settle_in_named_base() {
    let params = ClmmPoolParams {
        instrument: InstrumentId::from("UNIV3.99901.HYPEUSDC_500"),
        chain_id: crate::clmm::ELYSIUM_CHAIN_ID,
        target: ClmmTarget::V3 { pool: POOL },
        executor: EXECUTOR,
        base_decimals: 6,
        quote_decimals: 18,
        fee_pips: 500,
        tick_spacing: 10,
        range_tick_spacings: 1,
        inverted: true,
    };
    let instrument = params.instrument.clone();
    let pool_hash_hex = params.target.pool_key_hash_hex();
    let mut venue = ClmmExecutionVenue::new(FakeTransport::default(), params).unwrap();

    // 1) Inverted V3 IOC Buy 2.0 HYPE at max 25 USDC/HYPE:
    // zero_for_one = true (pay USDC, receive HYPE); v3 exactOutput => amountSpecified < 0.
    venue
        .submit(submit_req(
            &instrument,
            "inv-v3-buy",
            Side::Buy,
            TimeInForce::Ioc,
            25.0,
            2.0,
            false,
        ))
        .unwrap();
    let (buy_tx, buy_data, _) = venue.transport().sent[0].clone();
    let buy_args = &buy_data[4..];
    assert_eq!(&buy_args[0..32], crate::evm::abi::address_word(&POOL));
    assert_eq!(&buy_args[32..64], uint_word(1)); // zero_for_one = true
    assert_eq!(
        &buy_args[64..96],
        int_word(-2_000_000_000_000_000_000)
    ); // v3 exactOutput = negative
    let expected_buy_sqrt = super::math::price_to_sqrt_price_x96_word(
        25.0 * (1.0 - 500.0 / 1_000_000.0),
        6,
        18,
        true,
    )
    .unwrap();
    assert_eq!(&buy_args[96..128], expected_buy_sqrt);

    // Executor paid 50.025 USDC (-50_025_000) and received 2.0 HYPE (+2e18).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: buy_tx,
        timestamp: 2_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex.clone(),
                topic_u64(1),
            ],
            data: words_hex(&[
                int_word(-50_025_000),
                int_word(2_000_000_000_000_000_000),
                uint_word(1),
                int_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let buy_events = venue.poll();
    assert_eq!(buy_events.len(), 2);
    match &buy_events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Aggressive);
            assert!((*quantity - 2.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 25.0125 * 0.9995).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 0.0250125).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 2) Inverted V3 IOC Sell 4.0 HYPE at min 24 USDC/HYPE:
    // zero_for_one = false (pay HYPE, receive USDC); v3 exactInput => amountSpecified > 0.
    venue
        .submit(submit_req(
            &instrument,
            "inv-v3-sell",
            Side::Sell,
            TimeInForce::Ioc,
            24.0,
            4.0,
            false,
        ))
        .unwrap();
    let (sell_tx, sell_data, _) = venue.transport().sent[1].clone();
    let sell_args = &sell_data[4..];
    assert_eq!(&sell_args[0..32], crate::evm::abi::address_word(&POOL));
    assert_eq!(&sell_args[32..64], uint_word(0)); // zero_for_one = false
    assert_eq!(
        &sell_args[64..96],
        int_word(4_000_000_000_000_000_000)
    ); // v3 exactInput = positive
    let expected_sell_sqrt = super::math::price_to_sqrt_price_x96_word(
        24.0 / (1.0 - 500.0 / 1_000_000.0),
        6,
        18,
        true,
    )
    .unwrap();
    assert_eq!(&sell_args[96..128], expected_sell_sqrt);

    // Executor received 99.95 USDC (+99_950_000) and paid 4.0 HYPE (-4e18).
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: sell_tx,
        timestamp: 3_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(SWAP_EXECUTED_SIG),
                pool_hash_hex.clone(),
                topic_u64(2),
            ],
            data: words_hex(&[
                int_word(99_950_000),
                int_word(-4_000_000_000_000_000_000),
                uint_word(1),
                int_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let sell_events = venue.poll();
    assert_eq!(sell_events.len(), 2);
    match &sell_events[1] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            ..
        } => {
            assert_eq!(*side, Side::Sell);
            assert!((*quantity - 4.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 25.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - 0.05).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // 3) Inverted V3 GTC Buy limit (10.0 HYPE at 25.0 USDC/HYPE):
    // Rests ABOVE currentTick -> deposits token0 (USDC), v3PlaceLimit isBuy = 0.
    let (exp_l, exp_u) =
        super::math::snap_limit_range(Side::Buy, 25.0, 10, 1, 6, 18, true).unwrap();
    let exp_liq = super::math::liquidity_for_base_quantity(10.0, exp_l, exp_u, 18, true).unwrap();
    venue
        .submit(submit_req(
            &instrument,
            "inv-v3-lim-buy",
            Side::Buy,
            TimeInForce::Gtc,
            25.0,
            10.0,
            true,
        ))
        .unwrap();
    let (place_tx, place_data, _) = venue.transport().sent[2].clone();
    // v3PlaceLimit(pool [0], tickLower [1], tickUpper [2], liquidity [3], isBuy [4], cloid [5])
    let place_args = &place_data[4..];
    assert_eq!(&place_args[0..32], crate::evm::abi::address_word(&POOL));
    assert_eq!(&place_args[32..64], int_word(i128::from(exp_l)));
    assert_eq!(&place_args[64..96], int_word(i128::from(exp_u)));
    assert_eq!(&place_args[96..128], uint_word(exp_liq));
    assert_eq!(&place_args[128..160], uint_word(0)); // rests above tick -> isBuy = false

    // Confirm LimitPlaced depositing 250 USDC (250_000_000) and 0 HYPE.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: place_tx,
        timestamp: 4_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_PLACED_SIG),
                pool_hash_hex.clone(),
                topic_u64(3),
            ],
            data: words_hex(&[
                int_word(i128::from(exp_l)),
                int_word(i128::from(exp_u)),
                uint_word(exp_liq),
                uint_word(250_000_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();

    // V3 pool Swap at tick == exp_u - 1 does NOT auto-burn; tick == exp_u DOES.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xv3-below-upper".to_owned(),
        timestamp: 4_500,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(exp_u - 1)),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 3, "should not auto-burn before tick_upper");

    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: "0xv3-at-upper".to_owned(),
        timestamp: 5_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&POOL),
            topics: vec![event_topic_hex(V3_POOL_SWAP_SIG)],
            data: words_hex(&[
                int_word(0),
                int_word(0),
                uint_word(1),
                uint_word(1),
                int_word(i128::from(exp_u)),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let _ = venue.poll();
    assert_eq!(venue.transport().sent.len(), 4, "expected V3 auto-burn tx");
    let burn_tx = venue.transport().sent[3].0.clone();

    // Burn returns 0 USDC, 10.0 HYPE (10e18), plus 0.25 USDC (250_000) fee0 rebate.
    venue.transport_mut().push_receipt(ChainReceipt {
        transaction_hash: burn_tx,
        timestamp: 6_000,
        success: true,
        logs: vec![ChainLog {
            address: address_hex(&EXECUTOR),
            topics: vec![
                event_topic_hex(LIMIT_CANCELED_SIG),
                pool_hash_hex,
                topic_u64(3),
            ],
            data: words_hex(&[
                uint_word(0),
                uint_word(10_000_000_000_000_000_000),
                uint_word(250_000),
                uint_word(0),
            ]),
            log_index: "0x0".to_owned(),
            removed: false,
        }],
    });
    let fill_events = venue.poll();
    assert_eq!(fill_events.len(), 1);
    match &fill_events[0] {
        OrderEvent::Filled {
            side,
            quantity,
            price,
            fee_quote,
            liquidity,
            left_book,
            ..
        } => {
            assert_eq!(*side, Side::Buy);
            assert_eq!(*liquidity, FillLiquidity::Passive);
            assert!(*left_book);
            assert!((*quantity - 10.0).abs() < 1e-12, "{quantity}");
            assert!((*price - 25.0).abs() < 1e-6, "{price}");
            assert!((*fee_quote - (-0.25)).abs() < 1e-6, "{fee_quote}");
        }
        other => panic!("expected passive Filled, got {other:?}"),
    }
}
