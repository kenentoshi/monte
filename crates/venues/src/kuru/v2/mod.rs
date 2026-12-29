//! KURU2 order entry: Kuru's second-generation spot OrderBook.
//!
//! The transport (signer, nonces, sync sends, receipt polling) is in
//! `kuru`; this module decides what is sent and how a receipt reads:
//!
//! - Resting orders and cancels go through `replaceBySlotPacked`, one 32-byte
//!   op per order, on a slot this venue chooses ([`slots`]). A cancel of an
//!   empty slot is a no-op rather than a revert, and so is a post-only order
//!   that would cross, so one stale leg cannot fail a batch.
//! - IOC orders go through the native `batch` with `tif = IOC`, which takes a
//!   limit price and a base quantity directly.
//! - Each operation's result is the tagged record its `operationIndex` names
//!   in `BookUpdatesPacked` / `TradesPacked`, so legs map to results exactly.
//!
//! Account funds sit in AccountCore; the account (`userId`) is configured, or
//! is the signer's own root account.
//!
//! Calls go out one of two ways ([`Kuru2OrderEntry`]): through Kuru Relay,
//! signed as trading-wallet intents by a delegated EOA, with Relay paying the
//! gas ([`relay_send`]); or as the signer's own transactions to the market.
mod intent;
mod lost_intent;
pub mod onboard;
mod own_orders;
mod receipt;
pub mod reconcile;
mod relay;
#[cfg(test)]
mod relay_mock;
mod relay_send;
mod relay_socket;
mod shutdown;
pub mod slots;
mod startup;
mod wallet;

#[cfg(test)]
pub(super) use intent::IntentHeader;
pub(super) use intent::WalletIntent;
pub(super) use lost_intent::ran_in;
pub use receipt::fill_id;
pub(super) use receipt::{
    bundled_intents, events_for_never_ran, events_from_receipt, relayed_intent_failure,
};
pub use reconcile::{
    Kuru2SlotConfirmer, Kuru2SlotConfirmerConfig, Kuru2SlotReader, RpcKuru2SlotReader,
};
pub(crate) use relay_send::Kuru2Relay;
pub(super) use relay_send::SentIntent;
pub(super) use relay_send::spawn as spawn_relay_sender;
pub(super) use shutdown::Kuru2Sweep;
pub use startup::{
    Kuru2OrderEntry, Kuru2ReconcileReader, OccupiedSlot, ReconcileObservation,
    cancel_kuru2_resting_at_startup, connect_kuru2_order_entry, decode_reconcile_observation,
    fetch_kuru2_params,
};

use super::*;
use crate::kuru2::packed::{
    BOOK_UPDATES_PACKED_TOPIC0, BookRecord, BookRecordKind, Outcome, PPS_DENOMINATOR,
    TRADES_PACKED_TOPIC0, TradeRecord, decode_book_updates, decode_trades,
};
use crate::kuru2::quote::QuoteScales;
use own_orders::OwnOrders;
use slots::SlotBook;
use std::sync::Mutex;

const REPLACE_SIGNATURE: &str = "replaceBySlotPacked(uint40,bytes,bytes32)";
const BATCH_SIGNATURE: &str =
    "batch(uint40,(uint8,uint96,uint32,uint8,uint8,uint32)[],uint8[],bytes32)";
const PACKED_FLAG_BUY: u128 = 1;
const PACKED_FLAG_ALO: u128 = 8;
const NATIVE_SIDE_BUY: u128 = 0;
const NATIVE_SIDE_SELL: u128 = 1;
const NATIVE_TIF_IOC: u128 = 1;

/// Monad charges the gas limit, not gas used, so these track `eth_estimateGas`
/// on MON/USDC (October 2026) with about 30% headroom: a packed call is ~320k
/// plus ~76k per op at a cold price level, ~37k at a warm one; a one-level IOC
/// is ~285k. Each is overridable from the environment.
const DEFAULT_PACKED_BASE_GAS: u64 = 420_000;
const DEFAULT_PACKED_OP_GAS: u64 = 100_000;
const DEFAULT_IOC_GAS: u64 = 600_000;

pub(super) const POST_ONLY_CROSS_REASON: &str = "post-only order would cross";

/// What each leg of a KURU2 transaction asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kuru2Leg {
    /// Rest an order in `slot`, as op `operation_index`.
    Place { slot: u8, operation_index: u8 },
    /// Cancel `order_id` from `slot`, as op `operation_index`.
    Cancel {
        slot: u8,
        operation_index: u8,
        order_id: u64,
    },
    /// The native IOC order, op 0 of a `batch`.
    Ioc,
}

impl Kuru2Leg {
    fn slot(self) -> Option<u8> {
        match self {
            Self::Place { slot, .. } | Self::Cancel { slot, .. } => Some(slot),
            Self::Ioc => None,
        }
    }

    fn operation_index(self) -> u8 {
        match self {
            Self::Place {
                operation_index, ..
            }
            | Self::Cancel {
                operation_index, ..
            } => operation_index,
            Self::Ioc => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Kuru2Gas {
    pub packed_base: u64,
    pub packed_per_op: u64,
    pub ioc: u64,
}

impl Default for Kuru2Gas {
    fn default() -> Self {
        Self {
            packed_base: DEFAULT_PACKED_BASE_GAS,
            packed_per_op: DEFAULT_PACKED_OP_GAS,
            ioc: DEFAULT_IOC_GAS,
        }
    }
}

impl Kuru2Gas {
    /// `KURU2_PACKED_BASE_GAS`, `KURU2_PACKED_OP_GAS`, `KURU2_IOC_GAS`.
    pub fn from_env() -> Result<Self, KuruClientError> {
        Self::from_env_over(Self::default())
    }

    /// `base` (the defaults with the venue config's `gas` applied), each limit
    /// replaced by its environment variable when that is set.
    pub fn from_env_over(base: Self) -> Result<Self, KuruClientError> {
        Ok(Self {
            packed_base: optional_env_u64("KURU2_PACKED_BASE_GAS")?.unwrap_or(base.packed_base),
            packed_per_op: optional_env_u64("KURU2_PACKED_OP_GAS")?.unwrap_or(base.packed_per_op),
            ioc: optional_env_u64("KURU2_IOC_GAS")?.unwrap_or(base.ioc),
        })
    }

    fn packed(&self, ops: usize) -> u64 {
        self.packed_base + self.packed_per_op * ops as u64
    }

    /// The gas limit of `call`, which Monad charges in full. A packed call is
    /// priced per order it carries, as [`packed_transaction`] prices it; an
    /// IOC by its own limit. Requests the venue answers without a send, such
    /// as a cancel of an order that never rested, still count here.
    pub fn call_limit(&self, call: &super::Kuru2Call) -> u64 {
        match call {
            super::Kuru2Call::Packed(requests) => self.packed(requests.len()),
            super::Kuru2Call::Single(OrderRequest::Submit(submit))
                if submit.order_type == OrderType::Ioc =>
            {
                self.ioc
            }
            super::Kuru2Call::Single(_) => self.packed(1),
        }
    }
}

/// One KURU2 market as this process trades it. Shared between the strategy
/// thread, which encodes and reserves slots, and the send threads, which
/// settle them from receipts.
pub struct Kuru2Context {
    pub account_id: u64,
    /// Lowercase market address; receipt logs from elsewhere are ignored.
    pub market_address: String,
    /// Raw price units an order price must be a multiple of.
    pub tick_size: u64,
    /// Raw quote atoms an order must be worth at least.
    pub min_quote_notional: u128,
    pub gas: Kuru2Gas,
    slots: Mutex<SlotBook>,
    own_orders: Mutex<OwnOrders>,
}

impl Kuru2Context {
    pub fn new(
        account_id: u64,
        market_address: &str,
        tick_size: u64,
        min_quote_notional: u128,
        gas: Kuru2Gas,
        slots: SlotBook,
    ) -> Self {
        Self {
            account_id,
            market_address: market_address.to_ascii_lowercase(),
            tick_size,
            min_quote_notional,
            gas,
            slots: Mutex::new(slots),
            own_orders: Mutex::new(OwnOrders::default()),
        }
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, SlotBook> {
        self.slots.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn own_orders(&self) -> std::sync::MutexGuard<'_, OwnOrders> {
        self.own_orders
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Orders seen leaving the book in market data free their slots. Their
    /// orders hear of it from market data, so no receipt reports them.
    pub fn orders_gone(&self, order_ids: impl IntoIterator<Item = u64>) {
        let order_ids: Vec<u64> = order_ids.into_iter().collect();
        let mut slots = self.slots();
        for order_id in &order_ids {
            slots.gone(*order_id);
        }
        drop(slots);
        let mut own_orders = self.own_orders();
        for order_id in order_ids {
            own_orders.gone(order_id);
        }
    }

    pub fn free_slots(&self) -> usize {
        self.slots().free_count()
    }

    pub fn slot_of(&self, order_id: u64) -> Option<u8> {
        self.slots().slot_of(order_id)
    }

    pub fn slot_snapshot(&self) -> [slots::SlotState; slots::MAX_SLOTS as usize] {
        self.slots().snapshot()
    }
}

impl fmt::Debug for Kuru2Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kuru2Context")
            .field("account_id", &self.account_id)
            .field("market_address", &self.market_address)
            .field("tick_size", &self.tick_size)
            .field("min_quote_notional", &self.min_quote_notional)
            .finish_non_exhaustive()
    }
}

fn push_bytes32(output: &mut Vec<u8>, bytes: &[u8; 32]) {
    output.extend_from_slice(bytes);
}

/// KURU2's `bytes32 clientOrderId`: a nonzero correlation id per call, derived
/// from our internal order IDs, so a log-only indexer can key the action.
fn client_order_id_word(ids: &[&InternalOrderId]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    for id in ids {
        hasher.update(id.as_str().as_bytes());
        hasher.update([0]);
    }
    hasher.finalize().into()
}

/// One packed replace op: `slot | flags << 8 | price << 16 | size << 48`,
/// big-endian. A zero price and size is a cancel.
fn packed_op(slot: u8, flags: u128, price: u32, size: u128) -> [u8; 32] {
    let mut word = [0u8; 32];
    // Bits 0..144 hold slot, flags, price, size; minSizeAfterBlock (144..176)
    // stays zero. They span bytes 14..32 of the big-endian word.
    let low =
        u128::from(slot) | flags << 8 | u128::from(price) << 16 | (size & ((1 << 80) - 1)) << 48;
    word[16..].copy_from_slice(&low.to_be_bytes());
    let high = size >> 80;
    word[14..16].copy_from_slice(&(high as u16).to_be_bytes());
    word
}

fn encode_replace(account_id: u64, ops: &[[u8; 32]], client_order_id: &[u8; 32]) -> Vec<u8> {
    let mut data = function_selector(REPLACE_SIGNATURE).to_vec();
    push_word_u128(&mut data, u128::from(account_id));
    push_word_u128(&mut data, 0x60);
    push_bytes32(&mut data, client_order_id);
    push_word_u128(&mut data, (ops.len() * 32) as u128);
    for op in ops {
        data.extend_from_slice(op);
    }
    data
}

fn encode_ioc_batch(
    account_id: u64,
    is_buy: bool,
    quantity: u128,
    price: u32,
    client_order_id: &[u8; 32],
) -> Vec<u8> {
    let mut data = function_selector(BATCH_SIGNATURE).to_vec();
    push_word_u128(&mut data, u128::from(account_id));
    // Heads: orders at 0x80, the empty cancel list after its one order.
    push_word_u128(&mut data, 0x80);
    push_word_u128(&mut data, 0x80 + 32 + 6 * 32);
    push_bytes32(&mut data, client_order_id);
    push_word_u128(&mut data, 1);
    let side = if is_buy {
        NATIVE_SIDE_BUY
    } else {
        NATIVE_SIDE_SELL
    };
    for value in [side, quantity, u128::from(price), NATIVE_TIF_IOC, 0, 0] {
        push_word_u128(&mut data, value);
    }
    push_word_u128(&mut data, 0);
    data
}

/// A price as raw units, refusing one that is not on the market's tick
/// rather than rounding an order to a price the strategy did not choose.
fn raw_price(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    price: f64,
) -> Result<u32, KuruClientError> {
    if !price.is_finite() || price <= 0.0 {
        return Err(KuruClientError::rejecting(RejectReason::InvalidPrice(
            format!("price must be positive and finite; got {price}"),
        )));
    }
    let scaled = price * params.price_precision as f64;
    let raw = scaled.round();
    if (scaled - raw).abs() > 1e-6 * raw.max(1.0) || raw > f64::from(u32::MAX) {
        return Err(KuruClientError::rejecting(RejectReason::InvalidPrice(
            format!(
                "price {price} is not representable in {} price units",
                params.price_precision
            ),
        )));
    }
    let raw = raw as u32;
    if u64::from(raw) % ctx.tick_size != 0 {
        return Err(KuruClientError::rejecting(RejectReason::InvalidPrice(
            format!(
                "price {price} is not on the KURU2 tick of {} price units",
                ctx.tick_size
            ),
        )));
    }
    Ok(raw)
}

fn raw_size(params: &KuruOrderBookParams, size: f64) -> Result<u128, KuruClientError> {
    let invalid = |error: KuruClientError| error.rejecting_as(RejectReason::InvalidSize);
    let raw = scale_to_raw_u128("size", size, params.size_precision).map_err(invalid)?;
    ensure_u96("size", raw).map_err(invalid)?;
    if raw == 0 {
        return Err(KuruClientError::rejecting(RejectReason::InvalidSize(
            format!("size {size} is below one size unit"),
        )));
    }
    Ok(raw)
}

/// The market's quote conversion, shared with recording so both round the way
/// the contract does.
pub(super) fn quote_scales(params: &KuruOrderBookParams) -> QuoteScales {
    QuoteScales::new(
        params.price_precision,
        params.size_precision,
        params.quote_asset_decimals,
    )
}

fn ensure_min_notional(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    price: u32,
    size: u128,
) -> Result<(), KuruClientError> {
    let quote = quote_scales(params).floor(u64::from(price), size);
    if quote < ctx.min_quote_notional {
        return Err(KuruClientError::rejecting(RejectReason::BelowMinimumValue(
            format!(
                "order is worth {quote} quote atoms, below the KURU2 minimum of {}",
                ctx.min_quote_notional
            ),
        )));
    }
    Ok(())
}

fn pending_leg(
    internal_order_id: InternalOrderId,
    action: KuruOnchainAction,
    side: Option<Side>,
    leg: Kuru2Leg,
) -> PendingKuruTransaction {
    PendingKuruTransaction {
        internal_order_id,
        action,
        side,
        batch: Vec::new(),
        kuru2: Some(leg),
    }
}

/// A validated placement op, before its slot is chosen.
struct PlaceOp {
    flags: u128,
    price: u32,
    size: u128,
}

fn place_op(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    request: &KuruLimitOrderRequest,
) -> Result<PlaceOp, KuruClientError> {
    let price = raw_price(params, ctx, request.price)?;
    let size = raw_size(params, request.size)?;
    ensure_min_notional(params, ctx, price, size)?;
    let mut flags = 0;
    if request.is_buy {
        flags |= PACKED_FLAG_BUY;
    }
    if request.post_only {
        flags |= PACKED_FLAG_ALO;
    }
    Ok(PlaceOp { flags, price, size })
}

/// Cancels and placements as one `replaceBySlotPacked`. A placement takes
/// the slot of an order cancelled in the same call, replacing it in place,
/// before it takes a free slot. A cancel of an order no slot holds is
/// answered locally, since that order has already left the book. `None` when
/// nothing is left to send.
pub(super) fn packed_transaction(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    cancels: &[KuruCancelOrderRequest],
    submits: &[KuruLimitOrderRequest],
    local_events: &mut Vec<KuruOrderEvent>,
) -> Result<Option<PendingKuruTransactionRequest>, KuruClientError> {
    // An order the contract would refuse, or that has no slot, is rejected
    // here like any venue reject rather than failing the whole send; the
    // strategy simply quotes again.
    let reject = |submit: &KuruLimitOrderRequest, reason: RejectReason| KuruOrderEvent::Rejected {
        timestamp: submit.timestamp,
        internal_order_id: submit.internal_order_id.clone(),
        reason,
        transaction_hash: None,
    };
    // An order that matched in full (or in part, then expired) as it was
    // placed never rested: its venue order ID is the transaction hash, not a
    // book order ID. Its fills come in the same receipt as its accept, so a
    // cancel sent between them is answered here, like a cancel of an order no
    // slot holds; the order then waits for those fills.
    // Any other ID that is not a book order ID still fails the send. The answers
    // are held back until the call is known to fit, so a call that fails
    // leaves no cancel both answered and failed.
    let mut never_rested = Vec::new();
    let mut live_cancels = Vec::new();
    for cancel in cancels {
        if is_transaction_hash(cancel.venue_order_id.as_str()) {
            never_rested.push(KuruOrderEvent::CancelRejected {
                timestamp: cancel.timestamp,
                internal_order_id: cancel.internal_order_id.clone(),
                reason: RejectReason::OrderAlreadyFilled,
                transaction_hash: None,
            });
            continue;
        }
        live_cancels.push((cancel, parse_kuru_order_id(&cancel.venue_order_id)?));
    }
    if live_cancels.len() + submits.len() > usize::from(slots::MAX_SLOTS) {
        return Err(KuruClientError::new(format!(
            "a KURU2 packed call takes at most {} orders",
            slots::MAX_SLOTS
        )));
    }
    local_events.extend(never_rested);
    let mut placements = Vec::new();
    for submit in submits {
        match place_op(params, ctx, submit) {
            Ok(op) => placements.push((submit, op)),
            Err(error) => local_events.push(reject(submit, error.reject_reason())),
        }
    }

    let mut slots = ctx.slots();
    // Claim each cancel's slot first: a placement can then replace in place.
    let mut cancelled = Vec::new();
    for (cancel, order_id) in live_cancels {
        match slots.reserve_for_cancel(order_id) {
            Some(slot) => cancelled.push((cancel, order_id, slot)),
            None => local_events.push(KuruOrderEvent::CancelRejected {
                timestamp: cancel.timestamp,
                internal_order_id: cancel.internal_order_id.clone(),
                reason: RejectReason::OrderAlreadyFilled,
                transaction_hash: None,
            }),
        }
    }
    let available = cancelled.len() + slots.free_count();
    if available < placements.len() {
        for (submit, _) in placements.drain(available..) {
            local_events.push(reject(
                submit,
                RejectReason::NoFreeSlot(format!(
                    "KURU2 account {} has no free order slot ({} in use)",
                    ctx.account_id,
                    slots::MAX_SLOTS
                )),
            ));
        }
    }
    // Ops run in order: cancels with nothing to replace them, then in-place
    // replaces (one op cancels the old order and rests the new one in its
    // slot), then placements into free slots.
    let in_place = cancelled.len().min(placements.len());
    let mut placements = placements.into_iter();
    let mut ops = Vec::new();
    let mut legs = Vec::new();
    let cancel_leg = |cancel: &KuruCancelOrderRequest, slot, operation_index, order_id| {
        pending_leg(
            cancel.internal_order_id.clone(),
            KuruOnchainAction::Cancel,
            Some(cancel.side),
            Kuru2Leg::Cancel {
                slot,
                operation_index,
                order_id,
            },
        )
    };
    let place_leg = |submit: &KuruLimitOrderRequest, slot, operation_index| {
        pending_leg(
            submit.internal_order_id.clone(),
            KuruOnchainAction::SubmitLimit,
            Some(submit.side),
            Kuru2Leg::Place {
                slot,
                operation_index,
            },
        )
    };
    for (cancel, order_id, slot) in &cancelled[in_place..] {
        legs.push(cancel_leg(cancel, *slot, ops.len() as u8, *order_id));
        ops.push(packed_op(*slot, 0, 0, 0));
    }
    for (cancel, order_id, slot) in &cancelled[..in_place] {
        let (submit, op) = placements.next().expect("one placement per in-place slot");
        // Each leg settles the slot once, so the replace holds it twice.
        slots.reserve_again(*slot);
        let index = ops.len() as u8;
        legs.push(cancel_leg(cancel, *slot, index, *order_id));
        legs.push(place_leg(submit, *slot, index));
        ops.push(packed_op(*slot, op.flags, op.price, op.size));
    }
    for (submit, op) in placements {
        let slot = slots
            .reserve_for_place()
            .expect("free slots were counted above");
        legs.push(place_leg(submit, slot, ops.len() as u8));
        ops.push(packed_op(slot, op.flags, op.price, op.size));
    }
    drop(slots);

    let Some(first) = legs.first() else {
        return Ok(None);
    };
    let (timestamp, market_address) = match (cancels.first(), submits.first()) {
        (Some(cancel), _) => (cancel.timestamp, cancel.market_address.clone()),
        (None, Some(submit)) => (submit.timestamp, submit.market_address.clone()),
        (None, None) => unreachable!("a leg exists"),
    };
    let ids: Vec<&InternalOrderId> = legs.iter().map(|leg| &leg.internal_order_id).collect();
    let client_order_id = client_order_id_word(&ids);
    let data = encode_replace(ctx.account_id, &ops, &client_order_id);
    // Priced per leg, not per op: a replace op does a cancel's and a
    // placement's work.
    let gas_limit = ctx.gas.packed(legs.len());
    let intent = WalletIntent::Replace { ops };
    let pending = if legs.len() == 1 {
        legs.pop().expect("one leg")
    } else {
        let cancels = legs
            .iter()
            .filter(|leg| leg.action == KuruOnchainAction::Cancel)
            .count();
        PendingKuruTransaction {
            internal_order_id: first.internal_order_id.clone(),
            action: KuruOnchainAction::BatchUpdate {
                cancels,
                submits: legs.len() - cancels,
            },
            side: None,
            batch: legs,
            kuru2: None,
        }
    };
    Ok(Some(PendingKuruTransactionRequest {
        request: KuruTransactionRequest {
            timestamp,
            internal_order_id: pending.internal_order_id.clone(),
            action: pending.action,
            to: market_address,
            data,
            value: 0,
            gas_limit,
        },
        pending,
        kuru2_intent: Some((intent, client_order_id)),
        relay_fees: Default::default(),
    }))
}

/// A native IOC order: a limit price and a base quantity, no slot.
pub(super) fn ioc_transaction(
    params: &KuruOrderBookParams,
    ctx: &Kuru2Context,
    request: KuruIocOrderRequest,
) -> Result<PendingKuruTransactionRequest, KuruClientError> {
    let price = raw_price(params, ctx, request.limit_price)?;
    let quantity = raw_size(params, request.base_quantity)?;
    ensure_min_notional(params, ctx, price, quantity)?;
    let client_order_id = client_order_id_word(&[&request.internal_order_id]);
    let data = encode_ioc_batch(
        ctx.account_id,
        request.is_buy,
        quantity,
        price,
        &client_order_id,
    );
    let intent = WalletIntent::Batch {
        orders: vec![intent::NativeOrder {
            is_buy: request.is_buy,
            quantity,
            price,
            tif: intent::NativeTif::Ioc,
            post_only: false,
        }],
    };
    Ok(PendingKuruTransactionRequest {
        request: KuruTransactionRequest {
            timestamp: request.timestamp,
            internal_order_id: request.internal_order_id.clone(),
            action: KuruOnchainAction::SubmitIoc,
            to: request.market_address,
            data,
            value: 0,
            gas_limit: ctx.gas.ioc,
        },
        pending: pending_leg(
            request.internal_order_id,
            KuruOnchainAction::SubmitIoc,
            Some(request.side),
            Kuru2Leg::Ioc,
        ),
        kuru2_intent: Some((intent, client_order_id)),
        relay_fees: Default::default(),
    })
}

/// The venue order ID of an order that never rested: the 32-byte hash of the
/// transaction that placed it (`0x` and 64 hex digits). Book order IDs are
/// decimal numbers.
fn is_transaction_hash(venue_order_id: &str) -> bool {
    venue_order_id
        .strip_prefix("0x")
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
