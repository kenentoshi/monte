# Binance Order Entry

Live trading on Binance Spot and USD-M perpetuals over Binance's WebSocket API and User Data Streams.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BINANCE.BTCUSDT`) and USD-M perpetuals (`BINANCE.BTCUSDTP`) |
| **Transport** | WS API + User Data Stream (`binance-oe` worker) |
| **Auth & gas** | `BINANCE_API_KEY` + `BINANCE_API_SECRET` (HMAC-SHA256 or Ed25519 PEM) · no gas |
| **Order types** | Limit `GTC`, post-only (`LIMIT_MAKER` spot / `GTX` USD-M), `IOC` (`post_only` not required) |
| **Reduce-only** | USD-M only (`reduceOnly: "true"` for a `reduce_only` order, omitted otherwise; refused on Spot) |
| **Client order IDs** | Yes (`newClientOrderId`, pre-ack cancels supported) |
| **Native modify** | Spot: `order.cancelReplace` (`STOP_ON_FAILURE`) · USD-M: in-place `order.modify` (same IDs) · crossing post-only cancels parent on both (`rejected_modify_keeps_parent: false`) |
| **Fills** | Spot: `executionReport` · USD-M: `ORDER_TRADE_UPDATE` |
| **Fees** | Reported per fill (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot: base balance − `target_base_quantity` · USD-M: One-way mode (`positionSide=BOTH`), `leverage` required |
| **Startup** | Cancels own symbol; resting orders in another symbol stop startup |
| **Shutdown** | Cancel-all per symbol (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | USD-M with [`live_gate: "required"`](#live-gate): `countdownCancelAll` per symbol (30 s, renewed every 10 s) · none otherwise |
| **Reconnect & recovery** | Planned rotation after 23 hours. On disconnect, RecoveryManager cancels orders on the symbol and checks fills, an empty book and the position or spot balance. Unresolved orders at the deadline stop the worker. |
| **Market data** | [Binance Market Data](../market-data/binance.md) |

::: warning Watch out
- **Crossing post-only modifies cancel the parent on both Spot and USD-M (`rejected_modify_keeps_parent: false`):** moving a resting post-only order to a crossing price does **not** leave the old quote on the book — Binance cancels the parent and rejects the child (`PostOnlyWouldCross`).
- **Disable BNB fee discounts on strategy accounts:** fees must be denominated in base or quote. Any fill reporting commission in a third asset (such as `BNB`) logs a warning and falls back to the default fee schedule rather than booking zero.
- **Spot buy commissions reduce actual base balance:** Binance deducts Spot buy fees from the received base asset rather than quote currency (e.g. buying 1 BTC nets slightly less than 1 BTC), while `monte` converts that fee to quote at the fill price so tracked inventory drifts slightly above venue balance over long sessions (recovery accounts for base commissions; restarting re-seeds from actual balance).
- **USD-M must be in One-way mode:** One-way holds a single net signed position per symbol, whereas Hedge mode holds separate simultaneous long and short legs; Hedge mode aborts startup.
- **The live gate is off by default:** without `live_gate: "required"`, nothing cancels resting orders if the process dies, and commissions are not checked.
- **Portfolio-margin accounts (`/papi`) are not supported:** only the [live gate](#live-gate) checks for one, on mainnet.
- **Futures-only API keys cannot lock the account UID:** only Spot's `/api/v3/account` returns `uid`, so a futures-only key (such as a USD-M testnet key) claims only the API key lock and logs a warning.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

### Endpoints & wire mapping

| | Spot | USD-M perpetuals |
| --- | --- | --- |
| **Order WS API** | `wss://ws-api.binance.com:443/ws-api/v3` | `wss://ws-fapi.binance.com/ws-fapi/v1` |
| **Dedicated line** (`futures_line: "dedicated"`) | — | `https://fapi-mm.binance.com`, `wss://ws-fapi-mm.binance.com/ws-fapi/v1`, `wss://fstream-mm.binance.com/private/ws/<listenKey>`; mainnet accounts Binance approved only |
| **User Data Stream** | Same WS API (`userDataStream.subscribe.signature`; Spot `listenKey` retired) | `wss://fstream.binance.com/private/ws/<listenKey>` (extended every 30 min) |
| **GTC limit** | `type=LIMIT, timeInForce=GTC` | `type=LIMIT, timeInForce=GTC` |
| **Post-only** | `type=LIMIT_MAKER` (no `timeInForce`) | `type=LIMIT, timeInForce=GTX` |
| **IOC** | `type=LIMIT, timeInForce=IOC` | `type=LIMIT, timeInForce=IOC` |
| **Reduce-only** | Refused (`InvalidOrder`) | `reduceOnly=true` on `order.place` and `order.modify` |
| **Native modify** | `order.cancelReplace` (`cancelReplaceMode=STOP_ON_FAILURE`) | `order.modify` (in-place, same `orderId` and `clientOrderId`) |
| **Cancel-all** | `openOrders.cancelAll` (WS API, per symbol) | `DELETE /fapi/v1/allOpenOrders` (REST, per symbol) |

### Order mechanics

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Run-scoped `newClientOrderId` (`monte_<run_hex>_<seq>`, ≤ 27 ASCII chars) assigned before send; cancels and modifies name it via `origClientOrderId` |
| **Pre-ack cancels** | Supported. If an early cancel races ahead of placement (`-2011 Unknown order sent`), the adapter defers it and resends on placement ack |
| **Spot modify** | `order.cancelReplace` (`STOP_ON_FAILURE`) cancels parent's `origClientOrderId` first and then places child under a new `newClientOrderId`. Because the cancel runs first, a crossing `LIMIT_MAKER` child (`-2010`) leaves the **parent cancelled** and rejects the child with `PostOnlyWouldCross` |
| **USD-M modify** | In-place `order.modify` transfers `orderId` and `clientOrderId` to child. Because Binance expects the order's *total* original size (not just the open remainder), the adapter sends `quantity = cumulative_fills + requested_remaining` — i.e. what has already filled plus what you still want resting. A crossing `GTX` modify returns `status: CANCELED` (**parent cancelled**, child `PostOnlyWouldCross`). Total quantity ≤ already filled cancels the order (`InvalidSize`). No-op returns `-5027` (child takes over). `x: AMENDMENT` on User Data Stream (or a fill proving the new total) hands over early if it beats the reply. In recovery, an order query showing a new limit price or total also hands over. If the modify lowered a buy or raised a sell, missed fills up to the last one worse than the new limit stay with the parent |
| **USD-M reduce-only modify** | `order.modify` keeps the flag the order was placed with, so a modify to or from `reduce_only` is refused locally (`InvalidOrder`) and the parent stays resting. On a reduce-only order, `reduceOnly=true` is sent as Binance's check: it answers `-5047` if the order was not placed as one |
| **Local filter checks** | Prices, quantities, and quote notionals checked against `PRICE_FILTER`, `LOT_SIZE`, and `NOTIONAL` / `MIN_NOTIONAL` from `exchangeInfo` before signing (`InvalidPrice`, `InvalidSize`, `BelowMinimumValue`) |
| **Reduce-only below the minimum notional** | Refused like any other order. With `reduce_only_exempt: true`, a USD-M reduce-only order or modify skips the notional check and Binance decides; every other check stays. Not yet tried against Binance, so leave it off until it is |

## Fills and Fees

- **Fills:** delivered with exact commission (`n`) and commission asset (`N`) on the User Data Stream (`executionReport` on Spot, `ORDER_TRADE_UPDATE` on USD-M) and REST trade history during recovery (`/api/v3/myTrades` / `/fapi/v1/userTrades`), deduplicated by trade ID (`t` / `id`).
- **Commission conversion:** quote-denominated commissions are recorded directly; base-denominated commissions (standard on Spot buys, where the fee is withheld from the purchased base asset) are converted to quote at the fill price. Third-asset commissions (e.g. `BNB`) log a warning and fall back to the default fee schedule.
- **No fee overrides:** because `fills_report_fees: true`, `maker_fee_bps` and `taker_fee_bps` are refused in `runtime.json`.

## Position and Margin

| | Spot | USD-M perpetuals |
| --- | --- | --- |
| **Account endpoint** | `GET /api/v3/account` | `GET /fapi/v2/account` |
| **Starting position** | Total (`free + locked`) base balance − `target_base_quantity` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) | `positions[].positionAmt` for `positionSide=BOTH` ([Position At Startup](../../operations/live-strategies.md#position-at-startup)) |
| **Margin mode** | Spot wallet (no margin) | One-way mode verified (`GET /fapi/v1/positionSide/dual`; Hedge mode refused) |
| **Leverage** | Refused | Required; set via `POST /fapi/v1/leverage` |
| **Wallet telemetry (30 s)** | `[base, quote]` (`deposited`) | `[collateral, position]` (`totalWalletBalance` / `position`) |

## Live gate

With `live_gate: "required"` (USD-M only), a session opens orders only while everything below holds. An order that is not `reduce_only` is otherwise rejected locally; cancels and reduce-only orders go on.

| Gate | At startup | While running |
| --- | --- | --- |
| **Market lock** | Locks the account's symbol in `MONTE_WALLET_LOCK_DIR` (default `/run/monte-wallets`); refuses to start if another instance holds it | A lock file that is gone or replaced, or an order of another instance, revokes the switch: the session cancels its own orders by ID and stops |
| **Classic account** | On mainnet, refuses a portfolio-margin account | — |
| **Commissions** | Refuses to start if `/fapi/v1/commissionRate` is above `maker_cost_bps` or `taker_cost_bps` by more than `fee_tolerance_bps` | Checks every fill. What fills paid above the configured costs adds up, cheaper fills do not make up for it, and once it passes the tolerance over the notional traded nothing more is opened until a restart. A commission in a third asset is priced at that asset's close in the minute of the fill |
| **Dead-man switch** | Arms `POST /fapi/v1/countdownCancelAll` once the book is empty, before the first order | Renews it while the strategy's loop is alive, as below |
| **Market rules** | Reads `exchangeInfo` | Reads it again every minute. A changed filter or rate limit is taken over; until it is, or while it cannot be read, nothing is opened. A read refused over a [rate limit](#rate-limits) is retried after 5 s |
| **Rate limits** | Takes `rateLimits` from `exchangeInfo` | Counts requests, corrected by the counts in Binance's answers |

### Dead-man switch

The switch cancels the symbol's resting orders when its countdown runs out. It does nothing for the position. A term counts from when its request was sent, so a late or reordered answer never lengthens it.

| Time left (default countdown) | Behavior |
| --- | --- |
| **20 s or more** | Trades; a renewal goes out every `dead_man_switch_refresh_ms` |
| **Under 20 s, renewal failed or over 1 s late** | No new resting order that adds risk; an IOC still goes |
| **Under 10 s** | Also cancels every order on the symbol over REST, and over the WS API if that fails |
| **Ran out** | Does not assume Binance cancelled: runs a [recovery](#failures-and-recovery), and arms the switch again only once no order is open and orders, fills, and position agree |

Closing keeps renewing the switch, and stops it (`countdownTime=0`) only once Binance lists no open order and no order's fate is unknown. If that cannot be shown within 10 s, the switch is left to run out. In a bot with [live hooks](../../core-workflow/extension-repo.md#live-hooks), it is also left to run out unless the takeover permitted stopping it (`permit_disarm` on `TakeoverContext::dcp_lease`).

The session's own thread renews the switch, but only for a strategy loop that is alive. The loop touches a lease (`DcpLease`, the one [Bitget](bitget.md#takeover-by-an-extension) uses) on every pass, at least every 100 ms. Once it has not for 10 s:

- The switch is not renewed, and no order that adds risk goes out, an IOC included.
- The countdown then takes its course as in the table: with the defaults, the session cancels every order within 30 s of the last touch, and Binance within 40 s.
- When the loop is back, the switch is renewed, or armed again after a recovery if it ran out, before anything is opened.

### Rate limits

Orders held back here over a rate limit were never sent, so they are refused with `RejectReason::NoFreeSlot`, and a reason that starts with `binance_rate_limit: `. The strategy's [cooldowns](../../concepts/order-management.md#submit-rejects) slow it down, and it never stops over them. As a window fills up, the least important go first:

| Request | Share of the limit it may use |
| --- | --- |
| **Cancel** | Never refused locally |
| **IOC** | 100% of the order limit |
| **Resting reduce-only** | 95% of the order limit |
| **Other resting order** | 80% of the order and of the weight limit |

After HTTP `429` or `418`, only cancels and reduce-only orders go out until the time Binance names has passed (60 s after a `429` and 120 s after a `418` if it names none). The same goes for orders that add risk while `exchangeInfo` cannot be read over a rate limit.

If either lasts for 10 minutes, orders that add risk are refused with `RejectReason::NotSent` and a reason that says `persistent rate limit`, which stops the strategy after its usual run. A hold that starts within 45 s of the end of the last one continues it, so keep the strategy's own cooldowns under 45 s.

## Startup and Shutdown

Startup, before any order:

1. Claims an exclusive lock on the API key's SHA-256 fingerprint and on the account's numeric `uid` (read from Spot's `/api/v3/account`; Spot and USD-M have separate account locks).
2. Fetches `exchangeInfo`, checks `status == "TRADING"`, confirms `instrument` matches Binance's naming rule, and confirms `tick_size` is a whole multiple of `PRICE_FILTER.tickSize`.
3. On USD-M, verifies One-way position mode and sets `leverage`.
4. Reads all open orders across the account (`GET /api/v3/openOrders` or `GET /fapi/v1/openOrders`). Refuses to start if any order rests in another symbol; cancels resting orders on the configured symbol and confirms none remain (`resting_at_startup`).
5. Reads starting position / base balance and opens the WebSocket session(s).

Under the [live gate](#live-gate), the market lock, account, and commissions are checked before step 2, and the dead-man switch is armed last.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sends cancel-all for the symbol and waits for every open order to end |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | Under the [live gate](#dead-man-switch), stopped only once no order is open or in doubt, and with live hooks only if the takeover permits it |
| **Fatal / drop sweep** | Final REST cancel-all for the symbol if orders remain open |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`-1003`, `-1015`, HTTP `429` / `418`) | Backoff | An order Binance refuses is mapped to `RejectReason::RateLimited`; triggers strategy rate-limit backoff. Under the [live gate](#rate-limits), also stops new risk |
| **Clock drift** | Prevented | Synced against `/api/v3/time` or `/fapi/v1/time` at startup, recovery, and rotation; signed REST calls send `recvWindow=5000` to avoid `-1021` |
| **Planned 24 h rotation** | Seamless | At 23 h (once no WS API requests are in flight), opens fresh socket(s) before closing old ones so resting orders stay live; drains old socket(s) up to 5 s with deduplication |
| **Disconnect or silence** (20 s pings; 60 s silence; keepalive failure; `listenKeyExpired`; `eventStreamTerminated`; `serverShutdown`) | Recoverable | Reconnects WS API + User Data Stream, cancels all open orders on the symbol over REST, rejects a modify whose order already filled, queries tracked orders (`/api/v3/order` or `/fapi/v1/order`) and pages trades via `fromId` (`limit=1000`), and verifies position/balance |
| **Unknown order or fill** (or foreign-symbol fill) | Fatal | Final REST cancel-all sweep for the symbol and stop |
| **USD-M liquidation or ADL** (Auto-Deleveraging, forced position reduction when a liquidated counterparty leaves a deficit; `x=CALCULATED`, `autoclose-*`, `adl_autoclose`) | Fatal | Final REST cancel-all sweep for the symbol and stop |
| **Balance or position mismatch** | Fatal | Final REST cancel-all sweep for the symbol and stop |
| **Failed recovery** | Fatal | Final REST cancel-all sweep for the symbol and stop |

## Configuration

Spot example (`runtime.json`):

```json
{
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDT",
    "tick_size": 0.01,
    "symbol": "BTCUSDT",
    "target_base_quantity": 0.5,
    "network": "mainnet",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 5000
  }
}
```

USD-M perpetual example (`runtime.json`):

```json
{
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDTP",
    "tick_size": 0.1,
    "symbol": "BTCUSDT",
    "leverage": 5,
    "network": "mainnet",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 5000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | Must match Binance's naming rule (`BINANCE.<SYMBOL>` spot, `BINANCE.<SYMBOL>P` USD-M) |
| `symbol` | Yes | — | Binance symbol (e.g. `BTCUSDT`) |
| `tick_size` | Yes | — | Whole multiple of `PRICE_FILTER.tickSize` |
| `category` | No | Inferred from `instrument` | `"spot"` or `"perp"` |
| `target_base_quantity` | Spot live | — | Base balance held when flat |
| `leverage` | USD-M | — | Set at startup via `/fapi/v1/leverage` |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `api_key_env` | No | `BINANCE_API_KEY` | Env var holding the API key |
| `api_secret_env` | No | `BINANCE_API_SECRET` | Env var holding HMAC secret or Ed25519 PEM |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap |
| `futures_line` | No | `"public"` | USD-M only. `"dedicated"` trades over the market-maker endpoints (mainnet only) |
| `reduce_only_exempt` | No | `false` | USD-M only. Send reduce-only orders below the minimum notional |
| `live_gate` | No | `"off"` | USD-M only. `"required"` turns the [live gate](#live-gate) on; the fields below are refused without it |
| `maker_cost_bps`, `taker_cost_bps` | With the live gate | — | Commissions the strategy was priced with, in basis points; a rebate is negative |
| `fee_tolerance_bps` | No | `0.1` | How far commissions may exceed them |
| `dead_man_switch_countdown_ms` | No | `30000` | At most `120000`, and at least `20000` above the refresh |
| `dead_man_switch_refresh_ms` | No | `10000` | At least `1000` |

### Secrets (`secrets.env`)

| Variable | Default | Notes |
| --- | --- | --- |
| `BINANCE_API_KEY` | Required | Override via `api_key_env` |
| `BINANCE_API_SECRET` | Required | Override via `api_secret_env`; HMAC-SHA256 secret string or Ed25519 PKCS#8 PEM (`-----BEGIN PRIVATE KEY-----`) |

## Implementation Notes

| Component | Path |
| --- | --- |
| Worker (`binance-oe`) | `crates/venues/src/binance/live.rs` (shares `live_session`, `WorkerVenue`) |
| Order state machine | `crates/venues/src/binance/orders.rs` (`replies.rs`, `events.rs`, `settle.rs`) |
| Live gate | `crates/venues/src/binance/live/gate.rs` (`dms_lease.rs`, `fee_gate.rs`, `limiter.rs`) |
| Endpoints | `crates/venues/src/binance/line.rs` |
| Signing | `crates/venues/src/binance/signing.rs` (RFC 2104 HMAC-SHA256 + `ed25519-dalek`) |
| Filters & grid formatting | `crates/venues/src/binance/units.rs` (`recorded_size_rules` in `crates/market_data/src/replay/size_rules.rs`, schema v2) |
| Runtime wiring | `crates/runtime/src/binance.rs`, `worker_venue.rs`, `venue_position.rs`, `wallet_lock.rs`, `wallet_telemetry.rs`, `crates/venues/src/wallet_balances/binance.rs` |
