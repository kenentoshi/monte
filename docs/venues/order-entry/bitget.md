# Bitget Order Entry

Bitget USDT-settled linear perpetuals traded from a unified trading account (UTA) over the v3 private websocket, with signed REST for startup checks, the watchdog's reads, recovery, and sweeps.

| | |
| --- | --- |
| **Products & IDs** | USDT-settled linear perpetuals only (`BITGET.ETHUSDTP`, Bitget symbol `ETHUSDT`, category `USDT-FUTURES`); spot is refused |
| **Transport** | Private WS v3 (`wss://ws.bitget.com/v3/ws/private`, `bitget-oe` worker) + signed REST v3 (`https://api.bitget.com`) |
| **Auth & gas** | `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` (HMAC-SHA256 + Base64) · no gas |
| **Order types** | `gtc`, `post_only`, `ioc` (market orders and `Ioc` + `post_only` refused locally; `post_only` not required) |
| **Client order IDs** | Yes (`clientOid`, at most 29 ASCII characters; pre-ack cancels supported) |
| **Native modify** | No (`modify: Unsupported`; Quoters use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel`) |
| **Fills** | `order` and `fill` WS channels, deduplicated by `execId` |
| **Fees** | Reported per fill (`feeDetail`; `fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Unified account, `one_way_mode`, `crossed` margin, `leverage` required |
| **Startup** | Cancels own contract over REST; an order resting on any other market (any `USDT-FUTURES` symbol or `SPOT`) stops startup before anything changes |
| **Shutdown** | WS `batch-cancel` by `clientOid` in chunks of 20, then a REST sweep (`shutdown_grace_secs`: `10` s) |
| **Reduce-only** | Yes (`reduceOnly: "yes"` for a `reduce_only` order, `"no"` otherwise) |
| **Dead-man switch** | Account-wide `countdown-cancel-all` (30 s, refreshed every 15 s); `required` by default |
| **Reconnect & recovery** | Reconnects, REST `cancel-symbol-order` + `unfilled-orders` sweep, settles via `order-info` + `fills`, verifies position, re-arms dead-man switch |
| **Market data** | [Bitget Market Data](../market-data/bitget.md) |

::: warning Watch out
- **Perpetuals only, one account per strategy:** startup refuses spot instruments, an account that is not unified, `hedge_mode`, isolated margin, and any order resting on another market. Startup locks both the hashed API key and the account `uid`; two venues of one strategy whose keys trade one account are refused before either is built (see [Startup and Shutdown](#startup-and-shutdown)).
- **The dead-man switch is account-wide:** `countdown-cancel-all` cancels every open order of the account when it expires, on every symbol. It is armed by default (`dead_man_switch: "required"`), and startup fails if it cannot be armed. Bitget enables it per account; ask Bitget to enable it before trading live.
- **No native modify:** every reprice is a cancel and a new order. Use `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel`; `modify` is refused at startup.
- **No cancel-all on the strategy path:** strategy cancels and shutdown use WS `batch-cancel` in chunks of 20 (`cancel_all: false`); REST `cancel-symbol-order` only runs in recovery and fatal sweeps, where every order's result is checked and the open orders are listed again.
- **Leverage is checked, not changed, by default:** a contract set to another leverage refuses startup unless `set_leverage_at_startup` is `true` (which needs the key's account-management permission).
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | `clientOid` = `bg_` + 16 hex of the run + `_` + sequence (at most 29 ASCII characters), set before the order is sent; cancels name it |
| **Pre-ack cancels** | A cancel before the placement is written removes it locally with nothing on the wire. A cancel sent before the placement's answer names the `clientOid`; a `25204` ("Order does not exist") answer to it is tried again once, after the placement's answer if it has not come yet |
| **Batching** | Placements one per frame; cancels in `batch-cancel` frames of up to **20** while the `batch_cancel_per_sec` cap allows (default `5` frames a second, below the `rateLimit.limit` of `30` mainnet reported on its `batch-cancel` answers; raise it toward the account's limit as needed), otherwise one `cancel-order` frame each. Cancels go first, then position-reducing placements, then openings |
| **`batch-cancel` answers** | A `trade` answer carries a line an order: `0`, or a code such as `25204` (no `orderId`) for one already gone, settled like a single cancel's. An `error` frame naming the request carries no lines; each of its orders is cancelled again on its own. Mainnet answered a resting order and a gone one with the first, and orders all gone with the second (`25204`) |
| **In-flight limit** | Up to **64** requests await answers at once |
| **Frame cap** | Optional `orders_per_second` (`2..=600` frames over any rolling second); 30% of it is kept for cancels and position-reducing placements. Unset, nothing is capped locally |
| **GTC** | `Gtc` + `post_only: false` → `gtc` (market orders refused locally) |
| **Post-only** | `Gtc` + `post_only: true` → `post_only`. A crossing order is answered `cancelled` with a post-only `cancelReason` → `PostOnlyWouldCross` |
| **IOC** | `Ioc` → `ioc` (`Ioc` + `post_only` refused locally); an unmatched remainder ends as `Expired` |
| **Reduce-only** | A `reduce_only` order goes as `reduceOnly: "yes"`, and leaves the queue with the position-reducing placements |
| **Acceptance** | A `gtc` order is accepted on its `trade` answer; `post_only` and `ioc` orders wait for their `order` push, so a crossing `post_only` order is rejected without a spurious `Accepted` |
| **Price grid** | Multiples of the contract's tick (`InvalidPrice`, never rounded) |
| **Size grid** | Multiples of `qty_step`, at least `min_size`, and worth at least `min_notional` (`InvalidSize`, `BelowMinimumValue`); simulation reads the same limits via `recorded_size_rules` |

## Fills and Fees

- **Two channels:** an order's state comes on the `order` channel and its fills on the `fill` channel, in either order. An order ends once Bitget reports it `filled` or `cancelled` **and** the fills counted add up to its `cumExecQty` exactly; more fills than that are fatal.
- **Deduplication:** each fill is counted once by `execId`, whichever connection or REST read brought it. Ended orders are kept long enough to recognise late or duplicate pushes.
- **Liquidity:** `tradeScope` `"maker"` → `Passive`, `"taker"` → `Aggressive`.
- **Fees:** `feeDetail[].fee` in the quote coin, positive when paid and negative for a maker rebate (not negated), the sign of Monte's `fee_quote`. On mainnet a maker rebate's `fee` is negative and a taker fill's is positive, while `current-position`'s `openFeeTotal` reports a taker fee as negative and is not read. A fee in another coin is fatal. A fill whose `feeDetail` is missing or empty is never booked at zero: its order stays open while REST `fills` is read again (with backoff, up to 15 s), and a fill REST also returns without its fee is fatal. `maker_fee_bps` and `taker_fee_bps` are refused.

## Position and Margin

| | USDT-settled perpetual |
| --- | --- |
| **Account** | Unified trading account (`accountMode: "unified"`), one-way position mode (`holdMode: "one_way_mode"`) |
| **Margin mode** | `crossed` on the contract (read from `GET /api/v3/account/settings`; anything else refuses startup) |
| **Leverage** | Required (whole number ≥ 1). Startup checks the contract's leverage; with `set_leverage_at_startup: true` it sets it via `POST /api/v3/account/set-leverage` and reads it back |
| **Starting position** | `GET /api/v3/position/current-position` (`list: null` when flat; a row missing its `symbol`, `total`, or a `posSide` of `long`/`short` is an error, never flat; [Position At Startup](../../operations/live-strategies.md#position-at-startup)) |

## Startup and Shutdown

Before any venue is built, a strategy with two or more Bitget venues reads each key's account (`GET /api/v3/account/settings`, read-only) and refuses to start if two venues trade one account, even with different API keys: nothing is set, cancelled, or armed.

Startup, before any order:

1. Claims exclusive locks on the hashed API key and the account `uid` (read from `GET /api/v3/account/settings`) before any account mutation.
2. Checks the account without changing anything: unified, `one_way_mode`, `crossed` margin, and the configured leverage (unless `set_leverage_at_startup`).
3. Resolves the contract from `GET /api/v3/market/instruments`, checking the `instrument` mapping and `tick_size` as a whole multiple of the contract's tick.
4. Lists every open order, page by page (`GET /api/v3/trade/unfilled-orders` for `USDT-FUTURES` and `SPOT`); any order on another market stops startup, before any leverage change or cancel.
5. With `set_leverage_at_startup`, sets the contract's leverage if it differs and reads it back.
6. Cancels the contract's own resting orders over REST (`cancel-batch` in chunks of 20, `cancel-order` for any a batch refused; `resting_at_startup`) and lists them again until none remain. Each cancel round has 30 s: a `cancel-batch` that hangs for its whole 15 s request timeout still leaves time for the cancels one by one, and an order still not cancelled when the 30 s run out fails startup.
7. Reads the starting position.
8. Opens the private WS, logs in, and subscribes to the `order` and `fill` topics (`instType: "UTA"`).
9. Arms the dead-man switch (`POST /api/v3/trade/countdown-cancel-all`, `{"countdown": "30"}`) unless it is `off`; failure aborts startup.

The strategy quotes once its feed is seeded by a whole book. Started while the Bitget recorder is already running, the bot gets level updates first, which never seed a Bitget feed, and seeds on the recorder's next minute book image, up to 60 s later: until then its status line ends `waiting_for_feeds=[BITGET.ETHUSDTP]`, then it logs `live feeds seeded`. Started before the recorder, it seeds on the venue snapshot the recorder publishes when it subscribes.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | WS `batch-cancel` by `clientOid` (chunks of 20), up to 2 s for their answers, then a REST sweep |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | Refreshed every 15 s (5 s timeout); disarmed (`{"countdown": "0"}`) only after a clean shutdown or a fatal sweep that confirmed no orders rest, and under a [lease](#takeover-by-an-extension) only if it permits that |
| **Fatal sweep** | REST `cancel-symbol-order` (its lines name each order's `orderId` and `clientOid` with no code of their own; `25204` when nothing rests, which is no order to cancel), then `unfilled-orders` listed again and any order left cancelled over `cancel-batch` / `cancel-order`; the switch stays armed if orders may remain |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`429`, `25004`, `40500`, `30006`, `30007`) | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff; REST sweeps back off within their deadline |
| **Unknown outcome** (`40010`, `40725`, `45001`, `25000`, `25001`, `40910`, `40015`) | Recoverable | The request may or may not have run: the order is read back. Re-arming the dead-man switch after recovery tries these again |
| **Lost, silent, or unanswered WS** (no `"pong"` 10 s after a `"ping"`, 60 s silence) | Recoverable | Rejects unsent queued commands as `NotSent`, reconnects, cancels via REST `cancel-symbol-order` and lists open orders until none remain, settles every order from `order-info` + `fills`, verifies the position, and re-arms the dead-man switch |
| **Unanswered request or missing push** (5 s for an answer, 2 s for a push) | Recoverable | The watchdog reads the order (`order-info`, then `fills`; at most 4 reads at once, backing off 250 ms to 2 s); still unresolved after 15 s, recovery |
| **`25204` for an order just sent** | Recoverable | Not believed for 5 s after the placement was sent (accepted or not); then recovery, which calls an order never accepted not sent and an accepted one fatal |
| **Failed dead-man switch refresh** | Recoverable | Triggers recovery; fatal if the switch cannot be armed again |
| **Liquidation or ADL** (a non-`normal` `delegateType`, or a liquidation `tradeSide`) | Fatal (`Liquidation`) | Cancel our own orders only and stop |
| **Foreign market or unknown `clientOid`** | Fatal (`ForeignOrder`) | Cancel our own orders only and stop |
| **Position mismatch** (Bitget answers another position than the fills add up to) | Fatal (`PositionMismatch`) | Cancel our own orders only and stop |
| **Recovery timeout**, a position that cannot be read included | Fatal (`Transport`) | Sweep and stop |
| **Overfill, a fee in another coin, or a fill without its fee on REST** | Fatal (`Other`) | Sweep and stop |

A fatal error carries its kind (`ExecutionError::fatal_kind`). After the first three the account may not be ours alone, or may not hold what the fills add up to. A sweep of the contract would cancel orders that are not ours, so none is sent: our own orders are cancelled by ID, and the dead-man switch stays armed, so Bitget cancels whatever still rests within 30 s. (A lost connection is recovered with a sweep before the position is compared, so that sweep has already run when a mismatch is found.)

### Takeover by an extension

A bot with [live hooks](../../core-workflow/extension-repo.md#live-hooks) takes its position over as the run ends. Its Bitget worker then differs in three ways:

| | Behavior |
| --- | --- |
| **Dead-man switch lease** (`DcpLease`) | The switch is armed and refreshed (at startup, every 15 s, and after recovery) only while the bot's loop has touched the lease within 10 s. A loop that hangs has its orders cancelled by Bitget within 40 s, though the worker still runs. Once the loop resumes, the switch is armed again at once, and opening orders wait until Bitget has confirmed it. The worker disarms it as it closes only if the takeover permitted that; a revoked lease is never renewed |
| **Order snapshot** (`OrderSnapshotHandle`) | Before it reports a fatal error, the worker leaves each order that had not ended (`clientOid`, `orderId`, whether it was accepted, when it was sent, what it filled) and the `execId` of every fill counted |
| **Our own orders** after one of the three kinds above | Left to the takeover, which has their `clientOid`s |

The private REST signer (`bitget::signing`), the frame pacer (`BitgetPacer`, no I/O and no clock of its own), and the codes Bitget answers for an unknown order (`is_order_not_found_code`) are public for it.

Every 23 h the private WS is replaced before Bitget's 24 h limit: the new connection logs in and subscribes while the old one keeps trading, both are read, and the old one is closed once no request is outstanding (at the latest after 23 h 30 min, through recovery).

## Timestamps

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Around the WS text frame write (local and unsent requests timed via `UntimedRequests`) |
| `venue_ts` | Bitget millisecond timestamps: `ts` on `trade` answers (`cTime` for a `gtc` acceptance), `updatedTime` / `createdTime` on `order` updates, `execTime` on fills; local refusals carry none |

## Configuration

`runtime.json`:

```json
{
  "strategy_id": "Strategy:bitget_eth_perp",
  "venue": {
    "type": "Bitget",
    "instrument": "BITGET.ETHUSDTP",
    "symbol": "ETHUSDT",
    "tick_size": 0.01,
    "leverage": 5,
    "max_order_quantity": 0.1,
    "max_order_quote_notional": 500
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `BITGET.<SYMBOL>P`; a spot instrument is refused |
| `symbol` | Yes | — | Bitget symbol, e.g. `ETHUSDT` (uppercase letters and digits) |
| `tick_size` | Yes | — | Whole multiple of the contract's tick |
| `leverage` | Yes | — | Whole number ≥ 1; the contract's cross-margin leverage |
| `set_leverage_at_startup` | No | `false` | Set `leverage` at startup when the account has another |
| `dead_man_switch` | No | `"required"` | `"required"` or `"off"` (startup logs a warning) |
| `batch_cancel_per_sec` | No | `5` | `batch-cancel` frames a second at most (≥ 1); past it cancels go one by one. Mainnet reported a `rateLimit.limit` of `30` on these answers |
| `orders_per_second` | No | *(none)* | Frame cap over any rolling second, `2..=600`; set it to the account's real limit, never lower as a throttle |
| `rest_url` | No | `https://api.bitget.com` | HTTPS REST host (plain HTTP only to a loopback host); never with user info (`user:pass@`) |
| `websocket_url` | No | `wss://ws.bitget.com/v3/ws/private` | WSS private websocket (plain WS only to a loopback host); never with user info (`user:pass@`) |
| `api_key_env` | No | `BITGET_API_KEY` | Env var override in `--secrets-env` |
| `api_secret_env` | No | `BITGET_API_SECRET` | Env var override in `--secrets-env` |
| `api_passphrase_env` | No | `BITGET_API_PASSPHRASE` | Env var override in `--secrets-env` |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; fee keys refused |

### Secrets

| Env var | Holds |
| --- | --- |
| `BITGET_API_KEY` | API key (trade permission; account-management permission only for `set_leverage_at_startup`) |
| `BITGET_API_SECRET` | API secret |
| `BITGET_API_PASSPHRASE` | API passphrase |

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/bitget/`: `mod.rs` (market defs, URLs), `signing.rs` (HMAC-SHA256 + Base64), `units.rs`, `orders.rs` (`events.rs`, `replies.rs`, `settle.rs`), `dcp_lease.rs`, `order_snapshot.rs`, `live.rs` (`pacer.rs`, `recovery.rs`, `rest.rs`), `order_entry_tests.rs` · runtime: `crates/runtime/src/bitget.rs` |
| Capabilities (`BITGET`) | `client_order_ids: true`, `modify: Unsupported`, `rejected_modify_keeps_parent: true`, `modify_pipelining: None`, `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false`, `reduce_only: true` |
| Size rules | `bitget_order_rules` (`qty_step`, `min_size`, `min_notional`), matching `recorded_size_rules` |
| Simulation | Level venue; Quoter fixture `tests/fixtures/simulations/bitget_btcusdtp_2026-12-07_154810_154910` |

::: details How each value was established
- **Protocol:** Bitget's UTA v3 API documentation, and mainnet probes of a test sub-account with far-from-market `post_only` orders (no fills): the login and `trade` answer shapes, `25204` for an order that does not exist, a cancel naming only the `clientOid` sent right after the placement, empty `unfilled-orders` and `current-position` answers, and the account settings fields.
- **Checked live on a test sub-account** (far-from-market orders, and 0.01 ETHUSDT taker and maker fills): the dead-man switch cancelling orders on two contracts and `{"countdown": "0"}` disarming it; `cancel-symbol-order` lines without a code of their own, and `25204` with nothing resting; a mixed `batch-cancel` answered line by line and an all-gone one as an `error` frame (`25204`) carrying the request's `id`, with `rateLimit.limit` `30`; the `order` push (`filled`) before the `fill` push at the same `ts`; a positive taker `fee` (and `openFeeTotal` negative); a negative maker rebate in `feeDetail[].fee` (`tradeScope: "maker"`, read over REST `fills`); a non-flat `current-position` row; a crossing `post_only` order `cancelled` with `post_only_fill_cancel` and an empty `feeDetail`; a graceful shutdown (WS `batch-cancel`, then the REST sweep) leaving no order resting; and, after the private WS dropped with orders resting, recovery sweeping them over REST `cancel-symbol-order` and arming the dead-man switch again. The answers' shapes are kept in `order_entry_tests.rs`.
- **From documentation only, not yet checked live:** liquidation markers.
- **Tests:** a fake Bitget websocket and REST venue in `order_entry_tests.rs` drives every event into a real `OrderManager` (no invalid transition), covering replies, rejects, fills, reconnect recovery, rotation, the watchdog, and the startup and shutdown cancels; signing is checked against reference vectors.
:::

::: details Hot-path benchmark
`cargo test -p monte-venues --release --lib bitget::order_entry_tests::hot_path_benchmark -- --ignored --nocapture` times encoding a placement, a cancel, and a 20-order `batch-cancel`, and parsing and applying private `order` and `fill` pushes, one op at a time. Typed `Serialize` / `Deserialize` structs throughout; no `serde_json::Value` on the hot path. Three release runs on an 8-vCPU AMD EPYC 7B13 cloud VM (ranges across runs; Max is dominated by scheduler and allocator outliers):

| Op | P50 (µs) | P99 (µs) | Max (µs) |
| --- | --- | --- | --- |
| Encode a placement | 1.56–1.62 | 7.12–7.33 | 115–227 |
| Encode a cancel | 0.52 | 0.94–0.97 | 17–38 |
| Encode a 20-order `batch-cancel` | 2.30–2.35 | 15.6–16.6 | 28–227 |
| Parse and apply an `order` push | 2.21–2.25 | 3.66–3.80 | 46–98 |
| Parse and apply a `fill` push | 3.78–3.81 | 12.97–13.05 | 81–274 |
| One session turn with 6,000 ended orders kept | 2.58–2.64 | 2.89–2.96 | 21–36 |

Transport (WS against REST, single against batched cancels) is to be measured live; the WS path is used for every strategy request.
:::
