# Bitget Order Entry

Bitget USDT-settled linear perpetuals traded from a unified trading account (UTA) over the v3 private websocket, with signed REST for startup checks, the watchdog's reads, recovery, and sweeps.

## At a Glance

| | |
| --- | --- |
| **Products & IDs** | USDT-settled linear perpetuals only (`BITGET.ETHUSDTP`, Bitget symbol `ETHUSDT`, category `USDT-FUTURES`); spot is refused |
| **Transport** | Private WS v3 (`wss://ws.bitget.com/v3/ws/private`, `bitget-oe` worker), one connection or [three](#three-connections), + signed REST v3 (`https://api.bitget.com`) |
| **Auth & gas** | `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` (HMAC-SHA256 + Base64) · no gas |
| **Order types** | `gtc`, `post_only`, `ioc` (market orders and `Ioc` + `post_only` refused locally; `post_only` not required) |
| **Client order IDs** | Yes (`clientOid`, at most 29 ASCII characters; pre-ack cancels supported) |
| **Native modify** | Yes (`modify-order`, in place; see [Native modify](#native-modify)); not for a `reduce_only` order |
| **Fills & fees** | `order` and `fill` WS channels, deduplicated by `execId`; fees reported per fill (fee config keys refused) |
| **Position & margin** | Unified account, `one_way_mode`, `crossed` margin, `leverage` required |
| **Startup** | Cancels own contract over REST; an order resting on any other market stops startup before anything changes |
| **Shutdown** | WS `batch-cancel` by `clientOid` in chunks of 20, then a REST sweep (`shutdown_grace_secs`: `10` s) |
| **Reduce-only** | Yes (`reduceOnly: "yes"` for a `reduce_only` order, `"no"` otherwise) |
| **Dead-man switch** | Account-wide `countdown-cancel-all` (30 s, refreshed every 15 s); `required` by default |
| **Reconnect & recovery** | Reconnects, REST `cancel-symbol-order` + `unfilled-orders` sweep, settles via `order-info` + `fills`, verifies position, re-arms dead-man switch |
| **Market data** | [Bitget Market Data](../market-data/bitget.md) |

::: warning Watch out
- **One account per strategy:** startup locks both the hashed API key and the account `uid`, and refuses an account that is not unified, `hedge_mode`, isolated margin, and any order resting on another market. Two venues of one strategy whose keys trade one account are refused before either is built.
- **The dead-man switch is account-wide:** when it expires, `countdown-cancel-all` cancels every open order of the account, on every symbol. Startup fails if it cannot be armed (`dead_man_switch: "off"` never arms it, with a warning). Bitget enables it per account; ask Bitget to before trading live.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Order of requests** | Cancels first, then position-reducing placements, then openings, a modify going like a placement of its side; at most **64** await answers at once |
| **Pre-ack cancels** | A cancel before the placement is written removes it locally. One that overtakes the placement is refused `25204` ("Order does not exist") and sent again once, after the placement's answer |
| **Batching** | Placements one per frame; cancels in `batch-cancel` frames of up to **20** while the `batch_cancel_per_sec` cap allows, otherwise one `cancel-order` frame each |
| **`batch-cancel` answers** | A line an order: `0`, or a code such as `25204` for one already gone. An `error` frame naming the request (as mainnet answers orders all gone) has each of its orders cancelled again on its own |
| **Reduce-only** | A `reduce_only` order goes as `reduceOnly: "yes"`, and leaves the queue with the position-reducing placements |
| **Rate cap** | Optional `orders_per_second` over any rolling second; 30% of it is kept for cancels and position-reducing placements, or what [`class_reserve`](#class-reserves) says |
| **Acceptance** | A `gtc` order is accepted on its `trade` answer; `post_only` and `ioc` orders wait for their `order` push, so a crossing `post_only` order is rejected (`PostOnlyWouldCross`) without a spurious `Accepted` |
| **Grids** | Prices are multiples of the contract's tick; sizes multiples of `qty_step`, at least `min_size`, and worth at least `min_notional`. Anything else is refused, never rounded |

## Native modify

A modify is one `modify-order` request by `clientOid`, with the new price and `qty`. Bitget changes the order in place: `clientOid` and `orderId` stay, and `qty` is the order's total size, so the worker sends what was filled plus what is to rest. It always sends `autoCancel: "no"`: with `"yes"`, a price that would cross cancels the order as well.

**The answer is not the outcome.** Bitget answers `0` and then refuses a `post_only` price that would cross, the order resting on as it was. The outcome is read from the order:

| Sign | Meaning |
| --- | --- |
| **An `order` push or an `order-info` read with the new price and `qty`** | Applied. The old order is cancelled and the new one accepted in one step, with `AmendCapacity` for what is left of the total; the row's `updatedTime` is when the order entered its new place in the queue |
| **A fill the old price or size does not allow** | Applied, at a time not known yet: the new order is accepted first and gets the fill. The next `order` row gives the time |
| **An error that says the request did not run**, a rate limit included | Refused: the old order rests on |
| **Two `order-info` reads, begun at least 500 ms apart and after the answer** (or 5 s after an unanswered request), **with the old price and `qty`** | Refused, as `PostOnlyWouldCross` for a `post_only` order. A newer `updatedTime` alone says nothing, since a partial fill moves it too |
| **No push 2 s after the answer, no answer in 5 s, a lost connection, or an unknown error** | Not known: the order is read back until one of the above. Placements and modifies on its side are refused as `NotSent` meanwhile |

- Fills count for the old order until the modify is seen to apply, and for the new one after, whenever they traded.
- **A price moved away from the other side is not sent** (a bid lowered, an ask raised): a late fill at the old price would be one the new order could not have had. The order is cancelled and the new one refused as `ReplacedOrderGone`, so the Quoter places it again.
- Nor is a modify whose total is filled by the time it would go: the rest of the order is cancelled.
- An order has one modify in flight at most, and a modify is never sent twice, whatever becomes of its connection.
- A modify our own rate cap holds back for [`open_max_wait_ms`](#class-reserves), counted from when it was asked for, is dropped: the old order rests on at its price and size, and the new one is refused as `LocalPacerDropped`. One on the side that brings the position to zero is never dropped for waiting. [Failing fast](#failing-fast) drops either at once.
- A cancel does not wait for the modify's outcome. The order's last price and `qty` tell whether the new order ever rested; a last row without them is read over REST.

## Self-Trade Prevention

`stp_mode` goes on every placement that may take liquidity (an IOC, or a GTC that is not post-only) as [`stpMode`](https://www.bitget.com/docs/uta/websocket/private/Place-Order-Channel), and `post_only_stp_mode` on every post-only one; with `"none"` the field is left out. Bitget applies it among the orders of one main account and its sub-accounts, and only where both orders state a mode, so the two are set together or not at all. The mode of the order that takes liquidity then says which of the two are cancelled: with `stp_mode: "cancel_maker"` an IOC goes on filling and our own resting order in its way is cancelled. A modify cannot change the mode, and the order keeps the one it was placed with.

An order Bitget cancels for it (`cancelReason` `stp_cancel` or `self_trade_cancel`) ends as `Expired`, or answers a cancel already on its way; it is never `Rejected`.

## Fills and Fees

- An order ends once Bitget reports it `filled` or `cancelled` on the `order` channel **and** the fills counted on the `fill` channel, in either order, add up to its `cumExecQty` exactly; more fills than that are fatal.
- **Fees:** `feeDetail[].fee` in the quote coin, positive when paid and negative for a maker rebate, the sign of Monte's `fee_quote`. A fee in another coin is fatal. A fill without its `feeDetail` is never booked at zero: its order stays open while REST `fills` is read again (up to 15 s), and a fill REST also returns without its fee is fatal.

## Position and Margin

The starting position comes from `GET /api/v3/position/current-position`. The worker counts `long` as positive and `short` as negative, in base units. After a reconnect it checks the account position against the starting position plus signed fills.

The unified account must use one-way position mode and crossed margin. Startup checks the configured leverage for this contract. Only `set_leverage_at_startup: true` allows the worker to change it.

## Startup and Shutdown

Startup, before any order:

1. Claims exclusive locks on the hashed API key and the account `uid`.
2. Checks, changing nothing: the account's modes (`GET /api/v3/account/settings`), the contract and tick (`GET /api/v3/market/instruments`), and every open order across `USDT-FUTURES`, `COIN-FUTURES`, `USDC-FUTURES`, `SPOT`, and `MARGIN`, page by page (`GET /api/v3/trade/unfilled-orders`).
3. Sets the contract's leverage if asked to and it differs, and reads it back.
4. Cancels the contract's own resting orders over REST (`cancel-batch`, then `cancel-order` for any a batch refused) and lists them again until none remain; each round has 30 s.
5. Reads the starting position. A row missing its `symbol`, `total`, or a `posSide` of `long`/`short` is an error, never flat.
6. Opens the private WS, logs in, subscribes to `order` and `fill` (`instType: "UTA"`), and arms the dead-man switch.

Started while the Bitget recorder is already running, the strategy gets level updates first, which never seed a Bitget feed, and quotes from the recorder's next minute book image, up to 60 s later: until then its status line ends `waiting_for_feeds=[BITGET.ETHUSDTP]`.

A graceful shutdown cancels over the WS, waits up to 2 s for the answers, and sweeps over REST; a fatal error sweeps at once, unless it says the account is not ours alone (below). A sweep runs `cancel-symbol-order`, then lists `unfilled-orders` and cancels what is left until none remain. The worker disarms the dead-man switch only after an empty sweep and with no unconfirmed placements, and under a [lease](#takeover-by-an-extension) only if it permits that.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`429`, `25004`, `40500`, `30006`, `30007`) | Backoff | `RejectReason::RateLimited` → strategy rate-limit backoff; REST sweeps back off within their deadline |
| **An opening held back by our own `orders_per_second` for `open_max_wait_ms`** | Expected | `RejectReason::LocalPacerDropped`: never sent, and nothing backs off. Cancels and position-reducing placements are never dropped for waiting |
| **A resting placement or modify held back by our own `orders_per_second`, [failing fast](#failing-fast)** | Expected | `RejectReason::LocalPacerDropped`, as above, but at once and whatever its side |
| **Unknown outcome** (`40010`, `40725`, `45001`, `25000`, `25001`, `40910`, `40015`) | Recoverable | The request may or may not have run: the order is read back |
| **Lost WS, or no `"pong"` 10 s after a `"ping"`** | Recoverable | Rejects unsent requests as `NotSent`, reconnects, sweeps, settles every order from `order-info` + `fills`, verifies the position, and re-arms the dead-man switch |
| **Unanswered request or missing push** (5 s for an answer, 2 s for a push) | Recoverable | The watchdog reads the order, backing off 250 ms to 2 s; still unresolved after 15 s, recovery |
| **`25204` for an order just sent** | Recoverable | Retry for 5 s after sending, then enter recovery. Stop if the placement remains unresolved through the settlement deadline or an acknowledged order disappears. |
| **A modify held refused is seen applied**, or an order rests at terms never asked for | Recoverable | Logged as an alert; recovery cancels the order |
| **Failed dead-man switch refresh** | Recoverable | Triggers recovery; fatal if the switch cannot be armed again |
| **Liquidation or ADL** (a non-`normal` `delegateType`, or a liquidation `tradeSide`) | Fatal (`Liquidation`) | Cancel our own orders only and stop |
| **Foreign market or unknown `clientOid`** | Fatal (`ForeignOrder`) | Cancel our own orders only and stop |
| **Position mismatch** (Bitget answers another position than the fills add up to, or a fill fits neither order of a modify) | Fatal (`PositionMismatch`) | Cancel our own orders only and stop |
| **Recovery timeout**, a position that cannot be read included | Fatal (`Transport`) | Sweep and stop |
| **Overfill, a fee in another coin, or a fill without its fee on REST** | Fatal (`Other`) | Sweep and stop |

A fatal error carries its kind (`ExecutionError::fatal_kind`). After the first three the account may not be ours alone, or may not hold what the fills add up to. A sweep of the contract would cancel orders that are not ours, so none is sent: our own orders are cancelled by ID, and the dead-man switch stays armed, so Bitget cancels whatever still rests within 30 s. (A lost connection is recovered with a sweep before the position is compared, so that sweep has already run when a mismatch is found.)

### Takeover by an extension

A bot with [live hooks](../../core-workflow/extension-repo.md#live-hooks) takes its position over as the run ends. Its Bitget worker then differs in three ways:

| | Behavior |
| --- | --- |
| **Dead-man switch lease** (`DcpLease`) | The switch is armed and refreshed (at startup, every 15 s, and after recovery) only while the bot's loop has touched the lease within 10 s. A loop that hangs has its orders cancelled by Bitget within 40 s, though the worker still runs. Once the loop resumes, the switch is armed again at once (no sooner than a second after the last `countdown-cancel-all`, which Bitget takes one of a second), and opening orders wait until Bitget has confirmed it. The worker disarms it as it closes only if the takeover permitted that; a revoked lease is never renewed |
| **Order snapshot** (`OrderSnapshotHandle`) | Before it reports a fatal error, and as it closes, the worker leaves each order that had not ended (`clientOid`, `orderId`, whether it was accepted, when it was sent, what it filled) and the `execId` of every fill counted. Fills of a push are reported to the strategy before an error in the same push is |
| **Our own orders** after one of the three kinds above | Left to the takeover, which has their `clientOid`s |

The private REST signer (`bitget::signing`), the frame pacer (`BitgetPacer`, no I/O and no clock of its own, the one the live session paces by), and the codes Bitget answers for an unknown order (`is_order_not_found_code`) are public for it.

Every 23 h the private WS is replaced before Bitget's 24 h limit: the new connection logs in and subscribes while the old one keeps trading, both are read, and orders move once nothing is outstanding (at the latest after 23 h 30 min, through recovery).

## Class Reserves

`class_reserve` splits `orders_per_second` among four classes of request, in place of the 30%. A request goes when the slots free in the last second are more than those reserved for the classes before its own:

| Class | Needs free | Requests |
| --- | --- | --- |
| **Cancel** | 1 | Every cancel |
| **Hedge** | `cancel` + 1 | None yet; an extension pacing by `BitgetPacer` may have some |
| **Reduce** | `cancel` + `hedge` + 1 | `reduce_only` placements, and those on the side that brings the position to zero |
| **Open** | `cancel` + `hedge` + `reduce` + 1 | Every other placement |

- `cancel` should cover every order that may rest at once on the account: instruments × levels a side × 2. One venue's config knows neither the levels nor the other instruments, so nothing checks it at startup; `BitgetClassReserveConfig::check_cancels_cover` does for whoever knows both.
- With `open_max_wait_ms`, an opening the cap still holds back after that long is dropped instead of going out at an old price. The strategy may place it again at once.
- Queued cancels are ranked: those of orders that reduce the position first, as a protective IOC may be waiting for them, then those of openings, the best priced of each side first. Without `class_reserve` they leave in the order they came.

Every 10 min, and as it stops, the worker logs how long cancels waited from the strategy's request to their frame (`cancel_queue_wait`) and how many openings it dropped, if there were any of either; and, once in that time, a cancel that waited more than 500 ms:

```text
Bitget pacer_summary cancel_queue_wait_ms_p99=<n> cancel_queue_wait_ms_max=<n> cancels=<n> dropped_openings=<n>
Bitget pacer_alert event=cancel_queue_wait max_ms=<n> limit_ms=500
```

## Failing Fast

`passive_pacer_policy: "fail_fast"` keeps no resting placement and no modify waiting for `orders_per_second`: one the cap holds back is refused as `LocalPacerDropped` in the turn it was asked for, and takes no slot. The strategy hears of it before the turn's write, and may ask again at a fresh price.

| Request | Held back by the cap |
| --- | --- |
| **Resting placement**, opening or reducing | Refused at once |
| **Modify** | Refused at once; the old order rests on at its price and size |
| **Cancel, IOC** | Waits for its slot, by its [class](#class-reserves). Every resting placement and modify the cap holds back beside it is refused |

Only the cap refuses. An opening that waits for the dead-man switch, and whatever waits because 64 requests are unanswered, stays queued. It needs a single connection: with `split_three_lane` the config is refused. Dropped requests are counted in the `pacer_summary` line, as `dropped_fail_fast_openings`, `dropped_fail_fast_reducings`, and `dropped_fail_fast_amends`.

## Three Connections

`private_ws_mode: "split_three_lane"` trades over three private websockets instead of one, all logged in with the same key. A cancel then waits behind no placement and no burst of pushes, and a connection that stops taking bytes holds up only its own requests:

| Connection | Carries |
| --- | --- |
| **push** | The `order` and `fill` subscriptions; it sends nothing but pings |
| **primary** | Placements that are not `reduce_only` and modifies, at most **40** of them awaiting answers: the other 24 of the 64 places are kept for urgent requests |
| **urgent** | Cancels and `reduce_only` placements, never another placement |

`reduce_only` alone decides, not the side that brings the position to zero, which any fill can change. That side still goes first among the primary connection's placements, and the `orders_per_second` cap and the dead-man switch count and hold back the same requests as over one connection.

| Condition | Behavior |
| --- | --- |
| **Urgent connection lost** | Its unanswered cancels go again on the primary one in the same turn, as do new ones until it is replaced. A cancel sent again and refused as `25204` is no sign of a fill: the order is read back instead |
| **Primary connection lost** | Placements that are not `reduce_only` are refused as `NotSent`, those queued included, until it is replaced; cancels and `reduce_only` orders go on |
| **A placement on a lost connection** | Never sent again: it is read back, and if Bitget does not know it 5 s after it was sent, recovery runs |
| **A modify on a lost connection** | Never sent again, answered or not: the order is read back, as for any [modify not known to have applied](#native-modify) |
| **No answer for 1.5 s (urgent) or 3 s (primary)** | The connection is suspect and gets a ping. Urgent cancels go again on the primary one at once, and placements that are not `reduce_only` are refused while the primary one is suspect. A `"pong"` within 1 s clears it: Bitget is slow, and is waited for. Without one the connection is lost |
| **Lost connection** | Replaced on its own: up to 3 s an attempt, for 15 s |
| **Push connection lost, both trading connections down, one not replaced in 15 s, or more than 3 losses of one (4 of both) in a minute** | Recovery, as over one connection; all three are opened again |
| **Login refused** (`30005`, `30011`, `30012`, `30013`, `30015`), or the same reported of a connection | Fatal (`Other`). `30014`, a timestamp expired on the way, and every other code cost the connection, which logs in again |

Each connection is replaced before Bitget's 24 h limit, 10 min apart, once nothing is in flight on it. The old push connection is read for 2 s beside the new one.

The worker logs each event in one line, and the totals every 10 min and as it stops:

```text
Bitget split_metric event=full_recovery total=<n> reason=<...>
Bitget split_metric event=lane_reconnect lane=<primary|urgent> total=<n> reason=<...>
Bitget split_metric event=suspect_probe lane=<primary|urgent> outcome=<entered|pong_ok|pong_timeout> total=<n>
Bitget split_metrics_summary full_recoveries=<n> single_lane_reconnects=<n> suspect_probes=<n> early_cancel_overtakes=<n>
```

## Configuration

Example `runtime.json` for an ETH perpetual

```json
{
  "strategy_id": "Strategy:bitget_eth_perp",
  "venue": {"type": "Bitget", "instrument": "BITGET.ETHUSDTP", "symbol": "ETHUSDT", "tick_size": 0.01, "leverage": 5}
}
```

### Config fields

| Field | Default | Notes |
| --- | --- | --- |
| `instrument`, `symbol`, `tick_size`, `leverage` | required | `tick_size` is a whole multiple of the contract's tick, `leverage` a whole number ≥ 1 |
| `set_leverage_at_startup` | `false` | Set `leverage` at startup when the account has another (needs the key's account-management permission), instead of refusing to start |
| `dead_man_switch` | `"required"` | `"required"` or `"off"` |
| `batch_cancel_per_sec` | `5` | `batch-cancel` frames a second at most; mainnet reported a `rateLimit.limit` of `30` on their answers |
| `orders_per_second` | *(none)* | `2..=600`; set it to the account's real limit, never lower as a throttle |
| `class_reserve` | *(none)* | `{"cancel": 18, "hedge": 0, "reduce": 10}`: orders a second kept for each [class](#class-reserves); needs `orders_per_second`, and sums to less |
| `open_max_wait_ms` | *(none)* | At least `50`; needs `orders_per_second` and `class_reserve`. Unset, an opening waits as long as it takes |
| `passive_pacer_policy` | `"queue"` | `"queue"`, or `"fail_fast"` to [refuse at once](#failing-fast) what the cap holds back; not with `split_three_lane` |
| `stp_mode`, `post_only_stp_mode` | `"none"` | `"none"`, `"cancel_taker"`, `"cancel_maker"`, or `"cancel_both"`, of placements that may take liquidity and of post-only ones: [self-trade prevention](#self-trade-prevention); both `"none"` or neither |
| `private_ws_mode` | `"single"` | `"single"`, or `"split_three_lane"` for [three connections](#three-connections) |
| `rest_url`, `websocket_url` | mainnet | HTTPS and WSS (plain only to a loopback host), never with user info |
| `api_key_env`, `api_secret_env`, `api_passphrase_env` | `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` | Env vars in `--secrets-env`; the key needs trade permission |
| `shutdown_grace_secs` | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity`, `max_order_quote_notional` | *(none)* | Per-order caps |

### Secrets (`secrets.env`)

| Required variable | Purpose | Config override |
| --- | --- | --- |
| `BITGET_API_KEY` | Identifies the trading key | `api_key_env` |
| `BITGET_API_SECRET` | Signs REST requests and WebSocket login | `api_secret_env` |
| `BITGET_API_PASSPHRASE` | Authenticates the key | `api_passphrase_env` |

## Implementation Notes

The worker signs the private WebSocket login once per connection. It sends individual placements and groups eligible cancels to reduce frame overhead. Signed REST handles account checks, reconciliation and sweeps. The GET, POST and login signature tests match the [Bitget Python SDK](https://github.com/BitgetLimited/v3-bitget-api-sdk/blob/9e6ee012ded8f4430ad44243e33829f571b1adb5/bitget-python-sdk-api/bitget/utils.py).

::: details Local request preparation

| Operation | Median µs per order | Callgrind Ir per order |
| --- | ---: | ---: |
| Post-only placement | 3.9 | 12,265 |
| Single cancel | 0.75 | 5,379 |
| Cancel in a batch of 20 | 0.33 | 2,173 |

An x86-64 Linux harness compiled the adapter with `rustc -O` and linked workspace dev dependencies. Each sample prepared 60 prebuilt requests, including order tracking and frame encoding. Wall times use 200 samples per cancel mode. Callgrind measured 1,200 orders per mode. These measurements exclude thread handoff, socket I/O and exchange latency.
:::

::: details Bitget v3 demo latency

The demo ran from an x86-64 Linux cloud VM on 2026-12-18. Orders were 0.01 ETHUSDT post-only buys priced 2.5% below the bid. All percentiles use nearest rank. These measurements include the network path to the demo exchange and can vary by host and session.

**Transport comparison.** A Python harness alternated which transport went first in each of 100 paired rounds after three warm-ups. Each path placed one order, waited for both the acknowledgment and the private order update, then canceled it. The table measures elapsed milliseconds from starting the request to receiving the acknowledgment over an established connection. It excludes signing and connection setup.

| Request | p50 | p90 | p99 | Max |
| --- | ---: | ---: | ---: | ---: |
| WebSocket placement | 161.1 | 186.6 | 456.6 | 766.0 |
| REST placement | 181.5 | 206.4 | 228.7 | 233.0 |
| WebSocket cancel | 163.1 | 180.9 | 467.5 | 600.4 |
| REST cancel | 182.4 | 212.1 | 319.5 | 393.3 |

WebSocket was faster in 85 placement pairs and 84 cancel pairs. The lower median supports using WebSocket for order entry. REST had lower p99 in this run. The slowest WebSocket acknowledgments clustered in rounds 61–65, so a single run gives limited evidence about long-term tail latency.

**Rust worker.** A separate harness used the dev build and connected directly to the demo WebSocket. A local REST proxy set `paptrading: 1` and substituted `unified` for the demo account's `hybrid` label during startup. The account used one-way mode and crossed margin. The dead-man switch was off. The proxy was outside the measured order path.

After six warm-up rounds, 200 rounds alternated between two pipelined single cancels and one two-order batch. Each round placed two orders sequentially before canceling them. Single cancels waited for the first write to finish before sending the second, with both replies outstanding. The harness timestamped enqueue immediately before calling the worker and used its send and response timestamps. For a batch, completion means both orders have reported cancellation.

| Operation and hop | Samples | p50 | p90 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Place · enqueue to send (µs) | 400 | 110.5 | 153.3 | 722.2 | 19,960.3 |
| Place · write (µs) | 400 | 46.7 | 55.9 | 193.6 | 3,094.8 |
| Place · write done to acceptance (ms) | 400 | 154.5 | 162.8 | 187.9 | 586.0 |
| Single cancel · enqueue to send (µs) | 200 | 60.2 | 113.8 | 203.3 | 3,772.4 |
| Single cancel · write (µs) | 200 | 39.1 | 51.8 | 195.9 | 6,282.9 |
| Single cancel · write done to cancellation (ms) | 200 | 155.1 | 165.8 | 176.5 | 185.1 |
| Batch · enqueue to send (µs) | 100 | 83.5 | 163.4 | 288.2 | 2,096.6 |
| Batch · write (µs) | 100 | 46.8 | 58.8 | 101.4 | 114.6 |
| Batch · write done to both cancellations (ms) | 100 | 155.0 | 164.5 | 181.4 | 370.6 |

From the first enqueue to both cancellation events, two singles took 155.7 ms at p50 and 176.7 ms at p99. One batch took 155.1 ms and 181.5 ms respectively. Batching halves the frame count here, with little difference in median completion time. These trials cover resting orders only and exclude fills and strategy processing.
:::

::: details Live checks
- **Checked live on a test sub-account** (far-from-market orders, and 0.01 ETHUSDT taker and maker fills): the answer shapes of every request; `25204` for what does not exist, and for a cancel sent right after its placement; the `order` push before the `fill` push; the signs of taker and maker fees; a position row; a crossing `post_only` order; the dead-man switch cancelling on two contracts, and disarming.
- **From documentation only:** liquidation markers.
- **Not checked live:** the rate limit of `modify-order`, counted here like a placement, and its answer when `qty` is no more than what is filled, which is read back whatever it says.
:::
