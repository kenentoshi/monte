# Pyth Pro Market Data

Aggregate top-of-book price feed from Pyth Pro (formerly Pyth Lazer), venue ID `PYTH`, covering spot metals (`Metal.XAU/USD`), FX, US equities, crypto, and indices with no sizes or trades.

| | |
| --- | --- |
| **Products & IDs** | Cross-asset price feeds (`PYTH.METAL.XAUUSD`, `PYTH.EQUITY.US.SPYUSD`, `PYTH.FX.EURUSD`) |
| **Book** | Synthetic top-of-book `BookSnapshot` from best bid and ask at nominal quantity `1.0` (default channel `fixed_rate@200ms`); not depth-capped |
| **Trades vs. book** | **No trades** — Pyth publishes aggregate prices, not prints |
| **Per-event updates** | **N/A (price-feed aggregator, not a matching engine)** — publishes aggregate quotes on a fixed-rate channel (default `fixed_rate@200ms`), repeating every feed on every tick including carried-forward values. |
| **Same-event correlation** | **N/A for matching-engine events**; consecutive rows sharing `tsFeedNs` are carried-forward repeats of the same aggregate quote. |
| **Venue time ⇒ distinct event** | **N/A for matching-engine events**; for aggregate quotes, **No** on `tsUpdateNs` (advances every tick even on carry-forward), **Yes** on non-null `tsFeedNs` (generation time of the aggregate quote). |
| **Clock** | Replay and live envelopes run on `tsUpdateNs` (Pyth's channel tick clock); `tsFeedNs` is `venue_timestamp_ns`; `tsLocalRecvNs` archived; `supports_venue_time`: **no** |
| **Seeding & backfill** | Valid on the first fresh quote (no seeding step); **backfillable** from Pyth Pro REST history (`price/range`) |
| **Simulation & trading** | **Signals only** — not a trading venue; simulation refuses orders on `PYTH.*` |
| **Units** | Quote currency (`BASE_UNIT_VENUES`; no sizes published, no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-pyth` after editing `instruments` |

::: warning Watch out
- **Live trading caveat on closed/stale feeds:** when a market session is `closed` or a quote is > 30 s old, the normalizer clears the book (unseeding the feed), while carried-forward ticks still emit empty envelopes that keep `FeedSilence` from firing `stale_feed`. A live strategy quoting a 24/7 venue against a Pyth reference will **not** auto-cancel resting orders on a market close or stale quote until the runtime cancels on seeded-to-unseeded transitions.
- **No sizes, depth, or trades:** bid and ask are emitted at fixed `NOMINAL_QUANTITY = 1.0`, so `Microprice` equals `Midpoint`. `price` and `confidence` are archived only and do not reach the Engine; Pyth also marks `bestBidPrice`, `bestAskPrice`, and `confidence` as experimental.
- **Channel is locked per archived feed:** a feed already archived on one `PYTH_PRO_CHANNEL` (e.g. `fixed_rate@200ms`) is refused on any other channel so replay never mixes two tick rates in one market directory.
:::

Getting started: acquire [an API key](#api-key), then record. Coding agents can follow [`skills/using-pyth-pro-market-data`](../../../skills/using-pyth-pro-market-data/SKILL.md).

## How the Feed Works

### Instruments

- **Native ID:** the feed's integer `pyth_lazer_id`, which Pyth never reuses (e.g. `{"pyth_lazer_id": 346, "comment": "PYTH.METAL.XAUUSD"}`).
- **Instrument ID:** `PYTH.<dotted symbol>`, defined in `crates/venues/src/pyth.rs`. Each dot-separated segment is uppercased keeping letters and digits only (`+` → `PLUS`, `*` → `STAR`; `/`, `-`, `_` dropped). The asset class stays in the name so tickers in different classes stay distinct:

  | `pyth_lazer_id` | Pyth symbol | Instrument |
  | --- | --- | --- |
  | `346` | `Metal.XAU/USD` | `PYTH.METAL.XAUUSD` |
  | `172` | `Crypto.XAUT/USD` | `PYTH.CRYPTO.XAUTUSD` |
  | `3153` | `Metal.Index.GOLD/USD` | `PYTH.METAL.INDEX.GOLDUSD` |
  | `1398` | `Equity.US.SPY/USD` | `PYTH.EQUITY.US.SPYUSD` |
  | `327` | `FX.EUR/USD` | `PYTH.FX.EURUSD` |
  | `1` | `Crypto.BTC/USD` | `PYTH.CRYPTO.BTCUSD` |

- **Collision and feed checks:** the recorder refuses startup if two feeds would share a name or if another feed already holds that instrument ID in the archive. It also refuses non-`stable` feeds (`coming_soon`, `inactive` — though backfill accepts `inactive` feeds for when they were live), `funding-rate` feeds, names that look like perpetuals (`monte_core::is_perp_symbol`), and channels faster than the feed's `min_channel`.
- **Market definitions:** resolved at startup from `GET /v1/symbols` (no key required) and embedded in each segment header under `market_definition` (instrument, `pyth_lazer_id`, symbol, name, description, asset/instrument type, exponent, quote currency, minimum/recorded channel, minimum publishers, schedule, and corporate actions). See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **One fresh quote → one `BookSnapshot`:** best bid and best ask, each at `NOMINAL_QUANTITY` (`1.0`). Resolves to `SourceExchange::Other("PYTH")`, so it is valid on the first fresh quote and never capped by `max_book_depth_bps`; see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Carried-forward ticks add nothing:** every channel tick repeats every feed; a tick is fresh only if `tsFeedNs` advanced (or if bid/ask/price changed when Pyth reported no feed time). Carried-forward ticks are still archived and published as empty envelopes (consuming a sequence number) without firing Engine updates.
- **Closed, stale, or unusable quotes clear the book:**
  - The first tick with `marketSession == "closed"` or `tsUpdateNs - tsFeedNs > 30 s` (`STALE_QUOTE_AGE_NS`) emits an empty `BookSnapshot`, unseeding the feed until a fresh in-session quote arrives. Pre-market, post-market, and overnight sessions stay valid while quotes are fresh.
  - A fresh tick with a missing/non-positive side or `bid >= ask` also emits an empty `BookSnapshot`.
- **Price scaling:** prices are integer mantissas scaled by the row's `exponent` (e.g. `-8`). If a feed's exponent changes from its definition, the recorder warns once and records the new exponent.

### Trades and book alignment

- **No trades:** Pyth publishes aggregate quotes, not prints.

### Clock and latency

- **Replay and live clock (`tsUpdateNs`):** Pyth's channel tick time (`timestampUs` on stream, `publish_time` in REST history). Using Pyth's clock for both live envelopes and segments ensures backfilled segments replay identically to live recordings.
- **Venue time (`tsFeedNs`):** when the publishers' aggregate price was generated (`venue_timestamp_ns`); lags `tsUpdateNs` on carried-forward ticks.
- **Local receive time (`tsLocalRecvNs`):** recorder socket receive time, archived for latency analysis only (ignored by replay). See [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).

## Gaps and Validity

- **Seeding:** none needed; the first fresh quote is a full top-of-book image.
- **Redundant endpoints:** the recorder opens all three Pyth Pro WebSocket endpoints simultaneously, deduplicating per feed by taking only strictly newer ticks. It starts if at least one endpoint connects (logging any down endpoint), and exits for a supervisor restart if any active connection drops, goes silent for 10 channel intervals (≥ 10 s), or fails to confirm its subscription within 15 s (15 s connect timeout).
- **24-hour connection cap:** Pyth closes WebSocket connections after at most 24 hours; the recorder exits and restarts, leaving a few-second gap that backfill can fill.
- **Late ticks:** segments close 2 s after their window ends by the host clock; ticks stamped before the boundary arriving within that 2 s grace period are filed into their window, while later ticks are dropped and counted at exit.
- **Backfill:** fills gaps from REST history in 1-minute windows; empty minutes are logged and counted without error.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator cannot match orders on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The feed
supplies reference prices without executable depth or trades. The feed can still
drive Signals in strategy simulation.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### API key

The recorder requires a Pyth Pro key with WebSocket access, and backfill requires REST history access; see [Pyth's docs](https://docs.pyth.network/pro/acquire-api-key). Because a key may cover only a subset of feeds, the recorder subscribes with `ignoreInvalidFeeds`, logs refused feeds by reason (`refused feeds notEntitled [346]; recording the rest`), and exits only if Pyth drops every feed (backfill exits immediately on a refused feed). Load the key without echoing it or committing it: `read -rs PYTH_PRO_API_KEY && export PYTH_PRO_API_KEY`.

### Configuration

- **Binary:** `pyth_recorder` (`crates/market_data/src/pyth.rs`), one unit for all recorded feeds.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "pyth",
    "binary": "pyth_recorder",
    "extra_env": {
      "PYTH_PRO_CHANNEL": "fixed_rate@200ms"
    },
    "instruments": [
      { "pyth_lazer_id": 346, "comment": "PYTH.METAL.XAUUSD" },
      { "pyth_lazer_id": 1, "comment": "PYTH.CRYPTO.BTCUSD" }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-pyth` after editing `instruments`.

- **Environment variables:**

  | Variable | Required | Default | Notes |
  | --- | --- | --- | --- |
  | `PYTH_PRO_API_KEY` | Yes | *(none)* | Set in `/etc/monte/monte.env`; sent only via `Authorization: Bearer` (refuses URL tokens; never logged) |
  | `PYTH_PRO_CHANNEL` | No | `fixed_rate@200ms` | `real_time`, `fixed_rate@50ms`, `fixed_rate@200ms`, or `fixed_rate@1000ms`; locked per archived feed |
  | `PYTH_PRO_WS_URLS` | No | `wss://pyth-lazer-{0,1,2}.dourolabs.app/v1/stream` | Comma-separated stream endpoints |
  | `PYTH_PRO_REST_URL` | No | `https://pyth.dourolabs.app/v1` | REST base URL for `/symbols` catalogue and history backfill |

### Output

```text
MARKET_DATA_ROOT/pyth/events/<pyth_lazer_id>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Live bus:** source is `PYTH`, symbol is the dotted instrument symbol (`METAL.XAUUSD`).
- **Schema:** [pyth_market_event.avsc](../../../crates/market_data/schemas/pyth_market_event.avsc).

### Backfill

`pyth_backfill` (`monte-market-data-backfill`) backfills `[WRITE_START_NS, WRITE_END_NS)` for the feed IDs in `MARKET_DATA_RECORDED_INSTRUMENTS` from `GET {PYTH_PRO_REST_URL}/{channel}/price/range` (1-minute windows, `after` cursor, `split_adjusted=false`):

- Checks `PYTH_PRO_ARCHIVE_ROOT` (set by `backfill.py` for staged runs) so `PYTH_PRO_CHANNEL` matches existing segments and no other feed holds the same instrument ID.
- Retries rate limits and server errors with backoff (honoring `Retry-After` up to 10 minutes), failing immediately on 401/403/404 or longer delays.
- See [Data Backfill](../../operations/data-backfill/README.md) for `backfill.py` usage and stage/verify/promote.

::: details Transport benchmark (2026-12-09)
Measured from one host in Europe for 2 minutes on `fixed_rate@200ms` (BTC + gold on one subscription, NTP-corrected):

| Option | Delay from tick time to receipt | Notes |
| --- | --- | --- |
| Stream, `pyth-lazer-0` | Median ~140 ms | First for 39 of 609 ticks |
| Stream, `pyth-lazer-1` | Median ~120 ms | First for 232 of 609 ticks |
| Stream, `pyth-lazer-2` | Median ~120 ms | First for 338 of 609 ticks |
| REST (point-in-time) | RTT median 322 ms, p90 361 ms | 1 request per feed per tick |

Reading all three endpoints simultaneously takes each tick from whichever arrives first (first led second by 0 ms median, 8 ms p99) and detects single-endpoint stalls. The recorder uses plain JSON without on-chain verification payload formats.
:::

::: details Event schema (`pyth_market_event.avsc`)
One row per feed per channel tick:

| Field | Type | Meaning |
| --- | --- | --- |
| `eventType` | enum | Always `Quote` |
| `sequenceNumber` | long | Live publisher sequence (writer-local counter in backfill); breaks `tsUpdateNs` ties |
| `tsUpdateNs` | long | Channel tick time (Unix ns); replay clock |
| `tsFeedNs` | long \| null | Price generation time (Unix ns); venue time |
| `tsLocalRecvNs` | long \| null | Recorder socket receive time (`null` in backfill) |
| `priceFeedId` | int | `pyth_lazer_id` |
| `symbol` | string | Pyth symbol (e.g. `Metal.XAU/USD`) |
| `channel` | string | Channel (e.g. `fixed_rate@200ms`) |
| `exponent` | int | Decimal exponent of all prices in the row |
| `price` | long \| null | Median publisher price mantissa (archived only) |
| `bestBidPrice` | long \| null | Best publisher bid mantissa (experimental) |
| `bestAskPrice` | long \| null | Best publisher ask mantissa (experimental) |
| `confidence` | long \| null | Confidence interval mantissa (experimental; archived only) |
| `publisherCount` | int \| null | Publishers in the aggregate |
| `marketSession` | string \| null | Session at tick (`regular`, `closed`, ...) |
| `updateMarketSession` | string \| null | Session when price was generated |
:::
