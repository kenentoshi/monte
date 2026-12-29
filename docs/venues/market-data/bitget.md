# Bitget Market Data

Incremental level-book and trade feed for Bitget spot and USDT-settled linear perpetuals. Books are live-only; trades a recorder missed are backfilled.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BITGET.BTCUSDT`) and USDT-settled linear perpetuals (`BITGET.BTCUSDTP`) |
| **Book** | Multi-depth SBE merged book: real-time `books1` (BBO, template `1002`) arbitrated over `books50` (20 ms, 50 levels/side, `seq`/`pseq`-sequenced, template `1001`) by shared `seq`, plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Mixed** (`books1` showed 42% of 98 perpetual and 57% of 96 spot trades first on 2026-12-26) — the Engine does not subtract trades from the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): flagged on spot and futures and leave the book alone. The recorded book leaves RPI orders out |
| **Per-event updates** | **No** for full book (SBE `books1` is real-time tick-by-tick for L1 BBO changes only; `books50` conflates deeper diffs every 20 ms, and `MergedBook` suppresses no-op catch-ups); **Yes** for trades (SBE/JSON `publicTrade` emits one row per fill). |
| **Same-event correlation** | **Partial (book vs. book only)** — `books1` and `books50` share cross-depth `seq` in `sourceSequence` (`pseq` and channel are not archived, as the recorder merges the depths first, and `books50` batches 20 ms under its final `seq`); **No** for trade vs. trade or trade vs. book (`sourceSequence = null` on trades, with no order/match ID). |
| **Venue time ⇒ distinct event** | **No** — `books50` conflates 20 ms of events under one `ts` (synthetic minute images use `receivedTimestampNs`, and `eventTimestampNs` is stream-push `sts`/outer `ts`), so a trade's `ts`/`T` routinely differs from the `books50` update reflecting it. |
| **Clock** | Replay on `receivedTimestampNs`; matching-engine `ts` in `timestampNs` and SBE microsecond stream-push `sts` (or JSON outer `ts`) in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for a snapshot, ≤ 60 s). Books are **live-only**; trades missed are [backfilled](#trade-backfill) into a dataset of their own |
| **Simulation & trading** | `Levels` queue model (10 ms book lead) · [Bitget Order Entry](../order-entry/bitget.md) (USDT perpetuals) |
| **Units** | Base units (`BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Reverse-chronological trade batches:** Bitget sends multi-trade `publicTrade` arrays newest first on both SBE and JSON. The recorder reverses each batch before archiving and publishing, so rows stay chronological. Readers also take rows of a recorder that keeps the venue order and marks each batch.
- **Venue-to-recorder latency bursts:** both book and trade streams share one clock, but transit delay spikes in bursts (up to ~249 ms p99 on spot `books50` and ~308 ms max on perp book in 2026-12-07 recordings).
- **Live-only books:** a stopped recorder leaves a permanent gap in the books that only an independent recording can fill. The trades of the gap are [backfilled](#trade-backfill), but not into the recorded events: replay does not see them.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTCUSDT"}`. Spot and USDT perpetual markets share the same `BTCUSDT` spelling, so `category` is required.
- **Instrument ID:** the native symbol for spot (`BITGET.BTCUSDT`) and the symbol plus `P` for a USDT perpetual (`BITGET.BTCUSDTP`), defined in `crates/venues/src/bitget.rs`.
- **Validation:** at startup (and on config refresh), the recorder resolves instruments via `GET /api/v3/market/instruments` (`category=SPOT` or `category=USDT-FUTURES`) and refuses unlisted symbols, dated delivery (fixed-expiry) contracts rather than open-ended linear perpetuals, non-USDT-settled perpetuals, invalid symbol spellings, or duplicate instrument names.
- **Units:** both spot and USDT-settled linear perpetuals (settled in quote currency USDT with no expiry) report order book and trade quantities directly in base units (`BASE_UNIT_VENUES`), so no `instrument-metadata.json` contract multiplier entries are needed.
- **Market definitions:** each segment header carries `instrument`, `category`, `symbol`, `base`, `quote`, `tick_size`, `qty_step`, `min_size`, and `min_notional` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue endpoint & channels:** Bitget v3 public SBE (Simple Binary Encoding) WebSocket (`wss://ws.bitget.com/v3/ws/public/sbe`) with `instType` set to `"spot"` or `"usdt-futures"`, subscribing by default to `books1` (real-time BBO snapshot, SBE template `1002`), `books50` (20 ms 50-level incremental, SBE template `1001`), and `publicTrade` (SBE template `1003`). Control frames are text frames (JSON subscribe/unsubscribe acks and errors, plus plain-text `"ping"`/`"pong"`); market data frames are little-endian SBE binary frames (`opCode=2`, schema v5). Overriding `BITGET_WS_URL=wss://ws.bitget.com/v3/ws/public` falls back to JSON text frames and also supports `books5` (10 ms, 5 levels) and `books` (50 ms, full depth).
- **Multi-depth arbitration:** `books1` and `books50` share one cross-depth matching-engine `seq` sequence space (same-`seq` BBO snapshots agree 100% with the reconstructed `books50` book). The recorder keeps each subscribed depth in a shared `MergedBook` (`crates/market_data/src/merged_book.rs`) and takes each price from the freshest synced depth whose window reaches it (highest `seq`, tie-broken by deeper depth). Only minimal level diffs against the merged book are archived and published; identical catch-up updates from `books50` are suppressed.
- **Incremental diffs (`books50`):** sends a full 50-level-per-side venue snapshot immediately on subscribe (`depthAction = 0` on SBE / `action: "snapshot"` on JSON), followed by `seq`/`pseq`-sequenced level changes at ~20 ms cadence (`depthAction = 1` / `action: "update"`). Bitget explicitly sends `0` sizes for levels that leave the top 50.
- **Minute book images:** the recorder archives the full merged book as a `Snapshot` row every minute (`timestampNs == receivedTimestampNs`, so `replay::venue_time` returns `None`, and `eventTimestampNs` is `null`) so replay can seed close to any start time.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **Public trades (`publicTrade`):** SBE template `1003` (or JSON `action: "update"`) emits batches of trades carrying trade ID, price, base-unit size, aggressor side (`0 = buy`, `1 = sell`), and fill timestamp.
- **Chronological ordering & snapshot filtering:** The recorder reverses the array within each message, so its rows run oldest first and mark no batch (`batchStart` is `false`). Any JSON `action: "snapshot"` frame on `publicTrade` is ignored so historical trades are never archived as live prints.
- **RPI trades:** `isRPI` marks a trade that filled a Retail Price Improvement (RPI) order, which no recorded channel shows. The recorder archives it as `rpi`, and a flagged trade reaches consumers as `PublicTradeUpdate::Rpi`: trade signals see it, the visible book and queues do not change, and it fills only simulated orders [priced better than it](../../concepts/simulator-fill-model/level-venues.md#off-book-trades). In five minutes on 2026-12-27, RPI was 49% of the volume on `HYPEUSDT` (80 of 381 trades), 22% on `SOLUSDT` (22 of 379), 21% on `ETHUSDT` (50 of 1,328) and 25% on spot `ETHUSDT` (1 of 525). `BTCUSDT`, `XRPUSDT` and `DOGEUSDT` had none. Recorders built before 2026-12-27 did not archive the flag, so their RPI trades replay as ordinary ones.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree.
- **Mixed order:** in one minute of each of BTC, DOGE and LINK on 2026-12-26, `books1` showed 41 of 98 perpetual trades and 55 of 96 spot trades before they arrived, by up to 7.5 ms. The others led `books1` by 4.7 ms or less in nine of ten cases.
- **No local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `false`, because subtracting a trade that `books1` already showed leaves the best size or price wrong until the level next changes. Monte's own recordings from before 2026-12-13 have no `books1`, and trades lead `books50`. Set `trades_lead_the_book: true` in `feed_settings` to replay them. This changes only the Engine's book: the simulator keeps its 10 ms book lead. The setting covers a whole run, so split a date range that spans 2026-12-13 into two runs. [Tardis](tardis.md) recordings can include `book_ticker` before that date. See [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Receive times across connections:** books and trades arrive on separate connections, and a row's `receivedTimestampNs` is the later of its own socket-read time and that of the row handled before it. It is never early, so replay never looks ahead, but it can be slightly late, and rows of both kinds can tie: do not read a tie as simultaneous arrival when measuring book-to-trade delay.
- **Venue timestamps:** matching-engine timestamps (`ts` µs on SBE, accurate to ms; `data[].ts` / `data[].T` ms on JSON) are archived in `timestampNs` and exposed as `venue_timestamp_ns` during replay. The stream service push timestamp (`sts` µs on SBE; outer envelope `ts` ms on JSON) is preserved in `eventTimestampNs` (`null` when absent on the wire or on synthetic minute images).
- **Clock stability & `supports_venue_time`:** book and trade timestamps share one matching-engine clock (outer publish lag `pub - inner_ts` is 1–4 ms p50), and the venue-to-recorder delay (`receivedTimestampNs - timestampNs`) grows in bursts: on 2026-12-07 65 s test recordings, trade delay was 59 / 91 / 105 ms (p50 / p90 / p99, 111 ms max) on `BITGET.BTCUSDT` and 57 / 87 / 121 ms (300 ms max; book up to 308 ms max) on `BITGET.BTCUSDTP`, with spot `books50` reaching 249 ms p99 in the live benchmark below. Because both streams share one clock and the trip to the recorder varies in bursts, `supports_venue_time` is `true` (same as Bybit and OKX; see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time)).

## Gaps and Validity

- **`seq`/`pseq` sequence gaps:** on `books50` (or `books`) updates where `pseq != last_seq`, the recorder invalidates that incremental depth in the `MergedBook` (keeping any synced `books1` BBO live, or emitting an empty `Snapshot` unseed marker if no depth remains synced) and sends `unsubscribe` + `subscribe` on the gapped channel to trigger a fresh snapshot. From the third gap in a row on one market/channel, it instead empties that market's whole book and resubscribes all its book channels, waiting longer before each further rebuild (up to 60 s); other markets keep recording. The market's trades go on being archived, and leave the live stream once it has had no book for 15 s, as when the book connection is lost.
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` because Bitget writes a full venue snapshot on subscribe and a minute book image from its first recording. Both go out on the live stream, so a consumer that subscribes while the recorder runs seeds on the next minute image, up to 60 s later.
- **Connection loss, silence, & heartbeats:** heartbeats send plain-text `"ping"` every 20 s and accept `"pong"`. Any WebSocket error, EOF, `Close` frame, or 60 s of silence loses the connection, and the recorder [reconnects it in process](../../operations/recorder-setup/README.md#reconnects), writing on into the open segments. Books and `publicTrade` have a connection each, with their own silence limits and reconnects, so losing one leaves the other recording:
  - **Book connection:** the recorder unseeds every book with an empty `Snapshot`, resubscribes every market's book channels, and re-seeds from the new `books1`/`books50` snapshots. Trades go on being archived throughout. Once the connection has been down for 15 s, each market's trades leave the live stream until its book is seeded again, so that its feed [goes silent](../../architecture/feed-validity.md#silent-feeds) and consumers cancel their orders. Archived rows never published repeat the last published `sequenceNumber`. For each market that had a trade withheld, `bitget_live_trades_paused` logs when (`paused_at_ns`, the `receivedTimestampNs` of the first trade withheld), and `bitget_live_trades_resumed` when that ended (`resumed_at_ns`, that of the book record that seeded it), so trades archived and not published can be told from the archive.
  - **Trade connection:** trades printed while it is down are not received, and Bitget sends no history on subscribing. They are [backfilled](#trade-backfill). For each market, `bitget_trades_lost` logs the last recorded trade ID, and `bitget_trades_resumed` logs the gap once a trade is recorded again: when the connection was lost and restored, why, and the trade IDs on either side.
- **Subscription acks:** every subscription must be acknowledged. One that is not is logged as `bitget_unacked_topic`, and is sent again unless its data is arriving.
- **Disconnects & backfill:** books missed are lost. Trades missed, while disconnected or stopped, are backfilled.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 10 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained book reductions as
cancels, estimating how much canceled size was ahead. A trade within the lead that
explains the reduction replaces that estimate.

The real-time best quote can move ahead of the 20 ms depth updates. A trade can
therefore reach an order before the deeper book shows the reduction. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#bitget-spot-and-perpetual).

### Trade backfill

The recorder fetches the trades it missed from Bitget's public REST history, on a thread of its own: a slow, rate limited or failing REST API never holds up reading, archiving or publishing. `BITGET_TRADE_BACKFILL=off` stops the requests; gaps and watermarks are still written, and the next run with it on fills them.

- **What is a gap:** for each market, from the last trade recorded to the first one received after the trade connection was lost and restored, or after a restart. The range read reaches 5 s beyond both, and starts from the last trade *recorded*, not from the loss: trades the venue still had to send when the connection went are missing too.
- **Restarts:** every 5 s, on losing the trade connection, and on stopping, the recorder writes each market's last recorded trade to a watermark file (temporary file, `fsync`, rename). After a clean stop the next run's gap starts there. After a crash it starts at the last trade in the segments on disk, as rows not yet written were lost. A market dropped from the recorded instruments keeps its watermark, so adding it again backfills all of its trades in between. The first run with this feature has no watermark and so no gap.
- **What closes a gap:** pages read without a break from the first trade after it to the last one before it, and all trades between them written. Anything else (HTTP errors, refused requests, either trade not in the history) leaves the gap **open** with the reason, and it is tried again, after 5 s at first and at most an hour later, by later runs too. One that reaches back beyond Bitget's 90 days stays open for good.
- **Rate limit:** one request at a time and at least 350 ms apart per recorder process, whatever the number of markets; markets take turns, a page each. HTTP 429 stops all requests for `Retry-After`, or 30 s.
- **Not live, not in the recorded events:** backfilled trades are never published, and never written to `events/`. Their rows have `source: "rest_backfill"` and `backfilledAtNs`, and no `receivedTimestampNs`, as nothing received them live: do not use them to measure latency or lead-lag. Each trade is written once. If you join them to the recorded events, still drop duplicates by `tradeId`: Bitget can send a trade again after a reconnect.
- **Not cataloged:** backfilled trades, gap records and watermarks stay on the recorder's disk. They are not announced to the segment spool, so they are not uploaded, and `segments` queries do not find them.

::: details Bitget's `fills-history`, as measured (2026-12-23)
- **Endpoints:** `GET /api/v2/mix/market/fills-history` (`productType=usdt-futures`) and `GET /api/v2/spot/market/fills-history`. There is no v3 one (404).
- **Same trades as the websocket:** over 15 s, the IDs of 230 perpetual and 113 spot trades were the same on both. Over 90 s and 10 websocket streams (about 2,400 trades), neither IDs nor times ever went backwards within a market.
- **Pages:** newest first, up to 1,000 trades; `idLessThan` the oldest ID seen gives the next page, with no overlap.
- **Bounds:** some answers cut the bounds to the second: trades of a range's last second can be missing, and up to 340 ms before its start included. Trades further inside were always complete (100 requests).
- **Limits:** a range over 7 days, or starting over 90 days ago, is refused, as is one whose start equals its end. The `x-mbx-used-remain-limit` header suggests 20 requests a second per IP address on perpetuals and 10 on spot.
:::

## Recording and Development

Upgrade live consumers and replay tools **before** deploying the recorder: a reader built before 2026-12-27 does not know [RPI trades](#trades-and-book-alignment) and refuses them.

The recorder merges the depths itself, so each book row it writes is a change to one merged book. Readers also take the rows of a recorder that writes every channel message as sent, and merge those with the same rules (`crates/market_data/src/bitget/book.rs`). For such a feed use one `MarketDataParser` per NATS subscription loop: it keeps depth state per feed and instrument. If the publisher changes or a sequence number is skipped, it emits one empty snapshot to clear the old levels, unless the new envelope opens with a reset or a complete seed, and resumes after a new start or complete minute image. A parser without that state refuses such rows.

A row’s `bookMode` in Avro or `source.book_rows[].book_mode` on NATS identifies the capture format.

| Mode | Meaning |
| --- | --- |
| Missing or null | Merged book row, as this recorder writes, or a trade |
| `start` | First snapshot after startup or loss of all depths |
| `feed` | Exchange message for one channel, including duplicates and stale updates |
| `reset` | Recorder lost its connection |
| `image_only` | Single-channel minute image |
| `image_start`, `image_part`, `image_end` | First, intermediate and final rows of a multi-channel minute image |

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `bitget_recorder` (`crates/market_data/src/bitget/`), run as one systemd unit per category (`monte-recorder-bitget-spot` with `BITGET_CATEGORY=spot` and `monte-recorder-bitget-perp` with `BITGET_CATEGORY=perp`).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "bitget-perp",
    "binary": "bitget_recorder",
    "extra_env": {
      "BITGET_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "BTCUSDT" },
      { "category": "perp", "symbol": "ETHUSDT" }
    ]
  }
  ```

  For spot, use `"name": "bitget-spot"`, `"BITGET_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Bitget books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "BITGET.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `BITGET_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `BITGET_BOOK_CHANNELS` | `books1,books50` | Comma-separated channels to arbitrate (`books1`, `books50` on SBE; also `books5`, `books` when using the JSON endpoint); `BITGET_BOOK_CHANNEL` is accepted as a fallback alias |
  | `BITGET_TRADE_CONNECTION` | `separate` | `separate` gives `publicTrade` its own WebSocket; `shared` puts it on the book connection, so losing that connection loses trades too |
  | `BITGET_SPOT_WS_URL` | `wss://ws.bitget.com/v3/ws/public/sbe` | Optional spot WebSocket override (set to `wss://ws.bitget.com/v3/ws/public` for JSON) |
  | `BITGET_PERP_WS_URL` | `wss://ws.bitget.com/v3/ws/public/sbe` | Optional perp WebSocket override |
  | `BITGET_WS_URL` | *(none)* | Fallback WebSocket override for both categories |
  | `BITGET_TRADE_BACKFILL` | `on` | `on` fetches [trades missed](#trade-backfill) over REST; `off` only records the gaps |
  | `BITGET_REST_URL` | `https://api.bitget.com` | Optional REST endpoint override, for instruments and the trade backfill |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.

### Output

```text
MARKET_DATA_ROOT/bitget/<category>/events/<SYMBOL>/YYYY/MM/DD/<start>_<end>.avro
```

- Example: `bitget/perp/events/BTCUSDT/2026/12/07/...avro`.
- **Schema:** [bitget_market_event.avsc](../../../crates/market_data/schemas/bitget_market_event.avsc), replayed via `crates/market_data/src/replay/bitget.rs` and the shared `level_archive` reader.

The [trade backfill](#trade-backfill) writes beside them, under `MARKET_DATA_ROOT/bitget/<category>/`:

| Path | What it is |
| --- | --- |
| `trade_backfill/<SYMBOL>/YYYY/MM/DD/<start>_<end>.avro` | Trades fetched, oldest first in a file ([bitget_trade_backfill.avsc](../../../crates/market_data/schemas/bitget_trade_backfill.avsc)). A file is there whole or not at all; the header names its gap. |
| `trade_gaps/<UTC date>.jsonl` | A line whenever a gap is found, fails for a new reason or is closed. The last line of a `gap_id` is how it stands, and may be in a later file than the first. |
| `trade_watermarks.json` | Each market's last recorded trade, for the next run. One that cannot be read is renamed to `trade_watermarks.json.unreadable-<ns>`, and the recorder starts without. |

A gap line (also logged, as the `record` of `bitget_trade_gap`):

```json
{
  "gap_id": "perp-BTCUSDT-1204",
  "category": "perp",
  "venue_symbol": "BTCUSDT",
  "instrument": "BITGET.BTCUSDTP",
  "channel": "publicTrade",
  "lost_at_ns": 1798000000000000000,
  "restored_at_ns": 1798000001200000000,
  "reason": "restart",
  "last_trade_id": "1180",
  "since_ns": 1797999999800000000,
  "first_trade_id": "1204",
  "first_trade_ns": 1798000001300000000,
  "updated_at_ns": 1798000009000000000,
  "backfilled": 23,
  "closed": true,
  "error": null
}
```

`since_ns` is the venue time of `last_trade_id`. `last_trade_id` is `null` if no trade was recorded before the gap; `since_ns` is then when recording began.

::: details Venue stream and transport benchmark (2026-12-07)
Bitget exposes v3 SBE (`wss://ws.bitget.com/v3/ws/public/sbe`), v3 JSON (`wss://ws.bitget.com/v3/ws/public`), and v2 JSON (`wss://ws.bitget.com/v2/ws/public`) public WebSocket endpoints with multiple depth channels (`books50`, `books`, `books5`, `books1`, `books15`). We benchmarked the JSON channels side by side on live `BTCUSDT` spot and USDT perpetual streams for 25 seconds each on 2026-12-07 from the same host, and then benchmarked v3 SBE against v3 JSON on 2026-12-13:

| Category | Venue stream / transport | Rate (msg/s) | Avg size (B/msg) | `rx - inner_ts` p50 / p90 / p99 (ms) | `pub - inner_ts` p50 / p99 (ms) | Depth (bids/asks) |
| --- | --- | ---: | ---: | --- | --- | --- |
| Spot | v3 `books50` (20 ms, incremental) | 47.8 | 587 | 91.0 / 142.0 / 249.0 | 4.0 / 7.0 | 50 / 50 |
| Spot | v3 `books` (50 ms, incremental) | 19.4 | 1305 | 79.0 / 91.0 / 154.0 | 4.0 / 5.0 | 1000 / 1000 |
| Spot | v3 `books5` (10 ms, snapshot) | 60.0 | 409 | 74.0 / 87.0 / 117.0 | 1.0 / 4.0 | 5 / 5 |
| Spot | v3 `books1` (1 ms, snapshot) | 97.2 | 222 | 93.0 / 142.0 / 333.0 | 2.0 / 6.0 | 1 / 1 |
| Spot | v2 `books` (50 ms, incremental) | 19.5 | 1090 | 82.0 / 101.0 / 168.0 | 2.0 / 5.0 | 500 / 500 |
| Spot | v2 `books15` (100 ms, snapshot) | 9.9 | 885 | 98.0 / 168.0 / 252.0 | 2.0 / 4.0 | 15 / 15 |
| Perp | v3 `books50` (20 ms, incremental) | 48.6 | 734 | 76.0 / 89.0 / 117.0 | 2.0 / 4.0 | 50 / 50 |
| Perp | v3 `books` (50 ms, incremental) | 19.6 | 2735 | 72.0 / 106.0 / 182.0 | 3.0 / 5.0 | 1000 / 1000 |
| Perp | v3 `books5` (10 ms, snapshot) | 80.5 | 387 | 70.0 / 81.0 / 102.0 | 1.0 / 3.0 | 5 / 5 |
| Perp | v3 `books1` (1 ms, snapshot) | 248.8 | 224 | 81.0 / 100.0 / 127.0 | 1.0 / 4.0 | 1 / 1 |
| Perp | v2 `books` (100 ms, incremental) | 9.8 | 4397 | 78.0 / 94.0 / 201.0 | 2.0 / 5.0 | 500 / 500 |
| Perp | v2 `books15` (100 ms, snapshot) | 9.3 | 803 | 74.0 / 99.0 / 229.0 | 2.0 / 5.0 | 15 / 15 |

**Chosen venue stream:** v3 SBE `books1` (real-time BBO snapshot, template `1002`, 80 B/msg) arbitrated over `books50` (20 ms, 50-level-per-side incremental with `seq`/`pseq`, template `1001`) plus `publicTrade` (template `1003`) on `wss://ws.bitget.com/v3/ws/public/sbe`.

- On live USDT perpetuals (`BTCUSDT`, 2026-12-13), SBE `books1` delivered ~5× more BBO updates than JSON `books1` (true tick-by-tick BBO) and arrived ~3.8 ms earlier at p50 on both `books1` and `books50` with compact binary framing and microsecond `sts` publish timestamps, while leading `books50` by 10.9 ms p50 (17.1 ms p90).
- Arbitrating `books1` over `books50` by Bitget's shared `seq` captures real-time top-of-book freshness alongside 50-level depth (100% exact BBO agreement at identical `seq`).
- For full 1,000-level depth or 5-level `books5` snapshots, override `BITGET_WS_URL=wss://ws.bitget.com/v3/ws/public` and set `BITGET_BOOK_CHANNELS=books1,books5,books50` (or `books`).
:::
