# Binance Equities Market Data

Live best bid and ask, reference prices, and trading status of the US stocks and funds on Binance's equity service, venue ID `BINANCE_EQUITY`. It is separate from the [Binance](binance.md) crypto venue.

| | |
| --- | --- |
| **Products & IDs** | US stocks and exchange-traded funds (`BINANCE_EQUITY.AAPL`, `BINANCE_EQUITY.SPY`, `BINANCE_EQUITY.BRK.B`). Never perpetuals, even when the ticker ends in `P` (`BINANCE_EQUITY.SHOP`) |
| **Book** | Top of book only: each `<symbol>@quote` message is the whole one-level book, sent when it changes; not depth-capped |
| **Trades vs. book** | **No trades** — the `price` stream repeats a last price with no size, so it is archived but never becomes a trade. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none, as there is no trade stream |
| **Per-event updates** | **Unknown** for quotes: Binance does not say whether it sends every change of the best bid and ask or samples them. There are no trades. |
| **Same-event correlation** | **No** — no message carries a sequence number or an order or match ID, and nothing links a quote to a `price` entry. |
| **Venue time ⇒ distinct event** | **No** on `T`, which is in whole seconds and shared by many quotes. `E` rose with every quote of an equity on one connection in our captures, but Binance does not promise it. |
| **Clock** | Replay on `receivedTimestampNs`; a quote's `E` is `venue_timestamp_ns`; `T` is archived; `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds on the first usable quote, which Binance sends only once the quote changes; replay can start at any time, from the last quote or minute image before it; **live-only** (no backfill) |
| **Simulation & trading** | **Signals only** — no trades to fill resting orders with, and no order entry; simulation refuses orders on `BINANCE_EQUITY.*` |
| **Units** | US dollars per share and shares (`BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart the recorder after editing `instruments` |
| **Tardis support** | No |

::: warning Watch out
- **Subscribing returns no first quote.** Binance sends a quote only when it changes. After a start or a lost connection, each book stays empty until its next change: well under a second for SPY, but possibly minutes for a quiet stock, and until the next session while the market is closed.
- **A running recorder does not mean it is recording.** While Binance refuses connections the recorder stays up and keeps retrying. Watch the [health file](#health-file), not the process.
- **`price` messages hide a quiet book from the live silence check.** They reach live strategies as envelopes with no updates, which reset the [silence timer](../../architecture/feed-validity.md) but not the quote. A book can therefore look alive while its quote is up to about 16 minutes old; see [Choosing a silence limit](#choosing-a-silence-limit).
- **Live-only:** a stopped recorder leaves a permanent gap.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"symbol": "BRK.B"}`, exactly as Binance spells it: upper-case letters and digits, with a dot or dash for a share class.
- **Instrument ID:** `BINANCE_EQUITY.<symbol>`, defined in `crates/venues/src/binance_equity.rs`. Nothing is dropped, so the symbol is also the archive directory. Split an instrument ID on its first dot only: the symbol of `BINANCE_EQUITY.BRK.B` is `BRK.B`.
- **Validation:** at startup the recorder looks each symbol up on `exchangeInfo` and refuses one that Binance does not list. A symbol listed as anything but `BUY_SELL` (such as `OFFMARKET`) is logged and recorded anyway. Two symbols that differ only in `.` and `-` are refused, because they would share one live subject.
- **Market definitions:** each segment header carries `market_definition` (schema version 1): `fetched_at_utc`, `instrument`, `symbol`, `quote_currency` (always `USD`), `listing_time_ms`, `step_size` (the smallest share increment), `overnight_supported`, `extended_session`, `tradability_at_start`, and `max_notional_at_start`. A field that Binance leaves out is `null`. See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Endpoint:** `wss://nbstream.binance.com/equity/stream`, which needs no key. For each equity the recorder subscribes `<symbol>@quote`, `<symbol>@tradingStatus`, and `<symbol>@tradability`, plus one `price` stream for all of them. For 160 equities that is 481 streams, sent at most 50 per request and at least 250 ms apart.
- **One usable quote → one `BookSnapshot`** with one bid and one ask. A quote is usable when both prices and both sizes are positive and the bid is below the ask.
- **An unusable quote clears the book.** One with a missing side, with bid equal to ask (locked), or with bid above ask (crossed) is archived as received. If the book was seeded, it is emptied once, and the feed stays unseeded until the next usable quote. None of 705 pre-market quotes captured on 2026-12-31 was locked or crossed.
- **Minute images:** every UTC minute the recorder repeats each seeded book, so that a replay or a late live listener need not wait for the next change. Live, it is a `RecorderBookSnapshot`.
  - An image never makes an old quote look fresh. Live, its time is the receive time of the quote it repeats. In the archive that time is `quoteReceivedTimestampNs`, and `receivedTimestampNs` is when the image was written, which is where replay puts it. Neither has a venue time, so an image does not reset the [silence timer](../../architecture/feed-validity.md) in live trading or in simulation. A simulation that starts from an image counts the silence from the quote's receive time, so it holds for a silent feed at the same moments as one that started earlier.
  - Repeating stops when the quote is older than `BINANCE_EQUITY_MAX_CARRY_SECS` (15 minutes by default). The recorder then writes a `CarryExpired` row, which empties the book. The check runs with the images, so a book can last up to a minute longer.
  - A replay that starts in the middle of a recording looks back up to 16 minutes for the last row that decides the book. A quote or an image becomes its first book. If that row is a `ConnectionLost`, a `CarryExpired`, or an unusable quote, the replay starts with no book.

### Trades and book alignment

- **No trades:** Binance publishes none on this service.
- **Reference prices (`price`):** about every 3 seconds Binance sends a last price, earlier closes, and the market phase (such as `PRE`) for the equities that changed: 65 to 203 of them per message in a pre-market capture, and 1,078 to 1,383 during regular trading hours. The recorder archives the entries of the equities it records and skips the rest.
- **Status (`@tradingStatus`, `@tradability`):** whether an equity is trading or halted, and which sides Binance accepts. These are archived whole and do not change the book.

### Clock and latency

- **Replay clock (`receivedTimestampNs`):** when the socket read that completed the message returned. Messages from one read share it and go out as one envelope.
- **Venue time (`eventTimestampNs`, from `E`):** when Binance sent the quote, in milliseconds. This is `MarketUpdateHeader::venue_timestamp_ns`.
- **Market time (`timestampNs`, from `T`):** in whole seconds, so it is archived only. On a `price` row it is that entry's `t`, in milliseconds.
- **`supports_venue_time`:** `false`. `T` is too coarse to order events by.
- **Observed delay** (705 pre-market quotes from one host, 2026-12-31, host clock not corrected): `E` to receipt had a median of 14.5 ms, a 99th percentile of 71.1 ms, and a maximum of 137.4 ms. `T` to `E` had a median of 684 ms, a 99th percentile of 1,182 ms, and a maximum of 1,193 ms.

## Gaps and Validity

- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md). One usable quote seeds the feed.
- **A lost connection empties the books.** Binance numbers nothing, so quotes missed while disconnected cannot be counted. The recorder instead writes a `ConnectionLost` row for each equity that had a book. It writes one for every equity when it starts, and does not connect until the operating system has them all, so a book that a crashed run left behind never outlives the restart. If one cannot be written, the recorder exits. It writes them again on a clean stop. Replay empties the book on these rows exactly where the live stream did.
- **Finding a gap:** it runs from a `ConnectionLost` row to that equity's next `Quote` row. The recorder's log has a matching line that starts with `[ws_nbstream]` and gives the time in UTC. Its fraction of a second is split into pairs of digits (`2026-12-31T16:00:00.12_34_56_78_9Z`), so that it never contains a rate-limit code.
- **Reconnecting:** the recorder pings every 20 s and drops a connection that has sent neither a Pong nor data it subscribed for 60 s. An event whose `data` has none of the fields the recorder knows, such as `{}`, is not such data: it is not archived and changes no book. The recorder also drops one on which Binance refuses a subscription, or has not accepted them all within 60 s, because some equities would be missing from it. It retries after 250 ms, 1 s, 5 s, 15 s, and then every 60 s. The waits start over once a connection has worked for 60 s. Reconnecting makes no REST request, and the recorder never exits because of the websocket.
- **Planned change of connection:** Binance ends a connection after 24 hours, so every 23 hours the recorder opens a second one, reads both for 2 s, and then closes the first. A quote is dropped unless its `E` is later than that of the last one taken for the equity. One without an `E` cannot be compared: the recorder takes it from the connection in use, leaving the last `E` as it was, and drops it from the second connection until that one is in use. Quotes from the second connection count only once Binance has accepted all its subscriptions; the newest one of each equity that arrives before that is kept until then. No book is emptied. If the first connection is lost before that, the books are emptied as for any lost connection, and the quotes kept from the second are discarded, because they are from before the gap. If the second connection fails, the first is kept and the change is retried after 60 s.
- **A killed process** (`kill -9`) loses the rows still in memory. Rows are written in blocks of 1 MB, which most equities do not fill in a 15-minute segment, so expect to lose the equity's whole current segment. What did reach the disk is recovered on restart. `ConnectionLost` rows are flushed at once, so they are not lost this way.
- **An image just after a quote:** rows are ordered by when they were written. If a quote was received but not yet read when the minute's images were written, its row is stamped with the image's time rather than its own, a difference of at most a few milliseconds.

### Choosing a silence limit

A live strategy treats an off-chain feed as stale after 30 s without an envelope. Set [`max_feed_silence_seconds`](../../concepts/strategies/config.md#max_feed_silence_seconds) for a strategy that uses one of these books as a reference price:

- **Liquid equities (SPY, QQQ, large stocks):** 120 s is a reasonable start. The longest wait between two quotes of any equity in a 45 s pre-market capture was 23.4 s, so the default leaves little room.
- **Thinly quoted equities:** BRK.B changed once in those 45 s. Use up to 900 s, which matches how long the recorder repeats a quote, or do not use the book as a reference.
- **The limit does not measure the quote's age.** `price` entries reset the timer in live trading but make no packet in replay, so simulation can call a feed stale where live trading would not. Minute images do not reset it in either.
- **Closed markets:** the recorder has no calendar. After the last quote of a session the book stays for up to about 16 minutes and is then emptied. US exchanges also close early, at 13:00 New York time, on a few days a year, such as the day after Thanksgiving. A strategy that must not quote after the close needs its own schedule that includes those days.

## Simulation

The simulator cannot match orders on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The feed has no trades, so nothing would show when a resting order fills, and its market time is in whole seconds. The books can still drive Signals in strategy simulation.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### API key

Only `exchangeInfo` needs a key, once per start, and any Binance API key can read it. The recorder uses the first one set of `BINANCE_EQUITY_API_KEY`, `BINANCE_SBE_API_KEY`, and `BINANCE_API_KEY`. The key is sent only as a request header and is never logged. `BINANCE_EQUITY_REST_URL` must be `https`, except for a server on the same machine (`localhost`, `127.0.0.1`, or `[::1]`), and the request follows no redirect, so the key goes nowhere else.

When Binance refuses the request, the log gives the HTTP status, Binance's numeric error code, and the time a ban ends. It never repeats the rest of the answer.

Set `BINANCE_EQUITY_DEF_CACHE` in production. The recorder keeps the last `exchangeInfo` there and can start from it for 24 hours, so a restart does not fail while Binance is limiting the host's IP address. It exits at startup if it has neither.

### Configuration

- **Binary:** `binance_equity_recorder` (`crates/market_data/src/binance_equity.rs`), one unit for all recorded equities.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "binance-equity",
    "binary": "binance_equity_recorder",
    "extra_env": {
      "BINANCE_EQUITY_DEF_CACHE": "/var/lib/monte/binance-equity-exchange-info.json",
      "RECORDER_HEALTH_FILE": "/var/lib/monte/binance-equity-health.json"
    },
    "instruments": [
      { "symbol": "SPY" },
      { "symbol": "BRK.B" }
    ]
  }
  ```

  For manual runs, save the same `{"instruments": [...]}` object as a JSON file and set `MARKET_DATA_RECORDED_INSTRUMENTS` to its path. Restart the recorder after editing `instruments`.

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `BINANCE_EQUITY_API_KEY` | *(none)* | Falls back to `BINANCE_SBE_API_KEY`, then `BINANCE_API_KEY` |
  | `BINANCE_EQUITY_DEF_CACHE` | *(none)* | File that keeps the last `exchangeInfo`; usable for 24 hours |
  | `BINANCE_EQUITY_MAX_CARRY_SECS` | `900` | How old a quote may be and still be repeated in minute images |
  | `BINANCE_EQUITY_ROTATE_HOURS` | `23` | How long a connection is used before the next takes over |
  | `BINANCE_EQUITY_ROTATE_SECS` | *(none)* | The same in seconds, for tests; wins over the hours |
  | `BINANCE_EQUITY_WS_URL` | `wss://nbstream.binance.com/equity/stream` | WebSocket URL |
  | `BINANCE_EQUITY_REST_URL` | `https://api.binance.com` | REST base URL for `exchangeInfo` |
  | `RECORDER_HEALTH_FILE` | *(none)* | Where to write the [health file](#health-file) |
  | `MARKET_DATA_SEGMENT_SPOOL` | *(required)* | See [Live Recording Setup](../../operations/recorder-setup/README.md) |

### Health file

A JSON object, replaced whole every 30 s and whenever `ws_connected` changes. Times are Unix seconds, or `null` if the event has not happened.

| Field | Meaning |
| --- | --- |
| `ws_connected` | Binance accepted every subscription and has since sent data or a Pong |
| `ws_disconnected_since_epoch` | When `ws_connected` last became false; failed retries do not move it |
| `ws_reconnects_total` | Connections that opened and were then lost unexpectedly, even if they never worked. Refused attempts and planned changes do not count |
| `started_epoch` | When the recorder started |
| `last_frame_epoch` | Last Pong or valid message of a subscribed stream. Other messages do not count |
| `last_pong_epoch` | Last Pong |
| `last_quote_epoch` | Last usable quote of any equity |
| `quote_active_since_epoch` | Start of the current run of quotes; a pause of over 25 minutes starts a new one |
| `updated_epoch` | When the file was written. If this is old, the recorder has stopped |

Every websocket log line starts with `[ws_nbstream]` and spells Binance's rate-limit codes differently (`429` becomes `ws_throttle=too_many_requests`), so a tool that watches for REST bans does not mistake one for the other.

### Output

```text
MARKET_DATA_ROOT/binance_equity/events/<symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Live bus:** source is `BINANCE_EQUITY`, symbol is Binance's (`BRK.B`).
- **Schema:** [binance_equity_market_event.avsc](../../../crates/market_data/schemas/binance_equity_market_event.avsc).

::: details Event schema (`binance_equity_market_event.avsc`)
Prices and sizes are strings that keep the characters Binance sent.

| Field | On the wire | Meaning |
| --- | --- | --- |
| `eventType` | stream name | `Quote`, `Price`, `TradingStatus`, or `Tradability` from Binance; `CarryExpired` or `ConnectionLost` from the recorder |
| `sequenceNumber` | | Live envelope number. Rows from one envelope share it |
| `receivedTimestampNs` | | Receive time, or write time for a row the recorder made; replay clock |
| `timestampNs` | `T`, or `t` on `price` | Market time |
| `eventTimestampNs` | `E` | Send time; `null` on `price` |
| `symbol` | `s` | Binance's symbol |
| `isMinuteImage` | | Whether the row repeats an earlier quote |
| `quoteReceivedTimestampNs` | | On a minute image, when the repeated quote was received |
| `bidPrice`, `askPrice` | `bp`, `ap` | Best bid and ask, US dollars per share |
| `bidSize`, `askSize` | `bs`, `as` | Shares at the best bid and ask |
| `source` | `src` | Where the quote comes from; `BBO` on every quote captured |
| `lastPrice` | `p` | Reference price |
| `prevClose` | `pc` | Previous close; can be absent |
| `lastRegularClose` | `lrc` | Last close of regular trading hours |
| `preClose` | `prc` | Binance's `prc`, which it does not document |
| `marketPhase` | `mp` | Session, such as `PRE` |
| `assetCode` | `ac` | Binance's asset name, such as `EQ_SPY` |
| `tradingStatus` | `tradingStatus` or `status` | Trading status |
| `tradability` | `tradability` or `status` | Which sides Binance accepts |
| `rawPayload` | `data` | The message's `data` object: always on a status row, and on a quote that is unusable or has no timestamps |
:::

### Venue documentation

- Binance's [API documentation](https://developers.binance.com/docs) does not describe every field above. Field meanings marked as undocumented come from captures made on 2026-12-31.
