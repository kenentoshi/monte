# Market Stats

The hourly market stats job computes one summary row per instrument per UTC hour
(volume, notional, BBO and depth spreads, price range, packet/update counts)
and loads it into Postgres for the Data Dashboard's `/stats` page.

Related docs:
- [Trading & Market-Making Primer](../trading-primer.md) — plain-English
  definitions for `BBO`, `bps`, `spread`, `notional`, and `taker` (aggressor)
  trades.
- [Deployment](deployment.md) — configuring and deploying services on prod and
  research hosts.
- [Dashboard](dashboard.md) — Data Dashboard setup (`DATABASE_URL`,
  `MARKET_STATS_TABLE`).

## Contents

- [How It Fits Together](#how-it-fits-together)
- [Entry Points](#entry-points)
- [Deployment](#deployment)
  - [Where to run it (research host, one colo)](#where-to-run-it-research-host-one-colo)
  - [Services config](#services-config)
  - [Instrument selection and colo](#instrument-selection-and-colo)
  - [Reruns and failures](#reruns-and-failures)
- [Ad-hoc CLI Usage](#ad-hoc-cli-usage)
  - [Local Usage](#local-usage)
  - [Remote Usage](#remote-usage)
  - [Database Load](#database-load)
- [What It Measures](#what-it-measures)
- [How It Works](#how-it-works)
- [Dashboard](#dashboard)
- [Troubleshooting](#troubleshooting)
- [Known Data Gaps](#known-data-gaps)

## How It Fits Together

```mermaid
flowchart LR
    Seg["Avro segments (local or object storage)"] --> Stats["hourly_market_stats.py (signal_sampling)"]
    Stats --> CSV["Daily CSV"]
    CSV --> DB["hourly_market_stats_db.py -> Postgres"]
    DB --> UI["Data Dashboard (/stats)"]
```

Key rules:
- **Run on a research host, not a trading host:** a day's replays use most CPUs
  for ~1 hour and up to 17 GB RAM.
- **Run for one colo only:** the `hourly_market_stats` table has no `colo`
  column, so two colos running the job would overwrite each other's rows.
- **Daily timer covers yesterday's UTC date:** rerunning any date is safe (rows
  upsert by `(instrument, date, hour)`). Discovery does not backfill older
  dates automatically.
- **Partial failures don't block the day:** a failing instrument-hour, or an
  instrument whose download fails, is skipped and logged to the journal;
  remaining rows still upload, and the service exits nonzero to flag the
  incomplete day.
- **Keep `signal_sampling_binary` at `target/release/signal_sampling`** so the
  job always uses the current deploy's replay fixes.

## Entry Points

| Entry point | Purpose |
| --- | --- |
| `scripts/market_data/hourly_market_stats.py` | Compute hourly stats CSV from segments (local or remote). |
| `scripts/market_data/hourly_market_stats_db.py` | Upsert a generated CSV into Postgres / Neon. |
| `market_stats_job` in `production-services.json` | Configures the generated `monte-hourly-market-stats.{service,timer}`. |
| `data-dashboard/stats.html` | Data Dashboard `/stats` view backed by `hourly_market_stats`. |

## Deployment

### Where to run it (research host, one colo)

1. **Disable on the recording/trading host:** set `"market_stats_job": false`
   in `production-host.json` and deploy with `hosts.py --execute` (this stops
   and removes the timer, unit, and script there).
2. **Enable on one research host:** set `"market_stats_job": true` in
   `research-host.json` and deploy with `hosts.py --execute` (see
   [Research Host](deployment.md#research-host)).
   - Because a research host has `"install_services": false`, the job
     automatically fetches each day's segments from object storage (`rclone`),
     waiting up to 2 hours (checking the segment index every 5 minutes) until
     none of the date's segments are `closed_local`, `upload_pending`, or
     `uploading`.
   - Segments are fetched into a temporary scratch directory under
     `output_root` and deleted on exit so ~10 GB days never accumulate.
   - `hosts.py` installs `/etc/monte/monte.env` from
     `monte-market-stats.env.example` if missing. Fill in
     `MARKET_DATA_SEGMENTS_DATABASE_URL` and `MARKET_STATS_DATABASE_URL` (the
     job aborts before fetching if either is empty).

### Services config

Configure `market_stats_job` in `production-services.json`, then deploy (see
[Services config](deployment.md#services-config)):

```json
{
  "market_stats_job": {
    "enabled": true,
    "output_root": "/data/hourly-market-stats",
    "on_calendar": "*-*-* 01:15:00 UTC",
    "sample_interval_ms": 60000,
    "output_format": "csv",
    "signal_sampling_binary": "target/release/signal_sampling",
    "database_upload": true,
    "database_url_env": "MARKET_STATS_DATABASE_URL",
    "database_table": "hourly_market_stats",
    "psql_bin": "psql"
  }
}
```

### Instrument selection and colo

- **Instruments:** omit `market_stats_job.instruments` (or set `[]`) to compute
  every instrument cataloged for the date. Set an explicit list only to restrict
  the job. *(On an existing host, removing an allowlist requires regenerating
  and redeploying the unit.)*
- **Local vs. fetched discovery:** without `fetch` and without an allowlist, the
  job exports that date's manifests into `market_stats_job.catalog_root`
  (default `/data/monte-stats-catalog`), including `closed_local` and
  `upload_pending` segments via `MARKET_DATA_SEGMENTS_DATABASE_URL` (falling
  back to the shared catalog if unset).
- **Colo:** `market_stats_job.colo` defaults to the host's `colo`. Without
  `fetch`, it can read only local files for the host's colo; with `fetch`, it
  can read any single colo from object storage.

### Reruns and failures

- `monte-hourly-market-stats.timer` runs yesterday's UTC date by default.
- The service runs with `--keep-going`: failed instrument-hours are skipped and
  logged with `signal_sampling`'s stderr; the rest upload, then the unit exits
  nonzero so the incomplete day is visible.
- **Rerun or backfill a specific UTC date** *(on the host running the timer)*:

  ```sh
  sudo systemctl set-environment MONTE_STATS_DATE=2026-10-15
  sudo systemctl start monte-hourly-market-stats.service
  sudo systemctl unset-environment MONTE_STATS_DATE
  ```

- Keep `signal_sampling_binary` at `target/release/signal_sampling`; older
  pinned binaries miss replay fixes (e.g. per-hour memory bounds from #50 and
  Crystal replay from #66).

## Ad-hoc CLI Usage

### Local Usage

Compute one UTC date for specific instruments on a host with local market data:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-11-10 \
  --instrument KURU2.MONUSDC \
  --instrument BINANCE.MONUSDTP \
  --colo fal \
  --market-data-root /data/market_data/fal \
  --format csv \
  --output /tmp/hourly-market-stats-2026-11-10.csv
```

Omit `--instrument` to select every instrument with a catalog manifest for that
UTC date under `--catalog-root`. To prefetch from object storage first:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-11-10 \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --fetch \
  --refresh-manifest \
  --format csv \
  --output /tmp/hourly-market-stats-2026-11-10.csv
```

### Remote Usage

Run over SSH from a control host against a host that already has market data on
disk:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-11-10 \
  --instrument KURU2.MONUSDC \
  --colo fal \
  --remote-host hetzner \
  --remote-repo-path /srv/monte \
  --remote-market-data-root /data/market_data/fal \
  --remote-catalog-root /data/monte-catalog/fal \
  --remote-signal-sampling-binary target/release/signal_sampling \
  --format csv \
  --output /tmp/hourly-market-stats-2026-11-10.csv
```

### Database Load

Upsert a generated CSV into Postgres / Neon:

```sh
MARKET_STATS_DATABASE_URL=postgresql://... \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv /tmp/hourly-market-stats-2026-11-10.csv \
  --table-name hourly_market_stats
```

- Creates the table if missing (including `$25k` and `$50k` spread columns) and
  upserts by `(instrument, date, hour)`.
- Passes the DB URL to `psql` via environment, never argv.
- Add `--replace-table` only for an intentional schema reset.

## What It Measures

For each instrument and hour of the requested UTC date:

| Column | Meaning |
| --- | --- |
| `trade_count` | Number of trades in the hour. |
| `base_volume` | Sum of trade quantities. |
| `notional` | Sum of `trade_quantity * trade_price` (volume in quote currency, usually USD, making different assets directly comparable). |
| `buy_notional`, `sell_notional` | Notional from buy-side and sell-side aggressor trades (classified by the taker side that crossed the spread to initiate the trade). |
| `avg_bbo_spread_bps` | Average BBO spread in bps (top-of-book ask minus bid in basis points of midpoint, `1 bps = 0.01%`), sampled on a `TimeClock`. |
| `spread_bps_100` … `spread_bps_100000` | Average fixed-notional depth spread in bps (`100`, `1000`, `10000`, `25000`, `50000`, `100000` quote notional — the effective bid-ask spread when walking enough book depth to buy or sell `$N`). |
| `start_price` | First sampled BBO midpoint in the hour. |
| `min_trade_price`, `max_trade_price` | Trade price range in the hour. |
| `packet_count`, `update_count` | Market-data packet and update counts in the hour. |

CSV column order:

```text
instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count
```

**Trade filtering:**
- Every trade emitted by the normalizer counts (including zero-quantity trades,
  which add to `trade_count` and price range but not volume/notional).
- Trades missing price or size are dropped by the normalizer on all level venues
  (`level_events::is_print`), excluding Binance USD-M `X: NA` trades and
  Lighter zero-price deleveraging records. *(Hours computed before 2026-10-26
  predate this filter.)*

## How It Works

For each instrument and UTC hour, `hourly_market_stats.py` runs one
`signal_sampling` job with an `EndSampler` emitting a single row of `Aggregate`
Signals:

| Column | `Aggregate` |
| --- | --- |
| `trade_count`, `base_volume`, `notional`, `buy_notional`, `sell_notional` | `sum` of `TradePacketAccumulatorImpulse` fields |
| `min_trade_price`, `max_trade_price` | `min` / `max` of packet `min_price` / `max_price` |
| `avg_bbo_spread_bps`, `spread_bps_<notional>` | `mean` of BBO spread and `PriceForNotional` spreads on a 60s `TimeClock` (`--sample-interval-ms`) |
| `start_price` | `first` BBO midpoint on that clock |
| `packet_count`, `update_count` | `delta` of `MarketDataCounter` `packets` and `updates` |

- Replay starts 15 minutes before the hour (`--warmup-seconds`) to seed the
  book; `Aggregate`s count only from the hour's start.
- Runs 4 hours in parallel (`--jobs`), deleting each temporary single-row output
  after reading it.
- Depth spreads require enough displayed notional on both sides; invalid samples
  are excluded, and an hour with no valid samples is `NULL`.
- With `--fetch`, the job fetches the full day's segments (including pre-midnight
  warmup) once. A market's first day has no warmup to fetch; the job logs
  that and continues.

## Dashboard

The Data Dashboard queries `hourly_market_stats` through `/api/hourly-stats` and
renders it at `/stats`. See [Dashboard](dashboard.md) for configuration.

## Troubleshooting

| Symptom | Likely cause & fix |
| --- | --- |
| No instruments found | Pass `--instrument` explicitly or ensure catalog manifests exist under `--catalog-root`. |
| `signal_sampling` cannot find data | Pass `--fetch --refresh-manifest` or run on a host with local segments. |
| Fetching job gave up waiting for uploads | Journal reports how many segments remain un-uploaded. Check `monte-catalog-upload.service` on the recording host, then rerun the date. |
| Service exited nonzero | Search journal for `hourly-market-stats: skipped`; each line names the instrument, the hour or `fetch`, and the error/file. |
| Journal says `no manifest for ...` | Expected on a market's first day. If every market logs it, the previous day's manifests never reached object storage: check `monte-manifest-export.service` on the recording host, export that date, then rerun. |
| Database upload failed | Rerun `hourly_market_stats_db.py upsert` against the CSV already written in `output_root`. |
| Dashboard `/stats` is empty | Confirm `hourly_market_stats` exists in Postgres and has rows for the selected date/instrument. |

## Known Data Gaps

- **Pre-per-hour-replay rows:** hours computed before the job switched from
  single-pass daily replay to per-hour replay differ slightly when recomputed:
  - `trade_count` now includes trades smaller than 6 decimal places (e.g. 459
    `COINBASE.ETHUSD` trades in 2026-11-21 hour 14).
  - Hour `0` gains the `00:00` sample (previously started at `00:01`).
  - Spreads can shift by up to `0.01` bps (previously pre-rounded per sample).
- **`PERPL.MONAUSDP` on `2026-06-20`** starts at `00:01` UTC because its
  midnight book snapshot required history before the archive began.
- Other partial archive days retain available samples; quiet days can have valid
  book samples with zero packets or trades.
- Artifacts from the `2026-09-20` full rebuild live on Hetzner under
  `/data/hourly-market-stats/depth-20260920/` (later parser and quantity-unit
  changes mean those numbers need regenerating).
