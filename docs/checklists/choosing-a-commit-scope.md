# Choosing a commit scope

Commit and PR titles follow Conventional Commits: `type(scope): summary`. The
type says what kind of change it is; the scope says which part of Monte
changed. Someone skimming the history should be able to tell from the scope
whether a change affects them.

For example, `sync.py` uploads recorded files to object storage. A fix to how it
tracks finished uploads could be titled:

| Title | Verdict |
| --- | --- |
| `fix(market-data): upload a segment replaced during its own upload` | Too broad: this scope also covers prices, venue parsers, and recorders |
| `fix(sync): …` | Too narrow: names a file, which few readers know |
| `fix(segments): …` | Right: names the part that changed, using a [glossary](../glossary.md) term |

## Choose the scope

1. **Name the part whose behavior changed**, not the directory or file you
   edited. A fix to one venue's order handling is `fix(okx)`, even if the code
   is in a shared crate.
2. **Use the narrowest scope in the table below that covers the whole change.**
   For one venue, use the name of its page in `docs/venues/`, such as `okx` or
   `kuru2`. For several venues, use `venues` or `market-data`.
3. **List two scopes only when the change is really about both**, most
   important first: `fix(strategy,post-trade): …`. Don't add a space after the
   comma: the PR title check rejects it. If you need three, use a broader scope
   or split the PR.
4. **Leave the scope out** only if nothing fits and the change won't appear in
   the release notes, as in `test: …`. The PR title check requires a scope on
   `feat`, `fix`, and `perf`.

Some scopes are easy to confuse. The code's location often points to the wrong
one:

| The change affects | Use | Not |
| --- | --- | --- |
| Only simulation, including code in `crates/runtime` | `simulator` | `runtime` |
| Only one or two venues, including code shared by all of them | Their names, such as `bybit,bitget` | `runtime`, `live` |
| Only how recorded data is read back, even for one venue | `replay` | The venue's name |
| Only recorders | `recorder` | `live` |

Write scopes in lowercase with hyphens: `market-data`, not `market_data`.

## Common scopes

The type decides whether a change is listed in the
[release notes](../operations/deployment.md#releases): only `feat`, `fix`,
`perf`, and `revert` are, plus any breaking change (`!`). The first scope
decides its topic, the heading it appears under. So `docs(agents): …` is not listed, but `fix(release): …` is
listed under Other.

`scripts/release/topics.cjs` lists every scope and its topic. The release notes
and the PR title check both read it. This table repeats the common ones, and a
test checks that the two agree.

| Topic | Scope | Use it for |
| --- | --- | --- |
| Strategy & Runtime | `strategy` | Strategy configuration and behavior |
| | `actors`, `quoter` | Actors in general, or the Quoter alone |
| | `runtime` | The live trading process, for any venue |
| | `nats` | The NATS messaging that recorders, strategies, and LiveViewer share: connections, logins, and server setup |
| | `execution` | Order tracking and requests shared by venues |
| | `risk-monitor` | The separate process that watches strategies' drawdown, their loss from peak PnL |
| | `post-trade` | Records of orders and fills, and their analysis |
| | `markouts` | How far the price moves after a fill, a measure of fill quality ([markout](../core-workflow/post-trade-analysis.md#fill-edge-vs-markouts)) |
| Signals | `signals` | Signals and their calculations |
| | `engine` | The engine that updates Signals |
| | `signal-sampling` | The tool that writes Signal values to a table |
| | `fitting` | Fitting models to sampled Signals |
| Simulator | `simulator` | Simulated fills, queues, and latency |
| | `replay` | Reading recorded data back in order |
| Venues | a venue's name | Anything specific to one venue |
| | `venues` | Order entry shared by several venues |
| | `market-data` | Prices, trades, and book data shared by several venues |
| | `recorder`, `backfill` | Recording live data, or a past time range |
| | `market-data-quality` | The [checks](../market-data-quality.md) that decide whether a recording is sound |
| | `segments` | Recorded files after they are written: the segment index, upload, and download |
| Tools | `live-viewer`, `signal-viewer`, `data-dashboard` | That tool |
| | `deployment` | Deploying and operating Monte |
| | `research-host` | Sending jobs to a [research host](../glossary.md#hosts) and running them there. If the change affects only signal sampling or only simulation, use that scope |
| Other | `release`, `changelog` | Release automation, or `docs/changelog.md` |
| | `agents` | Anything that guides coding agents: `AGENTS.md` and its guides, `skills/`, and `.claude/` |
| | `docs`, `ci`, `deps`, `tests` | The docs site, CI workflows, dependency updates, or the test suites as a whole |

Older commits use other spellings, such as `market_data`, `sim`, and
`dashboard`. They still pass the title check and sort correctly in the release
notes, but use the ones above for new work.

## Add a scope

Prefer an existing scope. Add one only when the closest match would mislead
readers and you expect more changes to the same part. Use a glossary term.

The PR title check rejects a scope that isn't listed. To add one, in the same PR:

1. Add the scope to a topic in `scripts/release/topics.cjs`. Venue names need
   no entry: they come from the pages in `docs/venues/`. So a PR that removes a
   venue's page uses `venues`.
2. Add it to the table above.
3. Run `npm ci --ignore-scripts --prefix scripts/release`, then
   `npm --prefix scripts/release test`.

## Before opening a PR

The PR title becomes the commit title on `main`, so check its scope even if
your branch's commits are right. CI checks the title's format and that every
scope is listed, but not whether the scope fits the change. When it passes, its
summary page shows where the release notes will list the PR, such as
**Venues → Bug Fixes**. If that looks wrong, change the first scope.
