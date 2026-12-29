# Deterministic Simulation Testing

Your service sends a request. The remote system acts on it, but your service
crashes before it gets a response. When it restarts, how does it know what
happened?

In Monte, the service is a trading bot and the remote system is a **venue**
(an exchange). The bot sends an **order**, a request to buy or sell. If the
bot retries blindly, it can buy twice. If it forgets an order, the venue
can still execute it hours after the bot stops.

**Deterministic simulation testing (DST)** lets Monte contributors put the
live bot through failures like this and reproduce the sequence while debugging.
Use it when changing startup, shutdown, order handling, or how the bot reacts
to missing data and operator commands. You can configure and evaluate
strategies without running DST.

## Why control the clock?

An integration test against a running exchange can check whether the exchange
accepts an order. It's much harder to make the bot crash between execution
and notification on every test run. Adding a breakpoint can change the timing
enough to hide the bug.

DST puts both sides on a simulated clock. A **plan** specifies the failure
schedule and the rules for generating events. A **seed** is the number that
drives the random choices, including price changes and message delays. With
the same code and plan, you can stop in the debugger for a minute without
giving the venue a minute to process requests.

## What runs for real

The harness calls `drive_live`, the loop used by the
[live strategy process](prod-strategy-architecture.md). It runs the real
Engine and a strategy that estimates a price (the Midpoint Signal) and
places buy and sell orders around it (the Quoter).

```mermaid
flowchart TD
    Market[Simulated market] -->|Prices and trades| Feed[Simulated data feed]
    Market -->|Prices and trades| Venue[Simulated venue]
    Feed -->|Delayed or missing updates| Bot[Real live loop and strategy]
    Operator[Simulated operator] -->|Commands| Bot
    Bot -->|Orders and cancellations| Venue
    Venue -->|Delayed reports| Bot
    Bot -->|Strategy state| Check[End-of-run checks]
    Venue -->|Account state| Check
```

The venue sees market events even when the bot misses an update. It keeps
its own account state, applies each request after a delay, and reports the
outcome after a separate delay. This gives the test an independent record
of what happened.

When the loop waits, the clock advances to the next message or timeout.
A simulated crash interrupts the loop without running shutdown. The harness
can then start a fresh runtime on the same thread. No exchange credentials,
network services, or real orders are involved.

## Walk through a crash and restart

The checked-in `crash-restart.json` plan kills the bot twice. Here's what
makes the second crash interesting.

1. **At 36.2 seconds the bot crashes.** It has sold more units than it
   bought, so its **position** (net quantity bought minus sold) is negative.
   It also has a **resting order**, an order the venue could still execute.
2. **For six seconds the bot is down.** The venue keeps the order and can
   still receive requests the old process sent. If the venue executes all
   or part of an order, that execution is a **fill**. A fill changes the
   account position even if the bot never receives the report.
3. **The next process attempts startup.** A pending request could arrive
   after cleanup and create a new order. The harness refuses startup while
   any requests are pending. Once they settle, it cancels remaining orders
   and reads the account position. Cancelling an order cannot undo a fill.
4. **The new strategy starts in `Stopped` mode** with the position it just
   read. The simulated operator resumes trading three seconds later.

The harness models the pending-request check and position read in
`world.rs::start_up`. It calls the same `cancel_resting_at_startup` routine
as live trading, with the simulated venue handling its requests. If you
change how a live venue adapter queries the account or sends cancellations,
test that adapter separately.

## What a passing run tells you

At the end of each run the harness checks two things.

- **Does the strategy know what it owns?** Its position must agree with the
  venue's position after accounting for fill reports still in transit to the
  last process, within floating-point tolerance. If the venue holds 7 units
  and the bot has yet to hear about a purchase of 2, the expected strategy
  position is 5. In that case the summary prints `position=5` (what the bot
  should know), while the `run ends after` line prints `venue position 7`
  (what the account actually holds).
- **Can an old order still trade?** The venue must have zero resting orders
  after final shutdown. The account can still hold those 7 units.

With `CHECK_DETERMINISM=1`, the harness runs the plan twice on the same
revision and compares timestamped event records line by line. It excludes
wall-clock timings.
A difference means the same inputs produced different recorded behavior,
even if both runs ended with the same position.

**A repeatable bug can pass.** Suppose a retry buys twice. If both sides
record both purchases and no orders remain, all three checks can pass.
When changing retry logic, add a focused assertion that the original request
and retry together bought only the intended quantity. The state checks also
miss temporary errors that resolve before shutdown.

## How DST differs from strategy simulation

Both paths exercise the Engine, Signals, Actors, and order management.

| If you want to know… | Use | Inspect |
| --- | --- | --- |
| Would a change to Monte leave orders behind after a disconnect? | DST (`simulation_test`) with generated events and a generic simulated venue | The event record and final state checks |
| How would a strategy have traded on recorded market data? | [Strategy simulation](../concepts/execution-and-simulator-semantics.md) (`strategy_simulation`) with archived data and the exchange simulator | Orders, fills, and profit or loss |

DST uses simplified rules for executing orders. It doesn't test a specific
exchange's network protocol or estimate strategy profitability.

## Test a change locally

Choose a plan in `crates/runtime/src/bot/simulation_test/scenarios/` that
exercises the code you're changing.

| Change | Plan | What to look for |
| --- | --- | --- |
| Normal order handling | `quiet.json` | Trading and shutdown without injected faults |
| Startup or recovery | `crash-restart.json` | Orders and positions surviving a crash |
| Market data handling | `feed-faults.json` | Missing or delayed updates and a disconnect |
| Order submission or replacement | `venue-faults.json` | Slow requests, delayed reports, and rejections |
| Operator commands | `operator-controls.json` | Mode changes and responses to invalid commands |

For example, if you're changing startup cancellation, run this from the
repository root before and after your change.

```sh
PLAN="$PWD/crates/runtime/src/bot/simulation_test/scenarios/crash-restart.json" \
  SIM_LOG=1 CHECK_DETERMINISM=1 \
  cargo test -p monte-runtime --lib simulation_test -- --ignored --nocapture
```

Look for `test result: ok` and verify that one test ran. Then **compare the
two traces yourself**. The repeatability check only compares runs within
one invocation. For the second `crashed: killed by the plan` event, follow
the next process through these steps.

1. At `starting up`, check the counts of resting orders and pending requests.
   If startup is refused, follow the next attempt.
2. If orders remain to cancel, look for `startup_cancel` and the order IDs.
3. Check `starts at position` against the account position, accounting for
   any fills during cleanup. Verify that `runs: mode Stopped` follows.

If no order survived to this restart, it didn't exercise startup cancellation.
Check what happened to the order before drawing conclusions about your edit.

Plain `cargo test` skips this ignored test. CI explicitly runs every checked-in
scenario and seeds 1 through 20 with the repeatability check enabled.

To try more combinations of timing and faults, sweep seeds 1 through 1000.
The upper bound is exclusive. Each seed runs on one thread, with up to four
runs at once. The optimized `dst` profile keeps debug assertions and integer
overflow checks enabled.

```sh
SEEDS=1..1001 THREADS=4 \
  cargo test --profile dst -p monte-runtime --lib simulation_test -- --ignored --nocapture
```

## Debug a failure

Suppose a sweep reports `1 orders rest after shutdown` for seed `0x2a`.
Here's how to investigate this hypothetical failure.

1. **Reproduce it on the same revision.** Substitute the failing seed from
   the sweep summary. For a hand-written scenario, rerun the original
   `PLAN` command instead. Its seed alone won't recreate the scenario.

   ```sh
   SEED=0x2a SIM_LOG=1 CHECK_DETERMINISM=1 \
     cargo test --profile dst -p monte-runtime --lib simulation_test -- --ignored --nocapture
   ```

2. **Reconstruct the outstanding quantity.** Confirm the resting count at
   `run ends after`, then trace orders from `submit` onward. An ID like
   `1:4` means process 1, order 4. New processes reuse order numbers.
   If the venue accepted 10 units and a `fill` executed 3, 7 remain.
   A `cancel_accepted` clears the remaining 7. An order marked `expired`
   never rested at the venue.

   Watch for `replace 1:4 with 1:5`. A `replace_rejected` leaves the old
   order active. If you see `submit 1:5`, the venue has retired `1:4`
   without logging `cancel_accepted`. Follow the new ID to see whether the
   venue accepted it.
3. **Find where cleanup failed.** If the trace contains `crashed: killed by
   the plan`, check the next startup for the surviving order's
   `startup_cancel`. Otherwise, inspect final shutdown directly. Did the
   venue receive a `cancel` for the active ID? Did it accept the cancellation
   before the run ended?
4. **Isolate the cause.** Copy the JSON plan printed by `SIM_LOG=1` into a
   file. Remove one fault at a time and rerun with `PLAN` set to the file's
   absolute path. Keep the seed in the JSON. Once you've fixed the bug,
   rerun the original case and the sweep.

Set exactly one of `PLAN`, `SEED`, or `SEEDS` per invocation. If the failure
is `nondeterministic`, start with the first differing record line printed
by the test. Later differences may all follow from that event.

The harness lives in `crates/runtime/src/bot/simulation_test/`. See
`plan.rs` for inputs, `world.rs` for restarts, `feed.rs` for message delivery,
`venue.rs` for order handling, and `check` in `mod.rs` for the assertions.
