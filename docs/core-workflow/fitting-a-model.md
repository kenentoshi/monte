# Fitting A Model

Model fitting turns a sampled feature/target table into a
runtime **valuation Signal** — a fair-value formula that predicts future price
moves from current order-book Signals and runs identically in simulation and
live trading. For runnable end-to-end examples, see
`examples/local_quickstart.py` (stdlib-only) and `examples/build_strategy.ipynb`
(notebook workflow).

Key rules:

- **Fit on values from the same Signal graph that will run live.** The final
  valuation must be ordinary Signals, such as `LinearCombination`,
  `Expression`, `Cond`, and book and trade source Signals; research code only
  chooses columns and fits coefficients.
- **Lookaheads are labels, never inputs.** They must never appear in the
  valuation an Actor uses.
- **Sampling picks which rows you fit on, not when the model runs:** the
  valuation evaluates on every packet where its inputs change.
- **Put recurring invalidity in the Signal graph, not in pandas.** A spread
  filter or invalid reference makes simulation and live trading pause in the
  same regime; dropping rows only hides it.
- **Linear regression is a good starting point** (and converts directly to
  `LinearCombination`), though you may also want to try other models such as
  Lasso, Ridge, or decision trees.
- **Select on out-of-sample simulation as well as fit quality,** against
  simple baselines such as the current midpoint.

Trading concepts: [Trading & Market-Making Primer](../trading-primer.md).
Evaluation standards:
[Signal Research Best Practices](signal-research-best-practices.md).
Producing the sample table: [Signal Sampling](signal-sampling.md). Choosing
Signals: [Signal Library](../signals/README.md). Using the valuation:
[Build A Strategy](build-a-strategy.md).

## Contents

- [Workflow](#workflow)
- [Choose Inputs](#choose-inputs)
- [Build Candidate Signals](#build-candidate-signals)
- [Build A Matrix](#build-a-matrix)
- [Define Targets](#define-targets)
- [Clean And Validate Rows](#clean-and-validate-rows)
- [Fit And Select](#fit-and-select)
- [Convert Back To Signals](#convert-back-to-signals)
- [Analyze Valuation Quality](#analyze-valuation-quality)
- [Simulate Before Promotion](#simulate-before-promotion)
- [Checklist](#checklist)
- [Related Docs](#related-docs)

## Workflow

1. Choose the traded instrument and any reference instruments.
2. Build candidate signals with `monte.fit_signals` or
   `monte.signals`.
3. Build a feature matrix with signal sampling.
4. Build future-price targets from lookahead columns.
5. Fit and validate the model.
6. Convert the selected fit back into a runtime signal.
7. Save the valuation artifact and run out-of-sample simulations.

## Choose Inputs

Define the prediction problem:

- traded instrument, for example `KURU2.MONUSDC`.
- optionally, one or more reference instruments, for example `COINBASE.MONUSD`
  or `BINANCE.MONUSDTP`.
- sampling event: book update, trade, clock, or end-of-packet signal move.
- target horizon: fixed time, trade count, volume, BBO move count, or another
  signal threshold.

Choose features that are well-defined in the market regimes the strategy
trades — whether price-like (midpoints, depth prices, trade EMAs) or
dimensionless (book imbalance, trade flow, spread, volatility, or regime
indicators). If a reference book is sometimes empty or extremely wide, encode
that as signal validity rather than cleaning it away in pandas.

## Build Candidate Signals

Use `monte.fit_signals` when a standard recipe exists. A `FitSignal`
wraps a concrete signal graph plus fitting metadata, most importantly whether
the feature is price-centered; price-centered features are converted to
deltas (or bps offsets) against the fit instrument's midpoint before
regression. Raw asset prices are non-stationary and ~0.999 correlated across
venues — regressing on them directly yields spurious R² — whereas midpoint
deltas are stationary and isolate the genuine cross-venue or depth dislocation
that predicts short-horizon moves.

| Recipe | Feature |
| --- | --- |
| `SpreadFilteredMidpointFitSignal` | Midpoint, invalid when the relative spread is wider than a threshold (avoids fitting or trading on noisy midpoints when the book is wide or thin). |
| `PriceForNotionalFitSignal` | Size-aware book price for a fixed quote notional (stays comparable in dollar depth across price moves and assets). |
| `PriceForSizeFitSignal` | Size-aware book price for a fixed base quantity (matches fixed base order sizes). |
| `PriceForRestingQuantityFitSignal` | Price implied by resting quantity across the top book levels, with a required maximum depth in bps. |
| `StaticRatioRelativePriceFitSignal` | Reference price adjusted by a fixed traded/reference ratio (removes persistent cross-venue basis or quote-currency offsets such as USD vs. USDC). |
| `AutoRatioRelativePriceFitSignal` | Reference price adjusted by an observed ratio (tracks slowly drifting cross-venue basis automatically). |
| `EventWeightedEMATradePriceFitSignal` | Trade-price EMA clocked by trades (adapts faster during activity bursts without decaying away during quiet periods). |
| `VolumeClockedEMATradePriceFitSignal` | Trade-price EMA whose decay advances with observed volume (weights large trades more heavily and pauses decay when trading is quiet). |
| `MicropriceFitSignal` | `Microprice`: midpoint weighted toward the best-level side with less resting quantity. Excludes our own orders unless `exclude_own_orders=False`, since the recorded books a fit samples never show them. |
| `TopOfBookImbalanceFitSignal` | Best-level bid/ask quantity imbalance in `[-1, 1]`. Zero-centered. |
| `TradeFlowImbalanceFitSignal` | Quantity-weighted net trade side over recent volume, in `[-1, 1]`. Zero-centered. |

When no recipe fits, compose lower-level signals directly: see
[Signal Library](../signals/README.md) (and [Fit Signals](../signals/fit-signals.md)
for the full list of recipes).

## Build A Matrix

A typical fit sample table contains:

- candidate feature signals.
- a baseline current price for the fit instrument, usually a spread-filtered
  midpoint.
- lookaheads of that baseline at the horizons being tested.
- context columns for inspecting bad rows, such as best bid/ask and trade
  impulses.

Sampling controls which rows enter the matrix, not when the model runs: the
converted valuation evaluates on every packet where its inputs change. Choose
samplers that emphasize moments where the label is informative: trades, BBO
changes, a useful clock cadence, or end-of-packet signal moves.

`SignalSamplingSpec` infers feed instruments from the signals, samplers, and
lookaheads:

```python
from monte.signal_sampling import (
    ClockSampler,
    SignalSamplingSpec,
    TimeLookahead,
)
from monte.fit_signals import SpreadFilteredMidpointFitSignal

fit_instrument = "KURU2.MONUSDC"
baseline = SpreadFilteredMidpointFitSignal(fit_instrument).get_signal()
features = [
    # FitSignal.get_signal() outputs or ordinary Signal objects.
]

spec = SignalSamplingSpec(
    signals=[baseline, *features],
    output_signals=[baseline, *features],
    samplers=[ClockSampler(500)],
    lookaheads=[
        TimeLookahead(baseline, 1.0),
        TimeLookahead(baseline, 5.0),
        TimeLookahead(baseline, 30.0),
    ],
    init_ts="2026-11-10T00:00:00Z",
    start_ts="2026-11-10T00:05:00Z",
    end_ts="2026-11-11T00:00:00Z",
    output_path="target/samples/fit_samples",
    output_format="npy",
)
```

`output_format="npy"` writes [NumPy arrays](signal-sampling.md#npy-output)
into the `output_path` directory. A fit reads one large numeric table, which
loads far faster this way than from a CSV. Run the spec, then load it:

```python
from monte.fitting import read_sample_table
from monte.signal_sampling import SignalSampling, load_npy_samples

SignalSampling.run(spec, env={"MARKET_DATA_ROOT": "/data/market_data/fal"})
df = read_sample_table(spec.output_path)        # a pandas DataFrame
samples = load_npy_samples(spec.output_path)    # or the arrays themselves
```

With `samples.values` as the matrix, `samples.columns` names its columns. For
a CSV, use `read_sample_table` too, because pandas' default parser can drop
digits.

Set `init_ts` before `start_ts` when signals need warmup; EMA, Hold,
relative-price, and clocked signals can otherwise start the run invalid or
underinitialized.

## Define Targets

A common target is the future price change from a current baseline, taken from
lookahead columns — for example, future midpoint, microprice, or a reference
venue's price:

```text
target = future_fit_midpoint - current_fit_midpoint
target_bps = 10000 * (future_fit_midpoint - current_fit_midpoint)
             / current_fit_midpoint
```

Avoid subtracting current `Microprice(t)` from future `Microprice(t + h)` when
evaluating book or BBO flow features — `Microprice(t)` shifts immediately on
top-of-book size changes, introducing mechanical mean-reversion; measure
forward `Microprice(t + h)` against current `Midpoint(t)` instead (see
[Signal Research Best Practices](signal-research-best-practices.md#5-choose-an-uncontaminated-target-baseline)).

Keep the live signal graph causal: lookaheads are fitting labels and must never
appear in the valuation an actor uses.

## Clean And Validate Rows

Check for:

- missing feature values.
- missing lookahead targets near the end of the sampling range.
- invalid or stale reference books.
- rows from market regimes the strategy should not trade.
- duplicate or overly dense sampling around one market event.

Dropping rows is fine for research, but recurring invalidity belongs in the
signal graph, so simulation and live trading pause or avoid trading in the same
regime. Example: `Cond(spread_ok, midpoint, Invalid())` for a spread-filtered
fair value.

## Fit And Select

- Use **strict chronological train/test splits with an embargo gap** at least
  as long as your longest lookahead horizon — never random-shuffle rows, or
  overlapping lookaheads leak future returns across splits (see
  [Signal Research Best Practices](signal-research-best-practices.md#3-use-strict-chronological-traintest-splits-with-an-embargo)).
- Linear regression is a good baseline (and converts directly to
  `LinearCombination`), though you may also want to try other models such as
  Lasso, Ridge, decision trees, or nonlinear/regime-switching rules depending on
  the features and target.
- Validate out of sample against simple baselines:
  - current fit-instrument midpoint.
  - single-reference midpoint or fixed-notional price.
  - prior fitted valuation.
  - a no-trade simulation over the same period.
- Select on both statistical quality and simulated behavior. A better target
  fit is useless if it trades only in invalid market states or destabilizes
  inventory.

## Convert Back To Signals

- For linear fits, the valuation is usually a `LinearCombination` over the
  feature signals; `monte.fitting.fitted_delta_signal` turns fitted
  price-change weights into a flattened delta signal that scripts add to a
  baseline price signal.
- For XGBoost (`gbtree` or `dart`) models, `monte.fitting.xgboost_to_signal`
  converts a fitted booster or exported JSON directly into a
  [`TreeEnsemble`](../signals/tree-ensemble.md) Signal referencing the upstream
  feature Signals (pruning unused features automatically).
- For other nonlinear or regime-switching rules, express the logic with
  `Expression` and `Cond`, or write a custom Rust Signal if the model needs
  custom state or logic.
- Save with `monte.fitting.save_signal`, with metadata recording:
  - fit window.
  - feature sample table path or job id.
  - selected target horizon.
  - row count after cleaning.
  - selected coefficients or feature summary.
  - instruments and market-data root used to produce the sample table.

## Analyze Valuation Quality

Analyze the valuation over replayed market data, not only the cleaned training
rows:

- inspect outliers and the packets or market states that produced them.
- measure the share of replay time or sampled rows where it is invalid.
- where possible, break invalidity down by dependency to find the source signal.

Recurring outliers or invalid periods usually expose signal-design quirks:
depth fallbacks, spread filters, stale references, missing book levels, or
clocked signals holding old values. Understand them before relying on the
valuation in simulation or live trading.

## Simulate Before Promotion

1. Plug the valuation into a `Strategy` or strategy JSON.
2. Run out-of-sample strategy simulations, asking for the CSVs you will read.
3. Inspect `actions.csv`, `responses.csv`, `fills.csv`, `states.csv`, and
   `summary.json` (also `SimulationResult.summary`).
4. Compare PnL, closed USD (realized cash flow in quote currency from fills,
   before marking open inventory), ending inventory, fill counts, and max
   position.
5. Open interesting fills in Signal Viewer and confirm the valuation looked
   sensible at the packet that caused the action.

If the valuation is often invalid, confirm that the pause/resume behavior of
the strategy's `pnl_mark_signal` (used to mark open inventory for PnL and
drawdown checks; invalidity pauses the whole strategy) and each Actor's
`valuation` (used to price its orders; invalidity pulls only that Actor's
resting orders) is intentional. The default PnL mark resume delay is in
[Strategies](../concepts/strategies/README.md).

## Checklist

Before treating a fit as usable:

- the signal sampling spec can be regenerated from code.
- output signals are the same signals the strategy uses.
- train/test splits are strictly chronological with an embargo gap ≥ the
  longest lookahead horizon (no random shuffling).
- feature invalidity is understood and documented.
- valuation outliers and invalid-time percentage have been reviewed.
- the selected target horizon has enough fulfilled lookaheads.
- the fitted signal artifact has metadata.
- the strategy simulation is out of sample relative to the fit window.
- fixture or research outputs make the result easy to reproduce.

## Related Docs

- [Trading & Market-Making Primer](../trading-primer.md)
- [Signal Research Best Practices](signal-research-best-practices.md)
- [Quant Workflow](../quant-workflow.md)
- [Signal Sampling](signal-sampling.md)
- [Signal Library](../signals/README.md) and [Fit Signals](../signals/fit-signals.md)
- [Build A Strategy](build-a-strategy.md)
- [Config Schema](../reference/config-schema.md)
