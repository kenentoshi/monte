# EMA

Exponentially weighted moving average updated whenever an explicit `clock`
signal is valid and nonzero.

Order-book messages arrive in uneven bursts, so updating an EMA on every book
update would warp its decay speed—forgetting history quickly during noisy
bursts and freezing during quiet periods. Requiring an explicit `clock` pins
decay to wall-clock time (via [`TimeClock`](time-clock.md)) or a specific event
count, whereas [`VolumeClockedEMA`](volume-clocked-ema.md) pins decay to traded
volume.

```text
alpha = 2.0 / (max(length, 2.0) + 1.0)
ema   = alpha * input + (1.0 - alpha) * previous
```

- **Dependencies:** `input`, `clock`, `length`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input` | `Signal` | required | Numeric Signal to smooth |
| `clock` | `Signal` | required | Numeric Signal; updates occur only when `clock` is valid and nonzero |
| `length` | `Signal` | required | Numeric Signal (typically [`Constant`](constant.md)); clamped to `max(length, 2.0)` |

## Behavior And Validity

- Starts invalid until the first clocked update with valid `input` and
  `length`.
- Updates only when `clock` is valid and nonzero (for example, on each
  [`TimeClock`](time-clock.md) tick or each nonzero trade impulse).
- Uses `effective_length = max(length, 2.0)` and
  `alpha = 2.0 / (effective_length + 1.0)`.
- The first valid clocked sample initializes the EMA to `input`. Later updates
  emit `alpha * input + (1.0 - alpha) * previous`.
- Internally, the EMA tracks the residual between the sampled input and the
  mean. With a constant input, the residual shrinks by a factor of
  `1 - alpha` per sample even after the published mean rounds to the input.
  When the residual exceeds half the input magnitude, the update uses the
  weighted sum above to preserve small means after large jumps.
  [BollingerBand](bollinger-band.md) shares this calculation.

## Python Usage

```python
from monte.signals import Constant, EMA, Midpoint, TimeClock

mid_ema = EMA(
    input=Midpoint("COINBASE.MONUSD"),
    clock=TimeClock(interval_seconds=0.5),
    length=Constant(100),
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`EMA` has no standalone `FitSignal` wrapper, but it is a building block in:

- [`StaticRatioRelativePriceFitSignal`](fit-signals.md#staticratiorelativepricefitsignal)
- [`AutoRatioRelativePriceFitSignal`](fit-signals.md#autoratiorelativepricefitsignal)

## Related Signals

- [`WeightedEMA`](weighted-ema.md): EMA with per-sample weights.
- [`VolumeClockedEMA`](volume-clocked-ema.md): EMA whose decay advances by
  observed volume instead of a discrete clock.
- [`BollingerBand`](bollinger-band.md): `output="middle"` matches `EMA` on the
  same `input`, `clock`, and `length`, plus tracks exponentially weighted
  standard deviation bands.
