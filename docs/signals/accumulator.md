# Accumulator

Keeps a running sum. At the end of each packet, a nonzero `snap_signal`
adds `input_signal` to the total. A nonzero `reset_signal` clears the total
instead.

- **Dependencies:** `input_signal`, `snap_signal`, and optionally `reset_signal`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input_signal` | `Signal` | required | Numeric Signal to add on each snap |
| `snap_signal` | `Signal` | required | Numeric Signal; nonzero triggers adding `input_signal` |
| `reset_signal` | `Signal \| None` | `None` | Optional numeric Signal; nonzero resets the sum to `0.0` |
| `invalid_as_zero` | `bool` | `True` | Treat invalid, missing, non-numeric or non-finite values as zero for all three Signals |

## Behavior And Validity

The total starts valid at `0.0`. The Accumulator checks for a reset first,
then a snap, before impulse Signals such as
[`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md) reset.
It only reads `input_signal` when a snap calls for an addition.

### Choosing a mode

- **Default** (`invalid_as_zero=True`) sums the available observations. Use it
  when you can skip a missing value and keep using the total.
- **Strict** (`invalid_as_zero=False`) requires a complete history after the
  first addition. Use it when a gap makes the total unreliable.

| Event | Default (`True`) | Strict (`False`) |
| --- | --- | --- |
| Invalid `input_signal` on a snap | Add zero | Invalidate the total |
| Invalid `snap_signal` | Skip the addition | Invalidate the total |
| Invalid `reset_signal` | Skip the reset and check for a snap | Invalidate the total |
| Sum overflows | Invalidate until reset | Invalidate until reset |

Before the first addition, a strict Accumulator can recover automatically
when the required Signals become valid. A reset starts a new sum with the
same startup behavior.

::: warning Strict mode without a reset
After the first addition, one invalid required Signal makes the total invalid
until a reset. Without a `reset_signal`, it stays invalid for the rest of the run.
:::

For example, if the same Signal supplies both input and snap, the sequence
`10`, invalid, `5` produces `10`, `10`, `15` by default. With
`invalid_as_zero=False`, it produces `10`, invalid, invalid.

## Python Usage

Sum available trade quantities across the run.

```python
from monte.signals import Accumulator, TradePacketAccumulatorImpulse

packet_qty = TradePacketAccumulatorImpulse("COINBASE.MONUSD", attr="quantity")
cumulative_qty = Accumulator(input_signal=packet_qty, snap_signal=packet_qty)
```

For a strict total that starts fresh every minute, use a
[`TimeClock`](time-clock.md) as the reset Signal. If a gap invalidates the
total, the next minute tick clears it to zero.

```python
from monte.signals import Accumulator, TimeClock, TradePacketAccumulatorImpulse

packet_qty = TradePacketAccumulatorImpulse("COINBASE.MONUSD", attr="quantity")
minute_qty = Accumulator(
    input_signal=packet_qty,
    snap_signal=packet_qty,
    reset_signal=TimeClock(interval_seconds=60),
    invalid_as_zero=False,
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`CumulativeTradeVolumeFitSignal`](fit-signals.md#cumulativetradevolumefitsignal):
  `zero_centered` recipe composing `TradePacketAccumulatorImpulse` with
  `Accumulator`.

## Related Signals

- [`Aggregate`](aggregate.md): run-wide `sum`, `delta`, `min`, `max`, `mean`,
  `first`, `last`, or `count` from an optional `start_ns` (never resets).
- [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md):
  packet-local trade totals commonly fed into `Accumulator`.
