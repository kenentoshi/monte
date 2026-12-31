"""A simulation holds for a silent Binance equity feed at the same moments
wherever its replay starts.

Binance quotes an equity only when its price changes, so its recorder repeats
the last quote every minute for a replay that starts in between. See "Silent
feeds in simulation" in `docs/architecture/feed-validity.md`.
"""

from __future__ import annotations

import csv
import shutil
import unittest
from collections.abc import Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from monte.signals import Midpoint
from monte.strategy import (
    Quoter,
    SIMULATION_CSVS,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
)
from tests.fixtures.market_data.external.generate_synthetic import (
    SYNC_MARKER,
    _avro_bytes,
    _avro_opt_long,
    _avro_opt_string,
    _avro_string,
    _book_snapshot,
    _canonical_row,
    _write_avro_ocf,
    _zigzag,
)
from tests.simulator_latency import receive_latency

REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA = REPO_ROOT / "crates/market_data/schemas/binance_equity_market_event.avsc"
SECOND = 1_000_000_000
EQUITY = "BINANCE_EQUITY.SPY"
TRADED = "BYBIT.BTCUSDTP"
T0 = 1_798_729_200 * SECOND  # 2026-12-31T15:00:00Z, where a segment starts.
END = 400
QUOTE, CARRY_EXPIRED = 1, 5  # Of the schema's `eventType`.


def equity_row(
    sequence: int, kind: int, at: int, quoted: int | None = None, image: bool = False
) -> bytes:
    """An archived row written `at` seconds into the recording, holding the
    quote received at `quoted` seconds, if any."""
    quoted_ns = None if quoted is None else T0 + quoted * SECOND
    if quoted is None:
        book: tuple[str | None, ...] = (None,) * 4
    else:
        bid = 79_990 + quoted % 7
        book = (str(bid), str(bid + 2), "40", "280")
    return b"".join(
        [
            _zigzag(kind),
            _zigzag(sequence),
            _zigzag(T0 + at * SECOND),
            _avro_opt_long(quoted_ns),
            _avro_opt_long(quoted_ns and quoted_ns - 15_000_000),
            _avro_string("SPY"),
            bytes([image]),
            _avro_opt_long(quoted_ns if image else None),
            *map(_avro_opt_string, book),
            *[_avro_opt_string(None)] * 10,
        ]
    )


def write_equity_recording(archive: Path) -> None:
    """Quotes every second until 0:50, then only their image each minute; quotes
    again from 3:20 to 3:50, which expire at 5:00; and quotes from 5:10 to 5:20."""
    quote = [(at, QUOTE, at, False) for at in [*range(51), *range(200, 231), *range(310, 321)]]
    images = [(60, 50), (120, 50), (180, 50), (240, 230), (360, 320)]
    image = [(at, QUOTE, quoted, True) for at, quoted in images]
    rows = sorted([*quote, *image, (300, CARRY_EXPIRED, None, False)], key=lambda row: row[0])
    body = b"".join(
        equity_row(sequence, kind, at, quoted, is_image)
        for sequence, (at, kind, quoted, is_image) in enumerate(rows)
    )
    segment = archive / f"binance_equity/events/SPY/2026/12/31/{T0}_{T0 + 900 * SECOND}.avro"
    segment.parent.mkdir(parents=True)
    segment.write_bytes(
        b"Obj\x01"
        + _zigzag(2)
        + _avro_string("avro.schema")
        + _avro_bytes(SCHEMA.read_bytes())
        + _avro_string("avro.codec")
        + _avro_bytes(b"null")
        + _zigzag(0)
        + SYNC_MARKER
        + _zigzag(len(rows))
        + _avro_bytes(body)
        + SYNC_MARKER
    )


def write_traded_recording(archive: Path) -> None:
    """A book every half second, so the strategy always has one to quote on."""
    rows = [
        _canonical_row(
            T0 + half * SECOND // 2,
            "BYBIT",
            TRADED,
            "default",
            half,
            [_book_snapshot([(79_989, 1)], [(80_001, 1)])],
        )
        for half in range(END * 2 + 2)
    ]
    name = f"{T0}_{T0 + 900 * SECOND}.avro"
    _write_avro_ocf(archive / "external/bybit/btcusdtp/default/2026/12/31" / name, {}, rows)


@unittest.skipUnless(shutil.which("cargo"), "cargo is required to run the simulator")
class BinanceEquityFeedSilenceTest(unittest.TestCase):
    def test_a_feed_is_held_alike_wherever_replay_starts(self) -> None:
        # When the feed is held, in seconds into the recording: once its last
        # quote is past the limit, until the next one or until it expires.
        holds = {30.0: [(80, 200), (260, 300), (350, END)], 120.0: [(170, 200)]}
        starts_ns = {
            "just after an image": 60 * SECOND + 1,
            "between two images": 90 * SECOND,
            "past the longer limit": 175 * SECOND,
            "after an image past both limits": 180 * SECOND + 1,
        }
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / "market_data"
            write_equity_recording(archive)
            write_traded_recording(archive)
            for limit, held in holds.items():
                for case, (start, init) in enumerate(starts_ns.items()):
                    # Trading opens a second later, once both runs have a book
                    # of the traded market.
                    start_ns = T0 + init + SECOND
                    expected = [
                        (max(T0 + since * SECOND + 1, start_ns), T0 + until * SECOND)
                        for since, until in held
                    ]
                    runs = {}
                    for origin, init_ns in (("whole", T0), ("late", T0 + init)):
                        for names in (["alone"], ["first", "second"]):
                            path = root / f"{limit}-{case}-{origin}-{len(names)}"
                            found = self.run_cases(path, archive, names, limit, init_ns, start_ns)
                            for name, output in found.items():
                                runs[origin, name] = output
                    whole = runs["whole", "alone"]
                    with self.subTest(limit=limit, start=start):
                        silent = whole["summary"]["silent_feeds"][EQUITY]
                        self.assertEqual(silent["holds"], len(expected))
                        self.assertAlmostEqual(
                            silent["held_seconds"],
                            sum(until - since for since, until in expected) / 1e9,
                            places=6,
                        )
                        rows = list(csv.DictReader(whole["actions"].splitlines()))
                        times = {
                            kind: [int(row["timestamp"]) for row in rows if row["action_type"] == kind]
                            for kind in ("submit", "cancel")
                        }
                        for since, until in expected:
                            self.assertFalse(
                                [time for time in times["submit"] if since <= time < until]
                            )
                            if since > start_ns:
                                self.assertIn(since, times["cancel"])
                        self.assertTrue(
                            [time for time in times["submit"] if time >= T0 + 200 * SECOND]
                        )
                    for (origin, name), output in runs.items():
                        with self.subTest(limit=limit, start=start, origin=origin, case=name):
                            self.assertEqual(output, whole)

    def run_cases(
        self,
        root: Path,
        archive: Path,
        names: Sequence[str],
        limit: float,
        init_ns: int,
        start_ns: int,
    ) -> dict[str, dict[str, Any]]:
        """Each case's summary and files, from a run alone or as a batch."""
        valuation = Midpoint(EQUITY)
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=valuation,
                    instrument=TRADED,
                    quantity=0.001,
                    iterations_widen=1,
                    iterations_max=1,
                    baseline_edge_bps=0.5,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
            feed_settings={
                TRADED: {"archive_source": "external"},
                EQUITY: {"max_feed_silence_seconds": limit},
            },
        )
        settings: dict[str, Any] = dict(
            market_data_root=archive,
            init_ns=init_ns,
            start_ns=start_ns,
            end_ns=T0 + END * SECOND,
            simulator=SimulatorConfig(TRADED, latency_model=receive_latency(50)),
            instruments=[TRADED, EQUITY],
            tick_sizes={TRADED: 0.1},
        )
        outputs = {name: SimulationOutput(root / name, SIMULATION_CSVS) for name in names}
        if len(names) == 1:
            [output] = outputs.values()
            summary = (
                StrategySimulation(strategy=strategy, output=output, **settings)
                .run(REPO_ROOT)
                .summary
            )
            summaries = {names[0]: summary}
        else:
            summary = StrategySimulationBatch(
                cases=[SimulationCase(name, strategy, output) for name, output in outputs.items()],
                config_json=root / "simulation.json",
                **settings,
            ).run(REPO_ROOT).summary
            summaries = summary["strategies"]
        return {
            name: {
                "summary": summaries[name],
                **{file: output.csv_path(file).read_text() for file in SIMULATION_CSVS},
            }
            for name, output in outputs.items()
        }


if __name__ == "__main__":
    unittest.main()
