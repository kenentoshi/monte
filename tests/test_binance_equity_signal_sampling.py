"""Binance equities signal sampling tests on recorded segments.

`binance_equity_recorder` wrote the segments from websocket messages captured
before the US market opened on 2026-12-31. A local server sent the captured
messages again at their original pace, with their times moved by a whole
number of seconds so that each was as old on arrival as when it was captured.
Prices, sizes, and order are as Binance sent them. The recording covers about
75 seconds, crosses a segment boundary and a minute, and ends with a clean
stop.
"""

from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.fit_signals import TopOfBookImbalanceFitSignal
from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
from monte.signals import Microprice, Midpoint
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, book_level_fields

BOUNDARY_NS = 1798729200000000000  # 2026-12-31T15:00:00Z
START_NS = BOUNDARY_NS - 60_000_000_000
END_NS = BOUNDARY_NS + 120_000_000_000


def _sample(instrument: str, output_path: Path) -> str:
    signals = [
        *book_level_fields(instrument),
        Midpoint(instrument),
        Microprice(instrument, exclude_own_orders=True),
        TopOfBookImbalanceFitSignal(instrument).get_signal(),
    ]
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[BookSampler(instrument=instrument, intra_packet=True)],
        start_ts=START_NS,
        end_ts=END_NS,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)})
    return output_path.read_text(encoding="utf-8")


def _is_empty(row: dict[str, str]) -> bool:
    return row["best_bid_price_0"] == "" and row["best_ask_price_0"] == ""


class BinanceEquitySignalSamplingTests(unittest.TestCase):
    def _check(self, symbol: str, *, min_rows: int) -> None:
        instrument = f"BINANCE_EQUITY.{symbol}"
        with TemporaryDirectory() as tmp:
            produced = _sample(instrument, Path(tmp) / "run1.csv")
            again = _sample(instrument, Path(tmp) / "run2.csv")
        # Replay must be byte-for-byte deterministic.
        self.assertEqual(produced, again)
        rows = list(csv.DictReader(produced.splitlines()))
        self.assertGreaterEqual(len(rows), min_rows)

        # The recorder empties the book when it starts and when it stops, and
        # nothing else in the recording does.
        self.assertTrue(_is_empty(rows[0]), rows[0])
        self.assertTrue(_is_empty(rows[-1]), rows[-1])
        quoted = rows[1:-1]
        self.assertFalse(any(_is_empty(row) for row in quoted))
        midpoint, microprice, imbalance = list(rows[0])[-3:]
        for row in quoted:
            bid = float(row["best_bid_price_0"])
            ask = float(row["best_ask_price_0"])
            bid_shares = float(row["best_bid_quantity_0"])
            ask_shares = float(row["best_ask_quantity_0"])
            shares = bid_shares + ask_shares
            self.assertLess(bid, ask, row)
            self.assertGreater(min(bid_shares, ask_shares), 0.0, row)
            self.assertAlmostEqual(float(row[midpoint]), (bid + ask) / 2, places=6)
            self.assertAlmostEqual(
                float(row[microprice]),
                (bid * ask_shares + ask * bid_shares) / shares,
                places=6,
            )
            self.assertAlmostEqual(
                float(row[imbalance]), (bid_shares - ask_shares) / shares, places=6
            )
        name = symbol.lower().replace(".", "_")
        assert_matches_fixture(
            self,
            produced,
            FIXTURES_DIR / f"binance_equity_{name}_bbo_2026-12-31_145900_150200.csv",
        )

    def test_spy_samples_every_quote(self) -> None:
        self._check("SPY", min_rows=200)

    def test_qqq_samples_every_quote(self) -> None:
        self._check("QQQ", min_rows=200)

    def test_nvda_quotes_less_often(self) -> None:
        self._check("NVDA", min_rows=20)

    def test_a_dotted_symbol_quotes_once_and_keeps_its_book(self) -> None:
        self._check("BRK.B", min_rows=3)


if __name__ == "__main__":
    unittest.main()
