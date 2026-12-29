"""Live Ondo Perps images and trades replay together in receive order."""

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import BookField, Microprice, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).resolve().parent / "fixtures"


class OndoSignalSamplingTests(unittest.TestCase):
    def test_btcusdp(self) -> None:
        instrument = "ONDO.BTCUSDP"
        signals = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "ask", "price", 0),
            Microprice(instrument, exclude_own_orders=True),
            TradeAttrImpulse(instrument, "signed_quantity"),
            TradeAttrImpulse(instrument, "price"),
        ]
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[BookSampler(instrument), TradeSampler(instrument)],
                start_ts=1797821663659212207,
                end_ts=1797821748680666538,
                output_path=str(path),
                output_format="csv",
            )
            env = {"MARKET_DATA_ROOT": str(FIXTURES / "market_data")}
            SignalSampling.run(spec, env=env)
            output = path.read_text()
            SignalSampling.run(spec, env=env)
            self.assertEqual(output, path.read_text())
        rows = list(csv.DictReader(output.splitlines()))
        for row in rows:
            self.assertGreater(float(row["best_ask_price_0"]), float(row["best_bid_price_0"]))
        prints = [row for row in rows if float(row["trade_signed_quantity"])]
        # The 54 prints occupy 36 packets. TradeAttrImpulse exposes the
        # final print in each packet, including multi-print sweeps.
        self.assertEqual(len(rows), 364)
        self.assertEqual(len(prints), 36)
        self.assertEqual(prints[0]["trade_signed_quantity"], "0.0109")
        self.assertEqual(prints[0]["trade_price"], "45650")
        assert_matches_fixture(self, output, FIXTURES / "ondo_btcusdp_2026-12-21.csv")
