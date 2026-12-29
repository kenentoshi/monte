"""Replay the BTCUSDC subscription, depth changes and both trade sides."""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import BookField, Microprice, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture


class EdgeXSignalSamplingTests(unittest.TestCase):
    def test_btcusdcp(self):
        instrument = "EDGEX.BTCUSDCP"
        fixtures = Path(__file__).parent / "fixtures"
        signals = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "ask", "price", 0),
            Microprice(instrument, exclude_own_orders=True),
            TradeAttrImpulse(instrument, "signed_quantity"),
            TradeAttrImpulse(instrument, "price"),
        ]
        with TemporaryDirectory() as tmp:
            def replay(filename):
                path = Path(tmp) / filename
                spec = SignalSamplingSpec(
                    signals=signals,
                    output_signals=signals,
                    samplers=[BookSampler(instrument), TradeSampler(instrument)],
                    start_ts=1797821336168092871,
                    end_ts=1797821371208480568,
                    output_path=str(path),
                    output_format="csv",
                )
                SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(fixtures / "market_data")})
                return path.read_text()

            output = replay("first.csv")
            self.assertEqual(output, replay("second.csv"))

        trades = []
        for row in csv.DictReader(output.splitlines()):
            self.assertLess(float(row["best_bid_price_0"]), float(row["best_ask_price_0"]))
            quantity = float(row["trade_signed_quantity"])
            if quantity:
                trades.append(quantity)
                self.assertGreater(float(row["trade_price"]), 0)
        self.assertLess(min(trades), 0)
        self.assertGreater(max(trades), 0)
        assert_matches_fixture(self, output, fixtures / "edgex_btcusdcp_2026-12-21.csv")
