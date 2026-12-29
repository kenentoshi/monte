"""Replay the Unified WebSocket level book and aggressor prints."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tests.signal_sampling_fixture import assert_matches_fixture
from tests.test_level_book_signal_sampling import FIXTURES, sample_level_book


class KrakenFuturesSamplingTests(unittest.TestCase):
    def test_linear_perpetual(self) -> None:
        with TemporaryDirectory() as directory:
            output = Path(directory) / "samples.csv"
            sample_level_book(
                output, "KRAKEN.BTCUSDP",
                "2026-12-20T02:46:56 GMT", "2026-12-20T02:46:56 GMT", "2026-12-20T02:47:04 GMT",
            )
            assert_matches_fixture(
                self, output.read_text(),
                FIXTURES / "kraken_futures_btcusdp_2026-12-20.csv",
                min_rows=69,
            )
