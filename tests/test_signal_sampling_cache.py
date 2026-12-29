"""Managed sampling cache races, using the same binary for all calls."""

from functools import partial
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.fitting import read_sample_table
from monte.signal_sampling import ClockSampler, SignalSampling, SignalSamplingSpec
from monte.signal_sampling import sampling
from monte.signals import BookField


class SamplingCacheTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.command, _ = sampling._sampling_command_and_binary(None, sampling._sampling_env(None))

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = {
            "SIGNAL_SAMPLING_ROOT": self.root,
            "MARKET_DATA_ROOT": Path(__file__).parent / "fixtures/market_data",
        }
        quiet = patch.object(sampling, "_log_sampling_cache_miss")
        quiet.start()
        self.addCleanup(quiet.stop)

    def spec(self, fmt, side="bid", *, name=None, output_path=None):
        price = BookField("KURU1.MONUSDC", side, "price", 0)
        return SignalSamplingSpec(
            name=name or fmt,
            signals=[price],
            output_signals=[price],
            samplers=[ClockSampler(1000)],
            start_ts="2026-06-29T01:00:00Z",
            end_ts="2026-06-29T01:01:00Z",
            output_format=fmt,
            output_path=output_path,
        )

    def sample(self, *specs):
        return SignalSampling.run_many(specs, binary_path=self.command, env=self.env)

    def test_explicit_replacement_before_metadata_is_not_cached(self):
        save_spec = sampling._SamplingJob.save_spec
        for fmt in ("csv", "npy"):
            with self.subTest(fmt=fmt):
                bid = self.spec(fmt)

                def replace_table(job, fmt=fmt):
                    save_spec(job)
                    self.sample(self.spec(fmt, "ask", output_path=job.output_path))

                with patch.object(sampling._SamplingJob, "save_spec", replace_table):
                    (path,) = self.sample(bid).output_paths
                self.assertIn("best_ask_price_0", read_sample_table(path))
                self.assertNotIn("reused sampling", self.sample(bid).stdout)
                self.assertIn("best_bid_price_0", read_sample_table(path))
                self.assertIn("reused sampling", self.sample(bid).stdout)

    def test_changed_array_invalidates_cache_even_if_directory_is_unchanged(self):
        spec = self.spec("npy")
        (path,) = self.sample(spec).output_paths
        values = path / "columns.npy"
        original = values.read_bytes()
        values.write_bytes(original[:-8])
        self.assertNotIn("reused sampling", self.sample(spec).stdout)
        self.assertEqual(values.read_bytes(), original)

    def test_same_size_replacement_with_preserved_mtime_invalidates_cache(self):
        for fmt in ("csv", "npy"):
            with self.subTest(fmt=fmt):
                spec = self.spec(fmt)
                (path,) = self.sample(spec).output_paths
                file = path if fmt == "csv" else path / "columns.npy"
                before = file.stat()
                replacement = self.root / "replacement"
                replacement.write_bytes(bytes(before.st_size))
                os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
                replacement.replace(file)
                self.assertNotIn("reused sampling", self.sample(spec).stdout)
                self.assertIn("best_bid_price_0", read_sample_table(path))

    def test_failed_metadata_publication_forces_replay(self):
        for fmt in ("csv", "npy"):
            with self.subTest(fmt=fmt):
                bid = self.spec(fmt)
                self.sample(bid)
                with patch.object(sampling, "_write_sampling_metadata", side_effect=OSError("full")):
                    with self.assertRaisesRegex(OSError, "full"):
                        self.sample(self.spec(fmt, "ask"))
                self.assertFalse((self.root / fmt / "sampling_metadata.json").exists())
                self.assertNotIn("reused sampling", self.sample(bid).stdout)

    def test_explicit_npy_output_can_share_a_cache_entry_directory(self):
        # Rust locks the npy directory to publish, so Python must not hold it
        # during the replay. The timeout makes a deadlock fail, not hang.
        managed = self.spec("csv")
        explicit = self.spec("npy", "ask", output_path=self.root / "csv")
        with patch.object(subprocess, "run", partial(subprocess.run, timeout=30)):
            csv_path, npy_path = self.sample(managed, explicit).output_paths
        self.assertEqual(csv_path.parent, npy_path)
        self.assertIn("best_bid_price_0", read_sample_table(csv_path))
        self.assertIn("best_ask_price_0", read_sample_table(npy_path))
        self.assertIn("reused sampling", self.sample(managed).stdout)
