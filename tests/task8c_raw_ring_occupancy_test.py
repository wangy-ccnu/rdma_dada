#!/usr/bin/env python3
"""Contract tests for read-only qtp4 raw-ring evidence."""

import importlib.util
import pathlib
import subprocess
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "scripts"))


class RawRingOccupancyTest(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec("task8c_raw_ring_occupancy"))
        self.occupancy = importlib.import_module("task8c_raw_ring_occupancy")

    def test_uses_data_columns_not_header_columns(self):
        self.assertEqual(
            self.occupancy.parse_snapshot("16,7,4,102,94,8,1,3,5,4\n", 16),
            {"full_blocks": 7, "clear_blocks": 4,
             "written_blocks": 102, "read_blocks": 94},
        )
        for bad in ("", "16,1,2,3,4", "16,17,0,18,0,8,0,0,0,0",
                    "48,1,2,3,4,8,0,0,0,0"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.occupancy.parse_snapshot(bad, 16)

    def test_identity_change_during_sample_rejects_counters(self):
        observed = iter(("owned", "replaced"))
        with self.assertRaisesRegex(ValueError, "identity"):
            self.occupancy.read_snapshot(
                "owned", lambda: next(observed),
                lambda: subprocess.CompletedProcess(
                    [], 0, "", "16,7,4,102,94,8,1,3,5,4\n"),
                16,
            )

    def test_non_atomic_write_and_read_counts_retry_without_false_backpressure(self):
        rows = iter(("16,0,16,100,101,8,0,0,0,0",
                     "16,1,15,102,101,8,0,0,0,0"))
        sample, discarded = self.occupancy.read_stable_sample(
            "owned", lambda: "owned", lambda: subprocess.CompletedProcess(
                [], 0, "", next(rows)), 16,
        )
        self.assertEqual(discarded, 1)
        self.assertEqual(sample["written_blocks"], 102)
        self.assertEqual(sample["full_blocks"], 1)

    def test_evidence_preserves_full_blocks_and_rejects_truncated_timing(self):
        samples = [
            dict(timestamp_ns=(i + 10) * 1_000_000_000, full_blocks=i % 8,
                 clear_blocks=8, written_blocks=100 * (i + 1),
                 read_blocks=100 * (i + 1) - i % 8)
            for i in range(60)
        ]
        evidence = self.occupancy.summarize(samples, 60, 16)
        self.assertEqual(evidence["sample_count"], 60)
        self.assertEqual(evidence["sampled_full_blocks_max"], 7)
        self.assertEqual(evidence["samples"], samples)
        for bad in ([], samples[:4], samples[:10] + samples[18:]):
            with self.subTest(count=len(bad)), self.assertRaises(ValueError):
                self.occupancy.summarize(bad, 60, 16)

    def test_memory_gate_preserves_numa_headroom_and_psrdada_lock_budget(self):
        raw, compute = 158_754_624, 157_523_968
        free = 11 * (1 << 30)
        gate = self.occupancy.validate_memory(
            {"numa1_free_bytes": free, "shmmax_bytes": 1 << 30, "memlock_bytes": -1},
            raw, compute,
        )
        self.assertEqual(gate["data_ring_bytes"], 10_101_224_448)
        for fields in ({"numa1_free_bytes": 10_101_224_448},
                       {"memlock_bytes": 1 << 30},
                       {"shmmax_bytes": 8 << 20}):
            observed = dict(numa1_free_bytes=free, shmmax_bytes=1 << 30,
                            memlock_bytes=-1)
            observed.update(fields)
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.occupancy.validate_memory(observed, raw, compute)

    def test_one_second_budget_uses_actual_counts_and_page_rounded_segments(self):
        observed = {"numa1_free_bytes": 12_238_180_352, "shmmax_bytes": 1 << 30,
                    "memlock_bytes": -1, "page_bytes": 4096,
                    "shm_remaining_pages": 3_000_000, "shm_remaining_segments": 4090}
        gate = self.occupancy.validate_memory(
            observed, 67_761_120, 67_235_840, raw_blocks=74, compute_blocks=75,
        )
        self.assertEqual(gate["required_bytes"], 11_063_023_584)
        self.assertEqual(gate["shm_required_segments"], 169)
        for limit in ({"numa1_free_bytes": 11_063_023_583},
                      {"shm_remaining_segments": 168},
                      {"shm_remaining_pages": 1_000_000}):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                self.occupancy.validate_memory(
                    dict(observed, **limit), 67_761_120, 67_235_840,
                    raw_blocks=74, compute_blocks=75,
                )

    def test_partial_occupancy_retains_short_samples_without_passing_full_coverage(self):
        sample = dict(timestamp_ns=1_000_000_000, full_blocks=72,
                      clear_blocks=0, written_blocks=100, read_blocks=27)
        evidence = self.occupancy.summarize([sample], 60, 74, complete=False)
        self.assertEqual(evidence["sampled_full_blocks_max"], 72)
        self.assertFalse(evidence["complete"])
        with self.assertRaises(ValueError):
            self.occupancy.summarize([sample], 60, 74)

    def test_opt_in_counts_conservative_local_file_cache_without_waiving_limits(self):
        observed = {
            "numa1_free_bytes": 12_053_254_144, "shmmax_bytes": 1 << 30,
            "memlock_bytes": -1, "numa1_active_file_bytes": 5_378_203_648,
            "numa1_inactive_file_bytes": 4_231_372_800,
            "numa1_mapped_bytes": 546_111_488, "numa1_dirty_bytes": 8192,
            "numa1_writeback_bytes": 0,
        }
        geometry = dict(raw_blocks=74, compute_blocks=75)
        with self.assertRaises(ValueError):
            self.occupancy.validate_memory(observed, 102_609_696, 101_814_272, **geometry)
        result = self.occupancy.validate_memory(
            observed, 102_609_696, 101_814_272, allow_file_cache=True, **geometry,
        )
        self.assertEqual(result["required_bytes"], 16_752_432_518)
        self.assertEqual(result["numa1_file_cache_credit_bytes"], 6_374_354_944)
        self.assertEqual(result["numa1_estimated_capacity_bytes"], 18_427_609_088)
        for change in ({"numa1_active_file_bytes": 0}, {"numa1_dirty_bytes": 2 << 30},
                       {"numa1_mapped_bytes": -1}, {"memlock_bytes": 1 << 30},
                       {"shm_remaining_segments": 168}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.occupancy.validate_memory(
                    dict(observed, **change), 102_609_696, 101_814_272,
                    allow_file_cache=True, **geometry,
                )
        incomplete = dict(observed)
        del incomplete["numa1_writeback_bytes"]
        with self.assertRaises(ValueError):
            self.occupancy.validate_memory(
                incomplete, 102_609_696, 101_814_272, allow_file_cache=True, **geometry,
            )


if __name__ == "__main__":
    unittest.main()
