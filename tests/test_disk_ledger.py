"""Tests for byte-accounted disk simulation, managed file store and the
append-only explicit-drop ledger."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from metric_agent.disk import DiskFull, ManagedFS, SimDisk  # noqa: E402
from metric_agent.ledger import DropLedger  # noqa: E402


class TestSimDisk(unittest.TestCase):
    def test_accounting_and_free(self):
        d = SimDisk(capacity_bytes=1000, external_used_bytes=400)
        self.assertEqual(d.free_bytes, 600)
        d.write(100)
        self.assertEqual(d.agent_used_bytes, 100)
        self.assertEqual(d.free_bytes, 500)
        d.free(40)
        self.assertEqual(d.agent_used_bytes, 60)
        self.assertEqual(d.free_bytes, 540)

    def test_enospc_raises_and_counts(self):
        d = SimDisk(capacity_bytes=100, external_used_bytes=80)
        d.write(10)  # exactly fits: 80 + 10 == 100
        self.assertEqual(d.free_bytes, 10)
        with self.assertRaises(DiskFull):
            d.write(11)
        self.assertEqual(d.enospc_count, 1)
        # A failed write must not move the accounting counter.
        self.assertEqual(d.agent_used_bytes, 10)

    def test_external_over_capacity_rejected(self):
        with self.assertRaises(ValueError):
            SimDisk(capacity_bytes=10, external_used_bytes=20)

    def test_negative_write_rejected(self):
        d = SimDisk(100)
        with self.assertRaises(ValueError):
            d.write(-1)


class TestManagedFS(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name) / "state" / "data"
        self.disk = SimDisk(capacity_bytes=100_000)
        self.fs = ManagedFS(self.root, self.disk)

    def tearDown(self):
        self._tmp.cleanup()

    def test_write_append_rewrite_and_remove_account_bytes(self):
        n1 = self.fs.write_text("store/buckets.json", '{"a": 1}')
        self.assertEqual(n1, len(b'{"a": 1}'))
        self.assertEqual(self.fs.size_of("store/buckets.json"), n1)
        self.assertEqual(self.disk.agent_used_bytes, n1)

        # Rewriting frees the previous size first (no double accounting).
        n2 = self.fs.write_text("store/buckets.json", '{"a": 1, "b": 2}')
        self.assertGreater(n2, n1)
        self.assertEqual(self.disk.agent_used_bytes, n2)
        self.assertEqual(self.fs.read_text("store/buckets.json"),
                         '{"a": 1, "b": 2}')

        # Append is counted additively.
        self.fs.append_text("raw/spool.jsonl", "line-one\n")
        self.fs.append_text("raw/spool.jsonl", "line-two\n")
        raw_size = self.fs.size_of("raw/spool.jsonl")
        self.assertEqual(raw_size, len("line-one\nline-two\n"))
        self.assertEqual(self.disk.agent_used_bytes, n2 + raw_size)

        # Remove frees exactly the tracked bytes.
        removed = self.fs.remove("raw/spool.jsonl")
        self.assertEqual(removed, raw_size)
        self.assertFalse(self.fs.exists("raw/spool.jsonl"))
        self.assertEqual(self.disk.agent_used_bytes, n2)
        self.assertEqual(self.fs.total_managed_bytes(), n2)

    def test_atomic_replace_leaves_no_tmp(self):
        self.fs.write_text("f.txt", "v1")
        self.fs.write_text("f.txt", "v2-longer")
        self.assertEqual(self.fs.read_text("f.txt"), "v2-longer")
        self.assertEqual(list(self.root.rglob("*.tmp")), [])

    def test_rescan_on_init_accounts_existing_files(self):
        self.fs.write_text("a.json", "x" * 100)
        # A new ManagedFS over the same root (e.g. process restart) scans
        # durable files and adds their bytes to a fresh disk ledger.
        disk2 = SimDisk(capacity_bytes=10_000)
        fs2 = ManagedFS(self.root, disk2)
        self.assertEqual(fs2.size_of("a.json"), 100)
        self.assertEqual(disk2.agent_used_bytes, 100)

    def test_path_escape_guard(self):
        with self.assertRaises(ValueError):
            self.fs.write_text("../../escape.txt", "x")


class TestDropLedger(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = Path(self._tmp.name) / "ledger" / "drop_ledger.jsonl"
        self.ledger = DropLedger(self.path)

    def tearDown(self):
        self._tmp.cleanup()

    def _append(self, **over):
        kw = dict(reason="quota_eviction", strategy="hybrid",
                  trigger_t_ms=1_000, metric="cpu.usage_pct",
                  interval_start_ms=0, interval_end_ms=60_000,
                  source_seqs=[1, 2, 3], lost_seqs=[2, 3],
                  bytes_freed=123, detail="t")
        kw.update(over)
        return self.ledger.append(**kw)

    def test_append_ids_seq_and_persistence(self):
        r1 = self._append()
        r2 = self._append(source_seqs=[4], lost_seqs=[4],
                         interval_start_ms=60_000, interval_end_ms=120_000)
        self.assertEqual(r1.drop_id, "DROP-0001")
        self.assertEqual(r1.ledger_seq, 1)
        self.assertEqual(r2.drop_id, "DROP-0002")
        self.assertEqual(r2.ledger_seq, 2)
        # JSONL is append-only and reloadable with counters restored.
        lines = self.path.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(lines), 2)
        for line in lines:
            json.loads(line)
        reloaded = DropLedger(self.path)
        self.assertEqual([r.drop_id for r in reloaded.records],
                         ["DROP-0001", "DROP-0002"])
        r3 = reloaded.append(reason="compaction", strategy="hybrid",
                             trigger_t_ms=1, metric=None,
                             interval_start_ms=None, interval_end_ms=None,
                             source_seqs=[9], lost_seqs=[], bytes_freed=0)
        self.assertEqual(r3.drop_id, "DROP-0003")
        self.assertEqual(r3.ledger_seq, 3)

    def test_all_lost_seqs_and_summary(self):
        self._append()
        self._append(source_seqs=[4, 5], lost_seqs=[5],
                     interval_start_ms=60_000, interval_end_ms=120_000,
                     bytes_freed=50)
        self.assertEqual(self.ledger.all_lost_seqs(), {2, 3, 5})
        summary = self.ledger.summary()
        self.assertEqual(summary["total_entries"], 2)
        self.assertEqual(summary["total_lost_seqs"], 3)
        self.assertEqual(summary["by_reason"]["quota_eviction"]["lost_records"], 3)
        self.assertEqual(summary["by_reason"]["quota_eviction"]["bytes_freed"], 173)

    def test_evictions_overlapping_half_open(self):
        self._append(interval_start_ms=300_000, interval_end_ms=360_000,
                     source_seqs=[122, 126, 130], lost_seqs=[122, 126, 130])
        # Query window exactly the bucket: match.
        hits = self.ledger.evictions_overlapping("cpu.usage_pct",
                                                 300_000, 360_000)
        self.assertEqual([r.drop_id for r in hits], ["DROP-0001"])
        # Adjacent window touching only at the boundary does NOT overlap.
        self.assertEqual(
            self.ledger.evictions_overlapping("cpu.usage_pct", 360_000, 420_000),
            [])
        # Different metric / reason are filtered.
        self._append(metric="node.heartbeat", interval_start_ms=300_000,
                     interval_end_ms=360_000)
        self.assertEqual(
            self.ledger.evictions_overlapping("disk.used_pct", 300_000, 360_000),
            [])
        comp = self.ledger.append(
            reason="compaction", strategy="hybrid", trigger_t_ms=1,
            metric="cpu.usage_pct", interval_start_ms=300_000,
            interval_end_ms=360_000, source_seqs=[1], lost_seqs=[],
            bytes_freed=1)
        self.assertEqual(
            self.ledger.evictions_overlapping("cpu.usage_pct", 300_000, 360_000),
            [r for r in self.ledger.records if r.drop_id == "DROP-0001"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
