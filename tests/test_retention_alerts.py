"""Unit tests for the two retention policies and the strategy-agnostic alert
engine -- especially gap-vs-zero and ledger-backed gap causation."""

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from metric_agent.alerts import AlertEngine  # noqa: E402
from metric_agent.ledger import DropLedger  # noqa: E402
from metric_agent.model import AgentConfig, ControlEvent, Sample, default_rules  # noqa: E402
from metric_agent.retention import (  # noqa: E402
    AnomalyPreserving,
    FixedDownsample,
    RetentionStore,
    build_strategy,
)
from metric_agent.intervals import TimeGrid  # noqa: E402

ORIGIN = 0
BUCKET = 60_000
TICK = 10_000


def sample(seq, metric, t_s, value, kind="gauge"):
    return Sample(seq=seq, metric=metric, t_dev=ORIGIN + t_s * 1000,
                  t=ORIGIN + t_s * 1000, value=float(value), kind=kind)


def engine():
    return AlertEngine(default_rules(), TimeGrid(TICK, origin_ms=ORIGIN),
                       TimeGrid(BUCKET, origin_ms=ORIGIN))


class _EmptyLedger:
    """Read-only ledger with no evictions (engine only reads overlap joins)."""
    records: list = []

    def evictions_overlapping(self, metric, start_ms, end_ms):
        return []


class TestPinningPolicy(unittest.TestCase):
    def test_fixed_never_pins(self):
        strat = FixedDownsample(AgentConfig(strategy="fixed"))
        batch = [sample(1, "node.heartbeat", 0, 1.0, "heartbeat"),
                 sample(2, "cpu.usage_pct", 310, 99.0)]
        self.assertEqual(strat.select_pinned(batch, []), set())
        self.assertFalse(strat.should_pin(batch[0], []))
        self.assertIsInstance(build_strategy(AgentConfig(strategy="fixed")),
                              FixedDownsample)
        self.assertIsInstance(build_strategy(AgentConfig(strategy="hybrid")),
                              AnomalyPreserving)
        with self.assertRaises(ValueError):
            build_strategy(AgentConfig(strategy="nope"))

    def test_hybrid_pins_all_heartbeats(self):
        strat = AnomalyPreserving(AgentConfig(strategy="hybrid"))
        batch = [sample(i + 1, "node.heartbeat", i * 10, 1.0, "heartbeat")
                 for i in range(12)]
        self.assertEqual(strat.select_pinned(batch, []), set(range(1, 13)))

    def test_spike_cluster_gets_guard_bands(self):
        strat = AnomalyPreserving(AgentConfig(strategy="hybrid"))
        # Crossing cluster at 310/320/330s; guard pre 30s, post 60s.
        times = [270, 280, 290, 300, 310, 320, 330, 340, 350, 360, 370, 380, 390, 400]
        vals = [35, 35, 36, 35, 86, 98, 91, 36, 35, 34, 35, 36, 35, 34]
        batch = [sample(100 + i, "cpu.usage_pct", t, v)
                 for i, (t, v) in enumerate(zip(times, vals))]
        pinned = strat.select_pinned(batch, [])
        pinned_times = {s.t // 1000 for s in batch if s.seq in pinned}
        # Window [300-30, min(330+60, 310+120)] = [280, 390] (inclusive ends).
        self.assertIn(280, pinned_times)   # guard-pre edge
        self.assertIn(390, pinned_times)   # guard-post edge (capped by post)
        self.assertNotIn(270, pinned_times)  # 10s before guard start
        self.assertNotIn(400, pinned_times)  # beyond guard-post edge
        for t in (300, 310, 320, 330, 340, 350, 360, 370, 380):
            self.assertIn(t, pinned_times)

    def test_sustained_crossing_is_bounded_to_onset_episode(self):
        strat = AnomalyPreserving(AgentConfig(strategy="hybrid"))
        # Disk stays >=95 from t=480s all the way to 1800s (one cluster,
        # 10s spacing); the protected window is capped at first+120s.
        batch = [sample(200 + i, "disk.used_pct", 480 + i * 10, 99.0)
                 for i in range(133)]  # 480 .. 1800
        pinned = strat.select_pinned(batch, [])
        pinned_t = sorted(s.t // 1000 for s in batch if s.seq in pinned)
        # Window: [450, min(1800+60, 480+120)=600] -> samples 480..600.
        self.assertEqual(pinned_t[0], 480)
        self.assertEqual(pinned_t[-1], 600)
        self.assertEqual(len(pinned_t), 13)  # 480,490,...,600

    def test_boundary_event_band_protects_all_metrics(self):
        strat = AnomalyPreserving(AgentConfig(strategy="hybrid"))
        ev = ControlEvent(seq=900, etype="network_event", t_dev=400_000,
                          t=400_000, payload={"event": "down"})
        batch = [sample(300, "cpu.usage_pct", 370, 35.0),
                 sample(301, "cpu.usage_pct", 400, 35.0),
                 sample(302, "cpu.usage_pct", 430, 35.0),
                 sample(303, "cpu.usage_pct", 431, 35.0)]
        pinned = strat.select_pinned(batch, [ev])
        self.assertEqual(pinned, {300, 301, 302})  # band [370,430] inclusive


class TestQuotaEviction(unittest.TestCase):
    def test_eviction_records_lineage_and_protects_pinned(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = DropLedger(Path(tmp) / "ledger.jsonl")
            grid = TimeGrid(BUCKET, origin_ms=0)
            store = RetentionStore(grid)
            # Three old buckets for one metric, six native points each.
            for b in range(3):
                for k in range(6):
                    t_s = b * 60 + k * 10
                    s = sample(1000 + b * 6 + k, "cpu.usage_pct", t_s, 35.0)
                    store.add_to_bucket(s)
            # Pin one seq living in the oldest bucket.
            pinned_one = sample(1000, "cpu.usage_pct", 0, 98.0)
            store.pin(pinned_one)

            drops = store.enforce_bucket_quota(
                quota_bytes=1, ledger=ledger, strategy_name="hybrid",
                trigger_t_ms=999_000)
            # Quota of 1 byte forces every aggregate bucket out.
            self.assertGreaterEqual(len(drops), 3)
            self.assertEqual(store.buckets, {})
            self.assertEqual(store.pinned_seqs(), {1000})  # protected
            first = drops[0]
            self.assertEqual(first.interval_start_ms, 0)
            self.assertEqual(first.interval_end_ms, BUCKET)
            self.assertIn(1000, first.source_seqs)       # full lineage
            self.assertNotIn(1000, first.lost_seqs)      # pinned survives
            self.assertIn(1001, first.lost_seqs)
            # The ledger is the authoritative lost-seq set.
            self.assertIn(1001, ledger.all_lost_seqs())
            self.assertNotIn(1000, ledger.all_lost_seqs())


class TestAlertSemantics(unittest.TestCase):
    def test_point_spike_alert_requires_consecutive_and_evidence(self):
        store = RetentionStore(TimeGrid(BUCKET, origin_ms=ORIGIN))
        for seq, t_s, v in ((1, 300, 86), (2, 310, 98), (3, 320, 91)):
            s = sample(seq, "cpu.usage_pct", t_s, v)
            store.pin(s)
        alerts = engine().evaluate(store, _EmptyLedger(),
                                   span_start_ms=0, span_end_ms=1800_000)
        cpu = [a for a in alerts if a.rule_id == "cpu_spike"]
        self.assertEqual(len(cpu), 1)
        a = cpu[0]
        self.assertEqual(a.resolution, "point")
        self.assertEqual(a.cause, "source_anomaly")
        self.assertEqual(a.evidence_seqs, [1, 2, 3])
        self.assertEqual(a.start_ms, 300_000)
        self.assertEqual(a.end_ms, 330_000)  # last t + cadence

    def test_single_crossing_below_min_consecutive_is_not_alert(self):
        store = RetentionStore(TimeGrid(BUCKET, origin_ms=ORIGIN))
        store.pin(sample(1, "cpu.usage_pct", 300, 90.0))  # min_consecutive=2
        alerts = engine().evaluate(store, _EmptyLedger(),
                                   0, 1800_000)
        self.assertEqual([a for a in alerts if a.rule_id == "cpu_spike"], [])

    def test_bucket_avg_dilution_does_not_alert(self):
        store = RetentionStore(TimeGrid(BUCKET, origin_ms=ORIGIN))
        # Same six points as the real pre-spike bucket: avg 61.83 < 85.
        for seq, v in enumerate((35.0, 36.0, 86.0, 98.0, 91.0, 35.0), start=1):
            store.add_to_bucket(sample(seq, "cpu.usage_pct", 300 + (seq - 1) * 10, v))
        alerts = engine().evaluate(store, _EmptyLedger(),
                                   0, 1800_000)
        self.assertEqual([a for a in alerts if a.rule_id == "cpu_spike"], [])

    def test_heartbeat_source_gap_is_coverage_alert_without_zero_fill(self):
        store = RetentionStore(TimeGrid(BUCKET, origin_ms=ORIGIN))
        # 12 expected 10s slots over [0,120s); slots 60/70s missing.
        present = [0, 10, 20, 30, 40, 50, 80, 90, 100, 110]
        for i, t_s in enumerate(present, start=1):
            store.pin(sample(i, "node.heartbeat", t_s, 1.0, "heartbeat"))
        alerts = engine().evaluate(store, _EmptyLedger(),
                                   span_start_ms=0, span_end_ms=120_000)
        hb = [a for a in alerts if a.rule_id == "heartbeat_missing"]
        self.assertEqual(len(hb), 1)
        a = hb[0]
        self.assertEqual(a.resolution, "coverage")
        self.assertEqual(a.cause, "source_gap")
        self.assertEqual((a.start_ms, a.end_ms), (60_000, 80_000))
        self.assertEqual(a.evidence_intervals, [[60_000, 80_000]])
        # No alert should ever carry a zero value for the missing slots.
        self.assertIsNone(a.value)

    def test_fixed_view_missing_buckets_join_ledger_causes(self):
        grid = TimeGrid(BUCKET, origin_ms=ORIGIN)

        def run_case(drop_intervals):
            with tempfile.TemporaryDirectory() as tmp:
                ledger = DropLedger(Path(tmp) / "l.jsonl")
                for lo, hi in drop_intervals:
                    ledger.append(reason="quota_eviction", strategy="fixed",
                                  trigger_t_ms=999, metric="node.heartbeat",
                                  interval_start_ms=lo, interval_end_ms=hi,
                                  source_seqs=[1], lost_seqs=[1], bytes_freed=10)
                store = RetentionStore(grid)
                # Only the [0,60) heartbeat bucket survives.
                rec_sample = sample(1, "node.heartbeat", 0, 1.0, "heartbeat")
                store.add_to_bucket(rec_sample)
                alerts = engine().evaluate(
                    store, ledger, span_start_ms=0, span_end_ms=180_000)
                return [a for a in alerts if a.rule_id == "heartbeat_missing"]

        # Both missing buckets were our own evictions -> retention_gap.
        hb = run_case([(60_000, 120_000), (120_000, 180_000)])
        self.assertEqual(len(hb), 1)
        self.assertEqual(hb[0].cause, "retention_gap")
        self.assertTrue(hb[0].drop_refs)
        self.assertEqual(hb[0].resolution, "bucket_avg")

        # No ledger entries -> genuine source gap at 60s bucket resolution.
        hb = run_case([])
        self.assertEqual(len(hb), 1)
        self.assertEqual(hb[0].cause, "source_gap")
        self.assertEqual(hb[0].drop_refs, [])

        # One evicted + one unexplained missing -> mixed_gap with refs.
        hb = run_case([(60_000, 120_000)])
        self.assertEqual(len(hb), 1)
        self.assertEqual(hb[0].cause, "mixed_gap")
        self.assertTrue(hb[0].drop_refs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
