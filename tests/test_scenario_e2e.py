"""End-to-end verification on the deterministic drift/outage/disk-full trace.

Runs the same recorded 727-record trace through both strategies via the
production comparison entry point (the same path as
``python3 -m metric_agent.cli compare``) and locks the outcomes the task
asks for: recovery alerts, exact explicit-drop accounting, gap-vs-zero,
and the single shared interval grid between cache and alert engine.
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from metric_agent.comparison import run_comparison  # noqa: E402
from metric_agent.scenario import build_scenario, write_fixture  # noqa: E402

RECORDS = REPO / "scenarios" / "data" / "scenario_records.jsonl"
TRUTH = REPO / "scenarios" / "data" / "ground_truth.json"
ORIGIN = 1_789_999_980_000
PRE_SEQS = {122, 126, 130}
POST_SEQS = {463, 467, 471}
TX_PEAK_SEQ = 469
HB_GAP = (ORIGIN + 660_000, ORIGIN + 690_000)
PRE_BUCKET = (ORIGIN + 300_000, ORIGIN + 360_000)


class TestFixtureShape(unittest.TestCase):
    def test_fixture_is_deterministic_and_has_expected_seq_ids(self):
        records, truth = build_scenario()
        self.assertEqual(len(records), 727)  # 720 samples + 4 anchors + 3 events
        samples = [r for r in records if r["type"] == "sample"]
        self.assertEqual(len(samples), 720)
        exp = truth["expected"]
        self.assertEqual(set(exp["pre_spike"]["seqs"]), PRE_SEQS)
        self.assertEqual(set(exp["post_spike"]["seqs"]), POST_SEQS)
        self.assertEqual(exp["tx_burst"]["peak_seq"], [TX_PEAK_SEQ])
        self.assertEqual(tuple(exp["heartbeat_source_gaps"]["intervals_ms"][0]),
                         HB_GAP)
        # Regenerating yields byte-identical records (deterministic LCG).
        records2, _ = build_scenario()
        self.assertEqual(
            [json.dumps(r, sort_keys=True) for r in records],
            [json.dumps(r, sort_keys=True) for r in records2])

    def test_shipped_fixture_matches_generator(self):
        if not RECORDS.exists() or not TRUTH.exists():
            write_fixture(RECORDS.parent)
        on_disk = [json.loads(line) for line in RECORDS.read_text(
            encoding="utf-8").splitlines() if line.strip()]
        generated, truth = build_scenario()
        self.assertEqual(len(on_disk), len(generated))
        self.assertEqual(json.loads(TRUTH.read_text(encoding="utf-8"))["scenario_id"],
                         truth["scenario_id"])


class TestFullComparison(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not RECORDS.exists() or not TRUTH.exists():
            write_fixture(RECORDS.parent)
        cls._tmp = tempfile.TemporaryDirectory()
        cls.out = Path(cls._tmp.name) / "compare"
        cls.summary = run_comparison(records_path=RECORDS, truth_path=TRUTH,
                                     out_dir=cls.out)
        cls.verification = cls.summary["verification"]
        cls.checks = {c["cid"]: c for c in cls.verification["checks"]}
        cls.fixed = cls.summary["fixed"]
        cls.hybrid = cls.summary["hybrid"]

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_all_twenty_verification_checks_pass(self):
        self.assertEqual(self.verification["total_checks"], 20)
        self.assertTrue(self.verification["all_passed"],
                        msg="\n".join(f"{cid}: {c['detail']}"
                                      for cid, c in self.checks.items()
                                      if not c["passed"]))
        self.assertEqual(self.verification["failed"], 0)

    def test_cache_and_alerts_share_one_grid_instance(self):
        for bundle in (self.fixed, self.hybrid):
            agent = bundle["agent"]
            self.assertIs(agent.store.grid, agent.bucket_grid)
            self.assertIs(agent.engine.bucket_grid, agent.bucket_grid)
            self.assertIs(agent.engine.native_grid, agent.native_grid)

    def test_both_strategies_account_for_every_seq_exactly_once(self):
        for bundle in (self.fixed, self.hybrid):
            recon = bundle["recon"]
            self.assertEqual(recon["total_metric_samples"], 720)
            self.assertTrue(recon["fully_accounted"], recon["counts"])
            self.assertEqual(recon["counts"]["unaccounted"], 0)
            # Every disposition bucket sums to the full input set.
            counts = recon["counts"]
            self.assertEqual(sum(counts.values()), 720)

    def test_hybrid_keeps_pre_spike_pointwise_and_alerts_exactly(self):
        agent = self.hybrid["agent"]
        self.assertTrue(PRE_SEQS <= agent.store.pinned_seqs())
        self.assertFalse(PRE_SEQS & agent.ledger.all_lost_seqs())
        cpu = [a for a in self.hybrid["result"]["alerts"]
               if a.rule_id == "cpu_spike"
               and a.start_ms == ORIGIN + 300_000]
        self.assertEqual(len(cpu), 1)
        self.assertEqual(set(cpu[0].evidence_seqs), PRE_SEQS)
        self.assertEqual(cpu[0].resolution, "point")
        self.assertEqual(cpu[0].cause, "source_anomaly")
        # Recovery checkpoint already carries the pre-spike alert.
        rec_cpu = [a for a in self.hybrid["result"]["recovery_alerts"]
                   if a.rule_id == "cpu_spike"
                   and a.start_ms == ORIGIN + 300_000]
        self.assertEqual(len(rec_cpu), 1)
        # Recovery delivery batch ships the raw pre-spike points.
        rec_batch = next(b for b in agent.gateway.batches
                         if b["phase"] == "recovery")
        delivered = {s["seq"] for s in rec_batch["pinned"]}
        self.assertTrue(PRE_SEQS <= delivered)

    def test_hybrid_detects_heartbeat_gap_and_tx_burst(self):
        hb = [a for a in self.hybrid["result"]["alerts"]
              if a.rule_id == "heartbeat_missing" and a.cause == "source_gap"]
        self.assertEqual(len(hb), 1)
        self.assertEqual((hb[0].start_ms, hb[0].end_ms), HB_GAP)
        self.assertEqual(hb[0].resolution, "coverage")
        tx = [a for a in self.hybrid["result"]["alerts"]
              if a.rule_id == "tx_errors_burst"]
        self.assertTrue(any(TX_PEAK_SEQ in a.evidence_seqs for a in tx))
        rec_hb = [a for a in self.hybrid["result"]["recovery_alerts"]
                  if a.rule_id == "heartbeat_missing" and a.cause == "source_gap"]
        self.assertEqual(len(rec_hb), 1)

    def test_fixed_loses_pre_spike_bucket_and_misses_short_alerts(self):
        agent = self.fixed["agent"]
        drops = [r for r in agent.ledger.records
                 if r.reason == "quota_eviction" and r.metric == "cpu.usage_pct"
                 and (r.interval_start_ms, r.interval_end_ms) == PRE_BUCKET]
        self.assertTrue(drops, "pre-spike bucket must have an explicit eviction entry")
        lost = set().union(*(set(d.lost_seqs) for d in drops))
        self.assertTrue(PRE_SEQS <= lost)
        self.assertEqual(
            [a for a in self.fixed["result"]["alerts"]
             if a.rule_id == "cpu_spike"], [])
        self.assertEqual(
            [a for a in self.fixed["result"]["recovery_alerts"]
             if a.rule_id == "cpu_spike"], [])
        # The fixed heartbeat view only reports ledger-backed retention gaps.
        hb_ret = [a for a in self.fixed["result"]["alerts"]
                  if a.rule_id == "heartbeat_missing"
                  and a.cause in ("retention_gap", "mixed_gap")]
        self.assertTrue(hb_ret)
        self.assertTrue(all(a.drop_refs for a in hb_ret))
        hb_source = [a for a in self.fixed["result"]["alerts"]
                     if a.rule_id == "heartbeat_missing" and a.cause == "source_gap"]
        self.assertEqual(hb_source, [])
        # The recovery batch no longer contains the pre-spike bucket key.
        rec_batch = next(b for b in agent.gateway.batches
                         if b["phase"] == "recovery")
        self.assertNotIn(f"{PRE_BUCKET[0]}-{PRE_BUCKET[1]}",
                         rec_batch["buckets"]["cpu.usage_pct"])

    def test_fixed_still_alerts_sustained_disk_condition(self):
        rec_disk = [a for a in self.fixed["result"]["recovery_alerts"]
                    if a.rule_id == "disk_critical"]
        self.assertTrue(rec_disk)
        self.assertLessEqual(rec_disk[0].start_ms, ORIGIN + 480_000 + 60_000)

    def test_true_zero_and_missing_slot_remain_distinct(self):
        zg = self.summary["zero_gap"]
        for strategy in ("fixed", "hybrid"):
            audit = zg[strategy]
            self.assertEqual(audit["count"], 5)       # one of six slots missing
            self.assertEqual(audit["avg"], 0.0)       # the five observed are zero
            self.assertTrue(audit["zero_seen"])
            self.assertEqual(audit["classification"],
                             "observed_zero_with_one_missing_native_slot")

    def test_dilution_math_measured_from_shared_accumulator(self):
        dil = self.summary["dilution"]
        self.assertFalse(dil["pre_spike"]["avg_crosses_threshold"])
        self.assertFalse(dil["post_spike"]["avg_crosses_threshold"])
        self.assertLess(dil["pre_spike"]["bucket_avg"], 85.0)
        self.assertLess(dil["post_spike"]["bucket_avg"], 85.0)
        self.assertGreaterEqual(dil["pre_spike"]["spike_peak"], 85.0)
        self.assertGreaterEqual(dil["post_spike"]["spike_peak"], 85.0)

    def test_hybrid_pinned_tier_rescues_sequences_that_fixed_lost(self):
        f_counts = self.fixed["recon"]["counts"]
        h_counts = self.hybrid["recon"]["counts"]
        f_lost = self.fixed["agent"].ledger.all_lost_seqs()
        h_lost = self.hybrid["agent"].ledger.all_lost_seqs()
        # Same bucket bytes/quota -> identical eviction decisions; the only
        # difference is the protected pointwise tier removing seqs from lost.
        self.assertEqual(f_counts["explicitly_dropped"], len(f_lost))
        self.assertEqual(h_counts["explicitly_dropped"], len(h_lost))
        self.assertGreater(len(f_lost), len(h_lost))
        rescued = f_lost - h_lost
        self.assertEqual(len(rescued), len(f_lost) - len(h_lost))
        # The headline evidence sequences are all rescued by the hybrid tier.
        self.assertTrue(PRE_SEQS <= rescued)
        self.assertTrue(POST_SEQS <= rescued)
        self.assertIn(TX_PEAK_SEQ, rescued)
        # Deterministic accounting of this fixture + tuned policy:
        # fixed loses 470 seqs; hybrid loses 173; the pinned tier rescues 297.
        self.assertEqual((len(f_lost), len(h_lost), len(rescued)),
                         (470, 173, 297))
        self.assertEqual(h_counts["pinned_raw"], 376)

    def test_artifacts_and_audit_files_written(self):
        for name in ("comparison_report.md", "verification.json",
                     "drift_check.json", "zero_gap_check.json",
                     "dilution_check.json", "alerts_fixed.json",
                     "alerts_hybrid.json", "recovery_alerts_fixed.json",
                     "recovery_alerts_hybrid.json",
                     "reconciliation_fixed.json",
                     "reconciliation_hybrid.json",
                     "drop_ledger_fixed.jsonl", "drop_ledger_hybrid.jsonl"):
            self.assertTrue((self.out / name).exists(), msg=name)
        # The real state trees contain persisted store + ledger + gateway.
        for strategy in ("fixed", "hybrid"):
            root = self.out / "artifacts" / strategy
            self.assertTrue((root / "data" / "store" / "buckets.json").exists())
            self.assertTrue((root / "data" / "store" / "pinned.jsonl").exists())
            self.assertTrue((root / "ledger" / "drop_ledger.jsonl").exists())
            self.assertTrue((root / "gateway" / "deliveries.jsonl").exists())


class TestCliEntryPoints(unittest.TestCase):
    def test_compare_cli_exits_zero_and_writes_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "cli-out"
            proc = subprocess.run(
                [sys.executable, "-m", "metric_agent.cli", "compare",
                 "--records", str(RECORDS), "--truth", str(TRUTH),
                 "--out", str(out)],
                cwd=str(REPO), capture_output=True, text=True, timeout=300)
            self.assertEqual(proc.returncode, 0,
                             msg=f"stdout={proc.stdout}\nstderr={proc.stderr}")
            v = json.loads((out / "verification.json").read_text(encoding="utf-8"))
            self.assertTrue(v["all_passed"])
            self.assertEqual(v["passed"], v["total_checks"])

    def test_scenario_module_regenerates_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.run(
                [sys.executable, "-m", "metric_agent.scenario", tmp],
                cwd=str(REPO), capture_output=True, text=True, timeout=120)
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            lines = (Path(tmp) / "scenario_records.jsonl").read_text(
                encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 727)
            self.assertTrue((Path(tmp) / "ground_truth.json").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
