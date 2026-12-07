"""Run the full recorded scenario through both retention strategies and
produce the comparison report + machine-checked verification.

This is the "对照 ... 核对 ..." entry point: same records, same shared
interval grid, same disk/quota pressure, two retention policies.  Every
assertion is recorded in ``verification.json`` and the process exits non-zero
if any expected outcome fails.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import asdict
from pathlib import Path
from typing import Any, Optional

from .agent import Agent
from .intervals import BucketAccumulator, Interval, TimeGrid
from .model import AgentConfig
from .scenario import GRID_ORIGIN_MS, build_scenario, load_records, write_fixture

# Tuned so the pressure dynamics are observable inside the 30-minute trace:
# the bucket retention budget keeps a rolling ~45 bucket records (~11 grid
# intervals x 4 metrics); the physical simulated disk has room for the hybrid
# protected tier after compaction.
DEFAULT_QUOTA_BYTES = 9_000
DEFAULT_DISK_CAPACITY = 192 * 1024
DEFAULT_EXTERNAL_USED = 96 * 1024


class Check:
    def __init__(self, cid: str, name: str, passed: bool, detail: str,
                 expected: Any = None, actual: Any = None):
        self.cid = cid
        self.name = name
        self.passed = bool(passed)
        self.detail = detail
        self.expected = expected
        self.actual = actual

    def to_dict(self) -> dict[str, Any]:
        return {
            "cid": self.cid, "name": self.name, "passed": self.passed,
            "detail": self.detail, "expected": self.expected, "actual": self.actual,
        }


def _alerts_json(alerts) -> list[dict[str, Any]]:
    return [a.to_json() for a in alerts]


def _alert_by_rule(alerts: list, rule_id: str) -> list:
    return [a for a in alerts if a.rule_id == rule_id]


def _rel(ms: int, origin: int) -> int:
    return ms - origin


def run_strategy(strategy: str, records: list[dict], truth: dict, out_root: Path,
                  quota: int = DEFAULT_QUOTA_BYTES) -> dict[str, Any]:
    state_dir = out_root / "artifacts" / strategy
    shutil.rmtree(state_dir, ignore_errors=True)
    cfg = AgentConfig(
        strategy=strategy,
        state_dir=str(state_dir),
        aggregate_quota_bytes=quota,
        disk_capacity_bytes=DEFAULT_DISK_CAPACITY,
        external_disk_used_bytes=DEFAULT_EXTERNAL_USED,
    )
    agent = Agent(cfg, truth["grid_origin_ms"])
    for rec in records:
        agent.process_record(rec)
    result = agent.finalize()
    recon = agent.reconcile()

    # Persist the top-level JSON evidence files.
    (out_root / f"alerts_{strategy}.json").write_text(
        json.dumps(_alerts_json(result["alerts"]), ensure_ascii=False, indent=1, sort_keys=True),
        encoding="utf-8")
    (out_root / f"recovery_alerts_{strategy}.json").write_text(
        json.dumps(_alerts_json(result["recovery_alerts"]), ensure_ascii=False, indent=1, sort_keys=True),
        encoding="utf-8")
    (out_root / f"reconciliation_{strategy}.json").write_text(
        json.dumps(recon, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    shutil.copyfile(state_dir / "ledger" / "drop_ledger.jsonl",
                    out_root / f"drop_ledger_{strategy}.jsonl")

    gateway_summary = [
        {k: v for k, v in b.items() if k in ("batch_id", "phase", "trigger_t_ms", "bytes", "counts")}
        for b in agent.gateway.batches
    ]
    (out_root / f"gateway_{strategy}.json").write_text(
        json.dumps(gateway_summary, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")

    return {
        "strategy": strategy,
        "agent": agent,
        "result": result,
        "recon": recon,
        "gateway_summary": gateway_summary,
    }


def drift_audit(bundle_hybrid: dict, truth: dict) -> dict[str, Any]:
    origin = truth["grid_origin_ms"]
    grid = TimeGrid(truth["bucket_step_ms"], origin_ms=origin)
    by_seq = {s.seq: s for s in bundle_hybrid["agent"].all_samples}
    max_err = 0
    errors: list[dict] = []
    misaligned_raw = 0
    misaligned_corrected = 0
    for t in truth["samples"]:
        s = by_seq.get(t["seq"])
        if s is None:
            continue
        err = abs(s.t - t["t_true_ms"])
        max_err = max(max_err, err)
        if err > 50:
            errors.append({"seq": t["seq"], "metric": t["metric"], "err_ms": err})
        if grid.bucket_start(s.t_dev) != grid.bucket_start(t["t_true_ms"]):
            misaligned_raw += 1
        if grid.bucket_start(s.t) != grid.bucket_start(t["t_true_ms"]):
            misaligned_corrected += 1
    return {
        "samples_checked": len(truth["samples"]),
        "max_correction_error_ms": max_err,
        "samples_misbucketed_without_correction": misaligned_raw,
        "samples_misbucketed_after_correction": misaligned_corrected,
        "errors_over_50ms": errors[:20],
    }


def zero_gap_audit(bundle: dict, truth: dict) -> dict[str, Any]:
    """Audit the tx bucket containing the missing t=800s slot.

    Uses the recovery-checkpoint snapshot (the bucket is still present at
    reconnect); the final rolling quota window may have evicted it later,
    which is itself recorded in the drop ledger.
    """
    origin = truth["grid_origin_ms"]
    missing_t = truth["expected"]["missing_tx_slot_ms"]
    grid = TimeGrid(60_000, origin_ms=origin)
    iv = grid.interval_at(missing_t)
    key = f"{iv.start_ms}-{iv.end_ms}"
    d: Optional[dict] = None
    source = "none"
    snap = bundle["agent"].recovery_store_snapshot
    if snap is not None:
        d = snap["buckets"].get("net.tx_errors", {}).get(key)
        if d is not None:
            source = "recovery_checkpoint_snapshot"
    if d is None:
        rec = bundle["agent"].store.buckets.get("net.tx_errors", {}).get(iv.key())
        if rec is not None:
            d = rec.to_dict()
            source = "final_store"
    if d is None:
        return {"bucket_interval": [iv.start_ms, iv.end_ms], "found": False, "source": source}
    zero_seen = bool(d.get("zero_seen", d.get("min") == 0.0 and d.get("count", 0) > 0))
    return {
        "bucket_interval": [iv.start_ms, iv.end_ms],
        "missing_slot_ms": missing_t,
        "source": source,
        "count": d["count"],
        "avg": d["avg"],
        "min": d.get("min"),
        "zero_seen": zero_seen,
        "source_seqs": d.get("source_seqs"),
        "classification": "observed_zero_with_one_missing_native_slot"
        if d["count"] == 5 and d["avg"] == 0.0 else "unexpected",
    }


def _eviction_for_interval(bundle: dict, metric: str, start: int, end: int) -> list:
    return [
        r for r in bundle["agent"].ledger.records
        if r.reason == "quota_eviction" and r.metric == metric
        and r.interval_start_ms == start and r.interval_end_ms == end
    ]


def dilution_audit(truth: dict) -> dict[str, Any]:
    """What plain 60s mean downsampling does to the two short spike windows.

    Computed with the shared :class:`BucketAccumulator` over the ground-truth
    samples, so the dilution effect is measured even when the bucket was
    later evicted by quota pressure.
    """
    origin = truth["grid_origin_ms"]
    grid = TimeGrid(60_000, origin_ms=origin)
    out: dict[str, Any] = {}
    for key in ("pre_spike", "post_spike"):
        win = truth["expected"][key]
        iv = grid.interval_at(win["t_start_ms"])
        acc = BucketAccumulator(iv)
        for s in truth["samples"]:
            if s["metric"] == "cpu.usage_pct" and iv.contains(s["t_true_ms"]):
                acc.add(s["value"], s["t_true_ms"])
        out[key] = {
            "bucket_interval_ms": [iv.start_ms, iv.end_ms],
            "sample_count": acc.count,
            "bucket_avg": round(acc.avg, 2) if acc.avg is not None else None,
            "bucket_max": acc.max,
            "spike_peak": max(win["values"]),
            "alert_threshold": 85.0,
            "avg_crosses_threshold": bool(acc.avg is not None and acc.avg >= 85.0),
        }
    return out


def run_comparison(records_path: Optional[str | Path] = None,
                   truth_path: Optional[str | Path] = None,
                   out_dir: str | Path = "output") -> dict[str, Any]:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    data_dir = Path("scenarios/data")
    if records_path is None:
        records_path = data_dir / "scenario_records.jsonl"
    if truth_path is None:
        truth_path = data_dir / "ground_truth.json"
    if not Path(records_path).exists() or not Path(truth_path).exists():
        write_fixture(data_dir)

    records = load_records(records_path)
    truth = json.loads(Path(truth_path).read_text(encoding="utf-8"))
    origin = truth["grid_origin_ms"]
    exp = truth["expected"]
    pre_seqs = set(exp["pre_spike"]["seqs"])
    post_seqs = set(exp["post_spike"]["seqs"])
    tx_peak_seq = exp["tx_burst"]["peak_seq"][0]
    hb_gap_start, hb_gap_end = exp["heartbeat_source_gaps"]["intervals_ms"][0]
    # The 60s bucket containing the pre spike, via the shared grid.
    bucket_grid = TimeGrid(60_000, origin_ms=origin)
    pre_iv = bucket_grid.interval_at(exp["pre_spike"]["t_start_ms"])

    fixed = run_strategy("fixed", records, truth, out)
    hybrid = run_strategy("hybrid", records, truth, out)
    drift = drift_audit(hybrid, truth)
    zg_fixed = zero_gap_audit(fixed, truth)
    zg_hybrid = zero_gap_audit(hybrid, truth)
    dil = dilution_audit(truth)
    (out / "drift_check.json").write_text(
        json.dumps(drift, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    (out / "zero_gap_check.json").write_text(
        json.dumps({"fixed": zg_fixed, "hybrid": zg_hybrid}, ensure_ascii=False,
                   indent=1, sort_keys=True), encoding="utf-8")
    (out / "dilution_check.json").write_text(
        json.dumps(dil, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")

    checks: list[Check] = []

    def check(cid: str, name: str, cond: bool, detail: str, expected=None, actual=None):
        checks.append(Check(cid, name, cond, detail, expected, actual))

    # --- fixture / drift -------------------------------------------------
    check("C01", "scenario record trace loaded", len(records) == 727,
          f"{len(records)} records (720 samples + 7 control/anchor)", 727, len(records))
    check("C02", "drift correction aligns every sample to ground truth",
          drift["max_correction_error_ms"] <= 50 and not drift["errors_over_50ms"],
          f"max correction error {drift['max_correction_error_ms']} ms over "
          f"{drift['samples_checked']} samples", "<=50ms", drift["max_correction_error_ms"])
    check("C03", "clock drift would mis-bucket uncorrected timestamps",
          drift["samples_misbucketed_without_correction"] > 0
          and drift["samples_misbucketed_after_correction"] == 0,
          f"uncorrected mis-buckets={drift['samples_misbucketed_without_correction']}; "
          f"after correction={drift['samples_misbucketed_after_correction']}",
          "raw>0, corrected=0", drift)

    # --- accounting ------------------------------------------------------
    for b in (fixed, hybrid):
        r = b["recon"]
        check(f"C04-{b['strategy']}", f"{b['strategy']}: every metric seq accounted",
              r["fully_accounted"],
              f"counts={r['counts']}", "unaccounted=0", r["counts"])

    # --- explicit drops of the pre-spike bucket --------------------------
    f_pre_drops = _eviction_for_interval(fixed, "cpu.usage_pct",
                                         pre_iv.start_ms, pre_iv.end_ms)
    f_pre_lost = set()
    f_pre_triggers = []
    for d in f_pre_drops:
        f_pre_lost.update(d.lost_seqs)
        f_pre_triggers.append(d.trigger_t_ms)
    check("C05", "fixed: pre-failure spike bucket explicitly evicted under disk pressure",
          bool(f_pre_drops) and pre_seqs <= f_pre_lost,
          f"eviction entries for cpu {pre_iv}: {len(f_pre_drops)}; "
          f"pre spike seqs {sorted(pre_seqs)} lost={sorted(pre_seqs & f_pre_lost)}; "
          f"trigger times rel={[t-origin for t in f_pre_triggers]}",
          f"ledger entry covering {sorted(pre_seqs)}",
          [d.drop_id for d in f_pre_drops])
    recovery_deadline = exp["outage_window_ms"][1]  # T0+1100000
    check("C06", "fixed: pre-spike drop happened at/before network recovery",
          bool(f_pre_triggers) and min(f_pre_triggers) <= recovery_deadline + 1000,
          f"earliest trigger rel={min(f_pre_triggers)-origin if f_pre_triggers else None} ms; "
          f"recovery rel={recovery_deadline-origin} ms",
          f"<= {recovery_deadline-origin}ms",
          [t - origin for t in f_pre_triggers])

    h_pinned = hybrid["agent"].store.pinned_seqs()
    h_lost = hybrid["agent"].ledger.all_lost_seqs()
    check("C07", "hybrid: pre-failure spike kept pointwise (not dropped)",
          pre_seqs <= h_pinned and not (pre_seqs & h_lost),
          f"pre seqs pinned={sorted(pre_seqs & h_pinned)}; "
          f"pre seqs in ledger lost={sorted(pre_seqs & h_lost)}",
          f"all {sorted(pre_seqs)} pinned",
          {"pinned": sorted(pre_seqs & h_pinned), "lost": sorted(pre_seqs & h_lost)})

    # --- alerts: hybrid --------------------------------------------------
    h_alerts = hybrid["result"]["alerts"]
    h_pre = [a for a in _alert_by_rule(h_alerts, "cpu_spike")
             if a.start_ms == exp["pre_spike"]["t_start_ms"]]
    check("C08", "hybrid alerts PRE-failure CPU spike with exact evidence",
          len(h_pre) == 1 and set(h_pre[0].evidence_seqs) == pre_seqs
          and h_pre[0].resolution == "point" and h_pre[0].cause == "source_anomaly",
          f"cpu_spike pre alerts={[(a.start_ms-origin, a.evidence_seqs, a.resolution) for a in h_pre]}",
          f"one point alert evidence={sorted(pre_seqs)}",
          [a.to_json() for a in h_pre])

    h_post = [a for a in _alert_by_rule(h_alerts, "cpu_spike")
              if a.start_ms == exp["post_spike"]["t_start_ms"]]
    check("C09", "hybrid alerts POST-recovery CPU spike with exact evidence",
          len(h_post) == 1 and set(h_post[0].evidence_seqs) == post_seqs,
          f"cpu_spike post alerts={[(a.start_ms-origin, a.evidence_seqs) for a in h_post]}",
          f"evidence={sorted(post_seqs)}", [a.to_json() for a in h_post])

    h_hb = [a for a in _alert_by_rule(h_alerts, "heartbeat_missing")
            if a.cause == "source_gap" and a.start_ms == hb_gap_start]
    check("C10", "hybrid detects the real heartbeat slot gap (660-690s), not zero-fill",
          len(h_hb) == 1 and h_hb[0].end_ms == hb_gap_end
          and h_hb[0].resolution == "coverage",
          f"heartbeat alerts={[(a.start_ms-origin, a.end_ms-origin, a.cause) for a in _alert_by_rule(h_alerts,'heartbeat_missing')]}",
          f"source_gap [{hb_gap_start-origin},{hb_gap_end-origin})",
          [a.to_json() for a in h_hb])

    h_tx = [a for a in _alert_by_rule(h_alerts, "tx_errors_burst")]
    check("C11", "hybrid alerts the tx error burst via retained point",
          len(h_tx) >= 1 and any(tx_peak_seq in a.evidence_seqs for a in h_tx),
          f"tx alerts evidence={[a.evidence_seqs for a in h_tx]}",
          f"contains peak seq {tx_peak_seq}", [a.to_json() for a in h_tx])

    h_disk = _alert_by_rule(h_alerts, "disk_critical")
    check("C12", "hybrid disk-critical alert covers the 480s onset",
          any(a.start_ms <= exp["disk_critical_start_ms"] + 1000 for a in h_disk)
          and any(a.cause == "source_anomaly" for a in h_disk),
          f"disk alerts={[(a.start_ms-origin, a.end_ms-origin, a.resolution) for a in h_disk]}",
          f"onset <= {exp['disk_critical_start_ms']-origin}ms",
          [a.to_json() for a in h_disk])

    h_rec = hybrid["result"]["recovery_alerts"]
    check("C13", "hybrid recovery checkpoint already carries pre-spike + heartbeat gap",
          any(a.rule_id == "cpu_spike" and a.start_ms == exp["pre_spike"]["t_start_ms"]
              for a in h_rec)
          and any(a.rule_id == "heartbeat_missing" and a.cause == "source_gap" for a in h_rec),
          f"recovery rules={[(a.rule_id, a.cause, a.start_ms-origin) for a in h_rec]}",
          "cpu_spike pre + heartbeat source_gap at recovery",
          [a.to_json() for a in h_rec])

    # --- alerts: fixed ---------------------------------------------------
    f_alerts = fixed["result"]["alerts"]
    f_cpu = _alert_by_rule(f_alerts, "cpu_spike")
    f_cpu_rec = _alert_by_rule(fixed["result"]["recovery_alerts"], "cpu_spike")
    check("C14", "fixed downsampling misses BOTH short CPU spikes (avg dilution + eviction)",
          len(f_cpu) == 0 and len(f_cpu_rec) == 0,
          f"final cpu alerts={len(f_cpu)}; recovery cpu alerts={len(f_cpu_rec)}; "
          f"pre bucket avg={_bucket_avg(fixed, 'cpu.usage_pct', pre_iv)}",
          "0 cpu spike alerts",
          {"final": [a.to_json() for a in f_cpu], "recovery": [a.to_json() for a in f_cpu_rec]})

    f_hb_source = [a for a in _alert_by_rule(f_alerts, "heartbeat_missing")
                   if a.cause == "source_gap"]
    f_hb_ret = [a for a in _alert_by_rule(f_alerts, "heartbeat_missing")
                if a.cause in ("retention_gap", "mixed_gap")]
    check("C15", "fixed cannot see the 30s heartbeat hole at 60s avg resolution; "
                 "its heartbeat gaps are classified as our own eviction",
          len(f_hb_source) == 0 and len(f_hb_ret) >= 1 and all(a.drop_refs for a in f_hb_ret),
          f"source-gap alerts={len(f_hb_source)}; retention-gap alerts="
          f"{[(a.start_ms-origin, a.end_ms-origin, a.drop_refs) for a in f_hb_ret]}",
          "0 source gaps; >=1 retention_gap with ledger refs",
          [a.to_json() for a in f_hb_ret])

    f_disk_rec = _alert_by_rule(fixed["result"]["recovery_alerts"], "disk_critical")
    check("C16", "fixed still alerts the SUSTAINED disk condition at recovery",
          len(f_disk_rec) >= 1 and f_disk_rec[0].start_ms <= exp["disk_critical_start_ms"] + 60_000,
          f"fixed recovery disk={[(a.start_ms-origin, a.end_ms-origin, a.resolution) for a in f_disk_rec]}",
          "disk_critical episode near 480s onset",
          [a.to_json() for a in f_disk_rec])

    # --- zero vs gap -----------------------------------------------------
    check("C17", "true zero stays distinct from missing slot (tx bucket at t=800 gap)",
          zg_fixed.get("count") == 5 and zg_fixed.get("avg") == 0.0
          and zg_fixed.get("zero_seen") is True
          and zg_hybrid.get("count") == 5 and zg_hybrid.get("avg") == 0.0,
          f"fixed={zg_fixed.get('classification')} count={zg_fixed.get('count')} avg={zg_fixed.get('avg')}; "
          f"hybrid count={zg_hybrid.get('count')} avg={zg_hybrid.get('avg')}",
          "count=5 (one missing slot), avg=0 observed zero",
          {"fixed": zg_fixed, "hybrid": zg_hybrid})

    # --- dilution math (independent of later eviction) ------------------
    d_pre, d_post = dil["pre_spike"], dil["post_spike"]
    check("C19", "plain 60s averaging mathematically hides both spikes below threshold",
          d_pre["avg_crosses_threshold"] is False and d_post["avg_crosses_threshold"] is False
          and d_pre["spike_peak"] >= 85 and d_post["spike_peak"] >= 85
          and d_pre["bucket_max"] >= 85 and d_post["bucket_max"] >= 85,
          f"pre bucket avg={d_pre['bucket_avg']} (peak {d_pre['spike_peak']}); "
          f"post bucket avg={d_post['bucket_avg']} (peak {d_post['spike_peak']}); "
          f"threshold=85; bucket counts {d_pre['sample_count']}/{d_post['sample_count']}",
          "both avgs < 85 while raw peaks >= 85", dil)

    # --- recovery delivery ----------------------------------------------
    h_rec_batch = next((b for b in hybrid["agent"].gateway.batches if b["phase"] == "recovery"), None)
    f_rec_batch = next((b for b in fixed["agent"].gateway.batches if b["phase"] == "recovery"), None)
    h_pinned_delivered = {s["seq"] for b in hybrid["agent"].gateway.batches
                           if b["phase"] == "recovery" for s in b["pinned"]}
    f_cpu_buckets_rec = f_rec_batch["buckets"].get("cpu.usage_pct", {}) if f_rec_batch else {}
    check("C18", "recovery delivery: hybrid ships pre-spike raw points; fixed has no "
                 "pre-spike bucket (evicted)",
          pre_seqs <= h_pinned_delivered
          and f"{pre_iv.start_ms}-{pre_iv.end_ms}" not in f_cpu_buckets_rec,
          f"hybrid recovery pinned contains pre={sorted(pre_seqs & h_pinned_delivered)}; "
          f"fixed recovery cpu bucket keys={sorted(f_cpu_buckets_rec.keys())}",
          "hybrid delivers pre seqs; fixed recovery lacks pre bucket key",
          {"hybrid_pre_delivered": sorted(pre_seqs & h_pinned_delivered),
           "fixed_pre_bucket_present": f"{pre_iv.start_ms}-{pre_iv.end_ms}" in f_cpu_buckets_rec})

    # --- report ----------------------------------------------------------
    report_md = render_report(records, truth, fixed, hybrid, drift, zg_fixed, zg_hybrid,
                              checks, dil)
    (out / "comparison_report.md").write_text(report_md, encoding="utf-8")
    verification = {
        "total_checks": len(checks),
        "passed": sum(c.passed for c in checks),
        "failed": sum(not c.passed for c in checks),
        "all_passed": all(c.passed for c in checks),
        "checks": [c.to_dict() for c in checks],
    }
    (out / "verification.json").write_text(
        json.dumps(verification, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    return {"verification": verification, "report_path": out / "comparison_report.md",
            "fixed": fixed, "hybrid": hybrid, "drift": drift, "dilution": dil,
            "zero_gap": {"fixed": zg_fixed, "hybrid": zg_hybrid}}


def _bucket_avg(bundle: dict, metric: str, iv: Interval) -> Optional[float]:
    rec = bundle["agent"].store.buckets.get(metric, {}).get(iv.key())
    return rec.acc.avg if rec else None


# ---------------------------------------------------------------------------
def _fmt_ms_rel(ms: int, origin: int) -> str:
    return f"{(ms - origin) / 1000:.0f}s"


def _ledger_table(bundle: dict, origin: int, max_rows: int = 60) -> str:
    rows = [r for r in bundle["agent"].ledger.records if r.reason == "quota_eviction"]
    lines = ["| drop_id | metric | interval (rel) | source seqs | lost seqs | bytes |",
             "|---|---|---|---|---|---|"]
    for r in rows[:max_rows]:
        interval = (f"{_fmt_ms_rel(r.interval_start_ms, origin)}–"
                    f"{_fmt_ms_rel(r.interval_end_ms, origin)}") if r.interval_start_ms else "-"
        lines.append(f"| {r.drop_id} | {r.metric} | {interval} | "
                     f"{len(r.source_seqs)} | {len(r.lost_seqs)} | {r.bytes_freed} |")
    if len(rows) > max_rows:
        lines.append(f"| … | | | {len(rows) - max_rows} more entries in "
                     f"`drop_ledger_{bundle['strategy']}.jsonl` | | |")
    return "\n".join(lines)


def _alerts_table(alerts, origin: int) -> str:
    if not alerts:
        return "| (no alerts) | | | | | |"
    lines = ["| id | rule | resolution | cause | interval (rel) | evidence seqs | ledger refs |",
             "|---|---|---|---|---|---|---|"]
    for a in alerts:
        ev = ",".join(map(str, a.evidence_seqs[:8])) + ("…" if len(a.evidence_seqs) > 8 else "")
        refs = ",".join(a.drop_refs[:4]) + ("…" if len(a.drop_refs) > 4 else "")
        lines.append(
            f"| {a.alert_id} | {a.rule_id} | {a.resolution} | {a.cause} | "
            f"{_fmt_ms_rel(a.start_ms, origin)}–{_fmt_ms_rel(a.end_ms, origin)} | "
            f"{ev or '—'} ({len(a.evidence_seqs)}) | {refs or '—'} ({len(a.drop_refs)}) |")
    return "\n".join(lines)


def render_report(records, truth, fixed, hybrid, drift, zg_fixed, zg_hybrid,
                  checks: list[Check], dil: Optional[dict] = None) -> str:
    origin = truth["grid_origin_ms"]
    exp = truth["expected"]
    pre_seqs = set(exp["pre_spike"]["seqs"])
    post_seqs = set(exp["post_spike"]["seqs"])
    tx_peak_seq = exp["tx_burst"]["peak_seq"][0]
    hb_gap_start, hb_gap_end = exp["heartbeat_source_gaps"]["intervals_ms"][0]
    n_pass = sum(c.passed for c in checks)
    status = "✅ ALL CHECKS PASSED" if n_pass == len(checks) else f"❌ {len(checks)-n_pass} CHECK(S) FAILED"
    L: list[str] = []
    L.append("# 磁盘受限节点指标代理：固定降采样 vs 按异常保留 — 对照核对报告\n")
    L.append(f"场景 `{truth['scenario_id']}`；记录数 {len(records)}；"
             f"原生采样 10s，降采样桶 60s；时间原点 `{origin}`。\n")
    L.append(f"**核对结果：{status}（{n_pass}/{len(checks)}）**\n")

    L.append("## 1. 场景中注入的三类运行条件\n")
    L.append("- **时钟漂移 + 回拨**：设备钟先快 0.3%（+5s 偏移），t=850s 发生 NTP 回拨 30s 并改为快 0.1%；"
             "4 条 `clock_anchor` 记录用于分段校正。")
    L.append(f"- **断网**：t={_fmt_ms_rel(exp['outage_window_ms'][0], origin)} 至 "
             f"{_fmt_ms_rel(exp['outage_window_ms'][1], origin)} 网关不可达，代理本地缓存，"
             "t=1100s 恢复并 flush。")
    L.append(f"- **本地满盘**：t={_fmt_ms_rel(exp['disk_full_marker_ms'], origin)} 的 `disk_event=full` "
             "触发确定性 ENOSPC 压力路径，代理执行 compaction + 配额驱逐并写审计。")
    L.append("- **故障前后短尖峰**：t=300–320s CPU 86/98/91（故障前）；t=1150–1170s CPU 91/99/94 且 "
             "`net.tx_errors` 3/7/2（恢复后）。")
    L.append("- **心跳缺口与真零**：`node.heartbeat` 在 t=660/670/680s 三个槽位无源记录（真实缺口）；"
             "`net.tx_errors` 其余时刻均为显式 0，且 t=800s 该指标缺一条记录。\n")

    L.append("## 2. 共享时间间隔语义\n")
    L.append("缓存桶键、compaction 批次、告警窗口与心跳槽位全部由同一个 `TimeGrid(step, origin)` "
             "定义（`metric_agent/intervals.py`）；`Agent` 把**同一个** `bucket_grid` 实例传给 "
             "`RetentionStore` 与 `AlertEngine`。半开区间 `[start,end)`；无观测的桶/槽是 **gap**，"
             "绝不补 0；值为 0 的观测是 `observed_zero`。时钟先经 `ClockCorrector` 按锚点分段校正到"
             "规范时间轴，再进入网格。\n")
    L.append(f"漂移校正核对：{drift['samples_checked']} 个样本最大校正误差 "
             f"**{drift['max_correction_error_ms']} ms**；不校正时 "
             f"**{drift['samples_misbucketed_without_correction']}** 个样本落入错误 60s 桶，"
             f"校正后误桶数 **{drift['samples_misbucketed_after_correction']}**。\n")

    for b in (fixed, hybrid):
        L.append(f"## 3. 策略 `{b['strategy']}` 运行结果\n")
        rs = b["result"]
        L.append("### 3.1 恢复后（end-of-replay 全量保留数据）告警\n")
        L.append(_alerts_table(rs["alerts"], origin) + "\n")
        L.append("### 3.2 网络恢复检查点（t=1100s flush 时，缓存中实际保留的数据）告警\n")
        L.append(_alerts_table(rs["recovery_alerts"], origin) + "\n")
        L.append("### 3.3 缓存 / 磁盘 / 审计\n")
        d = rs["disk"]; s = rs["store_stats"]; ls = rs["ledger_summary"]
        L.append(f"- 磁盘模拟：容量 {d['capacity_bytes']} B，外部占用 {d['external_used_bytes']} B，"
                 f"代理数据占用 {d['agent_used_bytes']} B，剩余 {d['free_bytes']} B；"
                 f"ENOSPC 处理次数 {d['disk_full_handling_events']}（含 marker 注入）。")
        L.append(f"- 留存：桶记录 {s['bucket_records']} 条（桶区 {s['bucket_zone_bytes']} B，"
                 f"配额 {DEFAULT_QUOTA_BYTES} B）；点级保护点 {s['pinned_points']} 个"
                 f"（保护区分 {s['pinned_zone_bytes']} B）。")
        L.append(f"- 账本：{ls['total_entries']} 条；"
                 + "; ".join(f"{reason}: {v['entries']} 条 / 覆盖 {v['source_records']} 源记录 / "
                             f"最终丢失 {v['lost_records']} 源序列 / 释放 {v['bytes_freed']} B"
                             for reason, v in ls["by_reason"].items()))
        L.append(f"- 对账：总样本 {b['recon']['total_metric_samples']}， disposition="
                 f"{b['recon']['counts']}；完全对账={b['recon']['fully_accounted']}。")
        L.append(f"- Flush 批次：{[(f['phase'], f['counts']['bucket_records'], f['counts']['pinned_points']) for f in rs['flushes']]}\n")
        L.append("### 3.4 明确丢弃明细（quota_eviction，前 60 条；全量见 JSONL）\n")
        L.append(_ledger_table(b, origin) + "\n")

    L.append("## 4. 两种策略的关键对照结论\n")
    L.append("| 核对项 | 固定降采样 fixed | 按异常保留 hybrid |")
    L.append("|---|---|---|")
    if dil is not None:
        dp, dq = dil["pre_spike"], dil["post_spike"]
        dil_pre = (f"60s 桶均值 **{dp['bucket_avg']}%**（{dp['sample_count']} 点，"
                   f"峰值 {dp['spike_peak']}）< 85 阈值，稀释数学成立（C19）")
        dil_post = (f"60s 桶均值 **{dq['bucket_avg']}%**（{dq['sample_count']} 点，"
                    f"峰值 {dq['spike_peak']}）< 85，无告警（C14/C19）")
    else:
        dil_pre = "60s 均值稀释到阈值下（C19）"
        dil_post = "桶均值低于 85%，无告警（C14）"
    L.append(f"| 故障前 CPU 尖峰 (t=300–320) | {dil_pre}；含该尖峰的桶随后被配额驱逐，"
             f"seq {sorted(pre_seqs)} 进入 `lost_seqs`（C05/C06） | 尖峰窗口点级保留，"
             f"seq {sorted(pre_seqs)} 全部 pinned，告警证据精确到 seq（C07/C08） |")
    L.append(f"| 恢复后 CPU 尖峰 (t=1150–1170) | {dil_post} | 点级告警，"
             f"证据 seq {sorted(post_seqs)}（C09） |")
    L.append(f"| 心跳 660–690s 三槽缺口 | 60s 均值视图看不到 30s 孔洞；被驱逐的旧心跳桶只产生 "
             f"`retention_gap` 数据丢失通知（带 ledger refs，C15） | 10s 槽位覆盖检查直接报 "
             f"`source_gap` [{_fmt_ms_rel(hb_gap_start, origin)},{_fmt_ms_rel(hb_gap_end, origin)})（C10） |")
    L.append("| 持续磁盘临界 (t≥480) | 桶均值仍超 95，恢复检查点即告警（C16）；终态证据随滚动驱逐只余尾部 | "
             " onset 点级窗口 + 桶证据合并，覆盖 480s 起（C12） |")
    L.append("| tx 错误突发 (t=1160, 值 7) | 60s 均值=2 < 阈值 5，漏报 | 点级保留峰值 seq "
             f"{tx_peak_seq}，告警（C11） |")
    L.append(f"| 真零 vs 缺样 (t=800 缺 tx) | 桶 count=5、avg=0、`zero_seen=true`（C17） | 同左 |")
    L.append(f"| 明确丢弃总量 | 最终 {fixed['recon']['counts']['explicitly_dropped']} 个源序列被驱逐丢失，"
             f"{fixed['recon']['counts']['in_aggregate_bucket']} 个仍在桶中 | "
             f"{hybrid['recon']['counts']['explicitly_dropped']} 个丢失；"
             f"{hybrid['recon']['counts']['pinned_raw']} 个点级保留（其中 {fixed['recon']['counts']['explicitly_dropped'] - hybrid['recon']['counts']['explicitly_dropped']} "
             "个本会被驱逐的序列由 pinned 层救回） |")
    L.append("")
    L.append("## 5. 验证检查清单\n")
    L.append("| ID | 检查 | 结果 | 说明 |")
    L.append("|---|---|---|---|")
    for c in checks:
        L.append(f"| {c.cid} | {c.name} | {'✅' if c.passed else '❌'} | {c.detail.replace('|', '/')} |")
    L.append("")
    L.append("## 6. 复现\n")
    L.append("```bash")
    L.append("python3 -m metric_agent.scenario scenarios/data   # 重新生成确定性记录（可选，仓库已含）")
    L.append("python3 -m metric_agent.cli compare --records scenarios/data/scenario_records.jsonl "
             "--truth scenarios/data/ground_truth.json --out output")
    L.append("python3 -m unittest discover -s tests -v")
    L.append("```\n")
    L.append("产物：`output/comparison_report.md`、`output/verification.json`、"
             "`output/alerts_{fixed,hybrid}.json`、`output/recovery_alerts_{fixed,hybrid}.json`、"
             "`output/drop_ledger_{fixed,hybrid}.jsonl`、`output/reconciliation_{fixed,hybrid}.json`、"
             "`output/drift_check.json`、`output/zero_gap_check.json`、`output/dilution_check.json`、"
             "`output/artifacts/<strategy>/`（真实缓存文件、账本、网关批次）。\n")
    return "\n".join(L)
