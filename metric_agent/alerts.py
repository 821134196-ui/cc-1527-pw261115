"""Alert evaluation over a retained store.

The engine is strategy-agnostic: it asks the store for pointwise pinned
samples and grid buckets and evaluates the shared :class:`Rule` definitions
against the finest resolution available.  Every alert carries the resolution
it was computed at (``point`` / ``bucket_avg`` / ``coverage``) and a cause:

* ``source_anomaly`` -- a real threshold crossing in the observations;
* ``source_gap`` -- expected data absent in the source record stream;
* ``retention_gap`` -- intervals missing because *our* retention layer
  explicitly evicted them (joined to the drop ledger).  Such an alert is a
  data-loss notice, never evidence of a node failure.

This join is what lets the post-recovery review answer both "what fired" and
"what did we explicitly throw away".
"""

from __future__ import annotations

from typing import Optional

from .intervals import CoverageMap, Interval, TimeGrid
from .ledger import DropLedger
from .model import Alert, Rule
from .retention import RetentionStore


def _op_ok(value: float, rule: Rule) -> bool:
    return value >= rule.threshold if rule.op == ">=" else value > rule.threshold  # type: ignore[operator]


class AlertEngine:
    def __init__(self, rules: list[Rule], native_grid: TimeGrid, bucket_grid: TimeGrid):
        self.rules = rules
        self.native_grid = native_grid
        self.bucket_grid = bucket_grid

    def evaluate(
        self,
        store: RetentionStore,
        ledger: DropLedger,
        span_start_ms: int,
        span_end_ms: int,
    ) -> list[Alert]:
        alerts: list[Alert] = []
        for rule in self.rules:
            if rule.kind == "threshold":
                alerts.extend(self._evaluate_threshold(rule, store))
            elif rule.kind == "heartbeat_gap":
                alerts.extend(self._evaluate_heartbeat(rule, store, ledger,
                                                       span_start_ms, span_end_ms))
        alerts.sort(key=lambda a: (a.start_ms, a.rule_id, a.end_ms))
        for i, a in enumerate(alerts, start=1):
            a.alert_id = f"A{i:03d}"
        return alerts

    # ------------------------------------------------------------------
    def _evaluate_threshold(self, rule: Rule, store: RetentionStore) -> list[Alert]:
        findings: list[Alert] = []

        # --- pointwise evaluation on protected raw samples -------------
        pts = [s for s in store.pinned_list(rule.metric)
               if rule.threshold is not None and _op_ok(s.value, rule)]
        pts.sort(key=lambda s: s.t)
        run: list = []

        def flush_run() -> None:
            if not run:
                return
            if len(run) >= rule.min_consecutive:
                start = run[0].t
                end = run[-1].t + rule.cadence_ms
                findings.append(Alert(
                    alert_id="", rule_id=rule.rule_id, severity=rule.severity,
                    metric=rule.metric, start_ms=start, end_ms=end,
                    resolution="point", cause="source_anomaly",
                    value=max(s.value for s in run),
                    evidence_seqs=[s.seq for s in run],
                    evidence_intervals=[[start, end]],
                    resolutions=["point"],
                    message=f"{rule.message} [pointwise {len(run)} samples, "
                            f"peak={max(s.value for s in run):g}]",
                ))
            run.clear()

        for s in pts:
            if run and s.t - run[-1].t > rule.cadence_ms * 1.5:
                flush_run()
            run.append(s)
        flush_run()

        # --- bucket-average evaluation (the fixed-downsample view) ----
        breached_buckets = [
            b for b in store.bucket_list(rule.metric)
            if b.acc.avg is not None and rule.threshold is not None
            and _op_ok(b.acc.avg, rule)
        ]
        breached_buckets.sort(key=lambda b: b.interval.start_ms)
        run_b: list = []

        def flush_bucket_run() -> None:
            if not run_b:
                return
            start = run_b[0].interval.start_ms
            end = run_b[-1].interval.end_ms
            seqs = sorted({seq for b in run_b for seq in b.source_seqs})
            peak_avg = max(b.acc.avg for b in run_b if b.acc.avg is not None)
            findings.append(Alert(
                alert_id="", rule_id=rule.rule_id, severity=rule.severity,
                metric=rule.metric, start_ms=start, end_ms=end,
                resolution="bucket_avg", cause="source_anomaly",
                value=peak_avg,
                evidence_seqs=seqs,
                evidence_intervals=[[b.interval.start_ms, b.interval.end_ms] for b in run_b],
                resolutions=["bucket_avg"],
                message=f"{rule.message} [60s bucket avg crossing, "
                        f"{len(run_b)} bucket(s), peak avg={peak_avg:g}]",
            ))
            run_b.clear()

        for b in breached_buckets:
            if run_b and b.interval.start_ms != run_b[-1].interval.end_ms:
                flush_bucket_run()
            run_b.append(b)
        flush_bucket_run()

        return self._merge_same_rule(findings)

    @staticmethod
    def _merge_same_rule(findings: list[Alert]) -> list[Alert]:
        """Merge point and bucket findings for one rule into episodes."""
        if not findings:
            return []
        findings.sort(key=lambda a: (a.start_ms, a.end_ms))
        merged: list[Alert] = []
        for f in findings:
            if merged and f.rule_id == merged[-1].rule_id and \
                    f.start_ms <= merged[-1].end_ms + 1:
                m = merged[-1]
                m.start_ms = min(m.start_ms, f.start_ms)
                m.end_ms = max(m.end_ms, f.end_ms)
                m.evidence_seqs = sorted(set(m.evidence_seqs) | set(f.evidence_seqs))
                m.evidence_intervals.extend(f.evidence_intervals)
                m.resolutions = sorted(set(m.resolutions) | set(f.resolutions))
                vals = [v for v in (m.value, f.value) if v is not None]
                m.value = max(vals) if vals else None
                m.resolution = "point" if "point" in m.resolutions else "bucket_avg"
                if "point" in m.resolutions and "bucket_avg" in m.resolutions \
                        and "merged point+bucket" not in m.message:
                    m.message += " [merged point+bucket evidence]"
            else:
                merged.append(f)
        return merged

    # ------------------------------------------------------------------
    def _evaluate_heartbeat(
        self,
        rule: Rule,
        store: RetentionStore,
        ledger: DropLedger,
        span_start_ms: int,
        span_end_ms: int,
    ) -> list[Alert]:
        hb_rule = rule
        # Hybrid keeps every heartbeat at native cadence -> exact slot check.
        pinned_hb = store.pinned_list(rule.metric)
        if pinned_hb:
            cov = CoverageMap(self.native_grid)
            for s in pinned_hb:
                cov.add(s.t)
            n_slots = int(round((span_end_ms - span_start_ms) / rule.heartbeat_cadence_ms))
            expected = [span_start_ms + i * rule.heartbeat_cadence_ms for i in range(n_slots)]
            missing_times = cov.missing_slots_at_times(expected)
            if not missing_times:
                return []
            intervals = self._group_slots(missing_times, rule.heartbeat_cadence_ms)
            return [Alert(
                alert_id="", rule_id=rule.rule_id, severity=rule.severity,
                metric=rule.metric, start_ms=intervals[0][0], end_ms=intervals[-1][1],
                resolution="coverage", cause="source_gap",
                evidence_intervals=[[a, b] for a, b in intervals],
                resolutions=["coverage"],
                message=(f"{len(missing_times)} expected heartbeat slot(s) absent "
                         f"at native {rule.heartbeat_cadence_ms // 1000}s cadence; "
                         f"no zero-filling applied"),
            )]

        # Fixed view: only 60 s buckets survive.  Missing buckets are joined
        # to the drop ledger to separate our own eviction from a source gap.
        present = {b.interval.key() for b in store.bucket_list(rule.metric)}
        expected_ivs = self.bucket_grid.intervals_between(span_start_ms, span_end_ms)
        missing_ivs = [iv for iv in expected_ivs if iv.key() not in present]
        if not missing_ivs:
            return []
        alerts: list[Alert] = []
        run: list[Interval] = []

        def flush() -> None:
            if not run:
                return
            refs: list[str] = []
            causes: set[str] = set()
            for iv in run:
                drops = ledger.evictions_overlapping(rule.metric, iv.start_ms, iv.end_ms)
                for d in drops:
                    refs.append(d.drop_id)
                    causes.add("retention_gap")
                if not drops:
                    causes.add("source_gap")
            cause = "retention_gap" if causes == {"retention_gap"} else (
                "source_gap" if causes == {"source_gap"} else "mixed_gap")
            alerts.append(Alert(
                alert_id="", rule_id=rule.rule_id, severity=rule.severity,
                metric=rule.metric, start_ms=run[0].start_ms, end_ms=run[-1].end_ms,
                resolution="bucket_avg", cause=cause,
                evidence_intervals=[[iv.start_ms, iv.end_ms] for iv in run],
                drop_refs=sorted(set(refs)), resolutions=["bucket_avg", "coverage"],
                message=(f"heartbeat series absent over {len(run)} 60s bucket(s); "
                         f"classified as {cause} via drop ledger"),
            ))
            run.clear()

        for iv in missing_ivs:
            if run and iv.start_ms != run[-1].end_ms:
                flush()
            run.append(iv)
        flush()
        return alerts

    @staticmethod
    def _group_slots(times: list[int], cadence_ms: int) -> list[tuple[int, int]]:
        times = sorted(times)
        groups: list[tuple[int, int]] = []
        start = prev = times[0]
        for t in times[1:]:
            if t - prev == cadence_ms:
                prev = t
            else:
                groups.append((start, prev + cadence_ms))
                start = prev = t
        groups.append((start, prev + cadence_ms))
        return groups
