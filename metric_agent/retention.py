"""Retention representations and the two compared strategies.

* :class:`FixedDownsample` -- every metric (including heartbeats and short
  spikes) is folded into fixed 60 s mean buckets.  The alerting view of this
  strategy is the bucket average series; raw resolution is gone after
  compaction.  Bucket lineage (source seq ids) is retained only for the drop
  audit.
* :class:`AnomalyPreserving` -- the same 60 s buckets (with min/max/count)
  PLUS a pointwise ``pinned`` tier holding every heartbeat and every sample in
  threshold-spike / fault-transition guard windows.  Pinned points are never
  evicted by bucket quota pressure.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .intervals import BucketAccumulator, Interval, TimeGrid
from .model import (
    AgentConfig,
    ControlEvent,
    DropRecord,
    ProtectionPolicy,
    Sample,
)


@dataclass
class BucketRec:
    interval: Interval
    acc: BucketAccumulator
    source_seqs: set[int] = field(default_factory=set)

    @property
    def key(self) -> tuple[int, int]:
        return self.interval.key()

    def to_dict(self) -> dict[str, Any]:
        d = self.acc.to_dict(include_extremes=True)
        d["source_seqs"] = sorted(self.source_seqs)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "BucketRec":
        iv = Interval(int(d["start_ms"]), int(d["end_ms"]))
        acc = BucketAccumulator(iv)
        acc.count = int(d["count"])
        acc.sum = float(d["avg"]) * acc.count if d.get("avg") is not None else 0.0
        acc.min = d.get("min")
        acc.max = d.get("max")
        acc.last = d.get("last")
        acc.zero_seen = bool(d.get("zero_seen", (acc.min == 0.0 and acc.count > 0)))
        return cls(interval=iv, acc=acc, source_seqs=set(d.get("source_seqs", [])))


class RetentionStore:
    """In-memory retained state with JSON persistence under the managed FS."""

    def __init__(self, bucket_grid: TimeGrid):
        self.grid = bucket_grid
        # metric -> (interval start, end) -> BucketRec
        self.buckets: dict[str, dict[tuple[int, int], BucketRec]] = {}
        # metric -> pinned raw samples (native resolution, protected)
        self.pinned: dict[str, list[Sample]] = {}

    # ---- ingestion -------------------------------------------------------
    def add_to_bucket(self, sample: Sample) -> BucketRec:
        iv = self.grid.interval_at(sample.t)
        per_metric = self.buckets.setdefault(sample.metric, {})
        rec = per_metric.get(iv.key())
        if rec is None:
            rec = BucketRec(interval=iv, acc=BucketAccumulator(iv))
            per_metric[iv.key()] = rec
        rec.acc.add(sample.value, sample.t)
        rec.source_seqs.add(sample.seq)
        return rec

    def pin(self, sample: Sample) -> None:
        self.pinned.setdefault(sample.metric, []).append(sample)

    def pin_all(self, samples: list[Sample]) -> None:
        for s in samples:
            self.pin(s)

    # ---- views -----------------------------------------------------------
    def bucket_list(self, metric: str) -> list[BucketRec]:
        return [self.buckets[metric][k] for k in sorted(self.buckets.get(metric, {}))]

    def all_buckets(self) -> list[BucketRec]:
        out: list[BucketRec] = []
        for metric in sorted(self.buckets):
            out.extend(self.bucket_list(metric))
        return sorted(out, key=lambda b: (b.interval.start_ms,))

    def pinned_list(self, metric: str) -> list[Sample]:
        return sorted(self.pinned.get(metric, []), key=lambda s: s.t)

    def pinned_seqs(self) -> set[int]:
        return {s.seq for samples in self.pinned.values() for s in samples}

    def all_pinned(self) -> list[Sample]:
        return [s for metric in sorted(self.pinned) for s in self.pinned_list(metric)]

    def metrics(self) -> list[str]:
        return sorted(set(self.buckets) | set(self.pinned))

    # ---- sizing / persistence -------------------------------------------
    def buckets_payload(self) -> dict[str, Any]:
        return {
            metric: {
                f"{k[0]}-{k[1]}": rec.to_dict() for k, rec in sorted(per.items())
            }
            for metric, per in sorted(self.buckets.items())
        }

    def buckets_json_bytes(self) -> int:
        return len(json.dumps(self.buckets_payload(), ensure_ascii=False, sort_keys=True).encode())

    def pinned_jsonl_text(self) -> str:
        lines = []
        for s in self.all_pinned():
            lines.append(json.dumps(s.to_json(), ensure_ascii=False, sort_keys=True))
        return "\n".join(lines) + ("\n" if lines else "")

    def pinned_bytes(self) -> int:
        return len(self.pinned_jsonl_text().encode("utf-8"))

    def persist(self, fs: Any) -> None:
        fs.write_text("store/buckets.json", json.dumps(
            self.buckets_payload(), ensure_ascii=False, sort_keys=True, indent=1))
        fs.write_text("store/pinned.jsonl", self.pinned_jsonl_text())

    def load(self, state_dir: str | Path) -> None:  # pragma: no cover - helper
        root = Path(state_dir)
        bp = root / "store" / "buckets.json"
        if bp.exists():
            payload = json.loads(bp.read_text(encoding="utf-8"))
            for metric, items in payload.items():
                for key, d in items.items():
                    rec = BucketRec.from_dict(d)
                    self.buckets.setdefault(metric, {})[rec.key] = rec
        pp = root / "store" / "pinned.jsonl"
        if pp.exists():
            for line in pp.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                d = json.loads(line)
                self.pinned.setdefault(d["metric"], []).append(
                    Sample(seq=d["seq"], metric=d["metric"], t_dev=d["t_dev_ms"],
                           t=d["t_ms"], value=d["value"], kind=d.get("kind", "gauge"),
                           labels=d.get("labels", {}))
                )

    # ---- quota eviction --------------------------------------------------
    def enforce_bucket_quota(
        self,
        quota_bytes: int,
        ledger: Any,
        strategy_name: str,
        trigger_t_ms: int,
    ) -> list[DropRecord]:
        """Evict oldest bucket entries until the bucket zone fits quota.

        Pinned pointwise evidence is never touched.  Each eviction is written
        to the ledger with exact lineage and the subset of source seqs that
        lose their last representation.
        """
        drops: list[DropRecord] = []
        pinned = self.pinned_seqs()
        while self.buckets_json_bytes() > quota_bytes:
            candidates = self.all_buckets()
            if not candidates:
                break
            victim = candidates[0]  # globally oldest interval
            metric = next(m for m, per in self.buckets.items() if victim.key in per)
            entry_bytes = len(json.dumps(victim.to_dict(), ensure_ascii=False,
                                         sort_keys=True).encode())
            lineage = sorted(victim.source_seqs)
            lost = sorted(seq for seq in lineage if seq not in pinned)
            del self.buckets[metric][victim.key]
            if not self.buckets[metric]:
                del self.buckets[metric]
            rec = ledger.append(
                reason="quota_eviction",
                strategy=strategy_name,
                trigger_t_ms=trigger_t_ms,
                metric=metric,
                interval_start_ms=victim.interval.start_ms,
                interval_end_ms=victim.interval.end_ms,
                source_seqs=lineage,
                lost_seqs=lost,
                bytes_freed=entry_bytes,
                detail=(
                    f"bucket {victim.interval} evicted under aggregate quota "
                    f"{quota_bytes}B; {len(lost)} source seq(s) lose their last "
                    f"representation"
                ),
            )
            drops.append(rec)
        return drops


class RetentionStrategy:
    name = "base"

    def __init__(self, config: AgentConfig):
        self.config = config

    def select_pinned(self, batch: list[Sample],
                      events: list[ControlEvent]) -> set[int]:
        """Sequences to keep at native resolution for one compaction batch.

        The fixed strategy keeps none; the anomaly-preserving strategy
        overrides this with window/heartbeat selection.
        """
        return set()

    def should_pin(self, sample: Sample, events: list[ControlEvent],
                   protected_times: Optional[dict[str, list[int]]] = None) -> bool:
        raise NotImplementedError


class FixedDownsample(RetentionStrategy):
    """Baseline: fixed-window averaging, nothing kept pointwise."""

    name = "fixed"

    def should_pin(self, sample: Sample, events: list[ControlEvent],
                   protected_times: Optional[dict[str, list[int]]] = None) -> bool:
        return False


class AnomalyPreserving(RetentionStrategy):
    """Hybrid: fixed buckets + protected pointwise tier.

    Pinning is decided per compaction batch with the fault timeline known so
    guard bands can cover samples immediately before/after a spike or a
    network/disk transition.
    """

    name = "hybrid"

    def __init__(self, config: AgentConfig):
        super().__init__(config)
        self.policy: ProtectionPolicy = config.protection

    def _boundary_times(self, events: list[ControlEvent]) -> list[tuple[int, int]]:
        """Return (time_ms, band_ms) for fault transition markers."""
        bands: list[tuple[int, int]] = []
        for ev in events:
            if ev.etype == "network_event" and ev.payload.get("event") in ("down", "up"):
                bands.append((ev.t, self.policy.boundary_band_ms))
            elif ev.etype == "disk_event" and ev.payload.get("event") == "full":
                bands.append((ev.t, self.policy.boundary_band_ms))
        return bands

    def _protection_windows(
        self, batch: list[Sample], events: list[ControlEvent]
    ) -> list[tuple[int, int]]:
        """Merge protected time windows (canonical ms) for one compaction."""
        p = self.policy
        windows: list[tuple[int, int]] = []

        # 1) Threshold-crossing clusters per metric -> guarded, capped windows.
        crossings: dict[str, list[int]] = {}
        for s in batch:
            if s.kind != "heartbeat" and p.crosses(s.metric, s.value):
                crossings.setdefault(s.metric, []).append(s.t)
        for times in crossings.values():
            times.sort()
            cluster: list[int] = []

            def flush_cluster(cl: list[int]) -> None:
                if not cl:
                    return
                start = cl[0] - p.guard_pre_ms
                # Guard after the last crossing, but cap long sustained runs
                # (e.g. disk critical for the whole tail) to a bounded onset.
                end_unguarded = cl[-1] + p.guard_post_ms
                end_capped = cl[0] + p.pinned_episode_max_ms
                windows.append((start, min(end_unguarded, end_capped)))

            for t in times:
                if cluster and t - cluster[-1] > p.cluster_gap_ms:
                    flush_cluster(cluster)
                    cluster = []
                cluster.append(t)
            flush_cluster(cluster)

        # 2) Fault transition bands (outage up/down, disk full) apply to all
        # metrics in the neighbourhood of the transition.
        for t, band in self._boundary_times(events):
            windows.append((t - band, t + band))

        # Merge overlapping / adjacent windows.
        windows.sort()
        merged: list[tuple[int, int]] = []
        for lo, hi in windows:
            if merged and lo <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
            else:
                merged.append((lo, hi))
        return merged

    def select_pinned(self, batch: list[Sample], events: list[ControlEvent]) -> set[int]:
        """Return the set of sample seqs that must survive at native rate."""
        windows = self._protection_windows(batch, events)
        pinned: set[int] = set()
        for s in batch:
            if s.kind == "heartbeat":
                pinned.add(s.seq)
                continue
            if any(lo <= s.t <= hi for lo, hi in windows):
                pinned.add(s.seq)
        return pinned

    def should_pin(self, sample: Sample, events: list[ControlEvent],
                   protected_times: Optional[dict[str, list[int]]] = None) -> bool:
        # Streaming single-sample hook (used by unit tests); batch selection
        # is the production path used by the replay agent.
        if sample.kind == "heartbeat" or self.policy.crosses(sample.metric, sample.value):
            return True
        for t, band in self._boundary_times(events):
            if t - self.policy.boundary_band_ms <= sample.t <= t + self.policy.boundary_band_ms:
                return True
        return False


def build_strategy(config: AgentConfig) -> RetentionStrategy:
    if config.strategy == "fixed":
        return FixedDownsample(config)
    if config.strategy == "hybrid":
        return AnomalyPreserving(config)
    raise ValueError(f"unknown strategy {config.strategy!r}")
