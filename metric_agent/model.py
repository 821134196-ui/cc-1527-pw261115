"""Core data structures and agent configuration."""

from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass, field
from typing import Any, Optional

from .intervals import MINUTE_MS, SECOND_MS


# Native collection cadence in the scenario / on the node.
NATIVE_STEP_MS = 10 * SECOND_MS
# Coarse downsampling bucket shared by both strategies.
BUCKET_STEP_MS = 60 * SECOND_MS


@dataclass(frozen=True)
class Sample:
    """One metric observation with both device and corrected canonical time."""

    seq: int
    metric: str
    t_dev: int
    t: int
    value: float
    kind: str = "gauge"  # gauge | counter | heartbeat
    labels: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "metric": self.metric,
            "t_dev_ms": self.t_dev,
            "t_ms": self.t,
            "value": self.value,
            "kind": self.kind,
            "labels": self.labels,
        }


@dataclass
class ControlEvent:
    """A non-metric record: clock anchor, network state, disk state."""

    seq: int
    etype: str
    t_dev: int
    t: int
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass
class DropRecord:
    """Audit entry for data the agent removed.

    Every removal is explicit and carries the exact source sequence ids it
    covered.  ``source_seqs`` are all records represented by the removed
    entry (e.g. a bucket's lineage); ``lost_seqs`` are the subset with no
    surviving representation afterwards (pinned points excluded).  Reconciliation
    uses ``lost_seqs`` as the authoritative "explicitly dropped data" set.
    """

    drop_id: str
    ledger_seq: int
    reason: str  # compaction | quota_eviction | disk_full_shed | policy_drop
    strategy: str
    trigger_t_ms: int
    metric: Optional[str]
    interval_start_ms: Optional[int]
    interval_end_ms: Optional[int]
    source_seqs: list[int]
    lost_seqs: list[int]
    bytes_freed: int
    detail: str = ""

    def to_json(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclass
class Alert:
    alert_id: str
    rule_id: str
    severity: str
    metric: str
    start_ms: int
    end_ms: int
    resolution: str  # point | bucket_avg | coverage
    cause: str       # source_anomaly | source_gap | retention_gap
    value: Optional[float] = None
    evidence_seqs: list[int] = field(default_factory=list)
    evidence_intervals: list[list[int]] = field(default_factory=list)
    drop_refs: list[str] = field(default_factory=list)
    resolutions: list[str] = field(default_factory=list)
    message: str = ""

    def to_json(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclass(frozen=True)
class Rule:
    rule_id: str
    metric: str
    kind: str = "threshold"   # threshold | heartbeat_gap
    threshold: Optional[float] = None
    op: str = ">="           # >= | >
    min_consecutive: int = 1
    cadence_ms: int = NATIVE_STEP_MS
    heartbeat_cadence_ms: int = NATIVE_STEP_MS
    expected_per_bucket: int = 6
    severity: str = "warning"
    message: str = ""


def default_rules() -> list[Rule]:
    """Alert definitions shared by both retention strategies.

    The rules are expressed against the native 10 s interval grid.  The
    engine evaluates them at the finest resolution the retained store offers
    and records that resolution on every alert, so fixed downsampling's
    coarser (and lossier) evaluation is visible rather than hidden.
    """
    return [
        Rule(
            rule_id="cpu_spike",
            metric="cpu.usage_pct",
            kind="threshold",
            threshold=85.0,
            op=">=",
            min_consecutive=2,
            severity="critical",
            message="CPU short spike at/above 85% for >=2 native samples",
        ),
        Rule(
            rule_id="disk_critical",
            metric="disk.used_pct",
            kind="threshold",
            threshold=95.0,
            op=">=",
            min_consecutive=2,
            severity="critical",
            message="rootfs usage at/above 95% for >=2 samples",
        ),
        Rule(
            rule_id="tx_errors_burst",
            metric="net.tx_errors",
            kind="threshold",
            threshold=5.0,
            op=">=",
            min_consecutive=1,
            severity="warning",
            message="network transmit error burst (>=5 in one interval)",
        ),
        Rule(
            rule_id="heartbeat_missing",
            metric="node.heartbeat",
            kind="heartbeat_gap",
            heartbeat_cadence_ms=NATIVE_STEP_MS,
            expected_per_bucket=BUCKET_STEP_MS // NATIVE_STEP_MS,
            severity="critical",
            message="node heartbeat cadence gap; missing slots distinguished from zero",
        ),
    ]


@dataclass
class ProtectionPolicy:
    """What the anomaly-preserving strategy keeps pointwise.

    * Every ``heartbeat`` sample is pinned (tiny, cannot be reconstructed
      from an average).
    * Short threshold-crossing clusters (the spikes around a failure) are
      pinned together with guard bands on both sides.  A *sustained*
      crossing (e.g. disk at 99% for 20 minutes) is treated as a long
      condition: only the bounded onset window is kept pointwise; the rest
      is represented by bucket min/max/avg.  This keeps the protected tier
      small on a disk-constrained node instead of pinning an entire tail.
    * Guard bands also surround network outage and disk-full markers so the
      transition into and out of a fault is kept at native resolution.
    """

    guard_pre_ms: int = 30 * SECOND_MS
    guard_post_ms: int = 60 * SECOND_MS
    boundary_band_ms: int = 30 * SECOND_MS
    cluster_gap_ms: int = 30 * SECOND_MS
    pinned_episode_max_ms: int = 120 * SECOND_MS
    protect_thresholds: dict[str, tuple[float, str]] = field(
        default_factory=lambda: {
            # metric: (threshold, op)
            "cpu.usage_pct": (85.0, ">="),
            "disk.used_pct": (95.0, ">="),
            "net.tx_errors": (5.0, ">="),
        }
    )

    def crosses(self, metric: str, value: float) -> bool:
        if metric not in self.protect_thresholds:
            return False
        thr, op = self.protect_thresholds[metric]
        return value >= thr if op == ">=" else value > thr


@dataclass
class AgentConfig:
    strategy: str = "hybrid"  # fixed | hybrid
    bucket_step_ms: int = BUCKET_STEP_MS
    native_step_ms: int = NATIVE_STEP_MS
    aggregate_quota_bytes: int = 12 * 1024
    disk_capacity_bytes: int = 96 * 1024
    external_disk_used_bytes: int = 0
    state_dir: str = "output/run"
    rules: list[Rule] = field(default_factory=default_rules)
    protection: ProtectionPolicy = field(default_factory=ProtectionPolicy)

    def as_json(self) -> str:
        return json.dumps(
            {
                "strategy": self.strategy,
                "bucket_step_ms": self.bucket_step_ms,
                "native_step_ms": self.native_step_ms,
                "aggregate_quota_bytes": self.aggregate_quota_bytes,
                "disk_capacity_bytes": self.disk_capacity_bytes,
                "external_disk_used_bytes": self.external_disk_used_bytes,
            },
            indent=2,
            sort_keys=True,
        )
