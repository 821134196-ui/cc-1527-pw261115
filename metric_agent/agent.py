"""The edge metrics agent: ingest -> drift-correct -> spool -> retain ->
flush over an outage -> alert on the shared interval grid -> audit drops.

The same :class:`TimeGrid` instance is handed to the :class:`RetentionStore`
(cache bucket keys) and the :class:`AlertEngine` (window / coverage math), so
cache interval definitions and alert interval definitions cannot diverge.
"""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from typing import Any, Optional

from .alerts import AlertEngine
from .disk import DiskFull, ManagedFS, SimDisk
from .intervals import TimeGrid
from .ledger import DropLedger
from .model import (
    AgentConfig,
    Alert,
    ControlEvent,
    Sample,
)
from .retention import RetentionStore, build_strategy


class NetworkUnavailable(RuntimeError):
    pass


class MockGateway:
    """In-process replacement for the remote metrics backend.

    ``available`` follows the scenario network-outage markers.  Every flush
    batch is persisted as JSONL evidence of what the recovered backend
    received.
    """

    def __init__(self, out_dir: str | Path):
        self.out_dir = Path(out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.available = True
        self.batches: list[dict[str, Any]] = []
        self._batch_seq = 0

    def set_available(self, up: bool) -> None:
        self.available = up

    def receive(self, phase: str, trigger_t_ms: int, store: RetentionStore) -> dict[str, Any]:
        if not self.available:
            raise NetworkUnavailable("gateway unreachable (network outage)")
        self._batch_seq += 1
        batch = {
            "batch_id": f"BATCH-{self._batch_seq:03d}",
            "phase": phase,
            "trigger_t_ms": trigger_t_ms,
            "strategy_note": "full retained snapshot at flush time",
            "buckets": store.buckets_payload(),
            "pinned": [s.to_json() for s in store.all_pinned()],
        }
        text = json.dumps(batch, ensure_ascii=False, sort_keys=True)
        batch["bytes"] = len(text.encode("utf-8"))
        batch["counts"] = {
            "bucket_records": sum(len(per) for per in store.buckets.values()),
            "pinned_points": len(store.all_pinned()),
            "metrics": store.metrics(),
        }
        # Persist the batch (strip the giant self-referential text field).
        (self.out_dir / f"{batch['batch_id']}_{phase}.json").write_text(
            json.dumps(batch, ensure_ascii=False, indent=1, sort_keys=True),
            encoding="utf-8",
        )
        with (self.out_dir / "deliveries.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(
                {k: v for k, v in batch.items() if k not in ("buckets", "pinned")},
                ensure_ascii=False, sort_keys=True) + "\n")
        self.batches.append(batch)
        return {k: batch[k] for k in ("batch_id", "phase", "trigger_t_ms", "bytes", "counts")}


class Agent:
    def __init__(self, config: AgentConfig, grid_origin_ms: int):
        self.config = config
        self.origin = int(grid_origin_ms)
        state = Path(config.state_dir)
        state.mkdir(parents=True, exist_ok=True)

        self.disk = SimDisk(
            capacity_bytes=config.disk_capacity_bytes,
            external_used_bytes=config.external_disk_used_bytes,
        )
        self.fs = ManagedFS(state / "data", self.disk)
        self.ledger = DropLedger(state / "ledger" / "drop_ledger.jsonl")

        # One grid for the cache AND the alert engine.
        self.bucket_grid = TimeGrid(config.bucket_step_ms, origin_ms=self.origin)
        self.native_grid = TimeGrid(config.native_step_ms, origin_ms=self.origin)
        self.store = RetentionStore(self.bucket_grid)
        self.strategy = build_strategy(config)
        self.engine = AlertEngine(config.rules, self.native_grid, self.bucket_grid)
        self.gateway = MockGateway(state / "gateway")

        from .intervals import ClockCorrector
        self.corrector = ClockCorrector()

        self.events: list[ControlEvent] = []
        self.all_samples: list[Sample] = []
        self._raw_pending: list[Sample] = []
        self._enospc_armed = False  # deterministic disk-full fault from marker record
        self.process_log: list[dict[str, Any]] = []
        self.compactions: list[dict[str, Any]] = []
        self.disk_full_events = 0
        self.flushes: list[dict[str, Any]] = []
        self.recovery_alerts: list[Alert] = []
        self.recovery_store_snapshot: Optional[dict[str, Any]] = None
        self.span_start: Optional[int] = None
        self.span_end: Optional[int] = None

    # ------------------------------------------------------------------
    def process_record(self, rec: dict[str, Any]) -> None:
        rtype = rec.get("type", "sample")
        seq = int(rec.get("seq", -1))

        if rtype == "clock_anchor":
            self.corrector.observe_sync(
                node_ts_ms=int(rec["node_ts"]),
                ref_ts_ms=int(rec["ref_ts"]),
                rate=float(rec.get("rate", 1.0)),
            )
            self._log("clock_anchor", seq, {"rate": rec.get("rate")})
            return

        if rtype in ("network_event", "disk_event"):
            t = self.corrector.correct(int(rec["ts"]))
            ev = ControlEvent(seq=seq, etype=rtype, t_dev=int(rec["ts"]), t=t,
                              payload={k: v for k, v in rec.items()
                                       if k not in ("type", "seq", "ts")})
            self.events.append(ev)
            self._append_event_file(ev)
            if rtype == "network_event":
                if rec.get("event") == "down":
                    self.gateway.set_available(False)
                    self._log("network_down", seq, {"t_ms": t})
                elif rec.get("event") == "up":
                    self.gateway.set_available(True)
                    self._log("network_up", seq, {"t_ms": t})
                    # Recovery: compact the offline spool (which sheds to
                    # quota inside compaction), flush, then evaluate alerts on
                    # exactly the retained cache the backend receives.
                    self.compact(reason="network_recovery", trigger_t_ms=t)
                    self.flush(phase="recovery", trigger_t_ms=t)
                    self.recovery_alerts = self.evaluate_alerts()
                    # Snapshot of exactly the retained cache at reconnect.
                    self.recovery_store_snapshot = {
                        "buckets": self.store.buckets_payload(),
                        "pinned": [s.to_json() for s in self.store.all_pinned()],
                        "trigger_t_ms": t,
                    }
            elif rtype == "disk_event" and rec.get("event") == "full":
                # The recorded node disk-full condition: arm a deterministic
                # ENOSPC on the next spool write so the pressure path (and its
                # explicit drop accounting) is exercised at the scenario marker.
                self._enospc_armed = True
                self._log("disk_full_marker", seq, {"t_ms": t,
                                                    "disk_free": self.disk.free_bytes})
            return

        # ---- metric sample -------------------------------------------
        sample = Sample(
            seq=seq,
            metric=str(rec["metric"]),
            t_dev=int(rec["ts"]),
            t=self.corrector.correct(int(rec["ts"])),
            value=float(rec["value"]),
            kind=str(rec.get("kind", "gauge")),
            labels=dict(rec.get("labels", {})),
        )
        self.all_samples.append(sample)
        self.span_start = sample.t if self.span_start is None else min(self.span_start, sample.t)
        self.span_end = sample.t if self.span_end is None else max(self.span_end, sample.t)

        line = json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n"
        try:
            if self._enospc_armed:
                # Fault injection from the recorded disk-full marker.
                raise DiskFull(
                    f"injected ENOSPC at disk_full marker (seq {sample.seq}, "
                    f"t={sample.t}); node rootfs reported full"
                )
            self.fs.append_text("raw/raw_spool.jsonl", line)
        except DiskFull as exc:
            self.disk_full_events += 1
            self._enospc_armed = False
            self._log("enospc", sample.seq, {"error": str(exc)[:160], "t_ms": sample.t})
            # Pressure handling: compact everything durable so far (compaction
            # itself sheds buckets to quota before persisting), reclaim raw
            # bytes, then retry the rejected record.
            self.compact(reason="disk_full", trigger_t_ms=sample.t)
            try:
                self.fs.append_text("raw/raw_spool.jsonl", line)
            except DiskFull:
                self.compact(reason="disk_full_retry", trigger_t_ms=sample.t)
                self.fs.append_text("raw/raw_spool.jsonl", line)
        self._raw_pending.append(sample)

    # ------------------------------------------------------------------
    def compact(self, reason: str, trigger_t_ms: int) -> Optional[dict[str, Any]]:
        batch = self._raw_pending
        if not batch:
            return None
        # The fixed strategy's select_pinned returns an empty set; the hybrid
        # strategy selects heartbeats + guarded anomaly windows.
        pinned_seqs: set[int] = self.strategy.select_pinned(batch, self.events)

        for s in batch:
            self.store.add_to_bucket(s)
            if s.seq in pinned_seqs:
                self.store.pin(s)

        raw_bytes = self.fs.size_of("raw/raw_spool.jsonl")
        # Reclaim the raw spool FIRST so the store rewrite has disk headroom.
        self.fs.write_text("raw/raw_spool.jsonl", "")

        t_lo = min(s.t for s in batch)
        t_hi = max(s.t for s in batch) + self.config.native_step_ms
        comp = self.ledger.append(
            reason="compaction",
            strategy=self.config.strategy,
            trigger_t_ms=int(trigger_t_ms),
            metric=None,
            interval_start_ms=t_lo,
            interval_end_ms=t_hi,
            source_seqs=[s.seq for s in batch],
            lost_seqs=[],  # every compacted sample survives in a bucket
            bytes_freed=raw_bytes,
            detail=(f"compacted {len(batch)} raw record(s) into {self.config.bucket_step_ms//1000}s "
                    f"buckets; {len(pinned_seqs)} also pinned pointwise; raw bytes reclaimed={raw_bytes}"),
        )
        # Shed aggregate buckets to the retention quota BEFORE persisting so
        # the rewritten store fits; pinned evidence is never touched.
        evictions = self.store.enforce_bucket_quota(
            self.config.aggregate_quota_bytes, self.ledger,
            self.config.strategy, int(trigger_t_ms),
        )
        self.store.persist(self.fs)

        info = {
            "reason": reason,
            "trigger_t_ms": int(trigger_t_ms),
            "records": len(batch),
            "pinned": len(pinned_seqs),
            "raw_bytes_freed": raw_bytes,
            "compaction_drop_id": comp.drop_id,
            "eviction_entries": len(evictions),
            "evicted_lost_seqs": sum(len(d.lost_seqs) for d in evictions),
            "batch_start_ms": t_lo,
            "batch_end_ms": t_hi,
        }
        self.compactions.append(info)
        self._raw_pending.clear()
        self._log("compaction", comp.ledger_seq, info)
        return info

    def enforce_quota(self, trigger_t_ms: int) -> list:
        drops = self.store.enforce_bucket_quota(
            self.config.aggregate_quota_bytes, self.ledger,
            self.config.strategy, int(trigger_t_ms),
        )
        if drops:
            self.store.persist(self.fs)
            self._log("quota_eviction", trigger_t_ms,
                      {"entries": len(drops),
                       "lost_seqs": sum(len(d.lost_seqs) for d in drops)})
        return drops

    def flush(self, phase: str, trigger_t_ms: int) -> dict[str, Any]:
        summary = self.gateway.receive(phase, int(trigger_t_ms), self.store)
        self.flushes.append(summary)
        self._log("flush", trigger_t_ms, summary)
        return summary

    def evaluate_alerts(self) -> list[Alert]:
        return self.engine.evaluate(
            self.store, self.ledger,
            span_start_ms=self.span_start or self.origin,
            span_end_ms=self.span_end or self.origin,
        )

    def finalize(self) -> dict[str, Any]:
        self.compact(reason="end_of_replay", trigger_t_ms=self.span_end or 0)
        self.store.persist(self.fs)
        if self.gateway.available:
            self.flush(phase="final", trigger_t_ms=self.span_end or 0)
        alerts = self.evaluate_alerts()
        return {
            "alerts": alerts,
            "recovery_alerts": self.recovery_alerts,
            "compactions": self.compactions,
            "flushes": self.flushes,
            "disk": {
                "capacity_bytes": self.disk.capacity_bytes,
                "external_used_bytes": self.disk.external_used_bytes,
                "agent_used_bytes": self.disk.agent_used_bytes,
                "free_bytes": self.disk.free_bytes,
                "accounted_enospc_count": self.disk.enospc_count,
                "disk_full_handling_events": self.disk_full_events,
            },
            "ledger_summary": self.ledger.summary(),
            "store_stats": {
                "bucket_records": sum(len(p) for p in self.store.buckets.values()),
                "pinned_points": len(self.store.all_pinned()),
                "bucket_zone_bytes": self.store.buckets_json_bytes(),
                "pinned_zone_bytes": self.store.pinned_bytes(),
                "managed_data_bytes": self.fs.total_managed_bytes(),
            },
        }

    # ------------------------------------------------------------------
    def reconcile(self) -> dict[str, Any]:
        """Account for every metric input seq exactly once."""
        pinned = self.store.pinned_seqs()
        current_bucket_seqs: set[int] = set()
        bucket_owner: dict[int, str] = {}
        for b in self.store.all_buckets():
            for seq in b.source_seqs:
                current_bucket_seqs.add(seq)
                bucket_owner.setdefault(seq, f"{b.interval.start_ms}-{b.interval.end_ms}")
        lost = self.ledger.all_lost_seqs()
        compaction_seqs: set[int] = set()
        for r in self.ledger.records:
            if r.reason == "compaction":
                compaction_seqs.update(r.source_seqs)

        rows: list[dict[str, Any]] = []
        counts = {"pinned_raw": 0, "in_aggregate_bucket": 0,
                  "explicitly_dropped": 0, "unaccounted": 0}
        for s in self.all_samples:
            if s.seq in pinned:
                disp = "pinned_raw"
            elif s.seq in current_bucket_seqs:
                disp = "in_aggregate_bucket"
            elif s.seq in lost:
                disp = "explicitly_dropped"
            else:
                disp = "unaccounted"
            counts[disp] += 1
            if disp in ("explicitly_dropped", "unaccounted"):
                rows.append({
                    "seq": s.seq, "metric": s.metric, "t_ms": s.t,
                    "value": s.value, "disposition": disp,
                })
        dropped_detail = [
            {
                "drop_id": r.drop_id, "reason": r.reason, "metric": r.metric,
                "interval": [r.interval_start_ms, r.interval_end_ms],
                "lost_seqs": r.lost_seqs, "bytes_freed": r.bytes_freed,
                "detail": r.detail,
            }
            for r in self.ledger.records if r.reason == "quota_eviction"
        ]
        return {
            "total_metric_samples": len(self.all_samples),
            "counts": counts,
            "fully_accounted": counts["unaccounted"] == 0,
            "explicit_drop_entries": dropped_detail,
            "dropped_seq_rows": rows,
            "compaction_entries": [
                {"drop_id": r.drop_id, "records": len(r.source_seqs),
                 "range": [r.interval_start_ms, r.interval_end_ms]}
                for r in self.ledger.records if r.reason == "compaction"
            ],
        }

    # ------------------------------------------------------------------
    def _log(self, kind: str, seq: int, detail: Any) -> None:
        self.process_log.append({"kind": kind, "seq": seq, "detail": _jsonable(detail)})

    def _append_event_file(self, ev: ControlEvent) -> None:
        path = Path(self.config.state_dir) / "events.jsonl"
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(asdict(ev), ensure_ascii=False, sort_keys=True) + "\n")


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, (str, int, float, bool)) or obj is None:
        return obj
    if isinstance(obj, dict):
        return {str(k): _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_jsonable(v) for v in obj]
    return str(obj)
