"""Append-only drop audit ledger.

Every data removal the agent performs -- downsampling compaction of raw
records or quota-driven eviction of aggregate buckets -- is recorded here
with exact source sequence ids.  The ledger is the authoritative answer to
"which data was explicitly dropped?".  It is append-only JSONL and lives
outside the quota-managed data files (the audit trail must survive pressure).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable, Optional

from .model import DropRecord


class DropLedger:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.records: list[DropRecord] = []
        self._seq = 0
        self._drop_counter = 0
        if self.path.exists():
            for line in self.path.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line:
                    continue
                d = json.loads(line)
                rec = DropRecord(**d)
                self.records.append(rec)
                self._seq = max(self._seq, rec.ledger_seq)
                self._drop_counter = max(
                    self._drop_counter, int(rec.drop_id.split("-")[-1])
                )

    def append(
        self,
        *,
        reason: str,
        strategy: str,
        trigger_t_ms: int,
        metric: Optional[str],
        interval_start_ms: Optional[int],
        interval_end_ms: Optional[int],
        source_seqs: Iterable[int],
        lost_seqs: Iterable[int],
        bytes_freed: int,
        detail: str = "",
    ) -> DropRecord:
        self._seq += 1
        self._drop_counter += 1
        source = sorted(int(s) for s in source_seqs)
        lost = sorted(int(s) for s in lost_seqs)
        rec = DropRecord(
            drop_id=f"DROP-{self._drop_counter:04d}",
            ledger_seq=self._seq,
            reason=reason,
            strategy=strategy,
            trigger_t_ms=int(trigger_t_ms),
            metric=metric,
            interval_start_ms=interval_start_ms,
            interval_end_ms=interval_end_ms,
            source_seqs=source,
            lost_seqs=lost,
            bytes_freed=int(bytes_freed),
            detail=detail,
        )
        self.records.append(rec)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec.to_json(), ensure_ascii=False, sort_keys=True) + "\n")
        return rec

    def all_lost_seqs(self) -> set[int]:
        out: set[int] = set()
        for r in self.records:
            out.update(r.lost_seqs)
        return out

    def records_for_metric(self, metric: str) -> list[DropRecord]:
        return [r for r in self.records if r.metric == metric]

    def evictions_overlapping(
        self, metric: str, start_ms: int, end_ms: int
    ) -> list[DropRecord]:
        """Ledger entries whose removed interval overlaps ``[start, end)``."""
        out = []
        for r in self.records:
            if r.reason != "quota_eviction" or r.metric != metric:
                continue
            if r.interval_start_ms is None or r.interval_end_ms is None:
                continue
            if r.interval_start_ms < end_ms and start_ms < r.interval_end_ms:
                out.append(r)
        return out

    def summary(self) -> dict:
        by_reason: dict[str, dict] = {}
        for r in self.records:
            bucket = by_reason.setdefault(
                r.reason,
                {"entries": 0, "source_records": 0, "lost_records": 0, "bytes_freed": 0},
            )
            bucket["entries"] += 1
            bucket["source_records"] += len(r.source_seqs)
            bucket["lost_records"] += len(r.lost_seqs)
            bucket["bytes_freed"] += r.bytes_freed
        return {
            "total_entries": len(self.records),
            "total_lost_seqs": len(self.all_lost_seqs()),
            "by_reason": by_reason,
        }
