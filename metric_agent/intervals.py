"""Shared time-interval semantics for the edge metrics agent.

The offline cache (bucket keys, spool compaction) and the alert engine
(window evaluation, heartbeat coverage, gap classification) both build on
:class:`TimeGrid` / :class:`Interval` defined here.  There is exactly one
definition of "an interval", "bucket alignment" and "a missing slot" in this
code base -- the cache never invents its own window math and the alert engine
never re-derives alignment.

Two semantics are enforced throughout:

* Intervals are half-open ``[start_ms, end_ms)`` on a single *canonical*
  (drift-corrected) millisecond timeline.
* A grid interval with no observation is a **gap** (unknown / dropped data),
  never a zero.  An observed sample whose value is ``0`` is a real
  **observed zero** and stays distinct from a gap.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Iterator, Optional

MILLISECOND = 1
SECOND_MS = 1_000
MINUTE_MS = 60 * SECOND_MS


@dataclass(frozen=True, order=True)
class Interval:
    """Half-open time interval on the canonical timeline, in milliseconds."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if self.end_ms <= self.start_ms:
            raise ValueError(f"invalid interval {self.start_ms},{self.end_ms}")

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def contains(self, t_ms: int) -> bool:
        return self.start_ms <= t_ms < self.end_ms

    def overlaps(self, other: "Interval") -> bool:
        return self.start_ms < other.end_ms and other.start_ms < self.end_ms

    def overlap(self, other: "Interval") -> Optional["Interval"]:
        lo = max(self.start_ms, other.start_ms)
        hi = min(self.end_ms, other.end_ms)
        return Interval(lo, hi) if lo < hi else None

    def key(self) -> tuple[int, int]:
        return (self.start_ms, self.end_ms)

    def __str__(self) -> str:  # pragma: no cover - debug helper
        return f"[{self.start_ms},{self.end_ms})"


class TimeGrid:
    """Fixed-step half-open interval grid anchored at ``origin_ms``.

    Bucket ``i`` is ``[origin + i*step, origin + (i+1)*step)``.  Every
    component that reasons about time windows -- cache buckets, compaction
    batches, alert windows, heartbeat slots -- obtains its intervals from an
    instance of this class so their definitions cannot drift apart.
    """

    __slots__ = ("step_ms", "origin_ms")

    def __init__(self, step_ms: int, origin_ms: int = 0):
        if not isinstance(step_ms, int) or step_ms <= 0:
            raise ValueError("step_ms must be a positive int")
        self.step_ms = step_ms
        self.origin_ms = int(origin_ms)

    def index_of(self, t_ms: int) -> int:
        return (int(t_ms) - self.origin_ms) // self.step_ms

    def bucket_start(self, t_ms: int) -> int:
        return self.origin_ms + self.index_of(t_ms) * self.step_ms

    def interval_at(self, t_ms: int) -> Interval:
        start = self.bucket_start(t_ms)
        return Interval(start, start + self.step_ms)

    def interval_for_index(self, index: int) -> Interval:
        start = self.origin_ms + index * self.step_ms
        return Interval(start, start + self.step_ms)

    def index_for_start(self, start_ms: int) -> int:
        if (start_ms - self.origin_ms) % self.step_ms != 0:
            raise ValueError("start_ms is not grid-aligned")
        return (start_ms - self.origin_ms) // self.step_ms

    def intervals_between(self, start_ms: int, end_ms: int) -> list[Interval]:
        """All grid intervals covering ``[start_ms, end_ms)``.

        The first interval is the grid bucket containing ``start_ms`` and the
        last is the grid bucket containing ``end_ms - 1``.
        """
        if end_ms <= start_ms:
            return []
        first = self.index_of(start_ms)
        last = self.index_of(end_ms - 1)
        return [self.interval_for_index(i) for i in range(first, last + 1)]

    def iter_intervals(self, start_ms: int, end_ms: int) -> Iterator[Interval]:
        yield from self.intervals_between(start_ms, end_ms)

    def aligned_range(self, start_ms: int, end_ms: int) -> tuple[int, int]:
        """Return the grid-aligned span covering ``[start, end)``."""
        lo = self.bucket_start(start_ms)
        hi_index = self.index_of(end_ms - 1) + 1
        hi = self.origin_ms + hi_index * self.step_ms
        return lo, hi


class ClockCorrector:
    """Streaming device-clock -> canonical-time corrector.

    A node clock can drift (rate != 1) and be stepped by NTP.  Sync anchors
    arrive in *stream order*; each anchor opens a new mapping segment::

        canonical(t) = ref_anchor + (device_ts - node_anchor) / rate

    where ``rate`` is device milliseconds per canonical millisecond
    (``1.003`` means the device clock runs 0.3% fast).  Using the segment
    active when a record is processed is what makes a backward clock step
    safe: device timestamps may repeat across a step, but records are
    corrected with the epoch they were observed in.  The replay harness feeds
    anchors to the agent in file order, exactly like an in-band sync stream.
    """

    __slots__ = ("_segments", "_current")

    def __init__(self) -> None:
        # Each segment: (node_anchor_ms, ref_anchor_ms, rate)
        self._segments: list[tuple[int, int, float]] = []
        # Identity segment until the first sync anchor arrives.
        self._current: tuple[int, int, float] = (0, 0, 1.0)

    def observe_sync(self, node_ts_ms: int, ref_ts_ms: int, rate: float = 1.0) -> None:
        if rate <= 0:
            raise ValueError("clock rate must be positive")
        seg = (int(node_ts_ms), int(ref_ts_ms), float(rate))
        self._segments.append(seg)
        self._current = seg

    @property
    def segments(self) -> list[tuple[int, int, float]]:
        return list(self._segments)

    def correct(self, device_ts_ms: int) -> int:
        node_a, ref_a, rate = self._current
        delta = int(device_ts_ms) - node_a
        return ref_a + int(round(delta / rate))

    def correct_all(self, device_ts: Iterable[int]) -> list[int]:
        return [self.correct(t) for t in device_ts]


class BucketAccumulator:
    """Streaming aggregate for one grid interval.

    ``avg`` is ``None`` until at least one observation is added -- this is the
    machine-checked distinction between *no data* and *a measured zero*.
    """

    __slots__ = ("interval", "count", "sum", "min", "max", "last", "last_t", "zero_seen")

    def __init__(self, interval: Interval):
        self.interval = interval
        self.count = 0
        self.sum = 0.0
        self.min: Optional[float] = None
        self.max: Optional[float] = None
        self.last: Optional[float] = None
        self.last_t: Optional[int] = None
        self.zero_seen = False

    def add(self, value: float, t_ms: Optional[int] = None) -> None:
        v = float(value)
        self.count += 1
        self.sum += v
        self.min = v if self.min is None else min(self.min, v)
        self.max = v if self.max is None else max(self.max, v)
        self.last = v
        if v == 0.0:
            self.zero_seen = True
        if t_ms is not None:
            self.last_t = int(t_ms)

    @property
    def avg(self) -> Optional[float]:
        return self.sum / self.count if self.count else None

    @property
    def zero_observed(self) -> bool:
        """True iff at least one observation had value exactly 0."""
        return self.zero_seen

    def to_dict(self, include_extremes: bool = True) -> dict:
        d = {
            "start_ms": self.interval.start_ms,
            "end_ms": self.interval.end_ms,
            "count": self.count,
            "avg": self.avg,
        }
        if include_extremes:
            d.update({"min": self.min, "max": self.max, "last": self.last})
        return d


class CoverageMap:
    """Observation coverage over a :class:`TimeGrid`.

    Tracks how many observations landed in each grid index.  Absent indices
    are gaps -- callers must not substitute zero values.
    """

    __slots__ = ("grid", "counts")

    def __init__(self, grid: TimeGrid):
        self.grid = grid
        self.counts: dict[int, int] = {}

    def add(self, t_ms: int, n: int = 1) -> int:
        idx = self.grid.index_of(t_ms)
        self.counts[idx] = self.counts.get(idx, 0) + n
        return idx

    def observed_indices(self) -> set[int]:
        return {i for i, c in self.counts.items() if c > 0}

    def is_observed_index(self, index: int) -> bool:
        return self.counts.get(index, 0) > 0

    def missing_intervals(self, start_ms: int, end_ms: int) -> list[Interval]:
        """Grid intervals in ``[start, end)`` with zero observations."""
        return [
            iv
            for iv in self.grid.intervals_between(start_ms, end_ms)
            if not self.is_observed_index(self.grid.index_for_start(iv.start_ms))
        ]

    def missing_slots_at_times(self, expected_times_ms: Iterable[int]) -> list[int]:
        """Return expected slot timestamps (grid-aligned) with no observation.

        Used for heartbeat cadence checks where the expected slots are known
        (every ``cadence_ms`` on the grid origin).
        """
        missing: list[int] = []
        for t in expected_times_ms:
            if self.counts.get(self.grid.index_of(t), 0) == 0:
                missing.append(int(t))
        return missing


def classify_value_presence(value: Optional[float], observed: bool) -> str:
    """Classify a bucket/slot value for reporting and alerting.

    Returns one of:

    * ``"observed_zero"`` -- a real sample/bucket whose value is 0;
    * ``"observed_nonzero"`` -- a real non-zero observation;
    * ``"gap"`` -- no observation exists (must never be read as 0).
    """
    if not observed or value is None:
        return "gap"
    return "observed_zero" if float(value) == 0.0 else "observed_nonzero"
