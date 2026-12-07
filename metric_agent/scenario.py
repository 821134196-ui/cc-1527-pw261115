"""Deterministic scenario fixture: clock drift + network outage + disk full.

The same record trace is replayed through both retention strategies by the
comparison runner.  The generator also emits a ground-truth sidecar used only
by the verifier (the agent never reads it).

Timeline (canonical/true seconds after ``T0``), native tick = 10 s, 181 ticks:

* 0-300   normal baseline (CPU ~35, disk slowly rising, heartbeat every tick);
* 0..850  device clock runs 0.3% fast with a +5 s offset (segment 1);
* 300-320 PRE-failure short CPU spike (86/98/91) -- 30 s;
* 400-1100 network outage (gateway down, agent spools locally);
* 480+    disk usage crosses 95% and ramps to 100;
* 640     node rootfs reports full (the simulated agent data disk hits ENOSPC);
* 660-680 three heartbeat slots are absent from the source stream (real gap);
* 700     periodic clock anchor;
* 850     NTP backward step (-30 s) + rate change to 0.1% fast (segment 2);
* 800     ``net.tx_errors`` record missing for one tick (gap; all other ticks
          are explicit true zero);
* 1100    network recovery -> flush;
* 1150-1170 POST-recovery short CPU spike (91/99/94) with tx error burst;
* 1500    final clock anchor; 1800 end.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

# Aligned to both 10 s and 60 s grids (divisible by 60_000).
GRID_ORIGIN_MS = 1_789_999_980_000
T0_MS = GRID_ORIGIN_MS
TICK_S = 10
N_TICKS = 181  # t = 0 .. 1800 s


class LCG:
    """Tiny deterministic PRNG so the fixture is reproducible without seeds file."""

    def __init__(self, seed: int = 26111527):  # task id 26.11/1527
        self.state = seed & 0x7FFFFFFF

    def uniform(self) -> float:
        self.state = (1103515245 * self.state + 12345) & 0x7FFFFFFF
        return self.state / 0x7FFFFFFF


# ---------------------------------------------------------------- drift model
# Anchor definitions in TRUE seconds: (true_s, device_rel_s, rate).
DRIFT_ANCHORS = [
    {"name": "sync_start", "true_s": 0, "dev_rel_s": 5.0, "rate": 1.003},
    {"name": "sync_mid", "true_s": 700, "dev_rel_s": 707.10, "rate": 1.003},
    {"name": "ntp_step_after", "true_s": 850, "dev_rel_s": 827.55, "rate": 1.001},
    {"name": "sync_late", "true_s": 1500, "dev_rel_s": 1478.20, "rate": 1.001},
]
STEP_T_S = 850


def device_rel_seconds(true_s: float) -> float:
    """Device-clock reading (seconds relative to T0) for a true time."""
    if true_s < STEP_T_S:
        return 5.0 + 1.003 * true_s
    return 827.55 + 1.001 * (true_s - STEP_T_S)


def device_ts_ms(true_s: float) -> int:
    return T0_MS + int(round(device_rel_seconds(true_s) * 1000))


def true_ts_ms(true_s: float) -> int:
    return T0_MS + int(round(true_s * 1000))


# ---------------------------------------------------------------- value curves
PRE_SPIKE = {30: 86.0, 31: 98.0, 32: 91.0}
POST_SPIKE = {115: 91.0, 116: 99.0, 117: 94.0}
TX_BURST = {115: 3.0, 116: 7.0, 117: 2.0}
MISSING_TX_TICKS = {80}
MISSING_HB_TICKS = {66, 67, 68}


def cpu_value(i: int, rng: LCG) -> float:
    if i in PRE_SPIKE:
        return PRE_SPIKE[i]
    if i in POST_SPIKE:
        return POST_SPIKE[i]
    import math
    base = 34.0 + 3.5 * math.sin(i / 6.0) + (rng.uniform() - 0.5) * 5.0
    return round(base, 1)


def disk_value(i: int) -> float:
    t = i * TICK_S
    if t <= 330:
        v = 70.0 + (4.0 / 330.0) * t
    elif t <= 480:
        v = 74.0 + (96.0 - 74.0) * (t - 330) / (480 - 330)
    elif t <= 640:
        v = 96.0 + (100.0 - 96.0) * (t - 480) / (640 - 480)
    else:
        import math
        v = 99.6 + 0.3 * math.sin(i / 2.0)
    return round(min(100.0, max(0.0, v)), 1)


def tx_value(i: int) -> float:
    return TX_BURST.get(i, 0.0)


def heartbeat_present(i: int) -> bool:
    return i not in MISSING_HB_TICKS


# ---------------------------------------------------------------- assembly
def _sample(t_true_s: float, metric: str, value: float, kind: str = "gauge",
            extra_labels: dict[str, Any] | None = None) -> dict[str, Any]:
    labels = {"node": "edge-7"}
    if extra_labels:
        labels.update(extra_labels)
    return {
        "type": "sample",
        "metric": metric,
        "ts": device_ts_ms(t_true_s),
        "value": value,
        "kind": kind,
        "labels": labels,
        "_true_t_ms": true_ts_ms(t_true_s),
    }


def build_scenario() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rng = LCG()
    items: list[tuple[int, int, dict[str, Any]]] = []  # (true_s, order, record)

    def add(t_s: float, order: int, rec: dict[str, Any]) -> None:
        items.append((int(round(t_s)), order, rec))

    # Clock sync anchors (order 0 at their timestamp).  Anchor node readings
    # are derived from the same drift formula as sample timestamps so the
    # corrector can invert the mapping exactly (up to ms rounding).
    for a in DRIFT_ANCHORS:
        add(a["true_s"], 0, {
            "type": "clock_anchor",
            "anchor": a["name"],
            "ts": device_ts_ms(a["true_s"]),
            "node_ts": device_ts_ms(a["true_s"]),
            "ref_ts": true_ts_ms(a["true_s"]),
            "rate": a["rate"],
        })

    # Control events (order 1).
    add(400, 1, {"type": "network_event", "event": "down",
                 "ts": device_ts_ms(400), "reason": "gateway_unreachable"})
    add(640, 1, {"type": "disk_event", "event": "full", "disk": "rootfs",
                 "used_pct": 100.0, "ts": device_ts_ms(640)})
    add(1100, 1, {"type": "network_event", "event": "up",
                  "ts": device_ts_ms(1100), "reason": "link_restored"})

    # Metric samples (order 2), one tick at a time.
    truth_samples: list[dict[str, Any]] = []
    for i in range(N_TICKS):
        t_s = i * TICK_S
        add(t_s, 2, _sample(t_s, "cpu.usage_pct", cpu_value(i, rng)))
        add(t_s, 2, _sample(t_s, "disk.used_pct", disk_value(i)))
        if i not in MISSING_TX_TICKS:
            add(t_s, 2, _sample(t_s, "net.tx_errors", tx_value(i)))
        if heartbeat_present(i):
            add(t_s, 2, _sample(t_s, "node.heartbeat", 1.0, kind="heartbeat",
                                extra_labels={"hb_index": i}))

    items.sort(key=lambda x: (x[0], x[1]))
    records: list[dict[str, Any]] = []
    for seq, (_, _, rec) in enumerate(items, start=1):
        true_t = rec.pop("_true_t_ms") if "_true_t_ms" in rec else None
        rec["seq"] = seq
        records.append(rec)
        if rec["type"] == "sample":
            truth_samples.append({
                "seq": seq, "metric": rec["metric"],
                "t_true_ms": true_t, "value": rec["value"], "kind": rec["kind"],
            })

    def seqs_for(metric: str, ticks: set[int] | list[int]) -> list[int]:
        want_ms = {i * TICK_S * 1000 for i in ticks}
        return [s["seq"] for s in truth_samples
                if s["metric"] == metric and s["t_true_ms"] - T0_MS in want_ms]

    truth = {
        "scenario_id": "drift-outage-diskfull-v1",
        "description": "Clock drift with NTP step, 700s network outage, rootfs full, "
                       "pre/post-failure short spikes, heartbeat source gaps, true-zero vs missing",
        "grid_origin_ms": GRID_ORIGIN_MS,
        "native_step_ms": 10_000,
        "bucket_step_ms": 60_000,
        "duration_s": 1800,
        "drift_anchors": DRIFT_ANCHORS,
        "expected": {
            "pre_spike": {
                "metric": "cpu.usage_pct",
                "t_start_ms": true_ts_ms(300), "t_end_ms": true_ts_ms(330) + 10_000,
                "tick_indices": [30, 31, 32],
                "values": [86.0, 98.0, 91.0],
                "seqs": seqs_for("cpu.usage_pct", [30, 31, 32]),
            },
            "post_spike": {
                "metric": "cpu.usage_pct",
                "t_start_ms": true_ts_ms(1150), "t_end_ms": true_ts_ms(1170) + 10_000,
                "tick_indices": [115, 116, 117],
                "values": [91.0, 99.0, 94.0],
                "seqs": seqs_for("cpu.usage_pct", [115, 116, 117]),
            },
            "disk_critical_from_tick": 48,
            "disk_critical_start_ms": true_ts_ms(480),
            "heartbeat_source_gaps": {
                "intervals_ms": [[true_ts_ms(660), true_ts_ms(690)]],
                "tick_indices_missing": sorted(MISSING_HB_TICKS),
            },
            "missing_tx_slot_ms": true_ts_ms(800),
            "tx_burst": {
                "ticks": [115, 116, 117], "values": [3.0, 7.0, 2.0],
                "seqs": seqs_for("net.tx_errors", [115, 116, 117]),
                "peak_seq": seqs_for("net.tx_errors", [116]),
            },
            "outage_window_ms": [true_ts_ms(400), true_ts_ms(1100)],
            "disk_full_marker_ms": true_ts_ms(640),
            "clock_step_ms": true_ts_ms(850),
        },
        "samples": truth_samples,
    }
    return records, truth


def write_fixture(out_dir: str | Path) -> tuple[Path, Path]:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    records, truth = build_scenario()
    rp = out / "scenario_records.jsonl"
    tp = out / "ground_truth.json"
    with rp.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")
    tp.write_text(json.dumps(truth, ensure_ascii=False, indent=1, sort_keys=True),
                   encoding="utf-8")
    return rp, tp


def load_records(path: str | Path) -> list[dict[str, Any]]:
    records = []
    with Path(path).open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


if __name__ == "__main__":
    import sys
    target = sys.argv[1] if len(sys.argv) > 1 else "scenarios/data"
    rp, tp = write_fixture(target)
    print(f"wrote {rp} ({sum(1 for _ in rp.open())} records) and {tp}")
