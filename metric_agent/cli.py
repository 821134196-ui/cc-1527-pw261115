"""Command line interface for the metrics agent comparison."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

from .comparison import run_comparison
from .model import AgentConfig
from .scenario import GRID_ORIGIN_MS, load_records, write_fixture
from .agent import Agent


def _cmd_build_scenario(args: argparse.Namespace) -> int:
    rp, tp = write_fixture(args.dir)
    print(f"wrote {rp} and {tp}")
    return 0


def _cmd_compare(args: argparse.Namespace) -> int:
    summary = run_comparison(
        records_path=args.records,
        truth_path=args.truth,
        out_dir=args.out,
    )
    v = summary["verification"]
    print(f"\nComparison complete: {v['passed']}/{v['total_checks']} checks passed "
          f"({'ALL PASS' if v['all_passed'] else 'FAILURES'})")
    print(f"Report: {summary['report_path']}")
    print(f"Verification: {Path(args.out) / 'verification.json'}")
    for c in v["checks"]:
        if not c["passed"]:
            print(f"  FAIL {c['cid']}: {c['name']}\n    {c['detail']}")
    return 0 if v["all_passed"] else 1


def _cmd_replay(args: argparse.Namespace) -> int:
    records = load_records(args.records)
    out = Path(args.out)
    shutil.rmtree(out, ignore_errors=True)
    cfg = AgentConfig(strategy=args.strategy, state_dir=str(out))
    agent = Agent(cfg, GRID_ORIGIN_MS)
    for rec in records:
        agent.process_record(rec)
    result = agent.finalize()
    (out / "alerts.json").write_text(
        json.dumps([a.to_json() for a in result["alerts"]], ensure_ascii=False,
                   indent=1, sort_keys=True), encoding="utf-8")
    recon = agent.reconcile()
    (out / "reconciliation.json").write_text(
        json.dumps(recon, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    print(f"replay strategy={args.strategy}: {len(result['alerts'])} alerts, "
          f"reconciled={recon['fully_accounted']}, ledger={result['ledger_summary']['total_entries']} entries")
    print(f"state + ledger under {out}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="metric_agent",
                                     description="Disk-constrained edge metrics agent: "
                                                 "fixed downsampling vs anomaly-preserving retention")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_build = sub.add_parser("build-scenario", help="generate the deterministic drift/outage/disk-full fixture")
    p_build.add_argument("--dir", default="scenarios/data")
    p_build.set_defaults(func=_cmd_build_scenario)

    p_cmp = sub.add_parser("compare", help="run both strategies and verify outcomes")
    p_cmp.add_argument("--records", default="scenarios/data/scenario_records.jsonl")
    p_cmp.add_argument("--truth", default="scenarios/data/ground_truth.json")
    p_cmp.add_argument("--out", default="output")
    p_cmp.set_defaults(func=_cmd_compare)

    p_rep = sub.add_parser("replay", help="replay the fixture with one strategy")
    p_rep.add_argument("--strategy", choices=["fixed", "hybrid"], required=True)
    p_rep.add_argument("--records", default="scenarios/data/scenario_records.jsonl")
    p_rep.add_argument("--out", default="output/replay")
    p_rep.set_defaults(func=_cmd_replay)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
