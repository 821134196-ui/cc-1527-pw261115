#!/usr/bin/env bash
# Full reproducible verification for the disk-constrained metrics agent.
#   1. unittest suite (kernel semantics, disk/ledger, policy/alerts, e2e)
#   2. controlled comparison: fixed downsampling vs anomaly-preserving
#      retention on the same deterministic drift/outage/disk-full trace
#      (writes output/comparison_report.md + output/verification.json;
#       exits non-zero if any of the 20 checks fails)
#
# Requires only Python 3.11+ standard library. Run from the repo root or
# from anywhere -- the script cds to its own directory's parent.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${PYTHON:-python3}"

echo "==> [1/2] unit tests"
"$PY" -m unittest discover -s tests -v

echo
echo "==> [2/2] strategy comparison + 20 verification checks"
"$PY" -m metric_agent.cli compare \
  --records scenarios/data/scenario_records.jsonl \
  --truth   scenarios/data/ground_truth.json \
  --out     output

echo
echo "All verification steps completed."
echo "Report:   $ROOT/output/comparison_report.md"
echo "Checks:   $ROOT/output/verification.json"
