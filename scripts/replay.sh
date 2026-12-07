#!/usr/bin/env bash
# Replay the recorded scenario through a single strategy and inspect the
# resulting alerts / reconciliation / on-disk state.
#
# Usage: scripts/replay.sh [fixed|hybrid] [out_dir]
#   strategy defaults to hybrid; out_dir defaults to /tmp/metric-replay-<strategy>
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

STRATEGY="${1:-hybrid}"
OUT="${2:-/tmp/metric-replay-${STRATEGY}}"
PY="${PYTHON:-python3}"

"$PY" -m metric_agent.cli replay \
  --strategy "$STRATEGY" \
  --records scenarios/data/scenario_records.jsonl \
  --out "$OUT"

echo
echo "Alerts:        $OUT/alerts.json"
echo "Reconciliation:$OUT/reconciliation.json"
echo "State tree:    $OUT/{data,ledger,gateway,events.jsonl}"
