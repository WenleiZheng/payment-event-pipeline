#!/usr/bin/env bash
# End to end: produce, kill the ingest job part-way, resume through Airflow, reconcile.
# Then replay the whole feed to show what stays correct and what the reconciliation flags.
set -euo pipefail
cd "$(dirname "$0")/.."
EVENTS=${1:-200000}
run() { docker compose exec -T airflow "$@"; }

docker compose down -v >/dev/null 2>&1 || true
docker compose up -d --build --wait kafka
docker compose up -d airflow
until run airflow dags list 2>/dev/null | grep -q payments; do sleep 3; done

echo "== tests";   run python -m pytest -q -p no:cacheprovider /opt/app/tests
echo "== produce"; run python -m pipeline.produce --events "$EVENTS"

echo "== ingest, killed after a few batches"
docker compose run -d --name ingest-to-kill --no-deps airflow python -m pipeline.ingest --max-per-batch 5000 >/dev/null
until [ "$(run sh -c 'ls /opt/lake/checkpoints/bronze/commits 2>/dev/null | wc -l')" -ge 5 ]; do sleep 0.5; done
docker kill ingest-to-kill >/dev/null && docker rm ingest-to-kill >/dev/null
committed=$(run sh -c 'ls /opt/lake/checkpoints/bronze/commits | wc -l' | tr -d ' ')
echo "killed with $committed batches committed"

echo "== resume: ingest, transform, reconcile as one Airflow run"
start=$(date +%s)
run airflow dags test payments 2026-03-08 >/tmp/dag.log 2>&1 || { tail -40 /tmp/dag.log; exit 1; }
seconds=$(($(date +%s) - start))
run cat /opt/lake/reconciliation.json >results/reconciliation.json
printf '{"events": %s, "batches_committed_before_kill": %s, "resume_dag_seconds": %s}\n' \
  "$EVENTS" "$committed" "$seconds" >results/run.json
cat results/run.json results/reconciliation.json

echo "== replay: the producer sends the whole feed a second time"
run python -m pipeline.produce --events "$EVENTS"
run python -m pipeline.ingest >/dev/null 2>&1
run python -m pipeline.transform >/dev/null 2>&1
# A crash also exits non-zero. Remove the old reports, then require a new one that lists differences.
run rm -f /opt/lake/reconciliation.json
rm -f results/after_replay.json
if run python -m pipeline.reconcile >/tmp/replay.log 2>&1; then echo "reconciliation should have failed"; exit 1; fi
run python -c 'import json, sys; sys.exit(not json.load(open("/opt/lake/reconciliation.json"))["differences"])' ||
  { tail -40 /tmp/replay.log; echo "reconciliation did not report differences"; exit 1; }
run cat /opt/lake/reconciliation.json >results/after_replay.json
cat results/after_replay.json
