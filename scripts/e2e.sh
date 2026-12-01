#!/usr/bin/env bash
# Full end-to-end proof on the real stack (used by CI and `make e2e`):
#   Postgres (logical replication) -> Debezium -> 3-broker Redpanda/Kafka -> Spark Structured Streaming
#   -> Iceberg -> Postgres warehouse
# Drills: broker crash during ingestion, replay from bronze, Iceberg maintenance, restart from checkpoint,
# DLQ redrive, right-to-be-forgotten, and (local warehouse only) schema-drift + DLQ-spike alerting.
set -euo pipefail
cd "$(dirname "$0")/.."
DC="docker compose"
RUN="$DC run --rm -T tools python -m"
RPK="$DC exec -T redpanda-0 rpk"
MANIFEST=/data/manifests/events_manifest.json
LOCAL_WAREHOUSE=$([[ -z "${WAREHOUSE_URL:-}" ]] && echo true || echo false)
step() { echo; echo "==================== $* ===================="; }
diagnose() {
  echo "--- FAILED: diagnostics ---"
  curl -s http://localhost:8083/connectors/saas-oltp/status || true; echo
  $RPK cluster health || true
  $RPK topic list || true
  $RPK topic describe -p _connect_offsets oltp.app.support_tickets || true
  $DC logs --tail=200 spark | grep -v "^\s*at " | tail -80 || true
  $DC logs --tail=400 connect | grep -vE "redpanda-2|DisconnectException|FetchSessionHandler|^\s*at " | tail -80 || true
}
trap diagnose ERR

wait_healthy() {  # all brokers up, nothing under-replicated or leaderless
  for _ in $(seq 1 60); do
    $RPK cluster health | grep -q 'Healthy:.*true' && { $RPK cluster health; return 0; }
    sleep 5
  done
  $RPK cluster health; echo "cluster did not become healthy"; return 1
}

step "build + infrastructure (3-broker Kafka cluster)"
$DC build spark
$DC up -d postgres redpanda-0 redpanda-1 redpanda-2
$DC up topics
$DC up -d connect grafana alert-receiver
wait_healthy


if [[ "${RESET_WAREHOUSE:-false}" == "true" ]]; then
  step "reset warehouse tables (fresh publish)"
  $RUN pipeline.ops.reset_warehouse
fi

step "register Debezium CDC connector"
./scripts/register_connector.sh

step "replication: EVERY topic (data, DLQ, alerts, Kafka Connect internals) has 3 replicas"
$RPK topic list
bad=$($RPK topic list | awk 'NR>1 && $3!=3 {print $1" ("$3")"}')
[[ -z "$bad" ]] || { echo "topics without 3 replicas: $bad"; exit 1; }

step "start streaming application"
$DC up -d spark
sleep 25

step "DRILL: crash a Kafka broker, then generate all source activity while it is down"
$DC kill redpanda-2
$RPK cluster health || true
$RUN pipeline.producers.oltp_simulator --ops 400
$RUN pipeline.producers.events_producer --events 5000 --manifest $MANIFEST

step "data quality + reconciliation with one broker down (zero loss expected)"
$RUN pipeline.batch.dq_checks --manifest $MANIFEST --wait 480

step "more CDC while running (late tickets, plan upgrades, deletes), broker still down"
$RUN pipeline.producers.oltp_simulator --ops 200 --seed 99
$RUN pipeline.batch.dq_checks --manifest $MANIFEST --wait 300

step "broker comes back and re-replicates (under-replicated partitions -> 0)"
$DC start redpanda-2
wait_healthy

step "stop stream, replay everything from bronze (must be a no-op)"
$DC stop spark
$RUN pipeline.batch.replay
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "Iceberg maintenance (retention, compaction, snapshot expiry), then re-check"
$RUN pipeline.batch.maintenance
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "restart from checkpoint (must not reprocess or duplicate)"
$DC start spark
sleep 45
$DC ps spark | grep -q "Up" || { echo "spark not running after restart"; exit 1; }
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "DLQ redrive (no parser fix deployed: nothing recovers, nothing changes)"
$RUN pipeline.batch.dlq_redrive --dry-run
$RUN pipeline.batch.dlq_redrive
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "right to be forgotten: erase one end user everywhere, then re-check totals"
USER_ID=$($DC run --rm -T tools python -c "
from datetime import UTC, datetime
from pipeline.producers.events_producer import account_ids, build_events
print(build_events(5000, 7, datetime.now(UTC), account_ids())[2][0]['user_id'])")
$DC stop spark   # erasure rewrites tables the stream also writes; run it in a maintenance window
$RUN pipeline.batch.forget_user --user-id "$USER_ID" --request-id DSR-E2E-0001 | tee /tmp/erasure.txt
grep -q "'rows_silver': [1-9]" /tmp/erasure.txt || { echo "erasure removed nothing"; exit 1; }
$RUN pipeline.batch.dq_checks   # no manifest: the event count legitimately dropped
$DC start spark
sleep 30

if [[ "$LOCAL_WAREHOUSE" == "true" ]]; then
  step "Grafana: dashboard and alert rules provisioned"
  curl -sf "http://localhost:3000/api/dashboards/uid/saas-pipeline" | python3 -c "import json,sys;d=json.load(sys.stdin);print('dashboard:',d['dashboard']['title'],'panels:',len(d['dashboard']['panels']))"
  curl -sf -u admin:admin "http://localhost:3000/api/v1/provisioning/alert-rules" | python3 -c "
import json,sys; r=json.load(sys.stdin); print('alert rules:', sorted(x['title'] for x in r)); assert len(r) == 5"

  step "DRILL: upstream schema change -> drift alert; DLQ spike -> Grafana alert"
  $DC exec -T postgres psql -U postgres -d saas -v ON_ERROR_STOP=1 -c \
    "ALTER TABLE app.accounts ADD COLUMN website text; UPDATE app.accounts SET website = 'example.com' WHERE account_id = (SELECT min(account_id) FROM app.accounts);"
  $RUN pipeline.producers.events_producer --events 300 --seed 404 --bad-rate 1.0 --manifest ''
  for i in $(seq 1 40); do
    got=$(curl -sf http://localhost:9099/ || echo '[]')
    if echo "$got" | python3 -c "
import json,sys; a=json.load(sys.stdin); t=[x for r in a for x in r['titles'] if x]
ok = any(x.startswith('Schema drift in accounts') for x in t) and 'Dead-letter rate above 5%' in t
print('received:', sorted(set(t))); sys.exit(0 if ok else 1)"; then break; fi
    [[ $i == 40 ]] && { echo "expected alerts not received"; exit 1; }
    sleep 6
  done
fi

step "summary"
$RUN pipeline.ops.summary
echo "E2E PASSED"
