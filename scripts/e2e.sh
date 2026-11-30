#!/usr/bin/env bash
# Full end-to-end proof on the real stack (used by CI and `make e2e`):
#   Postgres (logical replication) -> Debezium -> Redpanda/Kafka -> Spark Structured Streaming -> Iceberg -> Postgres warehouse
# then: data-quality + reconciliation, stop/replay-from-bronze, Iceberg maintenance, restart-from-checkpoint.
set -euo pipefail
cd "$(dirname "$0")/.."
DC="docker compose"
RUN="$DC run --rm -T tools python -m"
MANIFEST=/data/manifests/events_manifest.json
step() { echo; echo "==================== $* ===================="; }
trap 'echo "--- FAILED: last 120 lines of spark/connect logs ---"; $DC logs --tail=120 spark connect' ERR

step "build + infrastructure"
$DC build spark
$DC up -d postgres redpanda
$DC up topics
$DC up -d connect grafana

step "register Debezium CDC connector"
./scripts/register_connector.sh

step "start streaming application"
$DC up -d spark
sleep 25

step "generate source activity: OLTP changes (CDC) + product events (Kafka)"
$RUN pipeline.producers.oltp_simulator --ops 400
$RUN pipeline.producers.events_producer --events 5000 --manifest $MANIFEST

step "data quality + reconciliation while streaming"
$RUN pipeline.batch.dq_checks --manifest $MANIFEST --wait 480

step "more CDC while running (late tickets, plan upgrades, deletes)"
$RUN pipeline.producers.oltp_simulator --ops 200 --seed 99
$RUN pipeline.batch.dq_checks --manifest $MANIFEST --wait 300

step "stop stream, replay everything from bronze (must be a no-op)"
$DC stop spark
$RUN pipeline.batch.replay
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "Iceberg maintenance (compaction + snapshot expiry), then re-check"
$RUN pipeline.batch.maintenance
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "restart from checkpoint (must not reprocess or duplicate)"
$DC start spark
sleep 45
$DC ps spark | grep -q "Up" || { echo "spark not running after restart"; exit 1; }
$RUN pipeline.batch.dq_checks --manifest $MANIFEST

step "Grafana dashboard provisioned"
curl -sf "http://localhost:3000/api/dashboards/uid/saas-pipeline" | python3 -c "import json,sys;d=json.load(sys.stdin);print('dashboard:',d['dashboard']['title'],'panels:',len(d['dashboard']['panels']))"

step "summary"
$DC exec -T postgres psql -U postgres -d warehouse -c "
  SELECT 'events (exactly-once)' AS metric, sum(events)::text AS value FROM realtime.account_usage_5min
  UNION ALL SELECT 'usage windows', count(*)::text FROM realtime.account_usage_5min
  UNION ALL SELECT 'tickets (current)', count(*)::text FROM realtime.support_tickets_current WHERE NOT _is_deleted
  UNION ALL SELECT 'sla breaches', count(*)::text FROM realtime.sla_breaches
  UNION ALL SELECT 'micro-batches logged', count(*)::text FROM ops.batch_log
  UNION ALL SELECT 'dq checks passed (last run)', (SELECT count(*) FILTER (WHERE passed) || '/' || count(*) FROM ops.dq_results
      WHERE run_id = (SELECT run_id FROM ops.dq_results ORDER BY checked_at DESC LIMIT 1));"
echo "E2E PASSED"
