#!/usr/bin/env bash
# Register (or update) the Debezium Postgres connector and wait until it is RUNNING.
set -euo pipefail
CONNECT_URL=${CONNECT_URL:-http://localhost:8083}
CFG=${1:-docker/connect/saas-oltp-connector.json}
for i in $(seq 1 60); do curl -sf "$CONNECT_URL/connectors" >/dev/null && break; sleep 2; done
NAME=$(python3 -c "import json,sys;print(json.load(open('$CFG'))['name'])")
python3 -c "import json;print(json.dumps(json.load(open('$CFG'))['config']))" > /tmp/connector_config.json
curl -sf -X PUT -H 'Content-Type: application/json' --data @/tmp/connector_config.json \
  "$CONNECT_URL/connectors/$NAME/config" >/dev/null
for i in $(seq 1 60); do
  STATE=$(curl -sf "$CONNECT_URL/connectors/$NAME/status" | python3 -c "import json,sys;d=json.load(sys.stdin);print(d['connector']['state'], *[t['state'] for t in d['tasks']])" || true)
  echo "connector: $STATE"
  [[ "$STATE" == "RUNNING RUNNING" ]] && exit 0
  sleep 2
done
echo "connector did not reach RUNNING"; exit 1
