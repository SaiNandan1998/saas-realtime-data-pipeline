.PHONY: install test lint up register demo dq replay maintenance e2e ui airflow down clean

install:            ## local dev (unit tests use local Spark + Parquet)
	pip install -e ".[dev]"

test:               ## unit + local end-to-end tests (set TEST_WAREHOUSE_URL for the e2e ones)
	pytest -q

lint:
	ruff check . && ruff format --check .

up:                 ## infrastructure + streaming app
	docker compose up -d --build postgres redpanda-0 redpanda-1 redpanda-2 topics connect spark grafana alert-receiver
	./scripts/register_connector.sh

demo:               ## generate OLTP changes and product events
	docker compose run --rm tools python -m pipeline.producers.oltp_simulator --ops 400
	docker compose run --rm tools python -m pipeline.producers.events_producer --events 5000

dq:
	docker compose run --rm tools python -m pipeline.batch.dq_checks --manifest /data/manifests/events_manifest.json

replay:
	docker compose run --rm tools python -m pipeline.batch.replay

maintenance:
	docker compose run --rm tools python -m pipeline.batch.maintenance

e2e:                ## the full CI proof
	./scripts/e2e.sh

ui:                 ## Redpanda Console (topics, messages, Debezium connector) on :8080
	docker compose --profile ui up -d console

airflow:            ## Airflow on :8088 (user admin, password printed in logs)
	docker compose --profile orchestration up -d --build airflow

down:
	docker compose --profile ui --profile orchestration down

clean:
	docker compose --profile ui --profile orchestration down -v
