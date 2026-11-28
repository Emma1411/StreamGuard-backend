PY      ?= python
COMPOSE  = docker compose
FULL     = docker compose -f docker-compose.yml -f docker-compose.full.yml
CSV     ?= data/fraudTrain.csv

.PHONY: up up-apps up-monitoring up-full up-airflow demo down reset reset-full topics schemas init smoke \
        sim replay train validator detector sink metrics api lag-validator lag-detector \
        check-validator check-detector eval eval-replay test test-int lint \
        chaos-kill-detector chaos-kill-broker chaos-poison chaos-schema chaos-replay-v2 chaos-burst \
        bench bench-quick bench-summary

# ---- infrastructure
up:
	$(COMPOSE) up -d

up-apps:
	$(COMPOSE) --profile apps up -d --build

up-monitoring:
	$(COMPOSE) --profile apps --profile monitoring up -d --build

up-full:
	$(FULL) --profile apps --profile monitoring up -d --build

up-airflow:
	$(COMPOSE) --profile apps --profile monitoring --profile airflow up -d --build

demo:
	$(COMPOSE) --profile apps --profile monitoring --profile demo up -d --build
	@echo "Kafka UI  http://localhost:8080"
	@echo "API       http://localhost:8000/docs   (flux SSE : /stream/alerts)"
	@echo "Grafana   http://localhost:3000        (dashboard StreamGuard)"

down:
	$(COMPOSE) --profile apps --profile monitoring --profile demo --profile airflow down

reset:
	$(COMPOSE) --profile apps --profile monitoring --profile demo --profile airflow down -v
	$(PY) -c "import shutil; shutil.rmtree('.state', ignore_errors=True)"

reset-full:
	$(FULL) --profile apps --profile monitoring --profile demo --profile airflow down -v
	$(PY) -c "import shutil; shutil.rmtree('.state', ignore_errors=True)"

topics:
	$(PY) -m core.repositories.kafka_admin

schemas:
	$(PY) -m core.repositories.schema_registry

init:
	$(PY) -m scripts.init_infra

smoke:
	$(PY) -m scripts.smoke_test

# ---- données et ML
sim:
	$(PY) -m simulator run --rate 1000 --duration 30 --scenarios all

replay:
	$(PY) -m simulator.replay $(CSV) --speed max --rate 2000

train:
	$(PY) -m ml.train $(CSV)

# ---- services en local (hors Docker)
validator:
	$(PY) -m validator.main

detector:
	$(PY) -m detector.main

sink:
	$(PY) -m sink.main

metrics:
	$(PY) -m metrics.main

api:
	$(PY) -m uvicorn api.main:app --port 8000

lag-validator:
	$(PY) -m scripts.lag --group sg-validator --topic transactions.raw

lag-detector:
	$(PY) -m scripts.lag --group sg-detector --topic transactions.valid

# ---- vérifications
check-validator:
	$(PY) -m scripts.validator_check

check-detector:
	$(PY) -m scripts.detector_check

eval:
	$(PY) -m eval.evaluate

eval-replay:
	$(PY) -m eval.evaluate_replay

test:
	$(PY) -m pytest

test-int:
	$(PY) -m pytest -m integration

lint:
	$(PY) -m ruff check .

# ---- tests de panne
chaos-kill-detector:
	$(PY) -m chaos.kill_detector

chaos-kill-broker:
	$(PY) -m chaos.kill_broker

chaos-poison:
	$(PY) -m chaos.poison_message

chaos-schema:
	$(PY) -m chaos.schema_evolution

chaos-replay-v2:
	$(PY) -m chaos.replay_rules_v2

chaos-burst:
	$(PY) -m chaos.burst

# ---- benchmarks (lancés à la main, jamais en CI)
bench:
	$(PY) -m benchmarks.scripts.run_matrix

bench-quick:
	$(PY) -m benchmarks.scripts.run_matrix --only rate-1000 --reps 1 --duration 60 --warmup 10

bench-summary:
	$(PY) -m benchmarks.scripts.summarize

check-late:
	$(PY) -m scripts.late_events_check

inspect-fp:
	$(PY) -m eval.inspect_fp

inspect-fp-accounts:
	$(PY) -m eval.inspect_fp_accounts

inspect-replay:
	$(PY) -m eval.inspect_replay_alerts

analyze-burst:
	$(PY) -m chaos.analyze_burst

check-conservation:
	$(PY) -m chaos.check_conservation

compare-v1-v2:
	$(PY) -m chaos.compare_v1_v2

check-api:
	$(PY) -m scripts.api_check

ML_COMPOSE = docker compose -f docker-compose.yml -f docker-compose.ml.yml

up-ml:
	$(ML_COMPOSE) --profile apps up -d --build

replay-full:
	$(PY) -m simulator.replay data/fraudTrain_sorted.csv --speed max --rate 2000

eval-ml:
	$(PY) -m eval.evaluate_ml data/fraudTrain_sorted.csv

ml-memory:
	$(PY) -m scripts.ml_parity_check data/fraudTrain_sorted.csv

wait-detector:
	$(PY) -c "from core.repositories.lag import LagProbe, wait_drained; p = LagProbe('sg-detector', 'transactions.valid'); wait_drained(p, 24, timeout_s=1800); p.close()"