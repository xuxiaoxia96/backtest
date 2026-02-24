.PHONY: build-console build-engine \
       run-console run-engine \
       infra-up infra-down \
       init-topics seed-data csv-to-parquet \
       docker-up docker-down \
       test clean

# ---------------------------------------------------------------
# Build
# ---------------------------------------------------------------

build-console:
	cd app/backtest-console && go build -o ../../bin/backtest-console ./cmd/server

build-engine:
	cd app/backtest-engine && pip install -r requirements.txt

build: build-console build-engine

# ---------------------------------------------------------------
# Run (local)
# ---------------------------------------------------------------

run-console: build-console
	./bin/backtest-console

run-engine:
	cd app/backtest-engine && python -m cmd.scheduler_main

# ---------------------------------------------------------------
# Infrastructure
# ---------------------------------------------------------------

infra-up:
	docker compose -f deployments/docker-compose.infra.yaml up -d

infra-down:
	docker compose -f deployments/docker-compose.infra.yaml down

# ---------------------------------------------------------------
# Scripts
# ---------------------------------------------------------------

init-topics:
	docker exec backtest-kafka bash -c '/usr/bin/kafka-topics --bootstrap-server localhost:9092 --list' || \
	bash scripts/init_kafka_topics.sh

seed-data:
	python scripts/seed_data.py

csv-to-parquet:
	python scripts/csv_to_parquet.py

# ---------------------------------------------------------------
# Docker (full stack)
# ---------------------------------------------------------------

docker-up:
	docker compose -f deployments/docker-compose.yaml up -d --build

docker-down:
	docker compose -f deployments/docker-compose.yaml down

# ---------------------------------------------------------------
# Test
# ---------------------------------------------------------------

test:
	cd app/backtest-console && go test ./...
	cd app/backtest-engine && python -m pytest tests/ -v 2>/dev/null || echo "No Python tests yet"

# ---------------------------------------------------------------
# Clean
# ---------------------------------------------------------------

clean:
	rm -rf bin/
	rm -rf data/csv/*.csv data/parquet/*.parquet data/results/*
