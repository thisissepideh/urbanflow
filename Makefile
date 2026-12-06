FILE ?= data/traffic_events.jsonl
.PHONY: migrate-dim up down reset hdfs-dirs load-dim job sim sim-fast sim-history sim-replay test-fixture logs check status
CH = docker compose exec -T clickhouse clickhouse-client -u urban --password urban123 -d urbanflow

up:
	docker compose up -d kafka kafka-init namenode datanode clickhouse grafana
	@echo "Wait ~1 min, then run: make hdfs-dirs load-dim"

hdfs-dirs:
	docker compose exec namenode hdfs dfs -mkdir -p /urbanflow/bronze/traffic_events /urbanflow/rejected/invalid_events /urbanflow/checkpoints
	docker compose exec namenode hdfs dfs -chmod -R 777 /urbanflow

migrate-dim:
	$(CH) --multiquery < clickhouse/migrate_dim_streets.sql

load-dim:
	$(CH) --query "TRUNCATE TABLE dim_streets"
	$(CH) --input_format_with_names_use_header=0 --query "INSERT INTO dim_streets (street_id, region_id, region_name, street_name, free_flow_speed, road_capacity) FORMAT CSVWithNames" < data/Tehran_Streets_By_District.csv
	$(CH) --query "SELECT count() AS streets FROM dim_streets"

job:
	docker compose --profile job up -d spark-job

sim:
	@test -d .venv || python3 -m venv .venv
	.venv/bin/pip install -q -r simulator/requirements.txt
	cd simulator && ../.venv/bin/python simulator.py --bootstrap localhost:29092

sim-fast:
	@test -d .venv || python3 -m venv .venv
	.venv/bin/pip install -q -r simulator/requirements.txt
	cd simulator && ../.venv/bin/python simulator.py --bootstrap localhost:29092 --speedup 60

sim-history:
	@test -d .venv || python3 -m venv .venv
	.venv/bin/pip install -q -r simulator/requirements.txt
	cd simulator && ../.venv/bin/python simulator.py --bootstrap localhost:29092 --start $$(python3 -c "from datetime import datetime,timedelta,timezone;print((datetime.now(timezone.utc)-timedelta(days=3)).strftime('%Y-%m-%dT%H:%M:%SZ'))") --speedup 240 --until-now

sim-replay:
	@test -d .venv || python3 -m venv .venv
	.venv/bin/pip install -q -r simulator/requirements.txt
	cd simulator && ../.venv/bin/python simulator.py --bootstrap localhost:29092 --replay ../$(FILE)

test-fixture:
	python3 tests/reference_validator.py $(FILE) --sql

logs:
	docker compose logs -f --tail=100 spark-job

check:
	@echo "--- valid events";   $(CH) --query "SELECT count() FROM traffic_events"
	@echo "--- aggregates";     $(CH) --query "SELECT count() FROM traffic_aggregates_1min"
	@echo "--- rejects by reason"; $(CH) --query "SELECT reason, sum(cnt) c FROM pipeline_rejects GROUP BY reason ORDER BY c DESC"
	@echo "--- HDFS"; docker compose exec namenode hdfs dfs -ls -R /urbanflow | head -30

status:
	docker compose ps

down:
	docker compose --profile job down

reset:
	docker compose --profile job down -v
