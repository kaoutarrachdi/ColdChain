COMPOSE=docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml

up:
	$(COMPOSE) up -d --wait

data:
	python simulator/simulator.py --seed 42 --vehicules 16 --no-sleep --duration-h 672 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl
	python bridge/jsonl_to_kafka.py historique.jsonl

bronze:
	$(COMPOSE) run --rm -e BRONZE_ONCE=1 spark-bronze

silver:
	$(COMPOSE) run --rm -e FULL_RELOAD=1 spark-silver

gold:
	$(COMPOSE) run --rm spark-student2-gold-incidents
	$(COMPOSE) run --rm spark-student2-gold-kpi

ml:
	$(COMPOSE) run --rm spark-student2-ml
	$(COMPOSE) run --rm spark-student2-predict

test:
	DEMO=1 python -m pytest -q jobs/student_2/tests

reset:
	$(COMPOSE) run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc rm --recursive --force local/bronze/temperature; mc rm --recursive --force local/silver/silver_mesures; mc rm --recursive --force local/checkpoints/bronze_temperature"
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic temperature_transport
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic temperature_transport --partitions 3 --replication-factor 1

# Full local integration. Spark job services have a profile and are not all
# started together; Airflow launches isolated Spark containers on demand.
global-build:
	docker compose build bridge-mqtt-kafka spark-runtime airflow-init airflow-webserver airflow-scheduler grafana

global-up: global-build
	docker compose up -d --wait

global-down:
	docker compose down
