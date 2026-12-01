.PHONY: up down stream logs producer-logs test clean notebook status

SPARK_PACKAGES := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.1.0

up:
	docker compose up -d --build

down:
	docker compose --profile notebook down --remove-orphans

stream:
	docker compose exec spark-master /opt/spark/bin/spark-submit \
	  --master spark://spark-master:7077 \
	  --deploy-mode client \
	  --packages $(SPARK_PACKAGES) \
	  /app/consumer.py

logs:
	docker compose logs -f kafka spark-master spark-worker

producer-logs:
	docker compose logs -f producer

notebook:
	docker compose --profile notebook up -d jupyter

status:
	docker compose ps

test:
	python -m pytest -q

clean:
	docker compose --profile notebook down -v --remove-orphans
	rm -rf data/delta data/checkpoints
