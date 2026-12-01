# Real-Time E-Commerce Streaming Pipeline

**An attributed extension of** [6odoy/kafka-spark-streaming](https://github.com/6odoy/kafka-spark-streaming), originally authored by **Andrés Felipe Escobar Godoy**. This is a modified learning project, not an entirely original implementation. The upstream MIT license is retained in [LICENSE](LICENSE); see [PROJECT_CHANGES.md](PROJECT_CHANGES.md) for provenance and the extension log.

![Python](https://img.shields.io/badge/Python-3.11-blue) ![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.5-black) ![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-orange) ![Delta](https://img.shields.io/badge/Delta%20Lake-3.1.0-blue) ![License](https://img.shields.io/badge/License-MIT-green)

## Business problem

An online retailer wants to observe customer purchase activity as events arrive. This local pipeline generates synthetic purchase events, streams them through Kafka, processes them with Spark Structured Streaming, preserves raw events, validates and deduplicates records, and produces event-time sales summaries by category.

## Architecture

```mermaid
flowchart LR
  P[Python event producer] --> K[(Kafka events topic)]
  K --> B[Spark Structured Streaming]
  B --> BR[(Bronze Delta: raw Kafka envelope)]
  BR --> V[Parse, validate, deduplicate]
  V --> SI[(Silver Delta: clean events)]
  V --> Q[(Quarantine Delta: invalid events)]
  SI --> A[Event-time window aggregation]
  A --> G[(Gold Delta: category sales KPIs)]
  G --> N[Jupyter exploration / downstream BI]
```

## Technology stack

| Component | Technology | Role |
|---|---|---|
| Event producer | Python 3.11, Faker | Generate synthetic purchase events |
| Message broker | Apache Kafka (Confluent 7.5.0) | Buffer and distribute events |
| Processing | Apache Spark 3.5.3, Structured Streaming | Parse, validate, deduplicate, aggregate |
| Lakehouse | Delta Lake 3.1.0 | ACID tables and streaming checkpoints |
| Local infrastructure | Docker Compose | Run the services locally |
| Testing | pytest, PySpark | Contract and transformation tests |
| Exploration | JupyterLab (optional) | Inspect Delta outputs |

## Data flow

1. **Producer:** Python creates synthetic purchase events and publishes JSON to Kafka.
2. **Bronze:** Spark stores the raw Kafka value and source metadata (topic, partition, offset, Kafka timestamp, ingestion timestamp).
3. **Silver:** Spark parses the event contract, validates fields, normalizes category/country, deduplicates by `event_id` with a watermark, and calculates `total_revenue = amount × quantity`.
4. **Quarantine:** Malformed or business-invalid records are retained with an `error_reason`.
5. **Gold:** Spark computes one-minute event-time category sales windows with revenue, units sold, event count, and average order revenue.

The Bronze, Silver, quarantine, and Gold stages are independent streaming queries over Delta tables. Gold uses append mode with a two-minute default watermark, so a window is emitted after the watermark advances. The latest event-time window may not appear immediately. The stages are not one cross-table atomic transaction.

## Repository structure

```text
├── .github/workflows/tests.yml
├── producer/                 # Event contract and Kafka producer
├── spark/                    # Streaming job and reusable transformations
├── tests/                    # pytest and local Spark tests
├── notebooks/exploration.ipynb
├── docker-compose.yml
├── Makefile
├── requirements*.txt
├── PROJECT_CHANGES.md
├── PUBLISHING.md
└── LICENSE
```

## Prerequisites

- Docker Desktop with Docker Compose v2
- At least 8 GB RAM allocated to Docker (10–12 GB recommended for the full stack)
- Python 3.11 and Java 17 only if running tests outside Docker
- `make` is optional; equivalent Docker commands are included below

Check your installation:

```bash
docker --version
docker compose version
```

## Run locally

1. Start Kafka, Spark, and the producer:

```bash
docker compose up -d --build
docker compose ps
```

Wait until Kafka is healthy.

2. In a separate terminal, start the Spark streaming job and leave it running:

```bash
make stream
# Or use the equivalent command documented in the Makefile.
```

This starts the Bronze ingestion, Silver validation/deduplication, quarantine, and Gold aggregation queries.

3. Inspect producer logs and Kafka messages:

```bash
docker compose logs -f producer
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic events --from-beginning --max-messages 5
```

The Spark master UI is available at http://localhost:8080.

4. Optional notebook:

```bash
make notebook
```

Open http://localhost:8888. The default local development token is `local-dev-token`; change `JUPYTER_TOKEN` before exposing the notebook beyond your own machine. The notebook port binds to localhost.

5. Stop services:

```bash
make down
```

To delete generated Delta data and checkpoints as well, run `make clean`. This removes local generated data.

## Delta output locations

| Layer | Local path |
|---|---|
| Bronze | `data/delta/bronze/events` |
| Silver | `data/delta/silver/events` |
| Gold | `data/delta/gold/category_sales` |
| Quarantine | `data/delta/quarantine/invalid_events` |
| Checkpoints | `data/checkpoints/{bronze,silver,gold,quarantine}` |

Keep checkpoint directories when restarting the same pipeline. Deleting checkpoints can cause source data to be reread according to `KAFKA_STARTING_OFFSETS`.

## Configuration

Copy `.env.example` to `.env` and adjust values as needed. Main settings include `KAFKA_TOPIC`, `DELAY_MS`, `KAFKA_STARTING_OFFSETS`, `WATERMARK_DELAY`, `TRIGGER_INTERVAL`, and Spark worker memory/cores. Do not commit `.env`, credentials, or tokens.

The first run defaults to Kafka `latest` offsets; use `KAFKA_STARTING_OFFSETS=earliest` for a fresh development run that should consume retained messages from the beginning.

## Run tests

Java 17 is required for PySpark tests:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest -q
```

GitHub Actions runs the test suite on pushes and pull requests. Unit and local Spark transformation tests do not require Kafka or Docker Compose.

## Verification status

The source archive passed ZIP integrity validation. Local pytest result in the preparation environment: **13 passed, 1 skipped**. The skipped module contains PySpark transformation tests because PySpark was not installed in that environment. The CI workflow installs PySpark and Java 17 for those tests. The full Docker/Kafka/Spark/Delta integration has **not yet been validated end-to-end**.

## Useful operational notes and future work

- Watermarks bound how late an event can arrive and still be considered by stateful deduplication/window aggregation.
- Each streaming query has its own checkpoint. Downstream tables may lag upstream tables.
- Local service ports are bound to `127.0.0.1` by default.
- Future extensions: Schema Registry, Kafka dead-letter topic/replay, Prometheus/Grafana monitoring, product/user dimensions, BI dashboards, and Docker-based integration tests.

## Attribution

- Upstream: [6odoy/kafka-spark-streaming](https://github.com/6odoy/kafka-spark-streaming)
- Original author named in upstream MIT license: **Andrés Felipe Escobar Godoy**
- License: MIT, retained in this repository.

Review third-party data, dependency, and asset terms before redistributing additional materials.
