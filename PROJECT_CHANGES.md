# Project provenance and extension log

## Upstream project

- Repository: https://github.com/6odoy/kafka-spark-streaming
- Original author named in upstream `LICENSE`: Andrés Felipe Escobar Godoy
- License: MIT

This repository is an attributed derivative/extension. The upstream `LICENSE` file is retained. Review the MIT license and all applicable third-party notices before redistributing.

## Changes made in this extension

- Reworked the Spark application into a continuously running Kafka -> Delta Bronze -> Delta Silver -> Delta Gold flow.
- Retained Kafka source metadata and raw payloads in Bronze.
- Added explicit event parsing, business validation, category/country normalization, event-ID deduplication with a watermark, and line-revenue calculation.
- Added a Delta quarantine sink with error reasons for malformed and invalid events.
- Added event-time, one-minute category sales aggregates in Gold.
- Added empty Delta table initialization so downstream streaming readers can start before the first record arrives.
- Added event-contract validation to the Python producer and deterministic error logging.
- Added pytest coverage for the event contract and Spark transformations, plus a GitHub Actions workflow.
- Added a working Jupyter exploration notebook and made the notebook service opt-in with a local-only port binding and token.
- Improved local Docker Compose defaults, Kafka readiness checking, configuration, and Makefile commands.
- Replaced the incomplete upstream setup instructions with documentation matching the modified implementation.

## Verification notes

The source archive was inspected and its ZIP integrity check passed. Python compilation succeeded and the event-contract suite passed in the local preparation environment. The Spark transformation test module was skipped locally because PySpark is not installed in that environment; the GitHub Actions workflow installs PySpark and Java 17 to run those tests. Docker Compose services were not started in this preparation environment, so the full Kafka/Spark/Delta integration has not yet been validated end-to-end.
