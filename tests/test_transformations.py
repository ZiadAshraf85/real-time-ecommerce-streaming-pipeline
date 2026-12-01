import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

from spark.transformations import (
    build_gold_category_sales,
    build_invalid_events,
    build_silver_events,
    parse_bronze_events,
)

BRONZE_SCHEMA = StructType([
    StructField("raw_value", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingested_at", TimestampType(), True),
])


def make_payload(event_id="evt-1", amount=10.0, quantity=2, category="Electronics", country="eg"):
    return json.dumps({
        "event_id": event_id,
        "user_id": "USR-00001",
        "product_id": "PROD-001",
        "category": category,
        "amount": amount,
        "quantity": quantity,
        "country": country,
        "timestamp": "2026-01-01T10:00:00+00:00",
    })


def bronze_rows(spark, payloads):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [(payload, "events", 0, i, now, now) for i, payload in enumerate(payloads)]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def test_parser_preserves_metadata_and_parses_event(spark):
    parsed = parse_bronze_events(bronze_rows(spark, [make_payload()]))
    row = parsed.first()
    assert row.event_id == "evt-1"
    assert row.topic == "events"
    assert row.event_time is not None


def test_invalid_payload_is_quarantined(spark):
    parsed = parse_bronze_events(bronze_rows(spark, ["not-json", make_payload(amount=-1)]))
    invalid = build_invalid_events(parsed).select("error_reason").collect()
    assert len(invalid) == 2
    assert {row.error_reason for row in invalid} == {
        "invalid_json_or_missing_event_id",
        "amount_must_be_positive",
    }


def test_silver_normalizes_deduplicates_and_calculates_revenue(spark):
    parsed = parse_bronze_events(bronze_rows(spark, [
        make_payload(event_id="same", amount=12.5, quantity=4),
        make_payload(event_id="same", amount=12.5, quantity=4),
    ]))
    rows = build_silver_events(parsed).collect()
    assert len(rows) == 1
    assert rows[0].category == "electronics"
    assert rows[0].country == "EG"
    assert rows[0].total_revenue == 50.0


def test_gold_aggregates_revenue_units_and_event_count(spark):
    parsed = parse_bronze_events(bronze_rows(spark, [
        make_payload(event_id="one", amount=10.0, quantity=2),
        make_payload(event_id="two", amount=5.0, quantity=3),
    ]))
    silver = build_silver_events(parsed)
    rows = build_gold_category_sales(silver).collect()
    assert len(rows) == 1
    assert rows[0].category == "electronics"
    assert rows[0].total_revenue == 35.0
    assert rows[0].units_sold == 5
    assert rows[0].event_count == 2
