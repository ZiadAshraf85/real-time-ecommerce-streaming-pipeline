"""Reusable PySpark transformations for the streaming medallion pipeline."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    from_json,
    lower,
    round as spark_round,
    sum as spark_sum,
    to_timestamp,
    trim,
    upper,
    when,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("country", StringType(), True),
    StructField("timestamp", StringType(), True),
])


def parse_bronze_events(bronze_df: DataFrame) -> DataFrame:
    """Parse raw Kafka JSON while retaining the original payload and Kafka metadata."""
    parsed = bronze_df.withColumn("event", from_json(col("raw_value"), EVENT_SCHEMA))
    return (
        parsed.select(
            col("raw_value"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
            col("ingested_at"),
            col("event.event_id").alias("event_id"),
            col("event.user_id").alias("user_id"),
            col("event.product_id").alias("product_id"),
            col("event.category").alias("category"),
            col("event.amount").alias("amount"),
            col("event.quantity").alias("quantity"),
            col("event.country").alias("country"),
            col("event.timestamp").alias("event_timestamp_raw"),
        )
        .withColumn("event_time", to_timestamp(col("event_timestamp_raw")))
    )


def invalid_event_condition(events_df: DataFrame):
    """Build a Spark SQL predicate for malformed or business-invalid events."""
    return (
        col("raw_value").isNull()
        | col("event_id").isNull()
        | (trim(col("event_id")) == "")
        | col("user_id").isNull()
        | (trim(col("user_id")) == "")
        | col("product_id").isNull()
        | (trim(col("product_id")) == "")
        | col("category").isNull()
        | (trim(col("category")) == "")
        | col("amount").isNull()
        | (col("amount") <= 0)
        | col("quantity").isNull()
        | (col("quantity") <= 0)
        | col("country").isNull()
        | (trim(col("country")) == "")
        | (col("event_time").isNull())
    )


def build_invalid_events(events_df: DataFrame) -> DataFrame:
    """Return invalid records with a compact reason suitable for a quarantine sink."""
    reason = (
        when(col("raw_value").isNull(), "empty_payload")
        .when(col("event_id").isNull(), "invalid_json_or_missing_event_id")
        .when(col("user_id").isNull() | (trim(col("user_id")) == ""), "missing_user_id")
        .when(col("product_id").isNull() | (trim(col("product_id")) == ""), "missing_product_id")
        .when(col("category").isNull() | (trim(col("category")) == ""), "missing_category")
        .when(col("amount").isNull() | (col("amount") <= 0), "amount_must_be_positive")
        .when(col("quantity").isNull() | (col("quantity") <= 0), "quantity_must_be_positive")
        .when(col("country").isNull() | (trim(col("country")) == ""), "missing_country")
        .when(col("event_time").isNull(), "invalid_event_timestamp")
        .otherwise("invalid_event")
    )
    return (
        events_df.filter(invalid_event_condition(events_df))
        .withColumn("error_reason", reason)
        .withColumn("quarantined_at", current_timestamp())
    )


def build_silver_events(events_df: DataFrame) -> DataFrame:
    """Validate, normalize and deduplicate the valid event stream."""
    return (
        events_df.filter(~invalid_event_condition(events_df))
        .withColumn("category", lower(trim(col("category"))))
        .withColumn("country", upper(trim(col("country"))))
        .withColumn("total_revenue", spark_round(col("amount") * col("quantity"), 2))
        .dropDuplicates(["event_id"])
    )


def build_gold_category_sales(silver_df: DataFrame, window_duration: str = "1 minute") -> DataFrame:
    """Aggregate event-time sales by category into append-only tumbling windows."""
    return (
        silver_df.groupBy(window(col("event_time"), window_duration), col("category"))
        .agg(
            spark_round(spark_sum(col("total_revenue")), 2).alias("total_revenue"),
            spark_sum(col("quantity")).alias("units_sold"),
            count("event_id").alias("event_count"),
            spark_round(avg(col("total_revenue")), 2).alias("avg_order_revenue"),
        )
    )
