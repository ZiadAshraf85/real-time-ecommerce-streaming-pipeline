"""Kafka -> Delta Bronze -> validated Silver -> event-time Gold streaming job."""

import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from transformations import (
    build_gold_category_sales,
    build_invalid_events,
    build_silver_events,
    parse_bronze_events,
)

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())
LOGGER = logging.getLogger("ecommerce-streaming")

DATA_ROOT = os.getenv("DATA_ROOT", "/data")
BRONZE_PATH = f"{DATA_ROOT}/delta/bronze/events"
SILVER_PATH = f"{DATA_ROOT}/delta/silver/events"
GOLD_PATH = f"{DATA_ROOT}/delta/gold/category_sales"
QUARANTINE_PATH = f"{DATA_ROOT}/delta/quarantine/invalid_events"
CHECKPOINT_ROOT = f"{DATA_ROOT}/checkpoints"

BRONZE_SCHEMA = StructType([
    StructField("raw_value", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingested_at", TimestampType(), True),
])


def ensure_delta_table(spark: SparkSession, dataframe, path: str) -> None:
    """Create an empty Delta table before downstream streaming readers start."""
    if not os.path.isdir(os.path.join(path, "_delta_log")):
        dataframe.limit(0).write.format("delta").mode("overwrite").save(path)


def main() -> None:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic = os.getenv("KAFKA_TOPIC", "events")
    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "latest")
    watermark_delay = os.getenv("WATERMARK_DELAY", "2 minutes")
    trigger_interval = os.getenv("TRIGGER_INTERVAL", "10 seconds")

    spark = (
        SparkSession.builder
        .appName("RealTimeEcommerceMedallionPipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    empty_bronze = spark.createDataFrame([], BRONZE_SCHEMA)
    empty_parsed = parse_bronze_events(empty_bronze)
    empty_silver = build_silver_events(empty_parsed)
    empty_gold = build_gold_category_sales(empty_silver)
    empty_quarantine = build_invalid_events(empty_parsed)

    for dataframe, path in (
        (empty_bronze, BRONZE_PATH),
        (empty_silver, SILVER_PATH),
        (empty_gold, GOLD_PATH),
        (empty_quarantine, QUARANTINE_PATH),
    ):
        ensure_delta_table(spark, dataframe, path)

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )

    bronze_stream = kafka_stream.select(
        col("value").cast("string").alias("raw_value"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
    )

    queries = []
    try:
        bronze_query = (
            bronze_stream.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze")
            .trigger(processingTime=trigger_interval)
            .start(BRONZE_PATH)
        )
        queries.append(bronze_query)

        bronze_source = spark.readStream.format("delta").load(BRONZE_PATH)
        parsed_events = parse_bronze_events(bronze_source)

        quarantine_query = (
            build_invalid_events(parsed_events).writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CHECKPOINT_ROOT}/quarantine")
            .trigger(processingTime=trigger_interval)
            .start(QUARANTINE_PATH)
        )
        queries.append(quarantine_query)

        silver_source = parsed_events.withWatermark("event_time", watermark_delay)
        silver_query = (
            build_silver_events(silver_source).writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver")
            .trigger(processingTime=trigger_interval)
            .start(SILVER_PATH)
        )
        queries.append(silver_query)

        gold_source = (
            spark.readStream.format("delta").load(SILVER_PATH)
            .withWatermark("event_time", watermark_delay)
        )
        gold_query = (
            build_gold_category_sales(gold_source).writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{CHECKPOINT_ROOT}/gold")
            .trigger(processingTime=trigger_interval)
            .start(GOLD_PATH)
        )
        queries.append(gold_query)

        LOGGER.info("Streaming queries started: Bronze, Silver, Gold and quarantine")
        LOGGER.info("Kafka source: %s / topic: %s / offsets: %s", bootstrap_servers, topic, starting_offsets)
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
