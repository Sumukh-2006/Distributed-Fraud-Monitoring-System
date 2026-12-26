"""Main PySpark Structured Streaming application for Real-Time Fraud Monitoring.

Runs exclusively on VM2 (Spark Master/Driver).
- Ingests payment events from Apache Kafka (VM1)
- Parses JSON with explicit StringType schema and casts to target types
- Applies 1-minute event-time watermark and deduplication on transaction_id
- Evaluates fraud rules R1–R5 on the executors, over rolling 2-min windows (30s slide) and nearby history
- Writes outputs to Apache Iceberg tables backed by HDFS (VM3) with MERGE INTO idempotency
- Checkpoints state strictly to HDFS
"""

import logging
import sys

from pyspark.sql import SparkSession

from app.ingest import parse, split_valid
from app.rules_distributed import apply_rules_batch
from app.writers import initialize_iceberg_tables, initialize_rejects_table, write_rejects
from config.config import config

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("FraudMonitoringJob")

def build_spark_session() -> SparkSession:
    """Builds and configures the SparkSession with Iceberg catalog and extensions."""
    logger.info("Initializing SparkSession (configured master: '%s')", config.spark_master_url or "from spark-submit")
    builder = SparkSession.builder.appName(config.spark_app_name)
    if config.spark_master_url:
        builder = builder.master(config.spark_master_url)

    builder = (
        builder
        # Iceberg SQL Extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        # Iceberg Hadoop Catalog configuration on HDFS
        .config(
            f"spark.sql.catalog.{config.iceberg_catalog_name}",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            f"spark.sql.catalog.{config.iceberg_catalog_name}.type",
            "hadoop"
        )
        .config(
            f"spark.sql.catalog.{config.iceberg_catalog_name}.warehouse",
            config.iceberg_warehouse
        )
        # Adaptive execution & time zones
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    )
    return builder.getOrCreate()


def process_micro_batch(batch_df, batch_id: int):
    """Applies the rules to one micro-batch. Safe to repeat: every write is an upsert."""
    apply_rules_batch(batch_df.sparkSession, batch_df, batch_id, config.decisions_table, config.alerts_table)


def process_rejects(batch_df, batch_id: int):
    write_rejects(batch_df.sparkSession, batch_df, config.rejects_table)


def main():
    logger.info("=== Starting Fraud Monitoring Streaming Pipeline (Run: %s) ===", config.run_id)
    logger.info("Kafka Bootstrap: %s | Topic: %s", config.kafka_bootstrap_servers, config.kafka_topic)
    logger.info("HDFS Checkpoint: %s", config.checkpoint_location)
    logger.info("Iceberg Tables: %s, %s", config.decisions_table, config.alerts_table)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Initialize Iceberg tables
    initialize_iceberg_tables(spark, config.decisions_table, config.alerts_table)
    initialize_rejects_table(spark, config.rejects_table)

    # 1. Read Kafka streaming source
    logger.info("Subscribing to Kafka topic: %s", config.kafka_topic)
    kafka_raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_topic)
        .option("startingOffsets", config.kafka_starting_offsets)
        .option("maxOffsetsPerTrigger", config.max_offsets_per_trigger)
        .load()
    )

    # 2. Type the payload; broken messages go to their own table and query
    valid, rejected = split_valid(parse(kafka_raw_stream))

    # 3. Apply 1-minute event-time watermark and deduplication on transaction_id
    watermarked_stream = (
        valid
        .withWatermark("event_timestamp", config.watermark_delay)
        .dropDuplicates(["transaction_id", "event_timestamp"])
    )

    # 4. Evaluate rules on the executors and sink to Iceberg
    query = (
        watermarked_stream.writeStream
        .queryName("scoring")
        .foreachBatch(process_micro_batch)
        .option("checkpointLocation", config.checkpoint_location)
        .trigger(processingTime=config.trigger_interval)
        .start()
    )
    (
        rejected.writeStream
        .queryName("rejects")
        .foreachBatch(process_rejects)
        .option("checkpointLocation", config.checkpoint_location + "_rejects")
        .trigger(processingTime="60 seconds")
        .start()
    )

    logger.info("Streaming query started. Awaiting termination...")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received; stopping query.")
        query.stop()
    except Exception as e:
        logger.error("Streaming query failed: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
