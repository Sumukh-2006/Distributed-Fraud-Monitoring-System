"""Main PySpark Structured Streaming application for Real-Time Fraud Monitoring.

Runs exclusively on VM2 (Spark Master/Driver).
- Ingests payment events from Apache Kafka (VM1)
- Parses JSON with explicit StringType schema and casts to target types
- Applies 1-minute event-time watermark and deduplication on transaction_id
- Evaluates fraud rules R1–R5 on the executors, over rolling 2-min windows (30s slide) and nearby history
- Writes outputs to Apache Iceberg tables backed by HDFS (VM3) with MERGE INTO idempotency
- Checkpoints state strictly to HDFS
"""

import gc
import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import timedelta

from pyspark.sql import SparkSession

from app.ingest import parse, split_valid
from app.live_scoring import score_batch, utcnow
from app.maintenance import run_maintenance
from app.rules_distributed import apply_rules_batch
from app.scoring import Models, needs_models
from app.snapshot import LiveView
from app.tables import create_tables
from app.writers import initialize_iceberg_tables, initialize_rejects_table, write_rejects
from config.config import config

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("FraudMonitoringJob")
STUCK_SECONDS = 300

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
        # Always read the latest table version: maintenance and the stream use different sessions.
        .config(f"spark.sql.catalog.{config.iceberg_catalog_name}.cache-enabled", "false")
        # Adaptive execution & time zones
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    )
    return builder.getOrCreate()


class Engine:
    """Holds what outlives a batch: models, the dashboard view and the maintenance clock."""

    def __init__(self, spark):
        self.spark, self.mode = spark, config.scoring_mode
        self.models = Models.load(config.model_path) if needs_models(self.mode) else None
        self.view, self.lock = None, threading.Lock()
        self.busy_since, self.last_payment = None, None
        self.late, self.counted = 0, {}
        self.rejected = spark.table(config.rejects_table).count()
        self.last_maintenance = utcnow()
        self.pool = ThreadPoolExecutor(1, thread_name_prefix="rules")
        if self.models:
            create_tables(spark, config.v2_tables)
        if self.models and config.snapshot_dir:
            self.view = LiveView(config.snapshot_dir)
            self.view.seed(spark, config.v2_tables["transaction_scores"], utcnow())
            threading.Thread(target=self._heartbeat, daemon=True).start()

    def process(self, batch_df, batch_id: int):
        """One micro-batch. Safe to repeat: every write is keyed by id."""
        began, self.busy_since = time.time(), time.time()
        batch = batch_df.persist()
        try:
            count = batch.count()
            if not count:
                return
            # The v1 rules and the v2 scores write to different tables, so they run side by side.
            # Both are safe to repeat: if either fails, Spark replays the whole batch.
            rules = self.pool.submit(apply_rules_batch, batch, batch_id,
                                     config.decisions_table, config.alerts_table)
            try:
                if self.models:
                    scored = score_batch(batch, config.v2_tables, self.models, self.mode)
                    finished = utcnow()
                    if self.view:
                        rows = scored.toPandas()
                        self.last_payment = finished
                    scored.unpersist()
            finally:
                wait([rules])  # never leave it running into the next batch
            rules.result()
            seconds = time.time() - began
            if self.view:
                with self.lock:
                    self.view.add(rows, finished, seconds)
                self._publish()
            logger.info("[Batch %d] %d payments in %.1f s", batch_id, count, seconds)
            self._maintain()
        finally:
            batch.unpersist()
            self.busy_since = None
            # PySpark objects refer to each other in circles, and each keeps a finished query alive inside Spark.
            # Python alone would collect them too rarely. (writers.batch_view closes the other such leak.)
            gc.collect()

    def process_rejects(self, batch_df, batch_id: int):
        write_rejects(batch_df, config.rejects_table)
        self.rejected = batch_df.sparkSession.table(config.rejects_table).count()

    def _maintain(self):
        if self.models and utcnow() - self.last_maintenance > timedelta(minutes=config.maintenance_minutes):
            run_maintenance(self.spark, config.v2_tables, [config.decisions_table, config.alerts_table], utcnow())
            self.last_maintenance = utcnow()

    def _publish(self):
        with self.lock:
            self.view.publish(self.view.status(
                utcnow(), mode=self.mode, model_version=self.models.version, executors=self._executors(),
                late_dropped=self._late_dropped(), rejected=self.rejected,
                last_payment=self.last_payment.isoformat() if self.last_payment else None))

    def _executors(self) -> int:
        """Live executors, not counting the driver. 0 means everything runs inside the driver."""
        return self.spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1

    def _late_dropped(self) -> int:
        """A running total. Spark remembers only the last 100 progress reports, so each is counted once, as it comes."""
        for query in self.spark.streams.active:
            for progress in query.recentProgress:
                if progress["timestamp"] > self.counted.get(query.name, ""):
                    self.counted[query.name] = progress["timestamp"]
                    self.late += sum(op.get("numRowsDroppedByWatermark", 0) for op in progress.get("stateOperators", []))
        return self.late

    def _heartbeat(self):
        """Keeps the page fresh when no payments arrive. A stuck batch stops it, so the page turns stale."""
        while True:
            time.sleep(10)
            busy = self.busy_since
            if busy and time.time() - busy > STUCK_SECONDS:
                logger.error("a batch has been stuck for %d s; exiting so the job restarts", STUCK_SECONDS)
                os._exit(1)
            if busy and time.time() - busy > 60:
                continue
            try:
                if any(q.isActive for q in self.spark.streams.active):
                    self._publish()
            except Exception as error:
                logger.warning("heartbeat skipped: %r", error)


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
    engine = Engine(spark)
    logger.info("Scoring mode: %s", engine.mode)

    # 1. Read Kafka streaming source
    logger.info("Subscribing to Kafka topic: %s", config.kafka_topic)
    kafka_raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_topic)
        .option("startingOffsets", config.kafka_starting_offsets)
        .option("maxOffsetsPerTrigger", config.max_offsets_per_trigger)
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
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
        .foreachBatch(engine.process)
        .option("checkpointLocation", config.checkpoint_location)
        .trigger(processingTime=config.trigger_interval)
        .start()
    )
    (
        rejected.writeStream
        .queryName("rejects")
        .foreachBatch(engine.process_rejects)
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
