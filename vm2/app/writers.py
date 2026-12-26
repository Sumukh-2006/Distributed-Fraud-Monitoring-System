"""Iceberg and HDFS write handlers for PySpark Structured Streaming.

Provides idempotent write operations for micro-batches:
1. Table initialization (CREATE TABLE IF NOT EXISTS) for decisions and alerts
2. Idempotent upsert using Spark SQL MERGE INTO
3. Checkpoint management pointing to HDFS
"""

import logging
from contextlib import contextmanager
from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession

from app.history import WRITE_SECONDS, sql_ts


logger = logging.getLogger("FraudDetectionWriter")
# Each commit writes a file that lists every kept version. Without a limit these files fill the disk in days.
FEW_VERSIONS = """('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20')"""


def initialize_iceberg_tables(spark: SparkSession, decisions_table: str, alerts_table: str):
    """Ensures Iceberg tables are created in the catalog with proper schemas."""
    logger.info("Initializing Iceberg tables: %s and %s", decisions_table, alerts_table)

    # Ensure namespace exists (e.g. iceberg.default)
    parts = decisions_table.split(".")
    if len(parts) > 1:
        namespace = ".".join(parts[:-1])
        logger.info("Ensuring Iceberg namespace exists: %s", namespace)
        try:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        except Exception as ns_err:
            logger.info("Namespace creation note: %s", ns_err)

    # DDL for transaction_decisions
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {decisions_table} (
            transaction_id STRING,
            source_account BIGINT,
            destination_account BIGINT,
            event_timestamp TIMESTAMP,
            evaluated_at TIMESTAMP,
            amount DOUBLE,
            currency STRING,
            r1_triggered BOOLEAN,
            r2_triggered BOOLEAN,
            r3_triggered BOOLEAN,
            r4_triggered BOOLEAN,
            r5_risk_score INT,
            r5_block_triggered BOOLEAN,
            decision STRING,
            related_alert_ids STRING
        )
        USING iceberg
        PARTITIONED BY (days(event_timestamp))
    """)

    # DDL for account_risk_alerts
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {alerts_table} (
            alert_id STRING,
            rule_id STRING,
            source_account BIGINT,
            destination_account BIGINT,
            trigger_transaction_id STRING,
            finding_scope STRING,
            window_start TIMESTAMP,
            window_end TIMESTAMP,
            observed_count BIGINT,
            observed_amount_inr DOUBLE,
            count_threshold BIGINT,
            amount_threshold_inr DOUBLE,
            supporting_transaction_ids STRING,
            explanation STRING,
            triggered_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (rule_id)
    """)
    for table in (decisions_table, alerts_table):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES {FEW_VERSIONS}")  # also fixes tables made before this
    logger.info("Iceberg tables verified/initialized successfully.")


def initialize_rejects_table(spark: SparkSession, table: str):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            topic STRING, partition INT, offset BIGINT, kafka_ts TIMESTAMP, reason STRING, raw_value STRING
        ) USING iceberg PARTITIONED BY (days(kafka_ts)) TBLPROPERTIES {FEW_VERSIONS}
    """)


@contextmanager
def batch_view(df: DataFrame, name: str):
    """Names `df` for one statement, then forgets it.

    Spark copies a session, with its views, whenever it caches a query. A view left behind therefore links each
    batch's plan to the one before it, back to the first, and the driver runs out of memory.
    """
    df.createOrReplaceTempView(name)
    try:
        yield
    finally:
        df.sparkSession.catalog.dropTempView(name)


def write_rejects(rejected: DataFrame, table: str):
    """Insert-only by Kafka position, so a retried batch records each broken message once.

    The view exists only in the batch's own session, so the MERGE must run there too.
    """
    if not rejected.limit(1).count():
        return
    with batch_view(rejected, "batch_rejects"):
        rejected.sparkSession.sql(f"""
            MERGE INTO {table} t USING batch_rejects s
            ON t.topic = s.topic AND t.partition = s.partition AND t.offset = s.offset
            WHEN NOT MATCHED THEN INSERT *
        """)


def write_micro_batch_to_iceberg(
    spark: SparkSession,
    decisions_df: DataFrame,
    alerts_df: DataFrame,
    batch_id: int,
    decisions_table: str,
    alerts_table: str,
    lo: datetime,
    hi: datetime,
):
    """Upserts a micro-batch, so retries and restarts never create duplicates.

    [lo, hi] is the event-time range of the new payments. The time bounds in each ON clause
    let Iceberg skip files that cannot match; without them every batch scans the whole table.
    A resent transaction_id therefore updates its row only if it carries the same timestamp.
    """
    reach = timedelta(seconds=WRITE_SECONDS)
    first, last = sql_ts(lo - reach), sql_ts(hi + reach)

    with batch_view(decisions_df, "batch_decisions"):
        spark.sql(f"""
            MERGE INTO {decisions_table} AS target
            USING batch_decisions AS source
            ON target.transaction_id = source.transaction_id
               AND target.event_timestamp >= {first} AND target.event_timestamp <= {last}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

    if not alerts_df.limit(1).count():
        return
    with batch_view(alerts_df, "batch_alerts"):
        spark.sql(f"""
            MERGE INTO {alerts_table} AS target
            USING batch_alerts AS source
            ON target.alert_id = source.alert_id
               AND target.window_start >= {first} AND target.window_start <= {last}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
