"""Tables that v2 adds. All of them are insert-only, so repeating a batch changes nothing."""
from datetime import datetime

from pyspark.sql import DataFrame

from app.history import sql_ts

DDL = {
    "events": ("""
        transaction_id STRING, source_account BIGINT, destination_account BIGINT, event_timestamp TIMESTAMP,
        amount DOUBLE, currency STRING, device_id STRING, location STRING, channel STRING, transaction_type STRING,
        account_age_days INT""", "days(event_timestamp)"),
    "account_profiles": ("""
        source_account BIGINT, profile_day DATE, n BIGINT, mean_amount DOUBLE, mean_log DOUBLE, std_log DOUBLE,
        devices ARRAY<STRING>, cities ARRAY<STRING>""", "profile_day"),
    "graph_features": ("""
        snapshot_ts TIMESTAMP, account BIGINT, in_deg DOUBLE, out_deg DOUBLE, pass_through DOUBLE,
        component_size DOUBLE, in_cycle3 DOUBLE""", "days(snapshot_ts)"),
    "transaction_scores": ("""
        transaction_id STRING, event_timestamp TIMESTAMP, source_account BIGINT, destination_account BIGINT,
        amount DOUBLE, kafka_ts TIMESTAMP, scored_at TIMESTAMP, ml_score DOUBLE, graph_score DOUBLE,
        ensemble_score DOUBLE, final_score DOUBLE, final_decision STRING, reasons ARRAY<STRING>,
        features MAP<STRING, DOUBLE>, model_version STRING, scoring_mode STRING, graph_snapshot TIMESTAMP""",
                           "days(event_timestamp)"),
}
EVENT_COLUMNS = ["transaction_id", "source_account", "destination_account", "event_timestamp", "amount", "currency",
                 "device_id", "location", "channel", "transaction_type", "account_age_days"]


def create_tables(spark, names: dict) -> None:
    """`names` maps each key of DDL to a full table name."""
    for key, (columns, partition) in DDL.items():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {names[key]} ({columns}) USING iceberg PARTITIONED BY ({partition})
            TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
                           'write.metadata.previous-versions-max'='20')
        """)


def insert_new(df: DataFrame, table: str, lo: datetime, hi: datetime) -> None:
    """Adds rows whose transaction_id is not stored yet. [lo, hi] bounds the event times being written.

    The stream is the only writer, so "look, then append" cannot race. The append is one atomic
    commit: after a crash the rows are either all there, and skipped, or all missing. MERGE gives
    the same result but costs the driver over a second of planning per batch.
    """
    stored = df.sparkSession.table(table).where(
        f"event_timestamp >= {sql_ts(lo)} AND event_timestamp <= {sql_ts(hi)}").select("transaction_id")
    df.join(stored, "transaction_id", "left_anti").select(*df.columns).coalesce(1).writeTo(table).append()
