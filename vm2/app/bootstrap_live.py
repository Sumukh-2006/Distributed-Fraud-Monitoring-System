"""Fills the events table with the payments an account baseline needs.

live:   the 14 days before now, taken from the replay file. Days when the machine was off
        are filled in too. Ids match the replay's, so nothing is counted twice.
as-is:  everything in the file before --until, for experiments with original dates.

These rows are history only. They are never scored or shown as live.

Usage: spark-submit app/bootstrap_live.py --input live.parquet [--until 2026-12-12T18:00:00]
"""
import argparse
import logging
import sys
from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.history import sql_ts
from app.profiles import LOOKBACK_DAYS
from app.tables import EVENT_COLUMNS, create_tables

SPAN_DAYS = 14
log = logging.getLogger("bootstrap")


def shifted(rows: DataFrame, now: datetime) -> DataFrame:
    """The replay file as it would have been sent during the 14 days before `now`."""
    origin = rows.agg(F.min("event_timestamp")).first()[0].replace(hour=0, minute=0, second=0, microsecond=0)
    since = now - timedelta(days=LOOKBACK_DAYS)
    out = None
    for cycle in range((since - origin) // timedelta(days=SPAN_DAYS), (now - origin) // timedelta(days=SPAN_DAYS) + 1):
        part = (
            rows.withColumn("event_timestamp", F.col("event_timestamp") + F.expr(f"INTERVAL {cycle * SPAN_DAYS} DAYS"))
            .withColumn("transaction_id", F.concat(F.lit(f"L{cycle}-"), "transaction_id"))
            .where((F.col("event_timestamp") >= F.lit(since)) & (F.col("event_timestamp") < F.lit(now)))
        )
        out = part if out is None else out.unionByName(part)
    return out


def fill(spark, rows: DataFrame, events_table: str) -> int:
    """Adds the rows that are missing and returns how many there were."""
    typed = rows.withColumn("account_age_days", F.col("account_age_days").cast("int")).select(*EVENT_COLUMNS)
    missing = typed.join(spark.table(events_table).select("transaction_id"), "transaction_id", "left_anti") \
        .select(*EVENT_COLUMNS).persist()
    count = missing.count()
    if count:
        missing.repartitionByRange(4, "event_timestamp").sortWithinPartitions("event_timestamp") \
            .writeTo(events_table).append()
    missing.unpersist()
    return count


def main():
    from app.live_scoring import utcnow
    from app.stream_job import build_spark_session
    from config.config import config

    a = argparse.ArgumentParser()
    a.add_argument("--input", required=True)
    a.add_argument("--until", type=datetime.fromisoformat)
    o = a.parse_args()
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    create_tables(spark, config.v2_tables)
    events = config.v2_tables["events"]
    if not o.until and spark.table(events).where(f"event_timestamp > {sql_ts(utcnow() - timedelta(minutes=10))}") \
            .limit(1).count():
        print("bootstrap: history is current, nothing to add", flush=True)
        return
    rows = spark.read.parquet(o.input)
    rows = rows.where(F.col("event_timestamp") < F.lit(o.until)) if o.until else shifted(rows, utcnow())
    print(f"bootstrap: added {fill(spark, rows, events)} earlier payments", flush=True)
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
