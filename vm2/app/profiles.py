"""What is normal for each account, fixed once per day.

The profile for a day uses only payments from earlier days, so a payment never influences
its own baseline and a retried batch cannot count anything twice.
"""
from datetime import date, datetime, time, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.history import sql_ts

LOOKBACK_DAYS = 14


def build_profiles(events: DataFrame, day: date) -> DataFrame:
    until = datetime.combine(day, time())
    since = until - timedelta(days=LOOKBACK_DAYS)
    return (
        events.where(f"event_timestamp >= {sql_ts(since)} AND event_timestamp < {sql_ts(until)}")
        .where(~F.col("transaction_id").startswith("SIM-"))  # a demo must not change what is normal
        .groupBy("source_account")
        .agg(
            F.count("*").alias("n"),
            F.avg("amount").alias("mean_amount"),
            F.avg(F.log1p("amount")).alias("mean_log"),
            F.stddev_samp(F.log1p("amount")).alias("std_log"),
            F.array_sort(F.collect_set("device_id")).alias("devices"),
            F.array_sort(F.collect_set("location")).alias("cities"),
        )
        .withColumn("profile_day", F.lit(day).cast("date"))
    )
