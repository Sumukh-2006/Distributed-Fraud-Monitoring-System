"""Behaviour features. Training and live scoring both call `build_features`, so they cannot drift apart.

A payment sees itself and strictly earlier seconds, never the future. Payments from the
same account in the same second do not see each other: whether they share a batch is luck,
and luck must not change a score.
"""
import math

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

HISTORY_SECONDS = 900
FEATURE_COLS = [
    "log_amount", "amount_ratio", "amount_z", "is_new_device", "is_new_city", "hour_sin", "hour_cos",
    "cnt_2m", "same_dest_2m", "cnt_15m", "sum_15m", "dests_15m", "account_age_days", "has_profile",
]
# The v1 thresholds applied to what is known on arrival. v1's stored flags can change later; these cannot.
RULE_COLS = ["r1_now", "r2_now", "r3_now", "r4_now"]

_INPUT = ["transaction_id", "source_account", "destination_account", "event_timestamp", "amount", "currency",
          "device_id", "location", "account_age_days"]
MIN_STD = 0.3  # an account that always pays the same amount would otherwise divide by zero


def _flag(condition):
    return F.coalesce(condition, F.lit(False)).cast("int")


def build_features(events: DataFrame, history: DataFrame, profiles: DataFrame) -> DataFrame:
    """Features for `events`. `history` holds other payments up to 900 s back; overlap is fine.

    `profiles` holds one row per account for the day of the events, or several days with
    `profile_day`, in which case each payment uses its own day.
    """
    current = events.select(*_INPUT).withColumn("_now", F.lit(True))
    past = (
        history.select(*_INPUT).withColumn("_now", F.lit(False))
        .join(current.select("transaction_id"), "transaction_id", "left_anti")
    )
    pool = past.select(*_INPUT, "_now").unionByName(current).withColumn("_s", F.col("event_timestamp").cast("long"))

    account = Window.partitionBy("source_account").orderBy("_s")
    pair = Window.partitionBy("source_account", "destination_account").orderBy("_s")
    before_2m, before_15m = account.rangeBetween(-119, -1), account.rangeBetween(-HISTORY_SECONDS, -1)
    inr = F.col("currency") == "INR"
    inr_amount = F.when(inr, F.col("amount")).otherwise(0.0)

    df = (
        pool.withColumn("cnt_2m", F.count("*").over(before_2m) + 1)
        .withColumn("same_dest_2m", F.count("*").over(pair.rangeBetween(-119, -1)) + 1)
        .withColumn("cnt_15m", F.count("*").over(before_15m) + 1)
        .withColumn("sum_15m", F.coalesce(F.sum("amount").over(before_15m), F.lit(0.0)) + F.col("amount"))
        .withColumn("dests_15m", F.size(F.array_union(
            F.collect_set("destination_account").over(before_15m),
            F.array_except(F.array("destination_account"), F.array(F.lit(None).cast("long"))))))
        .withColumn("_inr_cnt", F.coalesce(F.sum(inr.cast("int")).over(before_2m), F.lit(0)) + inr.cast("int"))
        .withColumn("_inr_sum", F.coalesce(F.sum(inr_amount).over(before_2m), F.lit(0.0)) + inr_amount)
        .where("_now")
        .withColumn("profile_day", F.to_date("event_timestamp"))
    )
    df = df.join(profiles, ["source_account", "profile_day"], "left")

    known = F.col("n").isNotNull()
    hour = F.hour("event_timestamp") + F.minute("event_timestamp") / 60
    angle = hour * (2 * math.pi / 24)
    spread = F.greatest(F.coalesce("std_log", F.lit(MIN_STD)), F.lit(MIN_STD))
    return df.select(
        "transaction_id", "source_account", "destination_account", "event_timestamp", "amount",
        F.log1p("amount").alias("log_amount"),
        F.when(known, F.col("amount") / F.greatest("mean_amount", F.lit(1.0))).otherwise(1.0).alias("amount_ratio"),
        F.when(known, (F.log1p("amount") - F.col("mean_log")) / spread).otherwise(0.0).alias("amount_z"),
        _flag(known & ~F.array_contains("devices", F.col("device_id"))).alias("is_new_device"),
        _flag(known & ~F.array_contains("cities", F.col("location"))).alias("is_new_city"),
        F.sin(angle).alias("hour_sin"), F.cos(angle).alias("hour_cos"),
        "cnt_2m", "same_dest_2m", "cnt_15m", F.round("sum_15m", 2).alias("sum_15m"), "dests_15m",
        F.coalesce(F.col("account_age_days").cast("int"), F.lit(0)).alias("account_age_days"),
        known.cast("int").alias("has_profile"),
        _flag(inr & (F.col("amount") >= 50000)).alias("r1_now"),
        _flag(F.col("cnt_2m") >= 5).alias("r2_now"),
        _flag((F.col("_inr_cnt") >= 2) & (F.round("_inr_sum", 2) > 600000)).alias("r3_now"),
        _flag(F.col("same_dest_2m") >= 3).alias("r4_now"),
    )
