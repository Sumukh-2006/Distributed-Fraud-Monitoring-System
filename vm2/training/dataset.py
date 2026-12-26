"""Builds the training table once: every payment with behaviour, rule and graph features.

Usage: python -m training.dataset data/v2/train.parquet data/v2/features.parquet
"""
import os
import sys
import time
from datetime import datetime, timedelta
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from app.features import build_features
from app.graph import graph_features, snapshot_of, with_graph
from app.profiles import build_profiles


def session(name: str) -> SparkSession:
    spark = (
        SparkSession.builder.master(os.getenv("TRAIN_MASTER", "local[6]")).appName(name)
        .config("spark.driver.memory", os.getenv("TRAIN_MEMORY", "6g"))
        .config("spark.sql.shuffle.partitions", "12").config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false").getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/checkpoints")
    return spark


def build(spark, source: str, out: str):
    raw = spark.read.parquet(source).repartition(12, "source_account").persist()
    first, last = raw.agg(F.min("event_timestamp"), F.max("event_timestamp")).first()
    days = [first.date() + timedelta(days=i) for i in range((last.date() - first.date()).days + 1)]
    profiles = reduce(lambda a, b: a.unionByName(b), [build_profiles(raw, d) for d in days])
    labels = raw.select("transaction_id", "is_fraud", "fraud_pattern")
    rows = build_features(raw, raw.limit(0), profiles).join(labels, "transaction_id").persist()
    print("behaviour features:", rows.count(), flush=True)
    for i, day in enumerate(days):
        began = time.time()
        start = datetime.combine(day, datetime.min.time())
        snaps = [snapshot_of(start) + timedelta(minutes=m) for m in range(1441)]
        graph = graph_features(spark, raw, snaps)
        today = rows.where(F.to_date("event_timestamp") == F.lit(day))
        with_graph(today, graph).withColumn("day", F.lit(i + 1)).coalesce(2) \
            .write.mode("overwrite" if i == 0 else "append").parquet(out)
        graph.unpersist()
        print(f"graph day {i + 1}: {time.time() - began:.1f} s", flush=True)


if __name__ == "__main__":
    build(session("fraud-features"), sys.argv[1], sys.argv[2])
