"""Time one 200-payment batch against growing history: v1 approach and v2 approach.

Usage: python vm2/tests/bench_history.py old 2000 8000 20000
       python vm2/tests/bench_history.py new 2000 20000 200000
"""
import sys
import time

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from app.rules import evaluate_batch
from app.rules_distributed import EVENT_COLS, apply_rules_batch
from app.schema import TRANSACTION_DECISIONS_SCHEMA
from app.writers import initialize_iceberg_tables

START = "2026-10-01 00:00:00"


def payments(spark, first, count):
    """One payment every 5 s, spread over 2,000 accounts."""
    return spark.range(first, first + count).select(
        F.format_string("B%09d", "id").alias("transaction_id"),
        (F.lit(5000000000) + F.expr("pmod(hash(id), 2000)")).alias("source_account"),
        (F.lit(9000000000) + F.expr("pmod(hash(id, 1), 2000)")).alias("destination_account"),
        F.expr(f"TIMESTAMP '{START}' + make_interval(0,0,0,0,0,0,id * 5)").alias("event_timestamp"),
        (F.lit(100.0) + F.expr("pmod(id, 900)")).alias("amount"), F.lit("INR").alias("currency"))


def old_way(spark, batch, table):
    stored = spark.table(table).select(*EVENT_COLS).toPandas()
    merged = pd.concat([stored, batch.toPandas()], ignore_index=True).drop_duplicates("transaction_id")
    decisions, _ = evaluate_batch(merged)
    spark.createDataFrame(decisions, TRANSACTION_DECISIONS_SCHEMA).createOrReplaceTempView("old_batch")
    spark.sql(f"MERGE INTO {table} t USING old_batch s ON t.transaction_id = s.transaction_id "
              "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def main(which, sizes):
    spark = (
        SparkSession.builder.master("local[2]").config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "hadoop")
        .config("spark.sql.catalog.iceberg.warehouse", f"/tmp/bench_{which}").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for size in [500, *sizes]:  # the first size only warms the JVM up
        table = f"iceberg.default.h{size}"
        initialize_iceberg_tables(spark, table, table + "_a")
        false = [F.lit(False).alias(f"r{i}_triggered") for i in range(1, 5)]
        payments(spark, 0, size).select(
            *EVENT_COLS[:4], F.lit(None).cast("timestamp").alias("evaluated_at"), "amount", "currency", *false,
            F.lit(0).alias("r5_risk_score"), F.lit(False).alias("r5_block_triggered"),
            F.lit("APPROVE").alias("decision"), F.lit("[]").alias("related_alert_ids"),
        ).sortWithinPartitions("event_timestamp").writeTo(table).append()
        times = []
        for n in range(3 if which == "new" else 1):
            batch = payments(spark, size + n * 200, 200).cache()
            batch.count()
            began = time.time()
            if which == "new":
                apply_rules_batch(spark, batch, n, table, table + "_a")
            else:
                old_way(spark, batch, table)
            times.append(time.time() - began)
        if size != 500:
            print(f"RESULT,{which},{size},{sorted(times)[len(times) // 2]:.2f}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1], [int(s) for s in sys.argv[2:]])
