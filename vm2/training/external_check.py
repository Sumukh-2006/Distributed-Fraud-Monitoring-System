"""Trains and tests the same features and models on IBM's public anti-money-laundering data.

Data: HI-Small_Trans.csv from kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml
(synthetic, licence CDLA-Sharing-1.0; not included in this repository).

What had to differ from our own data, and why:
- US dollar payments between different accounts only, so that amounts can be compared.
- Days 1-10 only. After day 10 the file holds little except laundering, which would flatter any model.
- Its laundering unfolds over days, not minutes, so the clock runs 96 times faster for the
  time-window and graph features: "15 minutes" covers one day. The feature code is unchanged.
- It has no device, city or account age, and the rupee limits of rules 1 and 3 do not apply.
- Its payment format column is a strong hint (most laundering is ACH). We have no such column and do not use it.

Usage: python -m training.external_check data/v2/aml/HI-Small_Trans.csv evidence/v2_external
"""
import json
import os
import sys
import time
from datetime import date, datetime, timedelta
from functools import reduce

from pyspark.sql import functions as F

import app.graph as graph_module
from app.features import FEATURE_COLS, RULE_COLS, build_features
from app.graph import GRAPH_COLS, graph_features, snapshot_of, with_graph
from app.profiles import build_profiles
from app.scoring import STACK_COLS, logit, probability
from training.dataset import session
from training.metrics import average_precision, recall_at_precision
from training.train import gbt, linear

SPEEDUP = 96
START = datetime(2022, 9, 1)
FROM_PROFILE = ["log_amount", "amount_ratio", "amount_z", "hour_sin", "hour_cos", "has_profile"]


def load(spark, path):
    names = ["at", "from_bank", "from_account", "to_bank", "to_account", "received", "received_currency", "amount",
             "currency", "format", "label"]
    raw = spark.read.csv(path, header=True).toDF(*names)
    return (
        raw.withColumn("real", F.to_timestamp("at", "yyyy/MM/dd HH:mm"))
        .where("currency = 'US Dollar' AND from_account != to_account AND real < TIMESTAMP '2022-09-11 00:00:00'")
        .select(
            F.sha1(F.concat_ws("|", *names, F.monotonically_increasing_id())).alias("transaction_id"),
            F.xxhash64("from_bank", "from_account").alias("source_account"),
            F.xxhash64("to_bank", "to_account").alias("destination_account"),
            "real", F.col("amount").cast("double").alias("amount"), F.lit("USD").alias("currency"),
            F.lit("unknown").alias("device_id"), F.lit("unknown").alias("location"),
            F.lit(0).alias("account_age_days"), F.col("label").cast("double").alias("label"))
    )


def main(path, out):
    spark = session("fraud-external")
    work = "/tmp/external"
    load(spark, path).write.mode("overwrite").parquet(f"{work}/rows")  # fixes the ids
    rows = spark.read.parquet(f"{work}/rows").repartition(12, "source_account").persist()
    print("rows:", rows.count(), "laundering:", rows.where("label = 1").count(), flush=True)

    real = rows.withColumn("event_timestamp", F.col("real"))
    zero = F.lit(START.isoformat(sep=" ")).cast("timestamp").cast("long")
    fast = rows.withColumn("event_timestamp",
                           (zero + (F.col("real").cast("long") - zero) / SPEEDUP).cast("long").cast("timestamp"))
    profiles = reduce(lambda a, b: a.unionByName(b),
                      [build_profiles(real, date(2022, 9, 1) + timedelta(days=d)) for d in range(10)])
    personal = build_features(real, real.limit(0), profiles).select("transaction_id", *FROM_PROFILE)
    windowed = build_features(fast, fast.limit(0), profiles.limit(0)).drop(*FROM_PROFILE)
    features = windowed.join(personal, "transaction_id").join(
        rows.select("transaction_id", "label", (F.datediff("real", F.lit(START)) + 1).alias("day")), "transaction_id")
    features.write.mode("overwrite").parquet(f"{work}/features")
    print("behaviour features done", flush=True)

    # One snapshot covers a full day of payments here, so a few run at a time.
    graph_module.SMALL_GRAPH = 5_000_000
    snaps = [snapshot_of(START + timedelta(seconds=30)) + timedelta(minutes=m) for m in range(10 * 15 + 1)]
    edges = fast.select("source_account", "destination_account", "event_timestamp", "amount").persist()
    for i in range(0, len(snaps), 15):
        began = time.time()
        part = graph_features(spark, edges, snaps[i:i + 15])
        part.write.mode("append" if i else "overwrite").parquet(f"{work}/graph")
        part.unpersist()
        print(f"graph {i // 15 + 1}: {time.time() - began:.0f} s", flush=True)
    data = with_graph(spark.read.parquet(f"{work}/features"), spark.read.parquet(f"{work}/graph")).persist()

    fit = data.where("day BETWEEN 3 AND 6").where("label = 1 OR pmod(xxhash64(transaction_id), 1000) < 200") \
        .withColumn("weight", F.when(F.col("label") == 1, 1.0).otherwise(5.0)).persist()
    base, graph = gbt(FEATURE_COLS, 5, 50).fit(fit), gbt(GRAPH_COLS, 4, 40).fit(fit)

    def scored(df):
        df = probability(graph, probability(base, df, "ml_score"), "graph_score")
        return df.withColumn("ml_logit", logit("ml_score")).withColumn("graph_logit", logit("graph_score"))

    stack = scored(data.where("day IN (7, 8)")).persist()
    ensemble, two = linear(STACK_COLS).fit(stack), linear([*RULE_COLS, "ml_logit"]).fit(stack)
    test = probability(two, probability(ensemble, scored(data.where("day >= 9")), "ensemble_score"), "rules_ml_score")
    test = test.withColumn("rules_score", sum(F.col(c) for c in RULE_COLS) / 4.0)
    setups = {"Rules only": "rules_score", "Behaviour model only": "ml_score", "Graph only": "graph_score",
              "Rules + model": "rules_ml_score", "Ensemble (all three)": "ensemble_score"}
    pdf = test.select("label", *setups.values()).toPandas()
    base_rate = float(pdf.label.mean())
    table = []
    for name, column in setups.items():
        top = pdf.nlargest(max(1, len(pdf) // 100), column)
        ap = average_precision(pdf.label, pdf[column])
        table.append({"setup": name, "pr_auc": round(ap, 4), "times_better_than_chance": round(ap / base_rate, 1),
                      "recall_at_90_precision": round(recall_at_precision(pdf.label, pdf[column], .9), 4),
                      "laundering_in_top_1_percent": round(float(top.label.sum() / pdf.label.sum()), 3)})
    os.makedirs(out, exist_ok=True)
    result = {"test_payments": len(pdf), "laundering": int(pdf.label.sum()), "chance_pr_auc": round(base_rate, 5),
              "results": table}
    with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(result, f, indent=2)
    print(json.dumps(result, indent=1), flush=True)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
