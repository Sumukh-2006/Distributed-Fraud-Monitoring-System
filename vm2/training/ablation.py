"""Compares five setups on days 13-14, which no training or tuning step has read.

Usage: python -m training.ablation data/v2/features.parquet models/<version> evidence/v2_results
"""
import csv
import json
import os
import sys

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from app.features import RULE_COLS
from app.scoring import Models, add_scores, probability
from training.dataset import session
from training.metrics import average_precision, recall_at_precision

SETUPS = {"Rules only": "rules_score", "Behaviour model only": "ml_score", "Graph only": "graph_score",
          "Rules + model": "rules_ml_score", "Ensemble (all three)": "ensemble_score"}
MODE = {"ml_score": "ml", "graph_score": "graph", "rules_ml_score": "rules_ml", "ensemble_score": "ensemble"}


def interval(y, score, days_of_data, metric, rounds=200):
    """95% range from resampling whole hours, because payments of one ring are not independent."""
    rng, hours = np.random.default_rng(0), np.unique(days_of_data)
    index = {h: np.flatnonzero(days_of_data == h) for h in hours}
    values = []
    for _ in range(rounds):
        pick = np.concatenate([index[h] for h in rng.choice(hours, len(hours))])
        values.append(metric(y[pick], score[pick]))
    return [round(float(v), 3) for v in np.percentile(values, [2.5, 97.5])]


def main(source, model_path, out):
    spark = session("fraud-ablation")
    test = spark.read.parquet(source).where("day >= 13")
    models = Models.load(model_path)
    df = add_scores(test, models)
    df = probability(PipelineModel.load(f"file://{os.path.abspath(model_path)}/rules_ml"), df, "rules_ml_score")
    df = df.withColumn("rules_score", sum(F.col(c) for c in RULE_COLS) / 4.0)
    pdf = df.withColumn("hour", (F.col("event_timestamp").cast("long") / 3600).cast("long")).select(
        "is_fraud", "fraud_pattern", "hour", "r1_now", *SETUPS.values()).toPandas()
    y, hour = pdf.is_fraud.to_numpy().astype(int), pdf.hour.to_numpy()

    table, by_pattern = [], []
    for name, column in SETUPS.items():
        s = pdf[column].to_numpy()
        if column == "rules_score":
            flagged, blocked = s > 0, s >= 0.5
        else:
            cut = models.thresholds[MODE[column]]
            flagged, blocked = (s >= cut["review"]) | (pdf.r1_now == 1).to_numpy(), s >= cut["block"]
        table.append({
            "setup": name, "pr_auc": round(average_precision(y, s), 3),
            "pr_auc_95": interval(y, s, hour, average_precision),
            "recall_at_90_precision": round(recall_at_precision(y, s, 0.9), 3),
            "block_precision": round(float(y[blocked].mean()), 3) if blocked.any() else None,
            "caught": round(float(flagged[y == 1].mean()), 3),
            "alerts_per_1000": round(float(flagged.mean() * 1000), 1),
            "false_alerts_per_1000": round(float((flagged & (y == 0)).mean() * 1000), 1),
        })
        row = {"setup": name}
        for p in sorted(set(pdf.fraud_pattern) - {""}):
            row[p] = round(float(flagged[(pdf.fraud_pattern == p).to_numpy()].mean()), 3)
        by_pattern.append(row)

    os.makedirs(out, exist_ok=True)
    counts = pdf.fraud_pattern[pdf.fraud_pattern != ""].value_counts().to_dict()
    result = {"model_version": models.version, "test_payments": len(pdf), "test_frauds": int(y.sum()),
              "frauds_by_pattern": counts, "overall": table, "caught_by_pattern": by_pattern}
    with open(os.path.join(out, "results.json"), "w") as f:
        json.dump(result, f, indent=2)
    for name, rows in (("overall", table), ("by_pattern", by_pattern)):
        with open(os.path.join(out, f"{name}.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, rows[0].keys())
            w.writeheader()
            w.writerows(rows)
    print("tested on", len(pdf), "payments,", counts)
    for r in [*table, *by_pattern]:
        print(r)


if __name__ == "__main__":
    main(*sys.argv[1:4])
