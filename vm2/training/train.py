"""Trains the behaviour model, the graph model and the ensemble, and saves one versioned folder.

Days 1-3 only build account baselines. Days 4-10 train the two models, day 11 trains the
ensemble on scores for payments the models never saw, day 12 sets the cut-offs and picks
the behaviour model. Days 13-14 are not read here.

Round trips are removed from everything used here, to test later on a pattern no model has seen.

Usage: python -m training.train data/v2/features.parquet models
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F

from app.features import FEATURE_COLS, RULE_COLS
from app.graph import GRAPH_COLS
from app.scoring import STACK_COLS, add_scores, logit, Models, probability
from training.dataset import session
from training.metrics import (average_precision, recall_at_precision, threshold_for_precision,
                              threshold_for_rate)

NORMAL_SAMPLE = 0.2
FLAG_RATE = 0.015
BLOCK_PRECISION = 0.90


def assemble(cols):
    return VectorAssembler(inputCols=cols, outputCol="features")


def gbt(cols, depth, trees):
    return Pipeline(stages=[assemble(cols), GBTClassifier(maxIter=trees, maxDepth=depth, seed=42, weightCol="weight",
                                                          minInstancesPerNode=20, subsamplingRate=0.8)])


def linear(cols, weight=None):
    lr = LogisticRegression(maxIter=100, regParam=0.001)
    return Pipeline(stages=[assemble(cols), lr.setWeightCol(weight) if weight else lr])


def main(source: str, out: str):
    spark = session("fraud-train")
    rows = spark.read.parquet(source).where("fraud_pattern != 'round_trip' AND day <= 12") \
        .withColumn("label", F.col("is_fraud").cast("double"))
    fit = (
        rows.where("day BETWEEN 4 AND 10")
        .where(F.col("is_fraud") | (F.expr("pmod(xxhash64(transaction_id), 1000)") < NORMAL_SAMPLE * 1000))
        .withColumn("weight", F.when(F.col("is_fraud"), 1.0).otherwise(1 / NORMAL_SAMPLE)).persist()
    )
    stack, tune = rows.where("day = 11").persist(), rows.where("day = 12").persist()
    print("rows:", fit.count(), stack.count(), tune.count(), flush=True)

    def ap(model, cols_name):
        pdf = probability(model, tune, "p").select("label", "p").toPandas()
        return round(average_precision(pdf.label, pdf.p), 4)

    candidates = {}
    for name, pipeline in {"logistic_regression": linear(FEATURE_COLS, "weight"),
                           "gradient_boosted_trees": gbt(FEATURE_COLS, 5, 50)}.items():
        began = time.time()
        model = pipeline.fit(fit)
        candidates[name] = (ap(model, name), model)
        print(f"{name}: PR-AUC {candidates[name][0]} on day 12 ({time.time() - began:.0f} s)", flush=True)
    chosen = max(candidates, key=lambda n: candidates[n][0])
    base = candidates[chosen][1]
    graph = gbt(GRAPH_COLS, 4, 40).fit(fit)
    print("graph model: PR-AUC", ap(graph, "graph"), flush=True)

    def with_logits(df):
        df = probability(graph, probability(base, df, "ml_score"), "graph_score")
        return df.withColumn("ml_logit", logit("ml_score")).withColumn("graph_logit", logit("graph_score"))

    stacked = with_logits(stack).persist()
    stacker = linear(STACK_COLS).fit(stacked)
    two = linear([*RULE_COLS, "ml_logit"]).fit(stacked)

    models = Models("", base, graph, stacker, {})
    scored = probability(two, add_scores(tune, models), "rules_ml_score").select(
        "label", "ml_score", "graph_score", "ensemble_score", "rules_ml_score").toPandas()
    thresholds, tuned = {}, {}
    for mode, column in {"ml": "ml_score", "graph": "graph_score", "ensemble": "ensemble_score",
                         "rules_ml": "rules_ml_score"}.items():
        block = threshold_for_precision(scored.label, scored[column], BLOCK_PRECISION)
        thresholds[mode] = {"review": min(threshold_for_rate(scored[column], FLAG_RATE), block), "block": block}
        tuned[mode] = {"pr_auc": round(average_precision(scored.label, scored[column]), 4),
                       "recall_at_90_precision": round(recall_at_precision(scored.label, scored[column], 0.9), 4)}

    version = f"{datetime.now(timezone.utc):%Y%m%d}-{os.getenv('GIT_SHA', 'dev')[:7]}"
    path = os.path.join(out, version)
    for name, model in {"base": base, "graph": graph, "stacker": stacker, "rules_ml": two}.items():
        model.write().overwrite().save(f"file://{os.path.abspath(path)}/{name}")
    weights = dict(zip(STACK_COLS, [round(float(c), 3) for c in stacker.stages[-1].coefficients]))
    meta = {"version": version, "features": FEATURE_COLS, "graph_features": GRAPH_COLS, "behaviour_model": chosen,
            "day12_pr_auc": {n: c[0] for n, c in candidates.items()}, "day12": tuned, "thresholds": thresholds,
            "ensemble_weights": weights}
    with open(os.path.join(path, "meta.json"), "w") as f:
        json.dump(meta, f, indent=2)
    print(json.dumps({k: meta[k] for k in ("version", "behaviour_model", "day12", "thresholds", "ensemble_weights")},
                     indent=1), flush=True)
    if chosen == "gradient_boosted_trees":
        ranked = sorted(zip(FEATURE_COLS, base.stages[-1].featureImportances.toArray()), key=lambda x: -x[1])
        print("behaviour importances:", [(n, round(float(v), 3)) for n, v in ranked[:8]])
    ranked = sorted(zip(GRAPH_COLS, graph.stages[-1].featureImportances.toArray()), key=lambda x: -x[1])
    print("graph importances:", [(n, round(float(v), 3)) for n, v in ranked[:8]])


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
