"""Checks a running system: recomputes stored scores offline, all at once, and compares.

Live scores were made batch by batch from whatever the tables showed at that moment. If a batch
ever missed earlier payments, the recomputed score differs. Run inside the `stream` container:

  cd /work/vm2 && SPARK_MASTER_URL='local[2]' python3 /work/vm3/verifier/verify_parity.py --minutes 30
"""
import argparse
import json
import sys
from datetime import timedelta
from functools import reduce

from pyspark.sql import functions as F

from app.features import build_features
from app.graph import graph_features, snapshot_col, with_graph
from app.history import sql_ts
from app.profiles import build_profiles
from app.scoring import Models, score
from app.stream_job import build_spark_session
from config.config import config

SCORES = ["ml_score", "graph_score", "ensemble_score"]


def main() -> int:
    a = argparse.ArgumentParser()
    a.add_argument("--minutes", type=int, default=30)
    minutes = a.parse_args().minutes
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("OFF")
    names = config.v2_tables
    stored = spark.table(names["transaction_scores"])
    last = stored.agg(F.max("event_timestamp")).first()[0]
    stored = stored.where(f"event_timestamp > {sql_ts(last - timedelta(minutes=minutes))}").persist()
    events = spark.table(names["events"])
    near = events.where(f"event_timestamp > {sql_ts(last - timedelta(minutes=minutes + 20))}").persist()
    batch = near.join(stored.select("transaction_id"), "transaction_id", "left_semi")
    days = [r[0] for r in batch.select(F.to_date("event_timestamp")).distinct().collect()]
    snapshots = [r[0] for r in batch.select(snapshot_col()).distinct().collect()]
    profiles = reduce(lambda x, y: x.unionByName(y), [build_profiles(events, d) for d in days])
    features = with_graph(build_features(batch, near, profiles), graph_features(spark, near, snapshots))
    again = score(features, Models.load(config.model_path), config.scoring_mode)
    both = stored.join(again.select("transaction_id", *[F.col(c).alias(f"{c}_again") for c in SCORES],
                                    F.col("final_decision").alias("decision_again")), "transaction_id", "full")
    off = [(F.abs(F.col(c) - F.col(f"{c}_again")) <= 1e-9) for c in SCORES] + [F.col("final_decision") == F.col("decision_again")]
    same = reduce(lambda x, y: x & y, [F.coalesce(c, F.lit(False)) for c in off])
    checked, different = both.agg(F.count("*"), F.sum((~same).cast("int"))).first()
    flagged = stored.where("final_decision != 'APPROVE'").count()
    print(json.dumps({"checked": checked, "different": different, "flagged": flagged, "minutes": minutes,
                      "until": str(last)}), flush=True)
    return 0 if checked and not different else 1


if __name__ == "__main__":
    sys.exit(main())
