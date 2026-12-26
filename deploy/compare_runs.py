"""Exports what one run stored, and compares two runs row by row.

  python compare_runs.py export <run_id> <out.parquet> --expect 5000
  python compare_runs.py compare <clean.parquet> <other.parquet>
"""
import argparse
import json
import sys
import time

SCORES = ["ml_score", "graph_score", "ensemble_score", "final_score"]
EXACT = ["final_decision", "reasons", "model_version", "graph_snapshot", "v1_decision", "v1_rules"]


def export(run_id: str, out: str, expect: int, timeout: int) -> None:
    from pyspark.sql import functions as F

    from app.stream_job import build_spark_session

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("OFF")
    scores, rules = (f"iceberg.default.{t}_{run_id}" for t in ("transaction_scores", "transaction_decisions"))
    until, have = time.time() + timeout, (-1, -1)
    while time.time() < until:
        try:
            for t in (scores, rules):
                spark.sql(f"REFRESH TABLE {t}")
            have = spark.table(scores).count(), spark.table(rules).count()
        except Exception:  # noqa: BLE001 - storage may be the thing that was broken
            pass
        if min(have) >= expect:
            break
        time.sleep(3)
    print(f"stored: {have[0]} scores, {have[1]} rule decisions", flush=True)
    v1 = spark.table(rules).select(
        "transaction_id", F.col("decision").alias("v1_decision"),
        F.concat_ws(",", *[F.col(c).cast("string") for c in (
            "r1_triggered", "r2_triggered", "r3_triggered", "r4_triggered", "r5_risk_score")]).alias("v1_rules"))
    df = spark.table(scores).withColumn("reasons", F.to_json("reasons")).drop("features").join(v1, "transaction_id", "full")
    df.toPandas().to_parquet(out)
    if min(have) < expect:
        sys.exit("timed out before every payment was stored")


def compare(clean: str, other: str) -> dict:
    import pandas as pd

    a, b = pd.read_parquet(clean), pd.read_parquet(other)
    result = {"clean_rows": len(a), "rows": len(b), "duplicates": int(b.transaction_id.duplicated().sum()),
              "missing": len(set(a.transaction_id) - set(b.transaction_id)),
              "extra": len(set(b.transaction_id) - set(a.transaction_id))}
    both = a.drop_duplicates("transaction_id").merge(b.drop_duplicates("transaction_id"), on="transaction_id",
                                                     suffixes=("_a", "_b"))
    for c in SCORES:
        result[c] = int((~((both[f"{c}_a"] - both[f"{c}_b"]).abs() <= 1e-9)).sum())
    for c in EXACT:
        x, y = both[f"{c}_a"], both[f"{c}_b"]
        result[c] = int((~((x == y) | (x.isna() & y.isna()))).sum())
    result["same"] = len(a) > 0 and all(v == 0 for k, v in result.items() if k not in ("clean_rows", "rows"))
    return result


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("action", choices=["export", "compare"])
    a.add_argument("first")
    a.add_argument("second")
    a.add_argument("--expect", type=int, default=5000)
    a.add_argument("--timeout", type=int, default=420)
    o = a.parse_args()
    if o.action == "export":
        export(o.first, o.second, o.expect, o.timeout)
    else:
        found = compare(o.first, o.second)
        print(json.dumps(found))
        sys.exit(0 if found["same"] else 1)
