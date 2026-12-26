"""Runs the v1 rule engine on the executors.

Every rule looks at one source account at a time, so accounts can be checked anywhere as
long as all of an account's payments stay together. Accounts are hashed into buckets, one
task per bucket. `app.rules.evaluate_batch` is unchanged and stays the reference: accounts that
could trigger a window rule go through it, and tests compare the shortcut for the rest against it.
"""
import logging
from datetime import datetime, timezone
from typing import NamedTuple

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from app.history import WRITE_SECONDS, load_history, restrict_writes
from app.rules import evaluate_batch
from app.schema import ACCOUNT_RISK_ALERTS_SCHEMA, TRANSACTION_DECISIONS_SCHEMA
from app.writers import write_micro_batch_to_iceberg

logger = logging.getLogger("FraudRules")

EVENT_COLS = ["transaction_id", "source_account", "destination_account", "event_timestamp", "amount", "currency"]

# Decisions and alerts travel in one frame, so the rules run once per batch.
_KIND = StructField("kind", StringType(), False)
_BOTH = {f.name: StructField(f.name, f.dataType, True)
         for f in [*TRANSACTION_DECISIONS_SCHEMA.fields, *ACCOUNT_RISK_ALERTS_SCHEMA.fields]}
_TAGGED = StructType([_KIND, *_BOTH.values()])


class Evaluation(NamedTuple):
    decisions: DataFrame
    alerts: DataFrame
    cached: DataFrame  # unpersist when done


def may_fire(df: pd.DataFrame) -> pd.Series:
    """Accounts that could trigger a window rule (R2, R3 or R4). It may include a few that do not, but misses none."""
    df = df.assign(ts=pd.to_datetime(df.event_timestamp), inr=df.currency.astype(str).str.strip().str.upper() == "INR")
    df = df.sort_values(["source_account", "ts"])
    window = pd.Timedelta(seconds=WRITE_SECONDS)
    burst = df.ts - df.groupby("source_account").ts.shift(4) < window
    repeat = df.ts - df.groupby(["source_account", "destination_account"]).ts.shift(2) < window
    inr = df[df.inr].groupby("source_account").amount.agg(["size", "sum"])
    large = inr.index[(inr["size"] >= 2) & (inr["sum"] > 599_999)]  # a rupee of slack for rounding
    return df.source_account.isin(set(df.source_account[burst | repeat]) | set(large))


def evaluate_quickly(df: pd.DataFrame, at: datetime) -> tuple:
    """Same answer as `evaluate_batch`, which takes about 5 ms per payment. Most accounts cannot trigger
    a window rule, so for them only the single-payment rule R1 is left to check."""
    slow = may_fire(df).reindex(df.index)
    decisions, alerts = evaluate_batch(df[slow], evaluated_at=at)
    quick = df[~slow]
    if quick.empty:
        return decisions, alerts
    currency = quick.currency.astype(str).str.strip().str.upper()
    r1 = (currency == "INR") & (quick.amount.astype(float) >= 50000.0)
    quick = quick.assign(
        event_timestamp=pd.to_datetime(quick.event_timestamp), evaluated_at=at, amount=quick.amount.astype(float),
        currency=currency, r1_triggered=r1, r2_triggered=False, r3_triggered=False, r4_triggered=False,
        r5_risk_score=r1.astype(int), r5_block_triggered=False, decision=r1.map({True: "REVIEW", False: "APPROVE"}),
        related_alert_ids="[]")
    return (pd.concat([decisions, quick], ignore_index=True) if len(decisions) else quick), alerts


def detached(df: DataFrame) -> DataFrame:
    """The same rows, cached, without a link to the tables they came from. Spark rebuilds a cached result whenever
    such a table changes, and writing the decisions changes one. A lost worker's share can still be recomputed."""
    spark, jdf = df.sparkSession, df._jdf
    return DataFrame(spark._jsparkSession.createDataFrame(jdf.toJavaRDD(), jdf.schema()), spark).persist()


def evaluate_distributed(events: DataFrame, buckets: int = None, evaluated_at: datetime = None) -> Evaluation:
    buckets = buckets or int(events.sparkSession.conf.get("spark.sql.shuffle.partitions"))
    at = evaluated_at or datetime.now(timezone.utc).replace(tzinfo=None)
    names = _TAGGED.fieldNames()

    def evaluate(pdf: pd.DataFrame) -> pd.DataFrame:
        decisions, alerts = evaluate_quickly(pdf[EVENT_COLS], at)
        parts = [frame.astype(object).assign(kind=kind)
                 for kind, frame in (("decision", decisions), ("alert", alerts)) if len(frame)]
        out = pd.concat(parts, ignore_index=True).reindex(columns=names)
        return out.astype(object).where(out.notna(), None)

    tagged = detached(
        events.select(*EVENT_COLS)
        .groupBy(F.expr(f"pmod(hash(source_account), {buckets})").alias("bucket"))
        .applyInPandas(evaluate, _TAGGED)
    )
    return Evaluation(
        tagged.where("kind = 'decision'").select(TRANSACTION_DECISIONS_SCHEMA.fieldNames()),
        tagged.where("kind = 'alert'").select(ACCOUNT_RISK_ALERTS_SCHEMA.fieldNames()),
        tagged,
    )


def apply_rules_batch(batch: DataFrame, batch_id: int, decisions_table: str, alerts_table: str) -> None:
    """Evaluate one micro-batch against nearby history and upsert whatever it can change."""
    spark = batch.sparkSession  # see live_scoring.score_batch
    batch = batch.select(*EVENT_COLS).dropDuplicates(["transaction_id"]).persist()
    lo, hi, rows = batch.agg(F.min("event_timestamp"), F.max("event_timestamp"), F.count("*")).first()
    if not rows:
        batch.unpersist()
        return
    stored = load_history(spark, decisions_table, lo, hi).select(*EVENT_COLS)
    # Other accounts cannot be affected by this batch.
    stored = stored.join(F.broadcast(batch.select("source_account").distinct()), "source_account", "left_semi")
    fresh = batch.join(stored.select("transaction_id"), "transaction_id", "left_anti")
    result = evaluate_distributed(stored.select(*EVENT_COLS).unionByName(fresh))
    decisions, alerts = restrict_writes(result.decisions, result.alerts, lo, hi)
    write_micro_batch_to_iceberg(spark, decisions, alerts, batch_id, decisions_table, alerts_table, lo, hi)
    result.cached.unpersist()
    batch.unpersist()
    logger.info("[Batch %d] rules applied to %d new payments", batch_id, rows)
