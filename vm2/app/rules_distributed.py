"""Runs the v1 rule engine on the executors.

Every rule looks at one source account at a time, so accounts can be checked anywhere as
long as all of an account's payments stay together. Accounts are hashed into buckets, one
task per bucket. `app.rules.evaluate_batch` is unchanged and stays the reference.
"""
import logging
from datetime import datetime, timezone
from typing import NamedTuple

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from app.history import load_history, restrict_writes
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


def evaluate_distributed(events: DataFrame, buckets: int = None, evaluated_at: datetime = None) -> Evaluation:
    buckets = buckets or int(events.sparkSession.conf.get("spark.sql.shuffle.partitions"))
    at = evaluated_at or datetime.now(timezone.utc).replace(tzinfo=None)
    names = _TAGGED.fieldNames()

    def evaluate(pdf: pd.DataFrame) -> pd.DataFrame:
        decisions, alerts = evaluate_batch(pdf[EVENT_COLS], evaluated_at=at)
        parts = [frame.astype(object).assign(kind=kind)
                 for kind, frame in (("decision", decisions), ("alert", alerts)) if len(frame)]
        out = pd.concat(parts, ignore_index=True).reindex(columns=names)
        return out.astype(object).where(out.notna(), None)

    tagged = (
        events.select(*EVENT_COLS)
        .groupBy(F.expr(f"pmod(hash(source_account), {buckets})").alias("bucket"))
        .applyInPandas(evaluate, _TAGGED)
        .persist()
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
