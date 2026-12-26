"""Scores one micro-batch on arrival: store, look back, compute features, decide, store once.

Every step can be repeated. Spark replays an unfinished batch with the same Kafka offsets,
rows are inserted by id, and profiles and graph snapshots are fixed once written, so a
crash at any point leads to the same scores.
"""
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.features import FEATURE_COLS, HISTORY_SECONDS, RULE_COLS, build_features
from app.graph import GRAPH_COLS, graph_features, snapshot_col, with_graph
from app.history import load_history, sql_ts
from app.profiles import build_profiles
from app.scoring import Models, score
from app.tables import EVENT_COLUMNS, insert_new

SAVED_FEATURES = [*FEATURE_COLS, *RULE_COLS, *GRAPH_COLS]


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def ensure_profiles(spark, events_table: str, profiles_table: str, days: list) -> None:
    for day in days:
        if not spark.table(profiles_table).where(f"profile_day = DATE '{day}'").limit(1).count():
            columns = spark.table(profiles_table).columns
            build_profiles(spark.table(events_table), day).select(*columns).coalesce(1).writeTo(profiles_table).append()


def ensure_snapshots(spark, events_table: str, graph_table: str, snapshots: list) -> None:
    within = f"snapshot_ts >= {sql_ts(min(snapshots))} AND snapshot_ts <= {sql_ts(max(snapshots))}"
    done = {r[0] for r in spark.table(graph_table).where(within).select("snapshot_ts").distinct().collect()}
    missing = [s for s in snapshots if s not in done]
    if missing:
        rows = graph_features(spark, spark.table(events_table), missing)
        rows.coalesce(1).writeTo(graph_table).append()
        rows.unpersist()


def score_batch(batch: DataFrame, names: dict, models: Models, mode: str) -> DataFrame:
    """Returns the stored scores of this batch, cached. The caller unpersists.

    Everything uses the batch's own session. Spark clones the job's session for a stream, and
    a table read through one session can miss what another has just written.
    """
    spark = batch.sparkSession
    batch = batch.dropDuplicates(["transaction_id"]).persist()
    lo, hi = batch.agg(F.min("event_timestamp"), F.max("event_timestamp")).first()
    insert_new(batch.select(*EVENT_COLUMNS), names["events"], lo, hi)

    days = [r[0] for r in batch.select(F.to_date("event_timestamp")).distinct().collect()]
    snapshots = [r[0] for r in batch.select(snapshot_col()).distinct().collect()]
    ensure_profiles(spark, names["events"], names["account_profiles"], days)
    ensure_snapshots(spark, names["events"], names["graph_features"], snapshots)

    accounts = F.broadcast(batch.select("source_account").distinct())
    history = load_history(spark, names["events"], lo, hi, HISTORY_SECONDS).join(accounts, "source_account", "left_semi")
    in_days = ", ".join(f"DATE '{d}'" for d in days)
    profiles = spark.table(names["account_profiles"]).where(f"profile_day IN ({in_days})") \
        .join(accounts, "source_account", "left_semi")
    graph = spark.table(names["graph_features"]).where(
        f"snapshot_ts >= {sql_ts(min(snapshots))} AND snapshot_ts <= {sql_ts(max(snapshots))}")

    scored = score(with_graph(build_features(batch, history, profiles), graph), models, mode).persist()
    scored.count()
    pairs = [x for c in SAVED_FEATURES for x in (F.lit(c), F.col(c).cast("double"))]
    out = (
        scored.join(batch.select("transaction_id", "kafka_ts"), "transaction_id")
        .withColumn("scored_at", F.lit(utcnow())).withColumn("features", F.create_map(*pairs))
        .withColumn("scoring_mode", F.lit(mode))
        .select(*spark.table(names["transaction_scores"]).columns).persist()
    )
    insert_new(out, names["transaction_scores"], lo, hi)
    scored.unpersist()
    batch.unpersist()
    return out
