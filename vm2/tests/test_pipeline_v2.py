"""The full live path: repeatable, crash-safe, equal to offline scoring, and safe to read at any time."""
import json
import os
import threading
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import functions as F

from app import live_scoring
from app.bootstrap_live import fill, shifted
from app.features import build_features
from app.graph import graph_features, snapshot_col, with_graph
from app.ingest import parse, split_valid
from app.maintenance import run_maintenance
from app.profiles import build_profiles
from app.scoring import Models, score
from app.snapshot import LiveView
from app.tables import DDL, create_tables
from generate_v2 import generate
from replay import _messages

MODELS = Path(__file__).resolve().parents[1] / "models"
COMPARE = ["ml_score", "graph_score", "ensemble_score", "final_decision", "reasons"]


@pytest.fixture(scope="module")
def models(spark):
    return Models.load(str(MODELS / (MODELS / "CURRENT").read_text().strip()))


@pytest.fixture(scope="module")
def pdf():
    return generate(seed=9, start=date(2026, 11, 30), days=3, tps=0.05, accounts=400)


@pytest.fixture(scope="module")
def day3(pdf):
    # The start of a day, so the first batch must also build that day's profiles.
    return pdf[pdf.event_timestamp >= "2026-12-02"].head(600)


def as_kafka(spark, rows):
    data = [(json.dumps(m), datetime(2026, 12, 26), "t", 0, i) for i, m in enumerate(_messages(rows))]
    raw = spark.createDataFrame(data, "value string, timestamp timestamp, topic string, partition int, offset long")
    return split_valid(parse(raw))[0]


def tables(spark, name, pdf, day3):
    names = {k: f"iceberg.default.{name}_{k}" for k in DDL}
    create_tables(spark, names)
    before = spark.createDataFrame(pdf[pdf.event_timestamp < day3.event_timestamp.iloc[0]])
    assert fill(spark, before, names["events"]) == before.count()
    assert fill(spark, before, names["events"]) == 0  # a second start adds nothing
    return names


def stored(spark, names):
    rows = spark.table(names["transaction_scores"]).collect()
    assert len(rows) == len({r.transaction_id for r in rows})
    return {r.transaction_id: tuple(r[c] for c in COMPARE) for r in rows}


def run(spark, names, models, day3, size):
    for i in range(0, len(day3), size):
        live_scoring.score_batch(as_kafka(spark, day3.iloc[i:i + size]), names, models, "ensemble").unpersist()


@pytest.fixture(scope="module")
def clean(spark, models, pdf, day3):
    names = tables(spark, "clean", pdf, day3)
    run(spark, names, models, day3, 200)
    return names, stored(spark, names)


def test_streaming_equals_offline(spark, models, pdf, day3, clean):
    everything = spark.createDataFrame(pdf)
    events = spark.createDataFrame(day3)
    snaps = [r[0] for r in events.select(snapshot_col()).distinct().collect()]
    offline = score(with_graph(
        build_features(events, everything, build_profiles(everything, date(2026, 12, 2))),
        graph_features(spark, everything, snaps)), models, "ensemble")
    offline = {r.transaction_id: tuple(r[c] for c in COMPARE) for r in offline.collect()}
    got = clean[1]
    assert got.keys() == offline.keys() and len(got) == 600
    for tid in got:
        assert got[tid][:3] == pytest.approx(offline[tid][:3], abs=1e-9)
        assert got[tid][3:] == offline[tid][3:]


def test_repeating_a_batch_changes_nothing(spark, models, day3, clean):
    names, before = clean
    live_scoring.score_batch(as_kafka(spark, day3.iloc[:200]), names, models, "ensemble").unpersist()
    assert stored(spark, names) == before
    assert spark.table(names["account_profiles"]).groupBy("source_account", "profile_day").count().where("count > 1").count() == 0


@pytest.mark.parametrize("step", ["ensure_profiles", "ensure_snapshots", "build_features", "score"])
def test_crash_then_retry_gives_the_same_scores(spark, models, pdf, day3, clean, monkeypatch, step):
    names = tables(spark, f"crash_{step}", pdf, day3)
    small = day3.head(200)
    with monkeypatch.context() as m:
        def crash(*_, **__):
            raise RuntimeError("killed here")
        m.setattr(live_scoring, step, crash)
        with pytest.raises(RuntimeError):
            run(spark, names, models, small, 200)
    run(spark, names, models, small, 200)
    got = stored(spark, names)
    assert got == {t: clean[1][t] for t in small.transaction_id}


def test_other_batch_sizes_give_the_same_scores(spark, models, pdf, day3, clean):
    names = tables(spark, "sizes", pdf, day3)
    run(spark, names, models, day3, 130)
    assert stored(spark, names) == clean[1]


def test_payments_written_by_the_stream_are_seen_by_the_next_batch(spark, models, pdf, day3, clean):
    """Spark runs foreachBatch in a cloned session. Reading through another session once served
    a cached table, so live payments were invisible to every feature."""
    names = tables(spark, "sessions", pdf, day3)
    stream = spark.newSession()
    for i in range(0, len(day3), 200):
        batch = as_kafka(stream, day3.iloc[i:i + 200])
        spark.table(names["events"]).count()  # the job's own session has looked at the table before
        live_scoring.score_batch(batch, names, models, "ensemble").unpersist()
    assert stored(spark.newSession(), names) == clean[1]


def test_live_history_matches_what_the_replay_sends(spark, pdf):
    from replay import next_events
    now = datetime(2027, 1, 13, 10, 0, 0)
    full = generate(seed=9, start=date(2026, 11, 30), days=14, tps=0.05, accounts=400)
    rows = shifted(spark.createDataFrame(full), now)
    sent = next_events(full, now - timedelta(seconds=1), now - timedelta(seconds=61))
    ids = {r.transaction_id for r in rows.where(F.col("event_timestamp") >= F.lit(now - timedelta(seconds=60))).collect()}
    assert ids == {e["transaction_id"] for e in sent}
    lo, hi = rows.agg(F.min("event_timestamp"), F.max("event_timestamp")).first()
    assert now - timedelta(days=14) <= lo < now - timedelta(days=13, hours=22) and hi < now


def test_maintenance_keeps_the_data_and_shrinks_the_file_count(spark, clean):
    names, before = clean
    table = names["events"]
    # Files are merged per day, and only from 10 up, so all 12 small ones must belong to the same day.
    day = spark.table(table).agg(F.to_date(F.max("event_timestamp"))).first()[0]
    for _ in range(12):
        spark.table(table).where(F.to_date("event_timestamp") == day).limit(1).coalesce(1).writeTo(table).append()
    files, rows = spark.table(f"{table}.files").count(), spark.table(table).count()
    run_maintenance(spark, names, [], datetime(2026, 12, 3))
    assert spark.table(f"{table}.files").count() < files and spark.table(table).count() == rows
    assert stored(spark, names) == before


def test_a_reader_never_sees_half_a_snapshot(tmp_path):
    view, stop, seen, problems = LiveView(str(tmp_path)), threading.Event(), set(), []
    at = datetime(2026, 12, 26, 12, 0)

    def read():
        while not stop.is_set():
            link = tmp_path / "current"
            if link.exists():
                try:
                    folder = os.path.realpath(link)
                    n = json.loads((Path(folder) / "status.json").read_text())["n"]
                    if len(pd.read_parquet(Path(folder) / "scores.parquet")) != n:
                        problems.append(n)
                    seen.add(n)
                except Exception as e:  # noqa: BLE001
                    problems.append(repr(e))

    reader = threading.Thread(target=read)
    reader.start()
    for i in range(1, 80):
        row = pd.DataFrame({"transaction_id": [f"T{i}"], "event_timestamp": [at + timedelta(seconds=i)], "kafka_ts": [at],
                            "features": [{"a": 1.0}], "reasons": [["x"]]})
        view.add(row, at, 1.0)
        view.publish(view.status(at, n=i))
    stop.set()
    reader.join()
    assert not problems and len(seen) > 3
    assert len([d for d in os.listdir(tmp_path) if d.startswith("v-")]) <= 5


def test_a_finished_batch_leaves_nothing_behind(spark, pdf, day3, monkeypatch):
    """PySpark objects refer to each other in circles. Until Python collects them, each keeps a whole query alive
    inside Spark, with its broadcast tables. So did temporary views. The live driver ran out of memory in 90 batches."""
    import gc
    from concurrent.futures import ThreadPoolExecutor

    from py4j.java_gateway import JavaObject

    from app import stream_job
    from app.writers import initialize_iceberg_tables, initialize_rejects_table, write_rejects

    d, a, r = "iceberg.default.dec_left", "iceberg.default.al_left", "iceberg.default.rej_left"
    initialize_rejects_table(spark, r)
    initialize_iceberg_tables(spark, d, a)
    monkeypatch.setattr(stream_job, "config", replace(stream_job.config, decisions_table=d, alerts_table=a))
    engine = stream_job.Engine.__new__(stream_job.Engine)
    engine.spark, engine.models, engine.view, engine.busy_since = spark, None, None, None
    engine.pool = ThreadPoolExecutor(1)

    def held():
        return sum(isinstance(o, JavaObject) for o in gc.get_objects())

    engine.process(as_kafka(spark, day3.iloc[:20]), 0)
    gc.collect()
    before = held()
    gc.disable()  # what a quiet system looks like: Python sees no reason to collect
    try:
        for i in range(1, 4):
            engine.process(as_kafka(spark, day3.iloc[20 * i:20 * i + 20]), i)
        assert held() - before < 60
    finally:
        gc.enable()
    # A view left behind is copied into every later session, and links each batch's plan to the one before it.
    write_rejects(spark.sql("select 't' topic, 0 partition, 1L offset, timestamp'2026-01-01' kafka_ts, 'r' reason,"
                            " 'v' raw_value"), r)
    assert spark.table(r).count() == 1
    assert [t.name for t in spark.catalog.listTables() if t.isTemporary and t.name.startswith("batch_")] == []
