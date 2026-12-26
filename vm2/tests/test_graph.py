"""Shapes in the account graph are found, at fixed times, whatever the batching."""
import time
from datetime import datetime, timedelta

from app.graph import GRAPH_COLS, LOOKBACK_SECONDS, graph_features, snapshot_of, with_graph

S = datetime(2026, 12, 3, 12, 15, 0)
EDGE = "source_account long, destination_account long, event_timestamp timestamp, amount double"


def at(seconds):
    return S + timedelta(seconds=seconds)


def ring():
    """Victim 1 pays mules 11 to 15, who forward 95% to collector 99."""
    out = [(1, 10 + i, at(-600 + 40 * i), 1000.0 * i) for i in range(1, 6)]
    return out + [(10 + i, 99, at(-400 + 40 * i), 950.0 * i) for i in range(1, 6)]


def run(spark, edges, snapshots=(S,)):
    rows = graph_features(spark, spark.createDataFrame(edges, EDGE), list(snapshots)).collect()
    return {(r.snapshot_ts, r.account): r for r in rows}


def test_ring_features(spark):
    f = run(spark, ring() + [(500, 501, at(-50), 10.0)])
    assert f[S, 1].out_deg == 5 and f[S, 1].in_deg == 0
    assert f[S, 99].in_deg == 5
    for mule in range(11, 16):
        assert 0.90 <= f[S, mule].pass_through <= 0.98
        assert f[S, mule].component_size == 7
    assert f[S, 500].component_size == 2


def test_cycle_needs_the_right_time_order(spark):
    loop = [(1, 2, at(-300), 100.0), (2, 3, at(-200), 98.0), (3, 1, at(-100), 96.0)]
    assert all(run(spark, loop)[S, a].in_cycle3 == 1 for a in (1, 2, 3))
    backwards = [(a, b, at(t), x) for (a, b, _, x), t in zip(loop, (-100, -200, -300))]
    # 3->1, 2->3, 1->2 in time: no account's money comes back to it
    assert all(run(spark, backwards)[S, a].in_cycle3 == 0 for a in (1, 2, 3))


def test_window_edges_are_exact(spark):
    f = run(spark, [(1, 2, at(-LOOKBACK_SECONDS), 1.0), (3, 4, at(-LOOKBACK_SECONDS - 1), 1.0), (5, 6, at(0), 1.0)])
    assert {a for _, a in f} == {1, 2}


def test_many_snapshots_at_once_equal_one_at_a_time(spark):
    snaps = [at(-420), at(-240), S, at(600)]
    together = run(spark, ring(), snaps)
    alone = {}
    for s in snaps:
        alone.update(run(spark, ring(), [s]))
    assert together == alone and len({k[0] for k in together}) == 4


def test_no_edges_gives_zeros_not_nulls(spark):
    empty = graph_features(spark, spark.createDataFrame([], EDGE), [S])
    tx = spark.createDataFrame([("t", 1, 2, at(45))], "transaction_id string, source_account long, "
                               "destination_account long, event_timestamp timestamp")
    r = with_graph(tx, empty).first()
    assert [r[c] for c in GRAPH_COLS] == [0.0] * len(GRAPH_COLS)


def test_payment_uses_the_snapshot_before_it(spark):
    assert snapshot_of(datetime(2026, 12, 3, 12, 1, 29)) == datetime(2026, 12, 3, 12, 0)
    assert snapshot_of(datetime(2026, 12, 3, 12, 1, 30)) == datetime(2026, 12, 3, 12, 1)
    f = graph_features(spark, spark.createDataFrame(ring(), EDGE), [S])
    tx = spark.createDataFrame([("t", 1, 99, at(30)), ("u", 1, 99, at(90))], "transaction_id string, "
                               "source_account long, destination_account long, event_timestamp timestamp")
    got = {r.transaction_id: r for r in with_graph(tx, f).collect()}
    assert got["t"].src_out_deg == 5 and got["t"].dst_in_deg == 5
    assert got["u"].src_out_deg == 0


def test_both_ways_of_measuring_groups_agree(spark, monkeypatch):
    edges = [(i * 7 % 101, 200 + i * 13 % 89, at(-i * 5), 10.0 + i) for i in range(1, 170)] + ring()
    snaps = [at(-300), S]
    small = run(spark, edges, snaps)
    monkeypatch.setattr("app.graph.SMALL_GRAPH", 0)
    assert run(spark, edges, snaps) == small and len(small) > 100


def test_live_size_snapshot_is_fast(spark):
    edges = [(i % 317, 1000 + i % 211, at(-i), 10.0) for i in range(1, 451)]
    run(spark, edges)
    began = time.time()
    run(spark, edges)
    took = time.time() - began
    print(f"snapshot took {took:.2f} s")
    assert took < 4
