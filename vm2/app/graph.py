"""Account-graph features with GraphFrames: accounts are vertices, payments are edges.

Snapshots sit at whole minutes of event time and look back 15 minutes. A payment uses the
last snapshot at least 30 s before it, which gives slower Kafka partitions time to catch
up. Because the clock decides, and not the batch number, a crash cannot change a score.

Every vertex id combines snapshot and account, so one GraphFrames run covers many snapshots.
"""
from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.history import sql_ts

LOOKBACK_SECONDS = 900
SNAPSHOT_SECONDS = 60
GRACE_SECONDS = 30
SMALL_GRAPH = 100_000  # links; a live snapshot has a few hundred. Both ways take about 3 s at 180,000
ACCOUNT_COLS = ["in_deg", "out_deg", "pass_through", "component_size", "in_cycle3"]
GRAPH_COLS = [f"{side}_{c}" for side in ("src", "dst") for c in ACCOUNT_COLS]
SCHEMA = ("snapshot_ts timestamp, account long, in_deg double, out_deg double, pass_through double, "
          "component_size double, in_cycle3 double")


def snapshot_of(t: datetime) -> datetime:
    t -= timedelta(seconds=GRACE_SECONDS)
    return t.replace(second=0, microsecond=0)


def snapshot_col(ts="event_timestamp"):
    return F.date_trunc("minute", F.col(ts) - F.expr(f"INTERVAL {GRACE_SECONDS} SECONDS"))


def _cycles(edges: DataFrame) -> DataFrame:
    """Accounts whose money came back through two others, with the first and last payment times."""
    from graphframes import GraphFrame

    e = edges.select(F.col("source_account").alias("src"), F.col("destination_account").alias("dst"), "t")
    v = e.select(F.col("src").alias("id")).union(e.select("dst")).distinct()
    found = (
        GraphFrame(v, e).find("(a)-[x]->(b); (b)-[y]->(c); (c)-[z]->(a)")
        .where(f"x.t < y.t AND y.t < z.t AND z.t - x.t < {LOOKBACK_SECONDS} AND a.id != b.id AND b.id != c.id")
    )
    return found.select(
        F.explode(F.array("a.id", "b.id", "c.id")).alias("account"),
        F.col("x.t").alias("first_t"), F.col("z.t").alias("last_t"))


def _group_sizes_small(spark, links: DataFrame) -> DataFrame:
    """Union-find in memory. Same answer as GraphFrames, without GraphFrames' thousands of small tasks."""
    parent = {}

    def root(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in links.collect():
        parent[root(a)] = root(b)
    size = {}
    for x in parent:
        size[root(x)] = size.get(root(x), 0) + 1
    return spark.createDataFrame([(x, size[root(x)]) for x in parent], "id long, component_size long")


def _group_sizes_large(links: DataFrame) -> DataFrame:
    from graphframes import GraphFrame

    vertices = links.select(F.col("src").alias("id")).union(links.select("dst")).distinct()
    groups = GraphFrame(vertices, links).connectedComponents(algorithm="graphx")
    return groups.join(groups.groupBy("component").agg(F.count("*").alias("component_size")), "component") \
        .select("id", "component_size")


def graph_features(spark, edges: DataFrame, snapshots: list) -> DataFrame:
    """One row per (snapshot_ts, account) seen in the 15 minutes before each snapshot."""
    snapshots = sorted(set(snapshots))
    lo, hi = snapshots[0] - timedelta(seconds=LOOKBACK_SECONDS), snapshots[-1]
    snaps = F.broadcast(spark.createDataFrame([(s,) for s in snapshots], "snapshot_ts timestamp")
                        .withColumn("s", F.col("snapshot_ts").cast("long")))
    edges = (
        edges.select("source_account", "destination_account", "event_timestamp", "amount")
        .where(f"event_timestamp >= {sql_ts(lo)} AND event_timestamp < {sql_ts(hi)}")
        .where("source_account IS NOT NULL AND destination_account IS NOT NULL")
        .withColumn("t", F.col("event_timestamp").cast("long")).persist()
    )
    if edges.rdd.isEmpty():
        edges.unpersist()
        return spark.createDataFrame([], SCHEMA)

    def active(first, last):
        return (F.col(first) >= F.col("s") - LOOKBACK_SECONDS) & (F.col(last) < F.col("s"))

    # An edge is visible to the 15 snapshots after it.
    minute = F.expr(f"explode(sequence(t DIV {SNAPSHOT_SECONDS} + 1, (t + {LOOKBACK_SECONDS}) DIV {SNAPSHOT_SECONDS}))")
    seen = (
        edges.withColumn("m", minute).withColumn("s", F.col("m") * SNAPSHOT_SECONDS)
        .join(snaps, "s").select("snapshot_ts", "s", "source_account", "destination_account", "amount").persist()
    )
    out = seen.groupBy("snapshot_ts", F.col("source_account").alias("account")).agg(
        F.countDistinct("destination_account").alias("out_deg"), F.sum("amount").alias("sent"))
    received = seen.groupBy("snapshot_ts", F.col("destination_account").alias("account")).agg(
        F.countDistinct("source_account").alias("in_deg"), F.sum("amount").alias("got"))
    accounts = out.join(received, ["snapshot_ts", "account"], "full")

    vid = lambda c: F.xxhash64("s", c)  # noqa: E731
    links = seen.select(vid("source_account").alias("src"), vid("destination_account").alias("dst")).distinct()
    small = links.persist().count() <= SMALL_GRAPH
    sizes = _group_sizes_small(spark, links) if small else _group_sizes_large(links)

    cycles = _cycles(edges).join(snaps, active("first_t", "last_t")).select(
        "snapshot_ts", "account", F.lit(1.0).alias("in_cycle3")).distinct()

    result = (
        accounts.withColumn("id", F.xxhash64(F.col("snapshot_ts").cast("long"), "account"))
        .join(sizes.select("id", "component_size"), "id", "left")
        .join(cycles, ["snapshot_ts", "account"], "left")
        .select(
            "snapshot_ts", "account",
            F.coalesce("in_deg", F.lit(0)).cast("double").alias("in_deg"),
            F.coalesce("out_deg", F.lit(0)).cast("double").alias("out_deg"),
            # Rounded: the order of a floating-point sum depends on partitioning.
            F.round(F.coalesce(F.least(F.col("sent") / F.col("got"), F.lit(2.0)), F.lit(0.0)), 6).alias("pass_through"),
            F.coalesce("component_size", F.lit(0)).cast("double").alias("component_size"),
            F.coalesce("in_cycle3", F.lit(0.0)).alias("in_cycle3"),
        )
    )
    rows = result.persist()
    rows.count()
    for frame in (seen, edges, links):
        frame.unpersist()
    return rows


def with_graph(payments: DataFrame, features: DataFrame) -> DataFrame:
    """Adds src_* and dst_* graph features. Accounts not in the snapshot get zeros."""
    out = payments.withColumn("graph_snapshot", snapshot_col())
    for side, account in (("src", "source_account"), ("dst", "destination_account")):
        mine = features.select(F.col("snapshot_ts").alias("graph_snapshot"), F.col("account").alias(account),
                               *[F.col(c).alias(f"{side}_{c}") for c in ACCOUNT_COLS])
        out = out.join(mine, ["graph_snapshot", account], "left")
    return out.fillna(0.0, subset=GRAPH_COLS)
