"""The pinned stack works together: Spark, GraphFrames, Iceberg and the Kafka source."""


def test_versions(spark):
    import numpy
    import pandas

    assert spark.version == "3.3.4"
    assert pandas.__version__ == "1.5.3"
    assert numpy.__version__ == "1.23.5"


def test_graphframes_finds_a_directed_cycle(spark):
    from graphframes import GraphFrame

    edges = spark.createDataFrame([("a", "b"), ("b", "c"), ("c", "a"), ("a", "d")], ["src", "dst"])
    vertices = spark.createDataFrame([(x,) for x in "abcd"], ["id"])
    found = GraphFrame(vertices, edges).find("(x)-[]->(y); (y)-[]->(z); (z)-[]->(x)")
    assert {row.x.id for row in found.collect()} == {"a", "b", "c"}


def test_iceberg_merge_updates_and_inserts(spark):
    spark.sql("CREATE OR REPLACE TABLE iceberg.default.env (id STRING, v INT) USING iceberg")
    spark.sql("INSERT INTO iceberg.default.env VALUES ('a', 1)")
    spark.sql("""
        MERGE INTO iceberg.default.env t USING (SELECT * FROM VALUES ('a', 2), ('b', 3) AS s(id, v)) s
        ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """)
    assert {tuple(r) for r in spark.table("iceberg.default.env").collect()} == {("a", 2), ("b", 3)}


def test_kafka_source_is_installed(spark):
    reader = spark.read.format("kafka").option("kafka.bootstrap.servers", "x:1").option("subscribe", "t")
    assert "value" in reader.load().columns
