"""Kafka message to typed row, with broken messages set aside instead of failing the job."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.schema import KAFKA_TRANSACTION_SCHEMA

# The watermark trails the newest payment by 1 minute. A clock running further ahead than that would
# make everyone else's payments look late, and they would be dropped.
MAX_FUTURE = "30 seconds"


def parse(raw: DataFrame) -> DataFrame:
    """Kafka rows (value, timestamp, topic, partition, offset) to typed payments."""
    return (
        raw.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("timestamp").alias("kafka_ts"),
            "topic", "partition", "offset",
        )
        .withColumn("data", F.from_json("raw_value", KAFKA_TRANSACTION_SCHEMA))
        .select("raw_value", "kafka_ts", "topic", "partition", "offset", "data.*")
        .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        .withColumn("source_account", F.col("source_account").cast("long"))
        .withColumn("destination_account", F.col("destination_account").cast("long"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("account_age_days", F.col("account_age_days").cast("int"))
        .withColumn("currency", F.upper(F.trim(F.coalesce("currency", F.lit("")))))
    )


def reject_reason():
    amount, ts = F.col("amount"), F.col("event_timestamp")
    return (
        F.when(F.coalesce(F.col("transaction_id"), F.lit("")) == "", "missing transaction_id")
        .when(amount.isNull() | F.isnan(amount) | (amount < 0) | (amount == float("inf")), "bad amount")
        .when(ts.isNull(), "bad event_timestamp")
        .when(F.col("source_account").isNull(), "bad source_account")
        .when(ts > F.col("kafka_ts") + F.expr(f"INTERVAL {MAX_FUTURE}"), "event_timestamp in the future")
    )


def split_valid(parsed: DataFrame):
    """(valid payments, rejected messages with a reason)."""
    marked = parsed.withColumn("reason", reject_reason())
    valid = marked.where("reason IS NULL").drop("reason", "raw_value")
    rejected = marked.where("reason IS NOT NULL").select(
        "topic", "partition", "offset", "kafka_ts", "reason", F.substring("raw_value", 1, 2000).alias("raw_value")
    )
    return valid, rejected
