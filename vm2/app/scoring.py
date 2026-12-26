"""Turns features into one decision with reasons.

Two models score independently: behaviour (`ml_score`) and account graph (`graph_score`).
A logistic regression then weighs those two and the four rule flags into `final_score`.
A payment of 50,000 INR or more is always at least reviewed, whatever the models say.
"""
import json
import os
from dataclasses import dataclass

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from app.features import FEATURE_COLS, RULE_COLS
from app.graph import GRAPH_COLS

MODES = ("rules", "ml", "graph", "ensemble")
STACK_COLS = [*RULE_COLS, "ml_logit", "graph_logit"]


def needs_models(mode: str) -> bool:
    if mode not in MODES:
        raise ValueError(f"SCORING_MODE must be one of {', '.join(MODES)}, got '{mode}'")
    return mode != "rules"


@dataclass
class Models:
    version: str
    base: PipelineModel
    graph: PipelineModel
    stacker: PipelineModel
    thresholds: dict  # mode -> {"review": x, "block": y}

    @staticmethod
    def load(path: str) -> "Models":
        """Loads a trained version from HDFS or disk. Fails at start-up, not in the middle of a batch."""
        root = path if "://" in path else f"file://{os.path.abspath(path)}"
        spark = SparkSession.builder.getOrCreate()
        try:
            text = spark.read.text(f"{root}/meta.json", wholetext=True).first()[0]
        except AnalysisException:
            raise FileNotFoundError(f"No trained model at {path}. Train one with: python -m training.train") from None
        meta = json.loads(text)
        if meta["features"] != FEATURE_COLS or meta["graph_features"] != GRAPH_COLS:
            raise ValueError(f"The model at {path} was trained on different features; retrain it")
        part = {n: PipelineModel.load(f"{root}/{n}") for n in ("base", "graph", "stacker")}
        return Models(version=meta["version"], thresholds=meta["thresholds"], **part)


def probability(model: PipelineModel, df: DataFrame, name: str) -> DataFrame:
    """Adds the model's fraud probability as `name` and drops its working columns."""
    keep = df.columns
    return model.transform(df).select(*keep, vector_to_array("probability")[1].alias(name))


def logit(column: str):
    p = F.least(F.greatest(F.col(column), F.lit(1e-6)), F.lit(1 - 1e-6))
    return F.log(p / (1 - p))


def add_scores(df: DataFrame, models: Models) -> DataFrame:
    df = probability(models.graph, probability(models.base, df, "ml_score"), "graph_score")
    df = df.withColumn("ml_logit", logit("ml_score")).withColumn("graph_logit", logit("graph_score"))
    return probability(models.stacker, df, "ensemble_score")


def decide(df: DataFrame, review: float, block: float) -> DataFrame:
    s = F.col("final_score")
    return df.withColumn(
        "final_decision",
        F.when(s >= block, "BLOCK").when((s >= review) | (F.col("r1_now") == 1), "REVIEW").otherwise("APPROVE"),
    )


def _n(column):
    return F.format_string("%.0f", F.col(column).cast("double"))


def _reason_list():
    """(condition, sentence), strongest first."""
    c = F.col
    group = F.greatest("src_component_size", "dst_component_size")
    return [
        (c("r1_now") == 1, F.lit("Single payment of ₹50,000 or more.")),
        (c("r3_now") == 1, F.lit("More than ₹6,00,000 sent within 2 minutes.")),
        (c("r2_now") == 1, F.concat(_n("cnt_2m"), F.lit(" payments from this account within 2 minutes."))),
        (c("r4_now") == 1, F.concat(_n("same_dest_2m"), F.lit(" payments to the same account within 2 minutes."))),
        ((c("src_in_cycle3") == 1) | (c("dst_in_cycle3") == 1),
         F.lit("Money is moving in a circle between three accounts.")),
        ((c("src_in_deg") >= 1) & c("src_pass_through").between(0.8, 1.05),
         F.concat(F.lit("The sender has already passed on "), F.format_string("%.0f", c("src_pass_through") * 100),
                  F.lit("% of the money it just received."))),
        (c("src_out_deg") >= 4,
         F.concat(F.lit("The sender paid "), _n("src_out_deg"), F.lit(" different accounts in 15 minutes."))),
        (c("is_new_device") == 1, F.lit("Sent from a device this account has not used before.")),
        (c("is_new_city") == 1, F.lit("Sent from a city this account has not used before.")),
        (c("amount_ratio") >= 3,
         F.concat(F.format_string("%.0f", c("amount_ratio").cast("double")), F.lit(" times this account's usual amount."))),
        (group >= 6, F.concat(F.lit("Linked to a group of "), F.format_string("%.0f", group),
                              F.lit(" accounts moving money together."))),
    ]


def reasons(df: DataFrame) -> DataFrame:
    """Plain-English reasons for every review and block, at most three."""
    found = F.array(*[F.when(cond, text) for cond, text in _reason_list()])
    found = F.slice(F.filter(found, lambda x: x.isNotNull()), 1, 3)
    fallback = F.array(F.lit("Several small signals together look unusual for this account."))
    empty = F.array().cast("array<string>")
    return df.withColumn(
        "reasons",
        F.when(F.col("final_decision") == "APPROVE", empty).when(F.size(found) == 0, fallback).otherwise(found))


SCORE_COLUMN = {"ml": "ml_score", "graph": "graph_score", "ensemble": "ensemble_score"}


def score(df: DataFrame, models: Models, mode: str) -> DataFrame:
    """Features in, decisions out. `mode` picks which score decides; all scores are kept."""
    if not needs_models(mode):
        raise ValueError("rules mode is handled by app.rules_distributed")
    cut = models.thresholds[mode]
    df = add_scores(df, models).withColumn("final_score", F.col(SCORE_COLUMN[mode]))
    return reasons(decide(df, cut["review"], cut["block"])).withColumn("model_version", F.lit(models.version))
