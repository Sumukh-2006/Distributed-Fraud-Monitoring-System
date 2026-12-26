"""Decisions, floors, reasons and metrics."""
import json

import pytest

from app.features import FEATURE_COLS, RULE_COLS
from app.graph import GRAPH_COLS
from app.scoring import Models, decide, needs_models, reasons
from training.metrics import average_precision, recall_at_precision, threshold_for_precision, threshold_for_rate

ALL = [*FEATURE_COLS, *RULE_COLS, *GRAPH_COLS]


def frame(spark, *rows):
    """Each row overrides quiet defaults."""
    quiet = {c: 0.0 for c in ALL} | {"cnt_2m": 1.0, "same_dest_2m": 1.0, "amount_ratio": 1.0, "final_score": 0.0}
    names = [*quiet, "transaction_id"]
    data = [tuple({**quiet, **r, "transaction_id": str(i)}[n] for n in names) for i, r in enumerate(rows)]
    return spark.createDataFrame(data, ", ".join(f"{n} double" for n in quiet) + ", transaction_id string")


def verdicts(df):
    return [r.final_decision for r in df.orderBy("transaction_id").collect()]


def test_thresholds_and_the_large_payment_floor(spark):
    df = frame(spark, {}, {"final_score": 0.5}, {"final_score": 0.9}, {"r1_now": 1.0}, {"r1_now": 1.0, "final_score": 0.9})
    assert verdicts(decide(df, review=0.4, block=0.8)) == ["APPROVE", "REVIEW", "BLOCK", "REVIEW", "BLOCK"]


def test_every_flag_has_up_to_three_reasons_and_approvals_have_none(spark):
    df = frame(
        spark, {}, {"final_score": 0.9},
        {"final_score": 0.9, "r1_now": 1.0, "r2_now": 1.0, "cnt_2m": 7.0, "is_new_device": 1.0, "is_new_city": 1.0,
         "amount_ratio": 12.0, "src_out_deg": 9.0},
        {"final_score": 0.9, "src_pass_through": 0.95, "src_in_deg": 1.0},
    )
    got = [r.reasons for r in reasons(decide(df, 0.4, 0.8)).orderBy("transaction_id").collect()]
    assert got[0] == []
    assert len(got[1]) == 1
    assert len(got[2]) == 3 and "50,000" in got[2][0] and "7 payments" in got[2][1]
    assert any("95%" in r for r in got[3])


def test_only_model_modes_need_a_model():
    assert not needs_models("rules")
    assert all(needs_models(m) for m in ("ml", "graph", "ensemble"))
    with pytest.raises(ValueError, match="SCORING_MODE"):
        needs_models("magic")


def test_a_missing_model_fails_with_its_path(spark, tmp_path):
    with pytest.raises(FileNotFoundError, match="No trained model"):
        Models.load(str(tmp_path / "no-such-model"))


def test_metadata_must_match_the_features(spark, tmp_path):
    (tmp_path / "meta.json").write_text(json.dumps({"version": "v", "features": ["old"], "graph_features": []}))
    with pytest.raises(ValueError, match="retrain"):
        Models.load(str(tmp_path))


def test_metrics_on_a_worked_example():
    y, s = [1, 0, 1, 0], [0.9, 0.8, 0.7, 0.1]
    assert average_precision(y, s) == pytest.approx((1 / 1 + 2 / 3) / 2)
    assert recall_at_precision(y, s, 0.9) == 0.5
    assert recall_at_precision(y, s, 0.6) == 1.0
    assert threshold_for_precision(y, s, 0.9) == 0.9
    assert threshold_for_rate(s, 0.5) == 0.8


def test_tied_scores_are_counted_together():
    # Four payments share one score: a threshold cannot separate them.
    assert average_precision([1, 0, 0, 0], [1, 1, 1, 1]) == pytest.approx(0.25)
    assert recall_at_precision([1, 0, 0, 0], [1, 1, 1, 1], 0.9) == 0.0
