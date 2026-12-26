"""The dataset is reproducible, realistic enough to be hard, and not solvable by the rules."""
import hashlib
from datetime import date

import pandas as pd
import pytest

from app.rules import evaluate_batch
from generate_v2 import PATTERNS, V1_COLUMNS, generate

START = date(2026, 11, 30)


@pytest.fixture(scope="module")
def full():
    return generate(seed=42, start=START)


def digest(df):
    return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()


def test_same_seed_same_file_other_seed_other_file():
    small = dict(start=START, days=2, accounts=2000)
    assert digest(generate(seed=1, **small)) == digest(generate(seed=1, **small))
    assert digest(generate(seed=1, **small)) != digest(generate(seed=2, **small))


def test_shape(full):
    assert list(full.columns) == [*V1_COLUMNS, "is_fraud", "fraud_pattern"]
    assert len(full) >= 300_000
    assert full.transaction_id.is_unique
    assert full.event_timestamp.is_monotonic_increasing
    assert full.event_timestamp.min().date() == START and full.event_timestamp.dt.date.nunique() == 14
    assert (full.amount > 0).all() and (full.source_account != full.destination_account).all()


def test_fraud_rate_and_patterns(full):
    truth = full.fraud_pattern != ""
    assert 0.008 <= truth.mean() <= 0.012
    assert set(full.fraud_pattern) - {""} == set(PATTERNS)
    test_days = full[full.event_timestamp >= pd.Timestamp(START) + pd.Timedelta(days=12)]
    counts = test_days.fraud_pattern.value_counts()
    assert all(counts[p] >= 30 for p in PATTERNS)


def test_label_noise_only_before_the_test_days(full):
    wrong = full.is_fraud != (full.fraud_pattern != "")
    is_test = full.event_timestamp >= pd.Timestamp(START) + pd.Timedelta(days=12)
    assert not wrong[is_test].any()
    frauds = (full.fraud_pattern[~is_test] != "").sum()
    assert 0.03 <= wrong[~is_test].sum() / frauds <= 0.05  # 2% missed plus as many false reports


def test_accounts_both_send_and_receive(full):
    senders, receivers = set(full.source_account), set(full.destination_account)
    assert len(senders & receivers) >= 0.5 * 20_000


def test_quiet_patterns_stay_under_the_big_payment_rule(full):
    quiet = full[full.fraud_pattern.isin(["account_takeover", "mule_ring", "round_trip"])]
    assert quiet.amount.max() < 50_000


def test_rules_do_not_solve_it(full):
    last = full[full.event_timestamp >= pd.Timestamp(START) + pd.Timedelta(days=12)]
    caught = {}
    for pattern in ("large_amount", "account_takeover", "mule_ring"):
        accounts = last[last.fraud_pattern == pattern].source_account.unique()[:150]
        rows = last[last.source_account.isin(accounts)].reset_index(drop=True)
        decisions, _ = evaluate_batch(rows)
        hit = decisions.set_index("transaction_id").r5_risk_score > 0
        caught[pattern] = hit[rows[rows.fraud_pattern == pattern].transaction_id].mean()
    assert caught["large_amount"] >= 0.8
    assert caught["account_takeover"] <= 0.2
    assert caught["mule_ring"] <= 0.2


def test_live_set_shares_the_population_but_not_the_payments(full):
    live = generate(seed=4242, start=START, days=2)
    assert len(set(live.source_account) - set(full.source_account) - set(full.destination_account)) < 200
    key = ["event_timestamp", "source_account", "amount"]
    assert len(live[key].merge(full[key])) == 0
