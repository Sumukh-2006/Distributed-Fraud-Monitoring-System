import time
from datetime import date

import pandas as pd
import pytest

import scenarios
from generate_v2 import FIRST_ACCOUNT, generate
from scenarios import RESERVED, SCENARIOS, SLOTS, Launcher, add_baseline, steps


class Clock:
    def __init__(self):
        self.now = 1_800_000_000.0

    def __call__(self):
        return self.now

    def sleep(self, s):
        self.now += s


def play(name):
    clock, sent = Clock(), []
    launcher = Launcher(lambda e: sent.extend(e) or True, clock, clock.sleep)
    run = launcher.launch(name)
    for _ in range(200):
        if run["sent"] == run["total"]:
            break
        time.sleep(0.01)
    return launcher, run, sent, clock


@pytest.mark.parametrize("name", SCENARIOS)
def test_every_story_uses_marked_ids_and_reserved_accounts(name):
    _, run, sent, _ = play(name)
    assert len(sent) == run["total"] == len(steps(name))
    assert len({e["transaction_id"] for e in sent}) == len(sent)
    for e in sent:
        assert e["transaction_id"].startswith(run["id"]) and run["id"].startswith("SIM-")
        assert e["source_account"] >= RESERVED and e["destination_account"] >= RESERVED


def test_unknown_names_are_refused_and_send_nothing():
    sent = []
    launcher = Launcher(sent.extend)
    for bad in ("", "../ring", "ring; drop", None):
        with pytest.raises(ValueError):
            launcher.launch(bad)
    assert not sent and launcher.wait_seconds() == 0


def test_one_launch_every_two_minutes_for_everyone():
    launcher, _, sent, clock = play("takeover")
    clock.now = launcher.last + 119
    assert launcher.launch("burst") is None and launcher.wait_seconds() == 1 and len(sent) == 1
    clock.now = launcher.last + 121
    assert launcher.launch("burst") is not None


def test_gives_up_when_kafka_stays_down():
    clock = Clock()
    run = Launcher(lambda e: False, clock, clock.sleep).launch("takeover")
    time.sleep(0.1)
    assert run["failed"] and run["sent"] == 0


def test_baseline_is_added_once_and_keeps_time_order(tmp_path):
    path = str(tmp_path / "live.parquet")
    generate(seed=1, start=date(2026, 11, 30), days=3, tps=0.05, accounts=500).to_parquet(path)
    added = add_baseline(path)
    df = pd.read_parquet(path)
    assert added >= SLOTS * 12 * 3 and add_baseline(path) == 0
    assert df.event_timestamp.is_monotonic_increasing and df.transaction_id.is_unique
    assert not df.isna().any().any()
    assert (df[df.source_account >= RESERVED].destination_account >= FIRST_ACCOUNT).all()


def test_a_reused_account_set_is_older_than_the_graph_window():
    assert SLOTS * scenarios.COOLDOWN > 900 + steps("ring")[-1][0]
