"""Every page renders in every state, demo payments never count, and launches are controlled."""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

import feed
from look import rupees

DASH = Path(__file__).resolve().parents[1] / "dashboard"
PAGES = ["live", "why", "rings", "results", "health"]
FEATURES = {"amount_ratio": 2.0, "has_profile": 1.0, "cnt_2m": 1.0, "cnt_15m": 1.0, "sum_15m": 900.0, "is_new_device": 1.0,
            "is_new_city": 0.0, "src_out_deg": 3.0, "src_pass_through": 0.95, "src_in_deg": 1.0}


def payment(i, src, dst, decision, at, prefix="T"):
    return {"transaction_id": f"{prefix}{i}", "event_timestamp": at, "source_account": src, "destination_account": dst,
            "amount": 900.0 + i, "kafka_ts": at, "scored_at": at + timedelta(seconds=8), "ml_score": .4, "graph_score": .001,
            "final_score": .7, "final_decision": decision, "reasons": json.dumps([] if decision == "APPROVE" else ["Odd."]),
            "features": json.dumps(FEATURES), "model_version": "m1"}


def publish(folder: Path, updated: datetime, rows=True):
    target = folder / "v-1"
    target.mkdir(parents=True)
    at = updated - timedelta(minutes=3)
    data = []
    if rows:
        data = [payment(i, 10, 20 + i, "BLOCK", at) for i in range(3)]
        data += [payment(i, 40 + i, 60 + i, "APPROVE", at) for i in range(5, 9)]
        data += [payment(i, 90, 91, "BLOCK", at, "SIM-burst-1-") for i in range(4)]
    pd.DataFrame(data).to_parquet(target / "scores.parquet")
    (target / "status.json").write_text(json.dumps({
        "updated_at": updated.isoformat(), "latency_p50": 8.0, "latency_p95": 12.0, "batch_p50": 6.0, "batch_p95": 7.0,
        "batches": [{"at": updated.isoformat(), "payments": 5, "seconds": 6.5}], "executors": 2}))
    os.symlink("v-1", folder / "current")


@pytest.fixture(params=["live", "delayed", "recorded", "quiet", "empty"])
def state(request, tmp_path, monkeypatch):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    monkeypatch.delenv("LIVE_DIR", raising=False)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.setenv("RECORDED_DIR", str(tmp_path / "none"))
    st.cache_data.clear()
    st.cache_resource.clear()
    monkeypatch.setattr(feed, "LIVE_SITE", "http://127.0.0.1:9")  # nothing listens here
    kind = request.param
    if kind != "empty":
        publish(tmp_path / "x", now - timedelta(minutes=5 if kind == "delayed" else 0), rows=kind != "quiet")
        if kind == "recorded":
            monkeypatch.setenv("RECORDED_DIR", str(tmp_path / "x" / "current"))
        else:
            monkeypatch.setenv("LIVE_DIR", str(tmp_path / "x"))
    return kind


def render(name):
    at = AppTest.from_file(str(DASH / "views" / f"{name}.py"), default_timeout=30).run()
    assert not at.exception, at.exception
    return at


@pytest.mark.parametrize("name", PAGES)
def test_every_page_in_every_state(state, name):
    at = render(name)
    if name == "results":
        return
    said = " ".join(x.value for x in [*at.success, *at.warning, *at.info])
    assert {"live": "Live.", "quiet": "Live.", "delayed": "Data is delayed", "recorded": "Recorded run",
            "empty": "No payments yet"}[state] in said


@pytest.mark.parametrize("state", ["live"], indirect=True)
def test_demo_payments_are_not_counted(state):
    metrics = {m.label: m.value for m in render("live").metric}
    assert metrics["Payments, last 30 minutes"] == "7" and metrics["Blocked"] == "3"


@pytest.mark.parametrize("state", ["live"], indirect=True)
def test_buttons_need_the_live_system(state):
    assert not render("live").button


@pytest.mark.parametrize("state", ["live"], indirect=True)
def test_a_launch_starts_the_shared_countdown(state, monkeypatch):
    sent = []
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "unused:9092")
    import replay
    monkeypatch.setattr(replay.Sender, "send", lambda self, e: sent.extend(e) or True)
    at = render("live")
    at.button(key="takeover").click().run()
    assert not at.exception
    assert all(b.disabled for b in render("live").button) and len(render("live").button) == 3
    assert [e["transaction_id"].startswith("SIM-takeover-") for e in sent] == [True]


@pytest.mark.parametrize("state", ["recorded"], indirect=True)
@pytest.mark.parametrize("on", [True, False])
def test_the_saved_copy_links_to_the_live_site_only_while_it_is_on(state, on, monkeypatch):
    monkeypatch.setattr(feed, "live_site_is_on", lambda: on)
    assert len(render("live").get("link_button")) == int(on)


def test_groups_join_flagged_accounts_and_mark_demos():
    at = datetime(2026, 12, 26)
    rows = [payment(1, 1, 2, "BLOCK", at), payment(2, 2, 3, "REVIEW", at), payment(3, 3, 1, "APPROVE", at),
            payment(4, 7, 8, "BLOCK", at), payment(5, 1, 9, "APPROVE", at)]
    found = feed.groups(pd.DataFrame(rows))
    assert [g["accounts"] for g in found] == [3] and len(found[0]["payments"]) == 3 and not found[0]["demo"]


def test_indian_grouping():
    assert [rupees(x) for x in (0, 999, 1000, 600000, 12345678)] == ["₹0", "₹999", "₹1,000", "₹6,00,000", "₹1,23,45,678"]


@pytest.mark.parametrize("state", ["live"], indirect=True)
@pytest.mark.parametrize("minutes,warned", [(0, False), (5, True)])
def test_a_running_system_without_payments_says_so(state, minutes, warned, tmp_path):
    path = tmp_path / "x" / "current" / "status.json"
    last = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=minutes)
    path.write_text(json.dumps({**json.loads(path.read_text()), "last_payment": last.isoformat()}))
    st.cache_data.clear()
    assert any("No new payments" in w.value for w in render("health").warning) == warned


@pytest.mark.parametrize("sent,share,want", [(0.0, 2.0, "None yet"), (3.0, 0.95, "95%"), (3.0, 2.0, "200% or more")])
def test_money_passed_on_reads_sensibly(sent, share, want):
    from look import passed_on

    assert passed_on({"src_in_deg": 1.0, "src_out_deg": sent, "src_pass_through": share}) == want
