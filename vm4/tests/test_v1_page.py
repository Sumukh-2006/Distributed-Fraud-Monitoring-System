"""The v1 page renders from the bundled dataset, with no cluster."""
from pathlib import Path

from streamlit.testing.v1 import AppTest

APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "v1_page.py")


def run(monkeypatch, live=None):
    monkeypatch.delenv("FRAUD_LIVE", raising=False)
    if live:
        monkeypatch.setenv("FRAUD_LIVE", live)
    return AppTest.from_file(APP, default_timeout=60).run()


def source_options(at):
    return next((s.options for s in at.sidebar.selectbox if s.label == "Data source"), None)


def test_demo_totals(monkeypatch):
    at = run(monkeypatch)
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Total Transactions"] == "1,990"
    assert metrics["Blocked"] == "100"


def test_live_source_is_offered_only_when_enabled(monkeypatch):
    assert source_options(run(monkeypatch)) is None
    assert source_options(run(monkeypatch, live="1")) == ["DEMO", "LIVE"]
