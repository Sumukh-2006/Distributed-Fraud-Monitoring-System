import streamlit as st

import feed as source
from look import batch_chart, header, show


def seconds(x):
    return f"{x:.1f} s" if x is not None else "–"


@st.fragment(run_every=10)
def page():
    feed = source.load()
    header(feed, "Is the system keeping up?", "Kafka holds the payments, Spark scores them in small batches, and HDFS stores the results.")
    s = feed.status
    if not s:
        return
    cols = st.columns(4)
    cols[0].metric("Typical time to a decision", seconds(s.get("latency_p50")))
    cols[1].metric("Slowest 5% take over", seconds(s.get("latency_p95")))
    cols[2].metric("Batch time, slowest 5% over", seconds(s.get("batch_p95")))
    cols[3].metric("Spark executors", s.get("executors", "–"), help="Processes scoring payments, one per worker.")
    if s.get("batches"):
        show(batch_chart(s["batches"]), "batches")
    st.table({"Check": ["Broken messages set aside", "Payments too late to score, since the last restart", "Scoring mode", "Model"],
              "Value": [str(s.get("rejected", 0)), str(s.get("late_dropped", 0)), str(s.get("mode", "–")),
                        str(s.get("model_version", "–"))]}, border="horizontal", hide_index=True)


page()
