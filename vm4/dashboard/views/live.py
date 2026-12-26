from datetime import timedelta

import pandas as pd
import streamlit as st

import feed as source
from look import badge, header, rupees, show, stream_chart

WINDOW = timedelta(minutes=30)
WHY_NOT = ("The first payments of a ring can pass. The account graph is rebuilt every minute and waits 30 seconds for "
           "late payments, so the pattern has to exist before it can be seen.")


def alerts_table(rows):
    st.dataframe(
        pd.DataFrame({"Time (IST)": rows.time_ist, "Decision": rows.final_decision.str.capitalize(),
                      "Amount": [rupees(a) for a in rows.amount], "Main reason": [r[0] if r else "" for r in rows.reasons],
                      "Payment": rows.transaction_id}),
        width="stretch", hide_index=True, height=min(38 + 35 * len(rows), 388),
        column_config={"Time (IST)": st.column_config.DatetimeColumn(format="HH:mm:ss", width="small"),
                       "Main reason": st.column_config.TextColumn(width="large")})


@st.fragment(run_every=5)
def page():
    feed = source.load()
    header(feed, "Payments, as they are decided",
           "Synthetic payments flow through Kafka and Spark, and each one gets a decision within seconds.")
    if not len(feed.real):
        return
    recent = feed.real[feed.real.event_timestamp >= feed.now - WINDOW]
    count = recent.final_decision.value_counts()
    cols = st.columns(4)
    cols[0].metric("Payments, last 30 minutes", f"{len(recent):,}")
    cols[1].metric("Sent for review", int(count.get("REVIEW", 0)))
    cols[2].metric("Blocked", int(count.get("BLOCK", 0)))
    p50 = feed.status.get("latency_p50")
    cols[3].metric("Typical time to a decision", f"{p50:.0f} s" if p50 else "–",
                   help="Median time from Kafka receiving a payment to the stored decision.")
    show(stream_chart(recent), "stream")


@st.fragment(run_every=5)
def alerts():
    feed = source.load()
    if not len(feed.real):
        return
    st.subheader("Latest alerts")
    flagged = feed.real[feed.real.final_decision != "APPROVE"].iloc[::-1].head(50)
    if len(flagged):
        alerts_table(flagged)
    else:
        st.write("Nothing has been flagged in the last two hours.")


@st.fragment(run_every=3)
def demo():
    launcher = source.launcher()
    st.subheader("Commit a fraud")
    if launcher is None:
        st.write("These buttons work when the live system is on.")
        return
    from scenarios import SCENARIOS

    wait = launcher.wait_seconds()
    cols = st.columns(len(SCENARIOS))
    for col, (name, s) in zip(cols, SCENARIOS.items()):
        with col.container(border=True):
            st.markdown(f"**{s['title']}**  \n{s['about']} Takes {s['takes']}.")
            if st.button(f"Launch {s['title'].lower()}", key=name, disabled=wait > 0, width="stretch"):
                if launcher.launch(name) is None:
                    st.toast("Someone else just launched one. Try again shortly.")
                st.rerun(scope="fragment")
    if wait:
        st.caption(f"One launch every two minutes, shared by all visitors. Ready in {wait} seconds.")
    run = launcher.current
    if not run:
        return
    scores = source.load().scores
    mine = scores[scores.transaction_id.str.startswith(run["id"])] if len(scores) else scores
    st.markdown(f"**{SCENARIOS[run['name']]['title']}**: {run['sent']} of {run['total']} payments sent, "
                f"{len(mine)} decided.")
    if run["failed"]:
        st.error("Kafka did not accept the payments. Check the Health page, then launch again.")
    for r in mine.itertuples():
        reason = " ".join(r.reasons) if len(r.reasons) else "Nothing unusual yet."
        st.markdown(f"{badge(r.final_decision)} **{rupees(r.amount)}** from {str(r.source_account)[-4:]} "
                    f"to {str(r.destination_account)[-4:]}. {reason}")
    if run["name"] == "ring" and len(mine):
        st.caption(WHY_NOT + " When it is done, open Rings to see the whole group.")


page()
demo()
alerts()
