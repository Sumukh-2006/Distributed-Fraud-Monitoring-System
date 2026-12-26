import streamlit as st

import feed as source
from look import DECISIONS, badge, header, rupees, score_bars, show

feed = source.load()
header(feed, "Why was this payment stopped?", "Pick a payment to see what each detector thought and what tipped the decision.")
if len(feed.scores):
    only = st.segmented_control("Show", ["Blocked", "Review", "Approved"], default="Blocked") or "Blocked"
    decision = next(k for k, d in DECISIONS.items() if d["word"] == only)
    rows = feed.scores[feed.scores.final_decision == decision].iloc[::-1].head(200).set_index("transaction_id", drop=False)
    if not len(rows):
        st.write("No payment in the last two hours had this decision.")
        st.stop()
    pick = st.selectbox("Payment", rows.index, format_func=lambda t: (
        f"{rows.time_ist[t]:%H:%M:%S}, {rupees(rows.amount[t])}, {t}" + (" (demo)" if t.startswith(source.SIM) else "")))
    row = rows.loc[pick]
    f = row.features
    left, right = st.columns([3, 2], gap="large")
    with left:
        st.markdown(f"### {rupees(row.amount)} {badge(row.final_decision)}")
        st.markdown(f"From account {row.source_account} to {row.destination_account}, {row.time_ist:%d %B, %H:%M:%S} IST.")
        for reason in row.reasons:
            st.markdown(f"- {reason}")
        if not len(row.reasons):
            st.markdown("Nothing about this payment stood out.")
        show(score_bars(row), "scores")
        st.caption("Scores are the chance of fraud each model gives. The final score weighs both models and the four rules. "
                   "₹50,000 or more is always at least reviewed.")
    with right:
        st.markdown("### This account")
        usual = row.amount / f["amount_ratio"] if f["has_profile"] and f["amount_ratio"] else None
        facts = {
            "Usual amount": rupees(usual) if usual else "No history yet",
            "Payments in the last 2 minutes": f"{f['cnt_2m']:.0f}",
            "Payments in the last 15 minutes": f"{f['cnt_15m']:.0f}, {rupees(f['sum_15m'])} in total",
            "Device": "New" if f["is_new_device"] else "Used before" if f["has_profile"] else "Not known",
            "City": "New" if f["is_new_city"] else "Used before" if f["has_profile"] else "Not known",
            "Accounts it paid (15 min graph)": f"{f['src_out_deg']:.0f}",
            "Share of received money passed on": f"{f['src_pass_through']:.0%}" if f["src_in_deg"] else "Received none",
        }
        st.table({"Signal": list(facts), "Value": list(facts.values())}, border="horizontal", hide_index=True)
        st.caption(f"Decided {(row.scored_at - row.kafka_ts).total_seconds():.1f} s after Kafka received it, "
                   f"by model {row.model_version}.")
    history = feed.scores[feed.scores.source_account == row.source_account]
    st.markdown(f"### Its payments in the last two hours ({len(history)})")
    st.dataframe({"Time (IST)": history.time_ist.dt.strftime("%H:%M:%S"), "Amount": [rupees(a) for a in history.amount],
                  "To": history.destination_account.astype(str), "Decision": history.final_decision.str.capitalize()},
                 width="stretch", hide_index=True)
