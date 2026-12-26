import pandas as pd
import streamlit as st

import feed as source
from look import comparison_chart, show

NAMES = {"mule_ring": "Mule ring", "account_takeover": "Account takeover", "velocity_burst": "Velocity burst",
         "large_amount": "Large amount", "round_trip": "Round trip (never trained on)"}
r = source.results()
st.title("Does combining detectors help?")
if r is None:
    st.info("The comparison has not been run on this machine. Run training/ablation.py to create it.")
    st.stop()
st.markdown(f"Each setup judged the same {r['test_payments']:,} synthetic payments, {r['test_frauds']} of them fraud. "
            "They come from two days that training and tuning never saw.")
show(comparison_chart(r["overall"]), "comparison")
st.caption("PR-AUC rewards finding fraud without raising false alarms. Bars show the 95% range.")
st.dataframe(pd.DataFrame([{
    "Setup": o["setup"], "Fraud flagged": f"{o['caught']:.0%}", "Found at 90% precision": f"{o['recall_at_90_precision']:.0%}",
    "Correct when blocking": f"{o['block_precision']:.0%}" if o["block_precision"] is not None else "–",
    "False alerts per 1,000": o["false_alerts_per_1000"]} for o in r["overall"]]), width="stretch", hide_index=True)

st.subheader("Share of each fraud type flagged")
st.dataframe(pd.DataFrame([{"Setup": p["setup"], **{f"{n} ({r['frauds_by_pattern'][k]})": f"{p[k]:.0%}"
                                                     for k, n in NAMES.items()}} for p in r["caught_by_pattern"]]),
             width="stretch", hide_index=True)
st.markdown("""
- **The graph finds rings.** The ensemble flags 90% of ring payments, against 68% without the graph.
- **The rules do not improve the ranking.** They stay as a floor for large payments and to explain decisions.
- **The ensemble is weaker on a new kind of fraud.** It flags 50% of round trips, and the behaviour model alone flags 65%.
- **These are synthetic payments.** The numbers show that the system works. They do not predict results at a real bank.
""")
