import streamlit as st

import feed as source
from look import flow_chart, header, rupees, show

feed = source.load()
header(feed, "Groups moving money together",
       "One mule payment looks harmless. The pattern shows only when the accounts are joined up.")
if len(feed.scores):
    found = source.groups(feed.scores)
    if not found:
        st.write("No group of three or more linked accounts was flagged in the last two hours.")
        st.stop()
    pick = st.selectbox("Group", range(len(found)), format_func=lambda i: (
        f"{found[i]['last'] + source.IST:%H:%M}, {found[i]['accounts']} accounts, {rupees(found[i]['total'])}"
        + (" (demo)" if found[i]["demo"] else "")))
    group = found[pick]
    show(flow_chart(group["payments"]), "flow")
    st.caption("Circles are accounts, labelled with their last four digits. Arrows show where money went, "
               "coloured by the strictest decision. Hover for amounts.")
    rows = group["payments"]
    st.dataframe({"Time (IST)": rows.time_ist.dt.strftime("%H:%M:%S"), "From": rows.source_account.astype(str),
                  "To": rows.destination_account.astype(str), "Amount": [rupees(a) for a in rows.amount],
                  "Decision": rows.final_decision.str.capitalize(),
                  "Main reason": [r[0] if len(r) else "" for r in rows.reasons]}, width="stretch", hide_index=True)
