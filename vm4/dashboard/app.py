"""FraudWatch. Run with: streamlit run vm4/dashboard/app.py"""
import streamlit as st

st.set_page_config(page_title="FraudWatch", page_icon=":material/shield:", layout="wide")
st.navigation({
    "": [
        st.Page("views/live.py", title="Live", icon=":material/sensors:", default=True),
        st.Page("views/why.py", title="Why", icon=":material/help:"),
        st.Page("views/rings.py", title="Rings", icon=":material/hub:"),
        st.Page("views/results.py", title="Results", icon=":material/scoreboard:"),
        st.Page("views/health.py", title="Health", icon=":material/monitor_heart:"),
    ],
    "First version": [st.Page("v1_page.py", title="Rules only (v1)", icon=":material/rule:", url_path="v1")],
}).run()
