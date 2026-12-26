"""Shared look: one colour and one shape per decision, and the charts."""
import math
from datetime import datetime, timezone

import plotly.graph_objects as go
import streamlit as st

GREY, BLUE, ORANGE = "#8d949e", "#338ced", "#e76624"
# Colour never stands alone: each decision also has its own marker, icon and word.
DECISIONS = {
    "APPROVE": {"word": "Approved", "color": GREY, "marker": "circle", "icon": ":material/check:"},
    "REVIEW": {"word": "Review", "color": "#fbb315", "marker": "diamond", "icon": ":material/visibility:"},
    "BLOCK": {"word": "Blocked", "color": "#dc3c3d", "marker": "square", "icon": ":material/block:"},
}
BADGE = {"APPROVE": "gray", "REVIEW": "orange", "BLOCK": "red"}


def rupees(x: float) -> str:
    """Indian grouping: 6,00,000."""
    whole = f"{abs(x):.0f}"
    head, tail = whole[:-3], whole[-3:]
    pairs = []
    while head:
        pairs.insert(0, head[-2:])
        head = head[:-2]
    return ("-" if x < 0 else "") + "₹" + ",".join([*pairs, tail])


def badge(decision: str) -> str:
    d = DECISIONS[decision]
    return f":{BADGE[decision]}-badge[{d['icon']} {d['word']}]"


def ago(seconds: float) -> str:
    return f"{seconds:.0f} seconds" if seconds < 120 else f"{seconds / 60:.0f} minutes"


def passed_on(f) -> str:
    """Share of received money sent on. The stored value stops at 2, and is also 2 while nothing has been sent."""
    if not f["src_in_deg"]:
        return "Received none"
    if not f["src_out_deg"]:
        return "None yet"
    return "200% or more" if f["src_pass_through"] >= 2 else f"{f['src_pass_through']:.0%}"


def header(feed, title: str, about: str):
    st.title(title)
    st.markdown(about)
    if feed.kind == "live":
        st.success(f"Live. Updated {ago(feed.age)} ago.", icon=":material/sensors:")
        last = feed.status.get("last_payment")
        quiet = (datetime.now(timezone.utc).replace(tzinfo=None) - datetime.fromisoformat(last)).total_seconds() if last else 0
        if quiet > 120:
            st.warning(f"No new payments for {ago(quiet)}. The scoring job is running, but nothing is reaching it.",
                       icon=":material/hourglass_empty:")
    elif feed.kind == "delayed":
        st.warning(f"Data is delayed. The last update was {ago(feed.age)} ago.", icon=":material/schedule:")
    elif feed.kind == "recorded":
        when = feed.now.strftime("%d %B %Y")
        st.info(f"Recorded run from {when}. This is a saved copy, so nothing here is changing.",
                icon=":material/history:")
        import feed as source

        if source.live_site_is_on():
            st.link_button("The live system is on. Open it", source.LIVE_SITE, icon=":material/sensors:", type="primary")
    else:
        st.info("No payments yet. Start the live system, and this page fills in within a minute.",
                icon=":material/hourglass_empty:")


def _layout(fig, height, hovermode="closest", **kw):
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=8, b=8), hovermode=hovermode,
                      legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, title=None), **kw)
    return fig


def show(fig, key):
    st.plotly_chart(fig, width="stretch", key=key, config={"displayModeBar": False, "scrollZoom": False})


def stream_chart(rows):
    """Every payment as a dot: when, how much, and what was decided."""
    fig = go.Figure()
    for decision, d in DECISIONS.items():
        part = rows[rows.final_decision == decision]
        quiet = decision == "APPROVE"
        fig.add_scatter(
            x=part.time_ist, y=part.amount, mode="markers", name=d["word"],
            marker=dict(color=d["color"], symbol=d["marker"], size=8 if quiet else 13, opacity=0.45 if quiet else 1,
                        line=dict(width=0 if quiet else 1.5, color="rgba(60,40,0,.65)")),
            text=[rupees(a) for a in part.amount], customdata=part.transaction_id,
            hovertemplate="%{text}<br>%{x|%H:%M:%S}<br>%{customdata}<extra>" + d["word"] + "</extra>")
    fig.add_hline(y=50_000, line=dict(color=GREY, width=1, dash="dot"))
    # On a log axis plotly places text by exponent, not by value.
    fig.add_annotation(x=0, xref="paper", xanchor="left", y=math.log10(50_000), yanchor="top", showarrow=False,
                       text="₹50,000 and above is always reviewed", font_size=12)
    fig.update_yaxes(type="log", title="Amount", tickvals=[100, 1_000, 10_000, 100_000, 1_000_000],
                     ticktext=["₹100", "₹1,000", "₹10,000", "₹1,00,000", "₹10,00,000"])
    fig.update_xaxes(title="Time (IST)")
    return _layout(fig, 400)


def score_bars(row):
    names = ["Behaviour model", "Account graph", "Final score"]
    values = [row.ml_score, row.graph_score, row.final_score]
    fig = go.Figure(go.Bar(x=values, y=names, orientation="h", marker=dict(color=BLUE, cornerradius=4), width=0.5,
                           text=[f"{v:.0%}" if v >= .01 else "under 1%" for v in values], textposition="outside",
                           cliponaxis=False, hovertemplate="%{y}: %{x:.1%}<extra></extra>"))
    fig.update_xaxes(range=[0, 1.12], tickformat=".0%", tickvals=[0, .25, .5, .75, 1])
    fig.update_yaxes(autorange="reversed")
    return _layout(fig, 210, showlegend=False)


def flow_chart(payments):
    """Money moving left to right, one column per step away from the account that started it."""
    pairs = payments.groupby(["source_account", "destination_account"]).agg(
        amount=("amount", "sum"), n=("amount", "size"),
        decision=("final_decision", lambda d: max(d, key=["APPROVE", "REVIEW", "BLOCK"].index))).reset_index()
    out, into = {}, set(pairs.destination_account)
    for a, b in zip(pairs.source_account, pairs.destination_account):
        out.setdefault(a, []).append(b)
    accounts = sorted(set(pairs.source_account) | into)
    first = payments.sort_values("event_timestamp").source_account.iloc[0]
    column, queue = {}, [a for a in accounts if a in out and a not in into] or [first]
    column.update({a: 0 for a in queue})
    while queue:
        a = queue.pop(0)
        for b in out.get(a, []):
            if b not in column:
                column[b] = column[a] + 1
                queue.append(b)
    for a in accounts:
        column.setdefault(a, 0)
    place = {}
    for c in set(column.values()):
        inside = [a for a in accounts if column[a] == c]
        for i, a in enumerate(inside):
            place[a] = (c, (i + 1) / (len(inside) + 1))

    fig = go.Figure()
    for decision, d in DECISIONS.items():
        part = pairs[pairs.decision == decision]
        fig.add_scatter(x=[None], y=[None], mode="markers", name=d["word"], showlegend=len(part) > 0,
                        marker=dict(color=d["color"], symbol=d["marker"], size=11))
        for r in part.itertuples():
            (x0, y0), (x1, y1) = place[r.source_account], place[r.destination_account]
            fig.add_annotation(x=x1, y=y1, ax=x0, ay=y0, xref="x", yref="y", axref="x", ayref="y", text="",
                               showarrow=True, arrowhead=2, arrowwidth=2, arrowcolor=d["color"], standoff=13,
                               startstandoff=11)
        fig.add_scatter(
            x=[(place[r.source_account][0] * .5 + place[r.destination_account][0] * .5) for r in part.itertuples()],
            y=[(place[r.source_account][1] * .5 + place[r.destination_account][1] * .5) for r in part.itertuples()],
            mode="markers", showlegend=False, marker=dict(color=d["color"], symbol=d["marker"], size=11),
            text=[f"{rupees(r.amount)} in {r.n} payment{'s' if r.n > 1 else ''}" for r in part.itertuples()],
            hovertemplate="%{text}<extra>" + d["word"] + "</extra>")
    sent, got = pairs.groupby("source_account").amount.sum(), pairs.groupby("destination_account").amount.sum()
    fig.add_scatter(
        x=[place[a][0] for a in accounts], y=[place[a][1] for a in accounts], mode="markers+text", showlegend=False,
        marker=dict(color=BLUE, size=20, line=dict(width=2, color="white")), textposition="top center",
        text=[f"{str(a)[-4:]}" for a in accounts],
        customdata=[f"Account {a}<br>received {rupees(got.get(a, 0))}<br>sent {rupees(sent.get(a, 0))}" for a in accounts],
        hovertemplate="%{customdata}<extra></extra>")
    fig.update_xaxes(visible=False, range=[-.25, max(column.values()) + .25])
    fig.update_yaxes(visible=False, range=[0, 1.05])
    return _layout(fig, max(360, 60 * max(list(column.values()).count(c) for c in set(column.values()))))


def comparison_chart(rows):
    """PR-AUC with its 95% range, best at the top."""
    rows = sorted(rows, key=lambda r: r["pr_auc"])
    fig = go.Figure(go.Scatter(
        x=[r["pr_auc"] for r in rows], y=[r["setup"] for r in rows], mode="markers+text",
        marker=dict(size=13, color=[BLUE if r["setup"].startswith("Ensemble") else GREY for r in rows]),
        error_x=dict(type="data", symmetric=False, color=GREY, thickness=2, width=5,
                     array=[r["pr_auc_95"][1] - r["pr_auc"] for r in rows],
                     arrayminus=[r["pr_auc"] - r["pr_auc_95"][0] for r in rows]),
        text=[f"{r['pr_auc']:.3f}" for r in rows], textposition="top center",
        customdata=[r["pr_auc_95"] for r in rows],
        hovertemplate="%{y}: %{x:.3f}<br>95% range %{customdata[0]:.2f} to %{customdata[1]:.2f}<extra></extra>"))
    fig.update_xaxes(range=[0, 1], title="PR-AUC (1.0 is perfect)")
    fig.update_yaxes(range=[-.5, len(rows) - .3])
    return _layout(fig, 300, showlegend=False)


def batch_chart(batches, limit=10):
    from feed import IST
    import pandas as pd

    x = [pd.Timestamp(b["at"]) + IST for b in batches]
    fig = go.Figure(go.Scatter(x=x, y=[b["seconds"] for b in batches], mode="lines", line=dict(color=BLUE, width=2),
                               customdata=[b["payments"] for b in batches],
                               hovertemplate="%{y:.1f} s for %{customdata} payments<br>%{x|%H:%M:%S}<extra></extra>"))
    fig.add_hline(y=limit, line=dict(color=GREY, width=1, dash="dot"),
                  annotation=dict(text=f"{limit} s target", font_size=12), annotation_position="top left")
    fig.update_yaxes(rangemode="tozero", title="Seconds per batch")
    fig.update_xaxes(title="Time (IST)")
    return _layout(fig, 280, showlegend=False, hovermode="x")
