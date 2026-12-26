#!/usr/bin/env python3
"""Draws evidence/v2_speed/speed.png from rates.csv. Needs pandas and matplotlib."""
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "evidence" / "v2_speed"
d = pd.read_csv(OUT / "rates.csv")
d = d[(d.accounts == "grow with rate") & (d.partitions == 4) & (d.workers == 2)].sort_values("rate")
fig, ax = plt.subplots(figsize=(8, 4.2), dpi=160)
for column, colour, name in (("p95_s", "#1b5a9e", "95% decided within"), ("p50_s", "#338ced", "Half decided within")):
    ax.plot(d.rate, d[column], color=colour, linewidth=2, marker="o", markersize=7, markeredgecolor="white")
    ax.annotate(name, (d.rate.iloc[0], d[column].iloc[0]), xytext=(-4, 16), textcoords="offset points", color="#333")
    ax.annotate(f"{d[column].iloc[-1]:.0f} s", (d.rate.iloc[-1], d[column].iloc[-1]), xytext=(9, -4), textcoords="offset points", color="#333")
late = d[~d.keeps_up]
for column in ("p50_s", "p95_s"):
    ax.plot(late.rate, late[column], "o", markersize=7, markerfacecolor="white", markeredgecolor="#333", zorder=5)
ax.annotate("Hollow: just missed keeping up", (d.rate.iloc[-1], d.p50_s.iloc[-1]), xytext=(20, -30),
            textcoords="offset points", ha="right", color="#555")
ax.set(xlim=(0, 760), ylim=(0, 27), xlabel="Payments per second", ylabel="Seconds from Kafka to stored decision")
ax.set_xticks(d.rate)
ax.set_title("Time to a decision as traffic grows", loc="left", fontweight="bold")
ax.grid(axis="y", color="#e5e7ea", linewidth=.8)
ax.set_axisbelow(True)
ax.spines[["top", "right", "left"]].set_visible(False)
ax.tick_params(length=0)
fig.tight_layout()
fig.savefig(OUT / "speed.png")
