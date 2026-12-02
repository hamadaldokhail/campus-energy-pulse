"""The notebook's chart: 15-minute consumption of two buildings, with missing intervals kept visible.

Missing readings are drawn as gaps (the line breaks) on a grey band, never as
zero, and each day carries its coverage so a partial day reads as partial.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

from .config import DISPLAY_TZ

# Categorical slots 1 and 2 of the validated reference palette (light surface).
SERIES_COLORS = ["#257de0", "#f47230"]
TEXT, TEXT_2, GRID, MISSING = "#191919", "#666666", "#e8e8e8", "#d4d4d4"


def _missing_runs(values: pd.Series) -> list[tuple]:
    runs, start = [], None
    idx = list(values.index)
    for i, t in enumerate(idx):
        if np.isnan(values.iloc[i]):
            start = t if start is None else start
        elif start is not None:
            runs.append((start, t))
            start = None
    if start is not None:
        runs.append((start, idx[-1] + timedelta(minutes=15)))
    return runs


def consumption_chart(
    readings: pd.DataFrame,
    daily: pd.DataFrame,
    buildings: list[dict],
    first_local_date: str,
    days: int,
    notes: dict | None = None,
    out_path: str | None = None,
):
    """Small multiples, one panel per building, shared y-scale.

    readings: building_id, interval_start (UTC), kwh            (final Silver readings)
    daily:    building_id, local_date, coverage_pct, day_status   (Gold)
    buildings: [{"building_id", "name", "threshold"}] in display order (max 2)
    notes:    {building_id: [(local 'YYYY-MM-DD HH:MM', text), ...]}
    """
    tz = ZoneInfo(DISPLAY_TZ)
    start = datetime.fromisoformat(first_local_date).replace(tzinfo=tz)
    grid = pd.date_range(start, start + timedelta(days=days), freq="15min", inclusive="left")
    plt.rcParams.update({"font.size": 9, "axes.edgecolor": "#bdbdbd", "axes.labelcolor": TEXT_2, "xtick.color": TEXT_2, "ytick.color": TEXT_2})
    fig, axes = plt.subplots(len(buildings), 1, figsize=(12, 3.1 * len(buildings) + 0.9), sharex=True, sharey=True)
    axes = np.atleast_1d(axes)
    ymax = max(float(readings["kwh"].max()) * 1.18, max(b["threshold"] for b in buildings) * 1.25)

    for ax, b, color in zip(axes, buildings, SERIES_COLORS):
        r = readings[readings["building_id"] == b["building_id"]].copy()
        r["t"] = pd.to_datetime(r["interval_start"]).dt.tz_localize("UTC").dt.tz_convert(tz)
        s = r.set_index("t")["kwh"].reindex(grid)
        for a, z in _missing_runs(s):
            ax.axvspan(a, z, color=MISSING, lw=0, zorder=0)
        ax.step(grid, s.values, where="post", color=color, lw=1.5, zorder=2)
        spikes = s[s > b["threshold"]]
        ax.scatter(spikes.index + timedelta(minutes=7.5), spikes.values, s=26, color=color, edgecolor="white", linewidth=1.2, zorder=3)
        ax.axhline(b["threshold"], color=TEXT_2, lw=1, ls=(0, (4, 3)), zorder=1)
        ax.text(grid[-1], b["threshold"], f"threshold {b['threshold']:g} kWh ", ha="right", va="bottom", color=TEXT_2, fontsize=8)

        for d in range(days):
            day = (start + timedelta(days=d)).date()
            row = daily[(daily["building_id"] == b["building_id"]) & (pd.to_datetime(daily["local_date"]).dt.date == day)]
            cov = f"{row['coverage_pct'].iloc[0]:.1f}% coverage" if len(row) else "no row"
            status = row["day_status"].iloc[0].lower().replace("_", " ") if len(row) else ""
            ax.text(start + timedelta(days=d, hours=12), ymax * 0.97, f"{day:%a %d %b} · {cov} · {status}", ha="center", va="top", color=TEXT_2, fontsize=8)
            if d:
                ax.axvline(start + timedelta(days=d), color="#bdbdbd", lw=0.8, zorder=1)
        for when, text in (notes or {}).get(b["building_id"], []):
            t = datetime.fromisoformat(when).replace(tzinfo=tz)
            y = s.asof(t) if not np.isnan(s.asof(t)) else b["threshold"]
            ax.annotate(text, xy=(t, y), xytext=(0, 26), textcoords="offset points", ha="center", fontsize=8, color=TEXT,
                        arrowprops={"arrowstyle": "-", "color": TEXT_2, "lw": 0.8})
        ax.set_title(f"{b['name']} ({b['building_id']}) · kWh per 15-minute interval", loc="left", color=TEXT, fontsize=10, fontweight="bold")
        ax.set_ylim(0, ymax)
        ax.grid(axis="y", color=GRID, lw=0.8)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.set_ylabel("kWh")

    axes[-1].xaxis.set_major_locator(mdates.HourLocator(byhour=[0, 6, 12, 18], tz=tz))
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M", tz=tz))
    axes[-1].set_xlim(grid[0], grid[-1] + timedelta(minutes=15))
    axes[-1].set_xlabel(f"local time ({DISPLAY_TZ}, UTC+03:00)")
    legend = [
        Line2D([], [], color=TEXT_2, lw=1.5, label="15-minute reading (final revision)"),
        Line2D([], [], color=TEXT_2, marker="o", ls="", markersize=6, markeredgecolor="white", label="spike interval (> threshold)"),
        Line2D([], [], color=TEXT_2, lw=1, ls=(0, (4, 3)), label="building threshold"),
        Patch(color=MISSING, label="missing interval: no valid reading (not zero)"),
    ]
    fig.legend(handles=legend, loc="upper left", ncol=4, frameon=False, bbox_to_anchor=(0.06, 1.0), fontsize=8.5)
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    if out_path:
        fig.savefig(out_path, dpi=150, facecolor="white")
    return fig
