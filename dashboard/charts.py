"""Plotly figures in one visual style: thin marks, hairline grid, one hue per job.

No Streamlit and no database access in this module. Colors come from a categorical palette checked
with the dataviz validator (CVD separation and lightness band pass); four of its light-mode hues are
under 3:1 contrast on white, so every chart has a table view and a legend next to it.
"""
from __future__ import annotations

import math

import pandas as pd
import plotly.graph_objects as go

from dashboard.data import OTHER

SURFACE = "#ffffff"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
NEUTRAL = "#9c9c9c"

# Categorical slots in their fixed order. A category keeps its slot for good.
CATEGORICAL = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
# Ordinal ramp for the funnel stages: one hue, light to dark.
FUNNEL = ["#84b9f3", "#338ced", "#1757ac"]

FONT = "system-ui, -apple-system, 'Segoe UI', sans-serif"
BAR_THICKNESS = 0.55  # share of the row; stays under 24px at the row heights used here
ROW_HEIGHT = 34
AXIS_BAND = 64  # room under the bars for the axis labels, so the chart never scrolls or clips them


def series_color(name: str, ranking: list[str]) -> str:
    """The fixed color of a category: its slot is its rank among all categories. Anything else is gray."""
    if name == OTHER or name not in ranking[: len(CATEGORICAL)]:
        return NEUTRAL
    return CATEGORICAL[ranking.index(name)]


def _tick_format(largest: float) -> str:
    return ",d" if largest < 10_000 else ".3~s"


def _layout(fig: go.Figure, height: int, legend: bool = False) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=16, t=8, b=8),
        paper_bgcolor=SURFACE,
        plot_bgcolor=SURFACE,
        font=dict(family=FONT, size=13, color=INK_2),
        showlegend=legend,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0, title=None, font=dict(color=INK_2)),
        hoverlabel=dict(bgcolor=SURFACE, bordercolor=GRID, font=dict(family=FONT, size=13, color=INK)),
    )
    fig.update_xaxes(zeroline=False, automargin=True, tickfont=dict(color=INK_2))
    fig.update_yaxes(zeroline=False, automargin=True, tickfont=dict(color=INK_2))
    return fig


def views_trend(wide: pd.DataFrame, colors: dict[str, str]) -> go.Figure:
    """Lines of views per window. A dot with a surface ring marks the newest value of each line."""
    fig = go.Figure()
    for name in wide.columns:
        fig.add_scatter(
            x=wide.index, y=wide[name], name=name, mode="lines",
            line=dict(color=colors[name], width=2), hovertemplate="%{y:,}",
        )
    for name in wide.columns:
        fig.add_scatter(
            x=[wide.index[-1]], y=[wide[name].iloc[-1]], mode="markers", showlegend=False, hoverinfo="skip",
            marker=dict(color=colors[name], size=9, line=dict(color=SURFACE, width=2)),
        )
    _layout(fig, 340, legend=len(wide.columns) > 1)
    fig.update_layout(hovermode="x unified")
    fig.update_xaxes(
        showgrid=False, showline=True, linecolor=AXIS, linewidth=1, ticks="outside", tickcolor=AXIS,
        tickformat="%H:%M<br>%d %b", hoverformat="%d %b, %H:%M",
    )
    fig.update_yaxes(
        showgrid=True, gridcolor=GRID, gridwidth=1, showline=False, rangemode="tozero", automargin=True,
        tickformat=_tick_format(float(wide.to_numpy().max())),
        title=dict(text="Views per 10-minute window", font=dict(size=12)),
    )
    return fig


def _bars(labels: list[str], values: list[int], colors, hover: str, texts: list[str], headroom: float = 1.25) -> go.Figure:
    fig = go.Figure(go.Bar(
        x=values, y=labels, orientation="h", width=BAR_THICKNESS, marker=dict(color=colors),
        text=texts, textposition="outside", textfont=dict(color=INK, size=13), cliponaxis=False,
        hovertemplate=hover,
    ))
    _layout(fig, max(len(labels), 1) * ROW_HEIGHT + AXIS_BAND)
    fig.update_xaxes(
        showgrid=True, gridcolor=GRID, gridwidth=1, showline=False, rangemode="tozero",
        range=[0, max(values + [1]) * headroom], tickformat=_tick_format(float(max(values + [1]))),
    )
    fig.update_yaxes(
        type="category",  # labels such as "#1004856" would otherwise be read as numbers
        autorange="reversed", showgrid=False, showline=True, linecolor=AXIS, linewidth=1, ticks="",
    )
    return fig


def ranked_bars(labels: list[str], values: list[int], unit: str, color: str = CATEGORICAL[0]) -> go.Figure:
    """Horizontal bars, largest first, one color: the value is the length, never the hue."""
    return _bars(labels, values, color, f"%{{y}}<br>%{{x:,}} {unit}<extra></extra>", [f"{v:,}" for v in values])


def funnel(stages: list[tuple[str, int]]) -> go.Figure:
    """Stages as bars on an ordinal ramp, each labeled with its count and its share of the first stage."""
    labels = [name for name, _ in stages]
    values = [count for _, count in stages]
    first = values[0] if values and values[0] else 1
    texts = [f"{v:,}  ({v / first:.1%})" for v in values]
    return _bars(labels, values, FUNNEL[: len(values)], "%{y}<br>%{x:,} events<extra></extra>", texts, headroom=1.6)


def error_vs_memory(summary: pd.DataFrame, color: str) -> go.Figure:
    """Mean relative error against memory for one structure; one point per parameter value."""
    summary = summary.sort_values("memory_bytes")
    labels = [f"{param} = {value:g}" for param, value in zip(summary["param"], summary["value"])]
    fig = go.Figure(go.Scatter(
        x=summary["memory_bytes"], y=summary["mean_error_pct"], mode="lines+markers+text",
        text=labels, textposition="top right", textfont=dict(color=INK_2, size=12),
        line=dict(color=color, width=2), marker=dict(color=color, size=9, line=dict(color=SURFACE, width=2)),
        hovertemplate="%{text}<br>%{x:,.0f} bytes<br>%{y:.3f}% error<extra></extra>", cliponaxis=False,
    ))
    _layout(fig, 300)
    low, high = math.log10(summary["memory_bytes"].min()), math.log10(summary["memory_bytes"].max())
    fig.update_xaxes(
        type="log", range=[low - 0.25, high + 0.6],  # room for the first and last labels
        dtick=1, tickformat="~s",  # one label per power of ten
        showgrid=False, showline=True, linecolor=AXIS, ticks="outside", tickcolor=AXIS,
        title=dict(text="Memory in bytes (log scale)", font=dict(size=12)),
    )
    fig.update_yaxes(
        showgrid=True, gridcolor=GRID, gridwidth=1, showline=False, rangemode="tozero", automargin=True,
        title=dict(text="Mean relative error (%)", font=dict(size=12)),
    )
    return fig
