"""Streamlit dashboard over MongoDB.                                          Owner: Mu'min

Run from repo root:  streamlit run dashboard/app.py

Reads window_metrics, top_products, alerts and pds_evaluation (docs/CONTRACTS.md). Each section says
which part of the pipeline fills it while its collection is still empty.
"""
import sys
from pathlib import Path

import pandas as pd
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

sys.path.append(str(Path(__file__).resolve().parents[1]))
from common import config  # noqa: E402
from dashboard import charts, data  # noqa: E402

st.set_page_config(page_title="Clickstream Analytics", layout="wide")
st.markdown(
    """
    <style>
    .block-container {padding-top: 2rem; padding-bottom: 3rem; max-width: 1280px;}
    [data-testid="stMetric"] {background: #ffffff; border: 1px solid #e7e7e7; border-radius: 8px; padding: 14px 16px;}
    [data-testid="stMetricLabel"], [data-testid="stMetricValue"] {color: #191919;}
    h2, h3 {font-weight: 600;}
    </style>
    """,
    unsafe_allow_html=True,
)

PLOT_CONFIG = {"displayModeBar": False}


@st.cache_resource
def client() -> MongoClient:
    return MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=3000)


def db():
    return client()[config.MONGO_DB]


@st.cache_data(ttl=30, show_spinner=False)
def category_ranking(database: str) -> list[str]:
    return data.category_ranking(client()[database])


@st.cache_data(ttl=60, show_spinner=False)
def evaluation_summary(database: str) -> pd.DataFrame:
    return data.load_pds_summary(client()[database])


def plot(fig) -> None:
    st.plotly_chart(fig, use_container_width=True, theme=None, config=PLOT_CONFIG)


def when(ts) -> str:
    return pd.Timestamp(ts).strftime("%d %b %H:%M")


def count_text(counts: dict[str, int]) -> str:
    return "  ·  ".join(f"{'✓' if n else '○'} {name} {n:,}" if n else f"○ {name} empty" for name, n in counts.items())


def change_text(change: float | None) -> str | None:
    return None if change is None else f"{change:+.1%}"


def section(title: str, caption: str) -> None:
    st.subheader(title)
    st.caption(caption)


def table_view(frame: pd.DataFrame, **kwargs) -> None:
    with st.expander("Table view"):
        st.dataframe(frame, use_container_width=True, hide_index=True, **kwargs)


# --- page ------------------------------------------------------------------------------------------------

st.title("Real-Time E-commerce Clickstream Analytics")

try:
    latest = data.latest_window_end(db())
    ranking = category_ranking(config.MONGO_DB)
    counts = data.collection_counts(db())
except PyMongoError:
    st.error(f"Cannot reach MongoDB at {config.MONGO_URI}. Start it with `docker compose up -d`.")
    st.stop()

if data.is_demo_db(config.MONGO_DB):
    st.warning(
        f"Demo data: the `{config.MONGO_DB}` database was filled by `scripts/seed_dashboard_data.py`. "
        "Top products, alerts and the evaluation are made-up values, not results."
    )
st.caption(count_text(counts))

if latest is None:
    st.info(
        "No data in window_metrics yet. Start the producer and the streaming job (see the README), "
        "or load demo data with `scripts/seed_dashboard_data.py`."
    )
    st.stop()

# One filter row above everything it scopes.
col_range, col_categories, col_live, col_every = st.columns([1.2, 2.6, 1.5, 1.1])
range_label = col_range.selectbox("Time range", list(data.RANGES), index=1)
selected = col_categories.multiselect(
    "Categories", ranking, placeholder="All categories",
    help="Each of the 8 largest categories keeps its own color; the rest are drawn together in gray.",
)
live = col_live.toggle("Auto-refresh", value=True)
every = col_every.selectbox("Every", [1, 2, 5, 10, 30, 60], index=1, format_func=lambda s: f"{s} s", disabled=not live)


def dashboard(range_label: str, selected: tuple, ranking: list[str]) -> None:
    latest = data.latest_window_end(db())
    start, end = data.period_bounds(latest, range_label)
    loaded = data.load_metrics(db(), data.previous_since(start, end) or start)
    if selected:
        loaded = loaded[loaded["category"].isin(selected)]
    current, previous = data.split_periods(loaded, start, end)

    first = current["window_start"].min() if not current.empty else end
    st.caption(
        f"Event time, UTC. Windows from {when(first)} to {when(end)} "
        f"({current['window_start'].nunique()} windows). The period ends at the newest window in the data."
    )

    # --- headline numbers ---
    now, before = data.totals(current), data.totals(previous)
    has_previous = not previous.empty
    tiles = st.columns(4)
    for tile, key, label in zip(tiles, ("views", "carts", "purchases"), ("Views", "Carts", "Purchases")):
        change = data.relative_change(now[key], before[key]) if has_previous else None
        tile.metric(label, f"{now[key]:,}", delta=change_text(change))
    conversion = "—" if now["conversion"] is None else f"{now['conversion']:.2%}"
    points = None
    if has_previous and now["conversion"] is not None and before["conversion"] is not None:
        points = f"{(now['conversion'] - before['conversion']) * 100:+.2f} pp"
    tiles[3].metric("Conversion", conversion, delta=points, help="Purchases divided by views.")
    if has_previous:
        st.caption("Changes compare with the previous period of the same length.")

    # --- views over time ---
    section("Views over time", "Views per 10-minute window. Hover for the exact values of every line.")
    wide = data.trend_series(current, ranking)
    if wide.empty:
        st.info("No windows in this period for the selected categories.")
    else:
        with st.container(border=True):
            plot(charts.views_trend(wide, {name: charts.series_color(name, ranking) for name in wide.columns}))
        table_view(wide.rename_axis("window_start").reset_index())

    # --- funnel and categories ---
    left, right = st.columns(2)
    with left:
        section("Funnel", "Events, not users: a purchase does not need a cart event first.")
        with st.container(border=True):
            plot(charts.funnel([("Views", now["views"]), ("Carts", now["carts"]), ("Purchases", now["purchases"])]))
    table = data.category_table(current)
    with right:
        section("Top categories", "The 10 categories with the most views in this period.")
        with st.container(border=True):
            top = table.head(10)
            plot(charts.ranked_bars(top["category"].tolist(), top["views"].tolist(), "views"))
    table_view(
        table.assign(conversion_pct=table["conversion"] * 100).drop(columns="conversion"),
        column_config={
            "conversion_pct": st.column_config.NumberColumn("conversion", format="%.2f%%"),
            "peak_visitors": st.column_config.NumberColumn("visitors in busiest window"),
        },
    )

    # --- trending products ---
    section("Trending products", "Top 10 most-viewed products of a window, estimated with the Count-Min Sketch.")
    products = data.load_top_products(db())
    if not products:
        st.info("No data in top_products yet. It is written by the streaming job once `TopProducts` is enabled.")
    else:
        labels = {when(doc["window_start"]) + " – " + pd.Timestamp(doc["window_end"]).strftime("%H:%M"): doc
                  for doc in products}
        choice = st.columns([1, 3])[0].selectbox("Window", list(labels), key="products_window")
        doc = labels[choice]
        frame = data.top_products_frame(doc)
        with st.container(border=True):
            plot(charts.ranked_bars(frame["product"].tolist(), frame["est_views"].tolist(), "estimated views"))
        if doc.get("cms"):
            st.caption(f"Sketch size: {doc['cms'].get('width'):,} columns × {doc['cms'].get('depth')} rows.")
        table_view(frame)

    # --- alerts ---
    section(
        "Cart-abandonment alerts",
        "A category is listed when its abandonment rate is above 70% with at least 50 carts in a 30-minute window.",
    )
    alerts = data.load_alerts(db(), start)
    if selected:
        alerts = alerts[alerts["category"].isin(selected)]
    if alerts.empty:
        st.info("No alerts in this period.")
    else:
        n_alerts, n_categories = len(alerts), alerts["category"].nunique()
        st.caption(f"{n_alerts:,} alert{'' if n_alerts == 1 else 's'} across "
                   f"{n_categories} categor{'y' if n_categories == 1 else 'ies'}.")
        shown = alerts.assign(window=alerts["window_start"].map(when))[
            ["window", "category", "carts", "purchases", "abandon_pct"]
        ]
        st.dataframe(
            shown, use_container_width=True, hide_index=True,
            column_config={
                "abandon_pct": st.column_config.ProgressColumn(
                    "⚠ abandonment", min_value=0, max_value=100, format="%.0f%%"),
            },
        )

    # --- probabilistic data structures ---
    section(
        "Probabilistic data structures",
        "Error against memory, compared with exact results. A point further left uses less memory.",
    )
    summary = evaluation_summary(config.MONGO_DB)
    if summary.empty:
        st.info("No data in pds_evaluation yet. It is written by `pds/Evaluation.scala`.")
    else:
        hll, cms = st.columns(2)
        for column, structure, title, color in (
            (hll, "HLL", "HyperLogLog: distinct visitors", charts.CATEGORICAL[0]),
            (cms, "CMS", "Count-Min Sketch: product counts", charts.CATEGORICAL[1]),
        ):
            with column:
                st.markdown(f"**{title}**")
                part = summary[summary["structure"] == structure]
                if part.empty:
                    st.info(f"No {structure} results yet.")
                else:
                    with st.container(border=True):
                        plot(charts.error_vs_memory(part, color))
        table_view(summary)


refresh = every if live else None
st.fragment(run_every=refresh)(dashboard)(range_label, tuple(selected), ranking)
