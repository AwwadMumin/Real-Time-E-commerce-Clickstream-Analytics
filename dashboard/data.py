"""Loading and shaping the data the dashboard shows.

No Streamlit and no Plotly in this module, so everything here can be tested with plain pandas.
Collection and field names follow docs/CONTRACTS.md.
"""
from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd

from common import config

# Length of one window in window_metrics (docs/CONTRACTS.md section 3).
WINDOW = timedelta(minutes=10)

RANGES: dict[str, timedelta | None] = {
    "Last hour": timedelta(hours=1),
    "Last 6 hours": timedelta(hours=6),
    "Last 24 hours": timedelta(hours=24),
    "All data": None,
}

OTHER = "All other categories"

METRIC_COLUMNS = ["window_start", "window_end", "category", "views", "carts", "purchases", "distinct_users_hll"]
COUNT_COLUMNS = ["views", "carts", "purchases", "distinct_users_hll"]
ALERT_COLUMNS = ["window_start", "window_end", "category", "carts", "purchases", "abandon_rate", "created_at"]
PDS_COLUMNS = ["structure", "param", "value", "rel_error", "memory_bytes", "time_ms"]
COLLECTIONS = [
    config.COL_EVENTS_CLEAN,
    config.COL_WINDOW_METRICS,
    config.COL_TOP_PRODUCTS,
    config.COL_ALERTS,
    config.COL_PDS_EVAL,
]


# --- time ranges ---------------------------------------------------------------------------------------

def period_bounds(latest_end: datetime, label: str) -> tuple[datetime | None, datetime]:
    """The selected period as (start, end). The period ends at the newest window in the data, because
    event time comes from the replayed dataset and has nothing to do with the wall clock. No start = all data."""
    span = RANGES[label]
    return (None if span is None else latest_end - span), latest_end


def previous_since(start: datetime | None, end: datetime) -> datetime | None:
    """Start of the period of the same length right before [start, end); None when there is no start."""
    return None if start is None else start - (end - start)


def split_periods(df: pd.DataFrame, start: datetime | None, end: datetime) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(current, previous) windows. `df` must reach back at least to previous_since()."""
    if start is None:
        return df, df.iloc[0:0]
    previous_start = start - (end - start)
    current = df[df["window_start"] >= start]
    previous = df[(df["window_start"] >= previous_start) & (df["window_start"] < start)]
    return current, previous


# --- window_metrics ------------------------------------------------------------------------------------

def normalize_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """One dtype per column, every contract column present, even for an empty collection."""
    df = df.reindex(columns=METRIC_COLUMNS)
    df["window_start"] = pd.to_datetime(df["window_start"])
    df["window_end"] = pd.to_datetime(df["window_end"])
    df["category"] = df["category"].fillna("unknown")
    for column in COUNT_COLUMNS:
        df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0).astype("int64")
    return df


def latest_window_end(db) -> datetime | None:
    doc = db[config.COL_WINDOW_METRICS].find_one({}, {"window_end": 1}, sort=[("window_end", -1)])
    return doc["window_end"] if doc else None


def load_metrics(db, since: datetime | None = None) -> pd.DataFrame:
    query = {"window_start": {"$gte": since}} if since is not None else {}
    projection = {"_id": 0, **{column: 1 for column in METRIC_COLUMNS}}
    docs = list(db[config.COL_WINDOW_METRICS].find(query, projection))
    return normalize_metrics(pd.DataFrame(docs))


def category_ranking(db) -> list[str]:
    """Categories by total views over all the data, largest first. Colors follow this ranking, so a filter
    never repaints a category."""
    pipeline = [
        {"$group": {"_id": "$category", "views": {"$sum": "$views"}}},
        {"$sort": {"views": -1, "_id": 1}},
    ]
    return [doc["_id"] for doc in db[config.COL_WINDOW_METRICS].aggregate(pipeline) if doc["_id"]]


def totals(df: pd.DataFrame) -> dict:
    views, carts, purchases = (int(df[c].sum()) for c in ("views", "carts", "purchases"))
    return {
        "views": views,
        "carts": carts,
        "purchases": purchases,
        "conversion": purchases / views if views else None,
    }


def relative_change(current: float | None, previous: float | None) -> float | None:
    if current is None or not previous:
        return None
    return (current - previous) / previous


def category_table(df: pd.DataFrame) -> pd.DataFrame:
    columns = ["category", "views", "carts", "purchases", "conversion", "peak_visitors"]
    if df.empty:
        return pd.DataFrame(columns=columns)
    table = df.groupby("category", as_index=False).agg(
        views=("views", "sum"),
        carts=("carts", "sum"),
        purchases=("purchases", "sum"),
        peak_visitors=("distinct_users_hll", "max"),
    )
    table["conversion"] = table["purchases"] / table["views"].where(table["views"] > 0)
    return table.sort_values(["views", "category"], ascending=[False, True]).reset_index(drop=True)[columns]


def trend_series(df: pd.DataFrame, ranking: list[str], slots: int = 8, max_named: int = 5) -> pd.DataFrame:
    """Views per window as one column per series. Only the `slots` largest categories overall have a color of
    their own; of those, the `max_named` biggest in this period are drawn. Everything else is summed into OTHER."""
    if df.empty:
        return pd.DataFrame()
    eligible = set(ranking[:slots])
    in_period = df.groupby("category")["views"].sum().sort_values(ascending=False)
    named = [category for category in in_period.index if category in eligible][:max_named]

    folded = df.assign(series=df["category"].where(df["category"].isin(named), OTHER))
    wide = folded.pivot_table(index="window_start", columns="series", values="views", aggfunc="sum", fill_value=0)
    # a window with no events at all is a zero, not a gap
    wide = wide.reindex(pd.date_range(wide.index.min(), wide.index.max(), freq=WINDOW), fill_value=0)
    return wide[named + ([OTHER] if OTHER in wide.columns else [])]


# --- top_products --------------------------------------------------------------------------------------

def load_top_products(db, limit: int = 60) -> list[dict]:
    return list(db[config.COL_TOP_PRODUCTS].find({}, {"_id": 0}).sort("window_start", -1).limit(limit))


def top_products_frame(doc: dict) -> pd.DataFrame:
    rows = [{"product": f"#{item['product_id']}", "est_views": int(item["est_views"])} for item in doc.get("top", [])]
    frame = pd.DataFrame(rows, columns=["product", "est_views"])
    return frame.sort_values("est_views", ascending=False).reset_index(drop=True)


# --- alerts --------------------------------------------------------------------------------------------

def load_alerts(db, since: datetime | None = None, limit: int = 500) -> pd.DataFrame:
    query = {"window_start": {"$gte": since}} if since is not None else {}
    docs = list(db[config.COL_ALERTS].find(query, {"_id": 0}).sort("window_start", -1).limit(limit))
    df = pd.DataFrame(docs).reindex(columns=ALERT_COLUMNS)
    for column in ("window_start", "window_end", "created_at"):
        df[column] = pd.to_datetime(df[column])
    df["abandon_pct"] = pd.to_numeric(df["abandon_rate"], errors="coerce") * 100
    return df


# --- pds_evaluation ------------------------------------------------------------------------------------

SUMMARY_COLUMNS = ["structure", "param", "value", "mean_error_pct", "memory_bytes", "time_ms", "samples"]


def flatten_pds(docs: list[dict]) -> pd.DataFrame:
    """One row per evaluation document; `params` ({"rsd": 0.02}) becomes param/value columns."""
    rows = []
    for doc in docs:
        name, value = next(iter((doc.get("params") or {}).items()), (None, None))
        rows.append({
            "structure": doc.get("structure"),
            "param": name,
            "value": value,
            "rel_error": doc.get("rel_error"),
            "memory_bytes": doc.get("memory_bytes"),
            "time_ms": doc.get("time_ms"),
        })
    return pd.DataFrame(rows, columns=PDS_COLUMNS)


def load_pds_summary(db) -> pd.DataFrame:
    """Same columns as pds_summary, but grouped inside MongoDB: an evaluation of the 5M sample has about
    200,000 documents, and fetching them all on every refresh takes too long."""
    groups = db[config.COL_PDS_EVAL].aggregate([
        {"$group": {
            "_id": {"structure": "$structure", "params": "$params"},
            "mean_error": {"$avg": "$rel_error"},
            "memory_bytes": {"$max": "$memory_bytes"},  # fixed by the parameters
            "time_ms": {"$avg": "$time_ms"},
            "samples": {"$sum": 1},
        }},
    ], allowDiskUse=True)
    rows = []
    for group in groups:
        key = group.pop("_id")
        name, value = next(iter((key.get("params") or {}).items()), (None, None))
        rows.append({"structure": key.get("structure"), "param": name, "value": value,
                     "mean_error_pct": group.pop("mean_error") * 100, **group})
    summary = pd.DataFrame(rows, columns=SUMMARY_COLUMNS)
    return summary.sort_values(["structure", "memory_bytes"]).reset_index(drop=True)


def pds_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Mean error, memory and time per structure and parameter value, smallest memory first."""
    if df.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)
    summary = df.groupby(["structure", "param", "value"], as_index=False).agg(
        mean_error=("rel_error", "mean"),
        memory_bytes=("memory_bytes", "median"),
        time_ms=("time_ms", "mean"),
        samples=("rel_error", "size"),
    )
    summary["mean_error_pct"] = summary["mean_error"] * 100
    return summary.sort_values(["structure", "memory_bytes"]).reset_index(drop=True)[SUMMARY_COLUMNS]


# --- status --------------------------------------------------------------------------------------------

def collection_counts(db) -> dict[str, int]:
    return {name: db[name].estimated_document_count() for name in COLLECTIONS}


def is_demo_db(name: str) -> bool:
    """Databases ending in _dev are filled by scripts/seed_dashboard_data.py, not by the streaming job."""
    return name.endswith("_dev")
