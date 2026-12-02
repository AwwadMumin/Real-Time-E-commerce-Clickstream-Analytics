"""Fill a development MongoDB database with data in the shapes of docs/CONTRACTS.md.

Use it to work on the dashboard before the streaming job writes everything. window_metrics is computed from
the CSV. top_products, alerts and pds_evaluation are DEMO values, not real results: the first two are
derived from the CSV with noise, the evaluation is made up.

    python scripts/seed_dashboard_data.py
    python scripts/seed_dashboard_data.py --file data/raw/sample_5M.csv --limit 300000
    MONGO_DB=clickstream_dev streamlit run dashboard/app.py

The database name must end in _dev, and the database is emptied first, so real results cannot be overwritten.
"""
import argparse
import math
import random
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd
from pymongo import MongoClient

sys.path.append(str(Path(__file__).resolve().parents[1]))
from common import config  # noqa: E402

WINDOW = pd.Timedelta(minutes=10)
CMS_WIDTH, CMS_DEPTH = 2719, 5  # docs/CONTRACTS.md, top_products

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--file", default="data/sample/events_sample.csv")
p.add_argument("--limit", type=int, default=None, help="read only the first N rows")
p.add_argument("--db", default="clickstream_dev")
p.add_argument("--uri", default=config.MONGO_URI)
p.add_argument("--abandon-threshold", type=float, default=0.5, help="demo alert rule; the real one is 0.70")
p.add_argument("--min-carts", type=int, default=20, help="demo alert rule; the real one is 50")
args = p.parse_args()

if not args.db.endswith("_dev"):
    sys.exit(f"Refusing to empty '{args.db}': the database name must end in _dev.")

df = pd.read_csv(args.file, nrows=args.limit, usecols=[
    "event_time", "event_type", "product_id", "category_code", "user_id", "user_session"])
df["ts"] = pd.to_datetime(df["event_time"].str.replace(" UTC", "", regex=False))
df = df.drop_duplicates(["user_session", "ts", "event_type", "product_id"])  # what de-duplication removes
df["category"] = df["category_code"].fillna("unknown")
df["start"] = df["ts"].dt.floor("10min")
df = df[df["start"] < df["start"].max()]  # the last window is usually cut off; the streaming job writes closed windows only


def py(ts: pd.Timestamp):
    return ts.to_pydatetime()


# window_metrics: exact counts; distinct_users_hll is the exact count too (the real one is an estimate)
by_type = df.groupby(["start", "category", "event_type"]).size().unstack("event_type", fill_value=0)
users = df.groupby(["start", "category"])["user_id"].nunique()
window_metrics = [
    {
        "window_start": py(start), "window_end": py(start + WINDOW), "category": category,
        "views": int(row.get("view", 0)), "carts": int(row.get("cart", 0)), "purchases": int(row.get("purchase", 0)),
        "distinct_users_hll": int(users[(start, category)]),
    }
    for (start, category), row in by_type.iterrows()
]

# top_products: exact top 10 views per window, with a small positive error like a Count-Min Sketch has
rng = random.Random(7)
views = df[df["event_type"] == "view"]
top_products = []
for start, group in views.groupby("start"):
    top = group["product_id"].value_counts().head(10)
    top_products.append({
        "window_start": py(start), "window_end": py(start + WINDOW),
        "top": [{"product_id": int(pid), "est_views": int(n) + rng.randint(0, 3)} for pid, n in top.items()],
        "cms": {"width": CMS_WIDTH, "depth": CMS_DEPTH},
    })

# alerts: 30-minute windows sliding by 5 minutes, per category
events = df[df["event_type"].isin(["cart", "purchase"])]
buckets = events.groupby(["category", events["ts"].dt.floor("5min"), "event_type"]).size().unstack("event_type", fill_value=0)
buckets = buckets.reindex(columns=["cart", "purchase"], fill_value=0)
grid = pd.date_range(df["ts"].min().floor("5min"), df["ts"].max().floor("5min"), freq="5min")
alerts = []
for category, group in buckets.groupby(level=0):
    rolling = group.droplevel(0).reindex(grid, fill_value=0).rolling(6).sum().dropna()
    for last_bucket, row in rolling.iterrows():
        carts, purchases = int(row["cart"]), int(row["purchase"])
        if carts < args.min_carts or 1 - purchases / carts <= args.abandon_threshold:
            continue
        start = last_bucket - pd.Timedelta(minutes=25)
        alerts.append({
            "window_start": py(start), "window_end": py(start + pd.Timedelta(minutes=30)), "category": category,
            "carts": carts, "purchases": purchases, "abandon_rate": round(1 - purchases / carts, 3),
            "created_at": py(start + pd.Timedelta(minutes=30)),
        })

# pds_evaluation: made-up errors; the HyperLogLog memory is the size of Spark's real buffer
first_window = py(df["start"].min())
hll_memory = {0.01: 13112, 0.02: 3280, 0.05: 416}
evaluation = []
for rsd, memory in hll_memory.items():
    for category in df["category"].value_counts().head(8).index:
        exact = rng.randint(200, 3000)
        error = abs(rng.gauss(0, rsd * 0.6))
        evaluation.append({
            "structure": "HLL", "params": {"rsd": rsd}, "window_start": first_window, "key": category,
            "approx": round(exact * (1 + rng.choice([-1, 1]) * error)), "exact": exact, "rel_error": round(error, 5),
            "memory_bytes": memory, "time_ms": round(rng.uniform(5, 30), 1),
        })
for epsilon in (0.01, 0.001, 0.0001):
    width = math.ceil(math.e / epsilon)
    for _ in range(8):
        exact = rng.randint(200, 3000)
        error = abs(rng.gauss(0, epsilon * 8))
        evaluation.append({
            "structure": "CMS", "params": {"epsilon": epsilon}, "window_start": first_window,
            "key": rng.randint(1_000_000, 9_999_999), "approx": round(exact * (1 + error)), "exact": exact,
            "rel_error": round(error, 5), "memory_bytes": width * CMS_DEPTH * 4, "time_ms": round(rng.uniform(1, 12), 1),
        })

client = MongoClient(args.uri)
client.drop_database(args.db)
db = client[args.db]
for name, docs in (
    (config.COL_WINDOW_METRICS, window_metrics), (config.COL_TOP_PRODUCTS, top_products),
    (config.COL_ALERTS, alerts), (config.COL_PDS_EVAL, evaluation),
):
    if docs:
        db[name].insert_many(docs)
    print(f"{args.db}.{name}: {len(docs):,} documents")
print(f"\nRun the dashboard on it:\n  MONGO_DB={args.db} streamlit run dashboard/app.py")
