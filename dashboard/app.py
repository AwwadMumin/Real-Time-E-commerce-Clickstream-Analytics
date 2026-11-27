"""Streamlit dashboard over MongoDB.                                          Owner: Mu'min

Run from repo root:  streamlit run dashboard/app.py
"""
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import MongoClient

sys.path.append(str(Path(__file__).resolve().parents[1]))
from common import config  # noqa: E402

st.set_page_config(page_title="Clickstream Analytics", layout="wide")
st.title("Real-Time E-commerce Clickstream Analytics")


@st.cache_resource
def db():
    return MongoClient(config.MONGO_URI)[config.MONGO_DB]


def load(collection: str, limit: int = 2000) -> pd.DataFrame:
    docs = list(db()[collection].find({}, {"_id": 0}).sort("window_start", -1).limit(limit))
    return pd.DataFrame(docs)


metrics = load(config.COL_WINDOW_METRICS)
if metrics.empty:
    st.info("No data in window_metrics yet. Start the producer and the streaming job.")
    st.stop()

# TODO(Mu'min): auto-refresh, category filter, top-products table, alerts panel, PDS error charts
c1, c2, c3 = st.columns(3)
c1.metric("Views (loaded windows)", f"{metrics['views'].sum():,}")
c2.metric("Carts", f"{metrics['carts'].sum():,}")
c3.metric("Purchases", f"{metrics['purchases'].sum():,}")

top_cats = metrics.groupby("category")["views"].sum().nlargest(8).index
st.plotly_chart(
    px.line(metrics[metrics["category"].isin(top_cats)].sort_values("window_start"),
            x="window_start", y="views", color="category", title="Views per 10-minute window"),
    use_container_width=True,
)
