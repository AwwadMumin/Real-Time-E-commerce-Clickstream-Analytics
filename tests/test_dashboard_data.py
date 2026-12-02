from datetime import datetime, timedelta

import pandas as pd

from dashboard import charts, data

T0 = datetime(2019, 10, 1, 12, 0)


def metrics(rows):
    """rows: (minutes after T0, category, views, carts, purchases, visitors)"""
    return data.normalize_metrics(pd.DataFrame([
        {"window_start": T0 + timedelta(minutes=m), "window_end": T0 + timedelta(minutes=m + 10),
         "category": c, "views": v, "carts": ca, "purchases": p, "distinct_users_hll": u}
        for m, c, v, ca, p, u in rows
    ]))


def test_period_ends_at_the_newest_window():
    end = T0 + timedelta(hours=5)
    assert data.period_bounds(end, "Last hour") == (end - timedelta(hours=1), end)
    assert data.period_bounds(end, "All data") == (None, end)


def test_previous_period_has_the_same_length():
    start, end = T0, T0 + timedelta(hours=6)
    assert data.previous_since(start, end) == T0 - timedelta(hours=6)
    assert data.previous_since(None, end) is None


def test_split_periods_does_not_overlap():
    df = metrics([(-80, "a", 9, 0, 0, 1), (-60, "a", 1, 0, 0, 1), (-10, "a", 2, 0, 0, 1), (0, "a", 3, 0, 0, 1), (50, "a", 4, 0, 0, 1)])
    current, previous = data.split_periods(df, T0, T0 + timedelta(hours=1))
    assert current["views"].tolist() == [3, 4]
    assert previous["views"].tolist() == [1, 2]


def test_totals_and_conversion():
    t = data.totals(metrics([(0, "a", 100, 10, 5, 3), (10, "b", 100, 0, 0, 2)]))
    assert (t["views"], t["carts"], t["purchases"]) == (200, 10, 5)
    assert t["conversion"] == 5 / 200
    assert data.totals(metrics([]))["conversion"] is None


def test_relative_change_has_no_value_without_a_baseline():
    assert data.relative_change(150, 100) == 0.5
    assert data.relative_change(10, 0) is None
    assert data.relative_change(None, 5) is None


def test_category_table_is_sorted_by_views():
    table = data.category_table(metrics([(0, "a", 10, 1, 1, 5), (0, "b", 30, 2, 0, 9), (10, "a", 10, 1, 0, 7)]))
    assert table["category"].tolist() == ["b", "a"]
    assert table.loc[table["category"] == "a", "peak_visitors"].item() == 7
    assert table.loc[table["category"] == "b", "conversion"].item() == 0


def test_trend_folds_small_categories_and_keeps_empty_windows():
    df = metrics([(0, "a", 10, 0, 0, 1), (0, "b", 5, 0, 0, 1), (0, "tiny", 1, 0, 0, 1), (30, "a", 10, 0, 0, 1)])
    wide = data.trend_series(df, ranking=["a", "b"], slots=2, max_named=5)
    assert list(wide.columns) == ["a", "b", data.OTHER]
    assert len(wide) == 4  # 12:00, 12:10, 12:20, 12:30: the quiet windows are zeros
    assert wide.loc[T0, data.OTHER] == 1
    assert wide.loc[T0 + timedelta(minutes=10), "a"] == 0


def test_a_category_keeps_its_color_whatever_the_filter():
    ranking = ["a", "b", "c"]
    assert charts.series_color("b", ranking) == charts.CATEGORICAL[1]
    assert charts.series_color("b", ranking) == charts.series_color("b", ranking[:2] + ["x"])
    assert charts.series_color("unknown-category", ranking) == charts.NEUTRAL
    assert charts.series_color(data.OTHER, ranking) == charts.NEUTRAL


def test_only_the_largest_categories_get_a_color():
    ranking = [f"c{i}" for i in range(12)]
    assert charts.series_color("c7", ranking) == charts.CATEGORICAL[7]
    assert charts.series_color("c8", ranking) == charts.NEUTRAL


def test_top_products_are_ranked():
    frame = data.top_products_frame({"top": [{"product_id": 2, "est_views": 5}, {"product_id": 1, "est_views": 9}]})
    assert frame["product"].tolist() == ["#1", "#2"]


def test_pds_documents_are_flattened_and_summarized():
    docs = [
        {"structure": "HLL", "params": {"rsd": 0.02}, "rel_error": 0.02, "memory_bytes": 3280, "time_ms": 10},
        {"structure": "HLL", "params": {"rsd": 0.02}, "rel_error": 0.04, "memory_bytes": 3280, "time_ms": 20},
        {"structure": "HLL", "params": {"rsd": 0.05}, "rel_error": 0.05, "memory_bytes": 416, "time_ms": 5},
    ]
    summary = data.pds_summary(data.flatten_pds(docs))
    assert summary["value"].tolist() == [0.05, 0.02]  # smallest memory first
    assert abs(summary.loc[summary["value"] == 0.02, "mean_error_pct"].item() - 3.0) < 1e-9
    assert data.pds_summary(data.flatten_pds([])).empty


def test_demo_databases_are_recognised():
    assert data.is_demo_db("clickstream_dev")
    assert not data.is_demo_db("clickstream")
