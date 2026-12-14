import argparse
import sys
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from pymongo import MongoClient


# ===========================
# Project configuration
# ===========================

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.config import MONGO_URI, MONGO_DB, COL_PDS_EVAL


# ===========================
# Read MongoDB results
# ===========================

def load_results(database):

    with MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    ) as client:

        client.admin.command("ping")

        documents = list(
            client[database][COL_PDS_EVAL].find(
                {},
                {"_id": 0}
            )
        )

    if not documents:
        raise RuntimeError("No evaluation results found")

    df = pd.json_normalize(documents)

    print(f"Database: {database}")
    print(f"Total documents: {len(df)}")

    hll = df[df["structure"] == "HLL"].copy()
    cms = df[df["structure"] == "CMS"].copy()

    if hll.empty or cms.empty:
        raise RuntimeError("Both HLL and CMS results are required")

    print(f"HLL documents: {len(hll)}")
    print(f"CMS documents: {len(cms)}")

    return hll, cms


# ===========================
# HLL summary
# ===========================

def summarize_hll(hll):

    summary = (
        hll.groupby("params.rsd")
        .agg(
            samples=("rel_error", "size"),
            mean_error=("rel_error", "mean"),
            max_error=("rel_error", "max"),
            memory_bytes=("memory_bytes", "max"),
            time_ms=("time_ms", "median"),
            exact_time_ms=("exact_time_ms", "median"),
            exact_memory_bytes=("exact_memory_bytes", "mean")
        )
        .reset_index()
        .rename(columns={"params.rsd": "parameter"})
    )

    summary["mean_error_pct"] = summary["mean_error"] * 100
    summary["max_error_pct"] = summary["max_error"] * 100

    summary["structure"] = "HLL"
    summary["parameter_name"] = "RSD"

    return summary


# ===========================
# CMS summary
# ===========================

def summarize_cms(cms):

    # Each window contains several products.
    # Avoid counting window-level metrics repeatedly.

    windows = cms.drop_duplicates(
        subset=["params.epsilon", "window_start"]
    )

    summary = (
        windows.groupby("params.epsilon")
        .agg(
            samples=("window_start", "size"),
            mean_error=("mean_relative_error", "mean"),
            precision=("top10_precision", "mean"),
            memory_bytes=("memory_bytes", "max"),
            time_ms=("time_ms", "median"),
            exact_time_ms=("exact_time_ms", "median"),
            exact_memory_bytes=("exact_memory_bytes", "mean")
        )
        .reset_index()
        .rename(columns={"params.epsilon": "parameter"})
    )

    summary["mean_error_pct"] = summary["mean_error"] * 100
    summary["precision_pct"] = summary["precision"] * 100

    summary["structure"] = "CMS"
    summary["parameter_name"] = "Epsilon"

    return summary


# ===========================
# Save figure
# ===========================

def save_figure(fig, output, filename):

    path = output / filename

    fig.tight_layout()

    fig.savefig(
        path,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print(f"Saved: {path}")


# ===========================
# Error vs Memory
# ===========================

def plot_error_vs_memory(summary, structure, output, label):

    data = summary.sort_values("memory_bytes")

    fig, ax = plt.subplots(figsize=(9, 5))

    ax.plot(
        data["memory_bytes"],
        data["mean_error_pct"],
        marker="o",
        linewidth=2
    )

    for _, row in data.iterrows():

        ax.annotate(
            f'{row["parameter"]:g}',
            (
                row["memory_bytes"],
                row["mean_error_pct"]
            ),
            xytext=(0, 12),
            textcoords="offset points",
            ha="center"
        )

    ax.set_xscale("log")

    ax.set_title(f"{structure}: Error vs Memory\n{label}")
    ax.set_xlabel("Estimated sketch memory (bytes)")
    ax.set_ylabel("Mean relative error (%)")

    ax.set_ylim(0, data["mean_error_pct"].max() * 1.15)
    ax.grid(True, alpha=0.3)

    save_figure(
        fig,
        output,
        f"{structure.lower()}_error_vs_memory.png"
    )


# ===========================
# Execution Time
# ===========================

def plot_execution_time(summary, structure, output, label):

    data = summary.sort_values("parameter")

    labels = [
        f'{row["parameter_name"]}={row["parameter"]:g}'
        for _, row in data.iterrows()
    ]

    values = data["time_ms"].tolist()

    labels.append("Exact")
    values.append(data["exact_time_ms"].median())

    fig, ax = plt.subplots(figsize=(9, 5))

    bars = ax.bar(labels, values)

    ax.bar_label(
        bars,
        fmt="%.2f",
        padding=3
    )

    ax.set_title(f"{structure}: Execution Time\n{label}")
    ax.set_ylabel("Median query execution time (ms)")

    ax.set_ylim(0, max(values) * 1.2 + 1)
    ax.grid(axis="y", alpha=0.3)

    save_figure(
        fig,
        output,
        f"{structure.lower()}_execution_time.png"
    )


# ===========================
# Memory comparison
# ===========================

def plot_memory_comparison(summary, structure, output, label):

    data = summary.sort_values("parameter")

    labels = [
        f'{row["parameter_name"]}={row["parameter"]:g}'
        for _, row in data.iterrows()
    ]

    values = data["memory_bytes"].tolist()

    labels.append("Exact")
    values.append(data["exact_memory_bytes"].mean())

    fig, ax = plt.subplots(figsize=(9, 5))

    bars = ax.bar(labels, values)

    ax.bar_label(
        bars,
        fmt="%.0f",
        padding=3
    )

    ax.set_yscale("log")
    ax.set_title(f"{structure}: Estimated Memory\n{label}")
    ax.set_ylabel("Estimated memory (bytes)")

    ax.grid(axis="y", alpha=0.3)
    ax.margins(y=0.2)

    save_figure(
        fig,
        output,
        f"{structure.lower()}_memory_comparison.png"
    )


# ===========================
# CMS Top-10 Precision
# ===========================

def plot_cms_precision(summary, output, label):

    data = summary.sort_values("parameter")

    labels = [
        f"Epsilon={value:g}"
        for value in data["parameter"]
    ]

    fig, ax = plt.subplots(figsize=(9, 5))

    bars = ax.bar(
        labels,
        data["precision_pct"]
    )

    ax.bar_label(
        bars,
        fmt="%.2f%%",
        padding=3
    )

    ax.axhline(
        100,
        linestyle="--",
        label="Exact Top-10"
    )

    ax.set_title(f"CMS: Top-10 Precision\n{label}")
    ax.set_ylabel("Precision (%)")
    ax.set_ylim(0, 110)

    ax.legend()
    ax.grid(axis="y", alpha=0.3)

    save_figure(
        fig,
        output,
        "cms_top10_precision.png"
    )


# ===========================
# Main
# ===========================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--database",
        default=MONGO_DB
    )

    parser.add_argument(
        "--output",
        type=Path,
        required=True
    )

    parser.add_argument(
        "--label",
        required=True
    )

    args = parser.parse_args()

    output = args.output
    output.mkdir(parents=True, exist_ok=True)

    hll, cms = load_results(args.database)

    hll_summary = summarize_hll(hll)
    cms_summary = summarize_cms(cms)

    print("\n=== HLL Summary ===")
    print(hll_summary.to_string(index=False))

    print("\n=== CMS Summary ===")
    print(cms_summary.to_string(index=False))

    for structure, summary in [
        ("HLL", hll_summary),
        ("CMS", cms_summary)
    ]:

        plot_error_vs_memory(
            summary, structure, output, args.label
        )

        plot_execution_time(
            summary, structure, output, args.label
        )

        plot_memory_comparison(
            summary, structure, output, args.label
        )

    plot_cms_precision(
        cms_summary, output, args.label
    )

    combined = pd.concat(
        [hll_summary, cms_summary],
        ignore_index=True
    )

    combined["database"] = args.database
    combined["dataset_label"] = args.label

    combined.to_csv(
        output / "evaluation_summary.csv",
        index=False
    )

    print("\nAll evaluation figures generated successfully.")


if __name__ == "__main__":
    main()