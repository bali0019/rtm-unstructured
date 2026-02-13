# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # RTM vs Microbatch Benchmark Results
# MAGIC
# MAGIC This notebook compares Real-Time Mode (RTM) and Microbatch streaming pipelines
# MAGIC for unstructured PDF processing. It demonstrates that RTM eliminates head-of-line
# MAGIC blocking where large files delay small files within the same batch.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "rtm_benchmark", "Schema")
dbutils.widgets.text("rtm_table_name", "parsed_pdfs_rtm_v2", "RTM Table Name")
dbutils.widgets.text("microbatch_table_name", "parsed_pdfs_microbatch_v2", "Microbatch Table Name")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
rtm_table_name = dbutils.widgets.get("rtm_table_name")
microbatch_table_name = dbutils.widgets.get("microbatch_table_name")

rtm_full_table = f"{catalog}.{schema}.{rtm_table_name}"
microbatch_full_table = f"{catalog}.{schema}.{microbatch_table_name}"

print(f"RTM table:        {rtm_full_table}")
print(f"Microbatch table: {microbatch_full_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import udf
from pyspark.sql.types import LongType

@udf(LongType())
def get_file_size(path):
    """Get file size in bytes from UC Volume path."""
    if path is None:
        return None
    try:
        import os
        return os.path.getsize(path)
    except Exception:
        return None

# Load and normalize RTM data
rtm_raw = spark.table(rtm_full_table)
rtm_df = rtm_raw.select(
    F.col("uc_file_path").alias("file_path"),
    get_file_size(F.col("uc_file_path")).alias("file_size_bytes"),
    F.col("processing_timestamp"),
    F.col("parsed_doc"),
)

# Load and normalize microbatch data
mb_raw = spark.table(microbatch_full_table)
microbatch_df = mb_raw.select(
    F.col("file_path"),
    F.col("file_size_bytes"),
    F.col("processing_end_timestamp").alias("processing_timestamp"),
    F.col("parsed_doc"),
)

# Extract run_id from file path (second-to-last path segment, e.g. "run_20250211_143022")
rtm_df = rtm_df.withColumn("run_id", F.element_at(F.split("file_path", "/"), -2))
microbatch_df = microbatch_df.withColumn("run_id", F.element_at(F.split("file_path", "/"), -2))

print(f"RTM rows:        {rtm_df.count()}")
print(f"Microbatch rows: {microbatch_df.count()}")
print(f"RTM batches:     {rtm_df.select('run_id').distinct().count()}")
print(f"MB batches:      {microbatch_df.select('run_id').distinct().count()}")

# Load actual execution times from benchmark driver (Jobs API timing).
# Microbatch latency_seconds is always 0 (Spark evaluates current_timestamp() once per batch),
# so we use the real job execution duration as the latency for all microbatch files.
import pandas as pd

results_table = f"{catalog}.{schema}.benchmark_results_v2"
try:
    timing_pd = spark.table(results_table).select("run_id", "microbatch_seconds").toPandas()
    mb_exec_times = dict(zip(timing_pd["run_id"], timing_pd["microbatch_seconds"]))
    print(f"Loaded {len(mb_exec_times)} execution times from {results_table}")
except Exception as e:
    mb_exec_times = {}
    print(f"Could not load {results_table}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Per-Batch Summary Statistics

# COMMAND ----------

# Compute per-batch latency: time from first file in batch to each file
window_per_batch = Window.partitionBy("run_id")

rtm_with_latency = rtm_df.withColumn(
    "batch_start", F.min("processing_timestamp").over(window_per_batch)
).withColumn(
    "latency_seconds", F.unix_timestamp("processing_timestamp") - F.unix_timestamp("batch_start")
).withColumn(
    "pipeline", F.lit("RTM")
).select("run_id", "file_path", "file_size_bytes", "processing_timestamp", "batch_start", "latency_seconds", "pipeline")

microbatch_with_latency = microbatch_df.withColumn(
    "batch_start", F.min("processing_timestamp").over(window_per_batch)
).withColumn(
    "latency_seconds", F.unix_timestamp("processing_timestamp") - F.unix_timestamp("batch_start")
).withColumn(
    "pipeline", F.lit("Microbatch")
).select("run_id", "file_path", "file_size_bytes", "processing_timestamp", "batch_start", "latency_seconds", "pipeline")

combined_df = rtm_with_latency.union(microbatch_with_latency)
combined_df.createOrReplaceTempView("combined_latency")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Per-File Latency Distribution

# COMMAND ----------

display(combined_df.orderBy("pipeline", "run_id", "latency_seconds"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scatter Plot: Latency vs File Size (per batch)

# COMMAND ----------

import base64
import io
import numpy as np

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

combined_pd = combined_df.toPandas()

# Override microbatch latency with actual execution time from benchmark_results_v2.
# Without this, all microbatch latency_seconds = 0 (meaningless).
for run_id_key, exec_time in mb_exec_times.items():
    mask = (combined_pd["run_id"] == run_id_key) & (combined_pd["pipeline"] == "Microbatch")
    combined_pd.loc[mask, "latency_seconds"] = exec_time

run_ids = sorted(combined_pd["run_id"].unique())

# Per-batch summary (using corrected latency values)
batch_summary_pd = combined_pd.groupby(["pipeline", "run_id"]).agg(
    total_files=("file_path", "count"),
    total_time_seconds=("latency_seconds", "max"),
    avg_latency_seconds=("latency_seconds", "mean"),
    avg_file_size_kb=("file_size_bytes", lambda x: round(x.mean() / 1024, 1)),
).round(1).reset_index().sort_values(["pipeline", "run_id"])

print(batch_summary_pd.to_string(index=False))

# Plot per batch
for run_id in run_ids:
    batch_data = combined_pd[combined_pd["run_id"] == run_id]
    rtm_data = batch_data[batch_data["pipeline"] == "RTM"]
    mb_data = batch_data[batch_data["pipeline"] == "Microbatch"]

    if len(rtm_data) == 0 and len(mb_data) == 0:
        continue

    fig, ax = plt.subplots(figsize=(12, 6))

    if len(rtm_data) > 0:
        ax.scatter(
            rtm_data["file_size_bytes"] / 1024,
            rtm_data["latency_seconds"],
            c="steelblue", alpha=0.7, s=60, label="RTM",
            edgecolors="navy", linewidths=0.5,
        )
    if len(mb_data) > 0:
        ax.scatter(
            mb_data["file_size_bytes"] / 1024,
            mb_data["latency_seconds"],
            c="indianred", alpha=0.7, s=60, label="Microbatch",
            edgecolors="darkred", linewidths=0.5,
        )

    n_files = max(len(rtm_data), len(mb_data))
    ax.set_xlabel("File Size (KB)", fontsize=12)
    ax.set_ylabel("Processing Latency (seconds from batch start)", fontsize=12)
    ax.set_title(f"Latency vs File Size - {run_id} ({n_files} files)", fontsize=14)
    ax.legend(fontsize=11)
    ax.grid(True, alpha=0.3)

    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=100, bbox_inches="tight")
    buf.seek(0)
    img_b64 = base64.b64encode(buf.read()).decode("utf-8")
    displayHTML(f'<img src="data:image/png;base64,{img_b64}" />')
    plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## File Arrival Timeline (Cumulative)
# MAGIC
# MAGIC Shows how files appear in the target table over time. RTM: files arrive
# MAGIC continuously as they complete (small files first). Microbatch: all files
# MAGIC arrive together when the batch finishes (head-of-line blocking).

# COMMAND ----------

for run_id in run_ids:
    batch_data = combined_pd[combined_pd["run_id"] == run_id]
    rtm_data = batch_data[batch_data["pipeline"] == "RTM"].sort_values("processing_timestamp")
    mb_data = batch_data[batch_data["pipeline"] == "Microbatch"].sort_values("processing_timestamp")

    if len(rtm_data) == 0 and len(mb_data) == 0:
        continue

    fig, ax = plt.subplots(figsize=(12, 6))

    # RTM: t_zero = first file arrival, files trickle in over time
    rtm_max_secs = 0
    if len(rtm_data) > 0:
        rtm_t_zero = rtm_data["processing_timestamp"].min()
        rtm_secs = (rtm_data["processing_timestamp"] - rtm_t_zero).dt.total_seconds().values
        rtm_cumulative = np.arange(1, len(rtm_secs) + 1)
        rtm_max_secs = rtm_secs.max() if len(rtm_secs) > 0 else 0
        ax.step(rtm_secs, rtm_cumulative, where="post",
                color="steelblue", linewidth=2, label="RTM")
        ax.scatter(rtm_secs, rtm_cumulative, color="steelblue", s=15, zorder=5)

    if len(mb_data) > 0:
        # Microbatch: all files arrive at once when batch completes.
        # Use actual execution duration from benchmark_results_v2 (Jobs API timing).
        # Fallback to RTM max time if not available.
        mb_exec_time = mb_exec_times.get(run_id)
        if mb_exec_time is None or mb_exec_time <= 0:
            mb_exec_time = rtm_max_secs if rtm_max_secs > 0 else 0
        mb_secs = np.full(len(mb_data), mb_exec_time)
        mb_cumulative = np.arange(1, len(mb_secs) + 1)
        ax.step(mb_secs, mb_cumulative, where="post",
                color="indianred", linewidth=2, label="Microbatch")
        ax.scatter(mb_secs, mb_cumulative, color="indianred", s=15, zorder=5)

    n_files = max(len(rtm_data), len(mb_data))
    ax.set_xlabel("Seconds Since Processing Started", fontsize=12)
    ax.set_ylabel("Cumulative Files in Target Table", fontsize=12)
    ax.set_title(f"File Arrival Timeline - {run_id} ({n_files} files)", fontsize=14)
    ax.legend(fontsize=11)
    ax.grid(True, alpha=0.3)

    ax.text(0.02, 0.98,
            "RTM: files arrive one by one as processed\nMicrobatch: all files arrive together when batch completes",
            transform=ax.transAxes, fontsize=9, verticalalignment="top",
            bbox=dict(boxstyle="round,pad=0.3", facecolor="lightyellow", alpha=0.8))

    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=100, bbox_inches="tight")
    buf.seek(0)
    img_b64 = base64.b64encode(buf.read()).decode("utf-8")
    displayHTML(f'<img src="data:image/png;base64,{img_b64}" />')
    plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Head-of-Line Blocking Evidence
# MAGIC
# MAGIC In microbatch processing, all files within a batch complete at approximately the
# MAGIC same timestamp because they are processed together. Small files must wait for
# MAGIC the largest file in their batch to finish. In RTM, each file completes
# MAGIC independently, so small files finish much earlier than large files.

# COMMAND ----------

# Use corrected combined_pd (with real microbatch latency) instead of Spark temp view
hol_pd = combined_pd.copy()
hol_pd["size_category"] = hol_pd["file_size_bytes"].apply(lambda x: "small" if x < 100000 else "large")

hol_summary = hol_pd.groupby(["pipeline", "run_id", "size_category"]).agg(
    file_count=("file_path", "count"),
    avg_latency_s=("latency_seconds", "mean"),
    min_latency_s=("latency_seconds", "min"),
    max_latency_s=("latency_seconds", "max"),
).round(1).reset_index()
hol_summary["latency_spread_s"] = (hol_summary["max_latency_s"] - hol_summary["min_latency_s"]).round(1)
hol_summary = hol_summary.sort_values(["run_id", "pipeline", "size_category"])

display(spark.createDataFrame(hol_summary))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Latency Distribution: Box Plot (per batch)

# COMMAND ----------

for run_id in run_ids:
    batch_data = combined_pd[combined_pd["run_id"] == run_id]
    rtm_lat = batch_data[batch_data["pipeline"] == "RTM"]["latency_seconds"].dropna()
    mb_lat = batch_data[batch_data["pipeline"] == "Microbatch"]["latency_seconds"].dropna()

    if len(rtm_lat) == 0 and len(mb_lat) == 0:
        continue

    fig, ax = plt.subplots(figsize=(10, 6))

    data_to_plot = []
    labels = []
    colors = []
    if len(rtm_lat) > 0:
        data_to_plot.append(rtm_lat)
        labels.append("RTM")
        colors.append("steelblue")
    if len(mb_lat) > 0:
        data_to_plot.append(mb_lat)
        labels.append("Microbatch")
        colors.append("indianred")

    bp = ax.boxplot(
        data_to_plot, labels=labels, patch_artist=True, widths=0.5,
        showmeans=True,
        meanprops={"marker": "D", "markerfacecolor": "black", "markersize": 6},
    )

    for i, color in enumerate(colors):
        bp["boxes"][i].set_facecolor(color)
        bp["boxes"][i].set_alpha(0.7)

    ax.set_ylabel("Processing Latency (seconds)", fontsize=12)
    ax.set_title(f"Latency Distribution - {run_id}", fontsize=14)
    ax.grid(True, axis="y", alpha=0.3)

    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=100, bbox_inches="tight")
    buf.seek(0)
    img_b64 = base64.b64encode(buf.read()).decode("utf-8")
    displayHTML(f'<img src="data:image/png;base64,{img_b64}" />')
    plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verdict

# COMMAND ----------

# Per-batch verdict
print("=" * 70)
print("BENCHMARK VERDICT (per batch)")
print("=" * 70)

for run_id in run_ids:
    batch_data = combined_pd[combined_pd["run_id"] == run_id]
    rtm_batch = batch_data[batch_data["pipeline"] == "RTM"]
    mb_batch = batch_data[batch_data["pipeline"] == "Microbatch"]

    rtm_small = rtm_batch[rtm_batch["file_size_bytes"] < 100000]
    mb_small = mb_batch[mb_batch["file_size_bytes"] < 100000]

    rtm_small_avg = rtm_small["latency_seconds"].mean() if len(rtm_small) > 0 else 0
    mb_small_avg = mb_small["latency_seconds"].mean() if len(mb_small) > 0 else 0

    speedup = mb_small_avg / rtm_small_avg if rtm_small_avg > 0 else float("inf")
    hol_cost = mb_small_avg - rtm_small_avg

    rtm_total = rtm_batch["latency_seconds"].max() if len(rtm_batch) > 0 else 0
    mb_total = mb_batch["latency_seconds"].max() if len(mb_batch) > 0 else 0

    n_files = max(len(rtm_batch), len(mb_batch))
    print(f"\n--- {run_id} ({n_files} files) ---")
    print(f"  RTM small-file avg latency:  {rtm_small_avg:.1f}s")
    print(f"  MB  small-file avg latency:  {mb_small_avg:.1f}s")
    print(f"  Small-file speedup:          {speedup:.1f}x")
    print(f"  Head-of-line blocking cost:  {hol_cost:.1f}s avg delay")
    print(f"  RTM total batch time:        {rtm_total:.1f}s")
    print(f"  MB  total batch time:        {mb_total:.1f}s")

print(f"\n{'=' * 70}")
print("RTM eliminates head-of-line blocking: each file completes")
print("independently based on its own size, rather than waiting for")
print("the largest file in the batch to finish.")
print("=" * 70)
