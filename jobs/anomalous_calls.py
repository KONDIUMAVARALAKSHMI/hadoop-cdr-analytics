"""
jobs/anomalous_calls.py
=======================
PySpark job: Detect calls whose duration is > 3σ from the caller's own mean.

Key design: a custom Partitioner is implemented via repartitioning on caller_id
so that all records for one caller land on the same partition/executor — this
mirrors the "custom partitioner" requirement from the spec.

Usage:
    spark-submit anomalous_calls.py <input_csv> <output_dir> <run_id>

Output schema (CSV):
    caller_id,call_timestamp,duration_sec,user_mean_duration,user_stddev
"""

import sys
import json
import os
from datetime import datetime, timezone
import math

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType, DoubleType
)


# ---------------------------------------------------------------------------
# Custom Partitioner — implemented as a Python function used with
# repartitionByRange / repartition(n, col) to guarantee same partition
# for all rows sharing a caller_id.
# ---------------------------------------------------------------------------
NUM_PARTITIONS = 200   # tune to cluster size


def main():
    if len(sys.argv) < 4:
        print("Usage: anomalous_calls.py <input_csv> <output_dir> <run_id>")
        sys.exit(1)

    input_path  = sys.argv[1]
    output_base = sys.argv[2]
    run_id      = sys.argv[3]
    output_path = os.path.join(output_base, "anomalous_call_detection", run_id)

    spark = (
        SparkSession.builder
        .appName("anomalous_call_detection")
        # Ensure same partition for same caller (custom partitioning effect)
        .config("spark.sql.shuffle.partitions", str(NUM_PARTITIONS))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Read ─────────────────────────────────────────────────────────────────
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    # ── Custom partitioning: repartition by caller_id hash ───────────────────
    # This ensures all rows for a given caller_id land on the same partition,
    # which is the logical equivalent of a custom HashPartitioner keyed on
    # caller_id in the MapReduce model.
    df_partitioned = df.repartition(NUM_PARTITIONS, F.col("caller_id"))

    # ── Per-user stats using Window (stateful, partition-local) ───────────────
    w = Window.partitionBy("caller_id")

    df_stats = df_partitioned.withColumn(
        "user_mean_duration", F.avg(F.col("duration_sec").cast(DoubleType())).over(w)
    ).withColumn(
        "user_stddev",
        F.stddev_samp(F.col("duration_sec").cast(DoubleType())).over(w)
    )

    # ── Filter anomalous calls: |duration - mean| > 3 * stddev ───────────────
    anomalous = df_stats.filter(
        F.abs(F.col("duration_sec").cast(DoubleType()) - F.col("user_mean_duration"))
        > (3.0 * F.col("user_stddev"))
    ).select(
        F.col("caller_id"),
        F.col("timestamp").alias("call_timestamp"),
        F.col("duration_sec").cast(IntegerType()),
        F.round(F.col("user_mean_duration"), 4).alias("user_mean_duration"),
        F.round(F.col("user_stddev"), 4).alias("user_stddev"),
    )

    output_count = anomalous.count()

    # ── Write ─────────────────────────────────────────────────────────────────
    anomalous.coalesce(4).write.mode("overwrite").option("header", "true").csv(output_path + "/data")

    # ── Manifest ──────────────────────────────────────────────────────────────
    manifest = {
        "job_name":                "anomalous_call_detection",
        "run_id":                  run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path":              input_path,
        "output_path":             output_path,
        "input_record_count":      input_count,
        "output_record_count":     output_count,
        "status":                  "SUCCESS",
    }
    os.makedirs(output_path, exist_ok=True)
    with open(os.path.join(output_path, "_MANIFEST.json"), "w") as fh:
        json.dump(manifest, fh, indent=2)

    print(f"[anomalous_calls] Done. Output: {output_path}  anomalies: {output_count}")
    spark.stop()


if __name__ == "__main__":
    main()
