"""
jobs/tower_heatmap.py
=====================
PySpark job: Tower utilization heatmap — call count per tower per hour.

Usage:
    spark-submit tower_heatmap.py <input_csv> <output_dir> <run_id>

Output schema (CSV):
    tower_id,hour_of_day,call_count
"""

import sys
import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    if len(sys.argv) < 4:
        print("Usage: tower_heatmap.py <input_csv> <output_dir> <run_id>")
        sys.exit(1)

    input_path  = sys.argv[1]
    output_base = sys.argv[2]
    run_id      = sys.argv[3]
    output_path = os.path.join(output_base, "tower_utilization_heatmap", run_id)

    spark = (
        SparkSession.builder
        .appName("tower_utilization_heatmap")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Read ─────────────────────────────────────────────────────────────────
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    # ── Extract hour from ISO-8601 timestamp string ──────────────────────────
    df = df.withColumn(
        "hour_of_day",
        F.hour(F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss"))
    )

    # ── Aggregate ────────────────────────────────────────────────────────────
    heatmap = (
        df.groupBy("tower_id", "hour_of_day")
          .agg(F.count("*").alias("call_count"))
          .orderBy("tower_id", "hour_of_day")
    )

    output_count = heatmap.count()

    # ── Write ─────────────────────────────────────────────────────────────────
    heatmap.coalesce(4).write.mode("overwrite").option("header", "true").csv(output_path + "/data")

    # ── Manifest ──────────────────────────────────────────────────────────────
    manifest = {
        "job_name":                "tower_utilization_heatmap",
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

    print(f"[tower_heatmap] Done. Output: {output_path}  records: {output_count}")
    spark.stop()


if __name__ == "__main__":
    main()
