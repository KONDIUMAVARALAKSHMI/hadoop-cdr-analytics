"""
jobs/top_callers.py
===================
PySpark job: Top 100 callers by total spend.

Usage:
    spark-submit top_callers.py <input_csv> <output_dir> <run_id>

Output schema (CSV, sorted desc by total_spend):
    caller_id,total_spend
"""

import sys
import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    if len(sys.argv) < 4:
        print("Usage: top_callers.py <input_csv> <output_dir> <run_id>")
        sys.exit(1)

    input_path  = sys.argv[1]
    output_base = sys.argv[2]
    run_id      = sys.argv[3]
    output_path = os.path.join(output_base, "top_callers_by_spend", run_id)

    spark = (
        SparkSession.builder
        .appName("top_callers_by_spend")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Read input ──────────────────────────────────────────────────────────
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    # ── Aggregation ─────────────────────────────────────────────────────────
    top100 = (
        df.groupBy("caller_id")
          .agg(F.round(F.sum("charge_amount"), 4).alias("total_spend"))
          .orderBy(F.desc("total_spend"))
          .limit(100)
    )

    output_count = top100.count()

    # ── Write output (single CSV file, no extra header row from Spark) ──────
    top100.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path + "/data")

    # ── Write manifest ───────────────────────────────────────────────────────
    manifest = {
        "job_name":                "top_callers_by_spend",
        "run_id":                  run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path":              input_path,
        "output_path":             output_path,
        "input_record_count":      input_count,
        "output_record_count":     output_count,
        "status":                  "SUCCESS",
    }
    manifest_path = os.path.join(output_path, "_MANIFEST.json")
    os.makedirs(output_path, exist_ok=True)
    with open(manifest_path, "w") as fh:
        json.dump(manifest, fh, indent=2)

    print(f"[top_callers] Done. Output: {output_path}  records: {output_count}")
    spark.stop()


if __name__ == "__main__":
    main()
