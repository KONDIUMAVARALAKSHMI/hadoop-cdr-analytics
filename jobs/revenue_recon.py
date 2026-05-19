"""
jobs/revenue_recon.py
=====================
PySpark job: Revenue reconciliation — sum all charge_amount values.

Usage:
    spark-submit revenue_recon.py <input_csv> <output_dir> <run_id>

Output: single file containing one line: total_revenue (float)
"""

import sys
import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    if len(sys.argv) < 4:
        print("Usage: revenue_recon.py <input_csv> <output_dir> <run_id>")
        sys.exit(1)

    input_path  = sys.argv[1]
    output_base = sys.argv[2]
    run_id      = sys.argv[3]
    output_path = os.path.join(output_base, "revenue_reconciliation", run_id)

    spark = (
        SparkSession.builder
        .appName("revenue_reconciliation")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Read ─────────────────────────────────────────────────────────────────
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    # ── Aggregate total revenue ───────────────────────────────────────────────
    total_revenue = df.agg(
        F.round(F.sum("charge_amount"), 4).alias("total_revenue")
    ).collect()[0]["total_revenue"]

    # ── Write single value ────────────────────────────────────────────────────
    os.makedirs(output_path, exist_ok=True)
    result_file = os.path.join(output_path, "total_revenue.txt")
    with open(result_file, "w") as fh:
        fh.write(f"{total_revenue}\n")

    # ── Manifest ──────────────────────────────────────────────────────────────
    manifest = {
        "job_name":                "revenue_reconciliation",
        "run_id":                  run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path":              input_path,
        "output_path":             output_path,
        "input_record_count":      input_count,
        "output_record_count":     1,
        "status":                  "SUCCESS",
    }
    with open(os.path.join(output_path, "_MANIFEST.json"), "w") as fh:
        json.dump(manifest, fh, indent=2)

    print(f"[revenue_recon] Total revenue: {total_revenue}  Output: {output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
