#!/usr/bin/env bash
# ============================================================
# generate_records.sh
# Generates 2,000,000+ synthetic CDR records with one "whale"
# caller that accounts for >= 10% of all records.
# Output: /data/cdr_data.csv
# ============================================================
set -euo pipefail

OUTPUT="/data/cdr_data.csv"
TOTAL_RECORDS=2100000
WHALE_RECORDS=210000          # 10% of total
NORMAL_RECORDS=$((TOTAL_RECORDS - WHALE_RECORDS))
WHALE_CALLER="CALLER_WHALE_001"

echo "[generate_records] Starting CDR generation: $TOTAL_RECORDS total rows"
echo "[generate_records] Whale caller: $WHALE_CALLER ($WHALE_RECORDS records)"

# Write header
echo "caller_id,receiver_id,duration_sec,tower_id,timestamp,call_type,charge_amount" > "$OUTPUT"

python3 - <<'PYEOF'
import random
import sys
from datetime import datetime, timedelta

OUTPUT        = "/data/cdr_data.csv"
TOTAL         = 2100000
WHALE_COUNT   = 210000
NORMAL_COUNT  = TOTAL - WHALE_COUNT
WHALE_CALLER  = "CALLER_WHALE_001"

CALL_TYPES    = ["VOICE", "SMS", "DATA"]
NUM_CALLERS   = 50000
NUM_RECEIVERS = 80000
NUM_TOWERS    = 500

BASE_TS = datetime(2024, 1, 1)

random.seed(42)

def rand_ts():
    delta = timedelta(
        days=random.randint(0, 364),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59),
    )
    return (BASE_TS + delta).strftime("%Y-%m-%dT%H:%M:%S")

def rand_duration():
    return random.randint(1, 3600)

def rand_charge(call_type, duration):
    if call_type == "SMS":
        return round(random.uniform(0.01, 0.10), 4)
    elif call_type == "DATA":
        return round(random.uniform(0.50, 20.00), 4)
    else:
        return round(duration * random.uniform(0.001, 0.005), 4)

rows = []

# Whale records
for _ in range(WHALE_COUNT):
    ct   = random.choice(CALL_TYPES)
    dur  = rand_duration()
    rows.append(
        f"{WHALE_CALLER},"
        f"RECV_{random.randint(1, NUM_RECEIVERS):06d},"
        f"{dur},"
        f"TOWER_{random.randint(1, NUM_TOWERS):04d},"
        f"{rand_ts()},"
        f"{ct},"
        f"{rand_charge(ct, dur)}"
    )

# Normal records
for _ in range(NORMAL_COUNT):
    caller = f"CALLER_{random.randint(1, NUM_CALLERS):06d}"
    ct     = random.choice(CALL_TYPES)
    dur    = rand_duration()
    rows.append(
        f"{caller},"
        f"RECV_{random.randint(1, NUM_RECEIVERS):06d},"
        f"{dur},"
        f"TOWER_{random.randint(1, NUM_TOWERS):04d},"
        f"{rand_ts()},"
        f"{ct},"
        f"{rand_charge(ct, dur)}"
    )

random.shuffle(rows)

with open(OUTPUT, "a") as f:
    for row in rows:
        f.write(row + "\n")

print(f"[generate_records] Written {len(rows)} data rows to {OUTPUT}")
PYEOF

LINE_COUNT=$(wc -l < "$OUTPUT")
echo "[generate_records] Total lines (incl. header): $LINE_COUNT"
echo "[generate_records] Done. File at $OUTPUT"
