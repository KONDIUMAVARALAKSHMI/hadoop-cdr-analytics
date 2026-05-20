# CDR Batch Analytics Pipeline

A production-style batch analytics pipeline using **Apache Spark**, **HDFS**, and **Apache Airflow** to process 2M+ Telecommunications Call Detail Records (CDRs).

---

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌──────────────────┐
│  data-generator │────▶│  shared_data │────▶│  Spark Workers   │
│  (Python 3.11)  │     │  /data/      │     │  (bitnami/spark) │
└─────────────────┘     └──────────────┘     └──────────────────┘
                                                      ▲
┌─────────────────┐     ┌──────────────┐             │
│  run_pipeline.sh│────▶│   Airflow    │─────────────┘
│  (CLI trigger)  │     │  (DAG layer) │   spark-submit
└─────────────────┘     └──────────────┘
                                │
                         ┌──────▼──────┐
                         │    HDFS     │
                         │  namenode + │
                         │  datanode   │
                         └─────────────┘
```

---

## Prerequisites

- **Docker** 20.10+
- **Docker Compose** v2.0+
- At least **8 GB RAM** available to Docker
- ~5 GB free disk space

---

## Quick Start

```bash
# 1. Clone / unzip
cd cdr-pipeline

# 2. Make scripts executable
chmod +x run_pipeline.sh data/generate_records.sh

# 3. Start everything (data generation takes ~2 min)
docker-compose up --build

# 4. Wait until all containers are healthy (watch in a new terminal)
docker-compose ps

# 5. Trigger a pipeline run
./run_pipeline.sh top_callers
./run_pipeline.sh tower_heatmap
./run_pipeline.sh anomalous_calls
./run_pipeline.sh revenue_recon
```

---

## Services & Ports

| Service | Port | URL |
|---------|------|-----|
| Airflow Web UI | 8080 | http://localhost:8080 (admin/admin) |
| Spark Master UI | 8081 | http://localhost:8081 |
| HDFS Namenode UI | 9870 | http://localhost:9870 |

---

## Supported Pipeline Queries

| CLI Argument | Airflow DAG | Output Directory |
|---|---|---|
| `top_callers` | `top_callers_by_spend_dag` | `/output/top_callers_by_spend/{run_id}/` |
| `tower_heatmap` | `tower_utilization_heatmap_dag` | `/output/tower_utilization_heatmap/{run_id}/` |
| `anomalous_calls` | `anomalous_call_detection_dag` | `/output/anomalous_call_detection/{run_id}/` |
| `revenue_recon` | `revenue_reconciliation_dag` | `/output/revenue_reconciliation/{run_id}/` |

---

## Project Structure

```
cdr-pipeline/
├── docker-compose.yml           # All services, healthchecks, volumes
├── run_pipeline.sh              # Trigger DAGs via CLI
├── data/
│   └── generate_records.sh     # Generates 2.1M CDR rows (Python)
├── jobs/
│   ├── top_callers.py           # PySpark: top 100 callers by spend
│   ├── tower_heatmap.py         # PySpark: calls per tower per hour
│   ├── anomalous_calls.py       # PySpark: >3σ duration anomalies
│   └── revenue_recon.py         # PySpark: total revenue sum
├── dags/
│   ├── top_callers_dag.py
│   ├── tower_heatmap_dag.py
│   ├── anomalous_calls_dag.py
│   └── revenue_recon_dag.py
└── output/                      # Auto-created; one subdir per run
    ├── top_callers_by_spend/
    ├── tower_utilization_heatmap/
    ├── anomalous_call_detection/
    └── revenue_reconciliation/
```

---

## CDR Dataset

- **2,100,000 rows** (+ header)
- Schema: `caller_id, receiver_id, duration_sec, tower_id, timestamp, call_type, charge_amount`
- **Whale caller**: `CALLER_WHALE_001` — 210,000 records (10% of total, simulates data skew)
- Timestamps span all of 2024, uniform distribution across 24 hours

---

## Job Details

### 1. `top_callers` — Top 100 Callers by Spend
Groups by `caller_id`, sums `charge_amount`, sorts descending, limits to 100.

Output: `caller_id,total_spend` (100 rows, descending)

### 2. `tower_heatmap` — Tower Utilization Heatmap
Groups by `(tower_id, hour_of_day)`, counts calls.

Output: `tower_id,hour_of_day,call_count`

### 3. `anomalous_calls` — Anomalous Duration Detection
Uses **custom partitioner** (repartition by `caller_id` hash) to co-locate all records for a user. Computes per-user mean and stddev via Window functions. Flags calls where `|duration - mean| > 3 * stddev`.

Output: `caller_id,call_timestamp,duration_sec,user_mean_duration,user_stddev`

### 4. `revenue_recon` — Revenue Reconciliation
Sums all `charge_amount` values across the entire dataset.

Output: single float in `total_revenue.txt`

---

## Manifest File

Every job produces `_MANIFEST.json` in its output directory:

```json
{
  "job_name": "top_callers_by_spend",
  "run_id": "20240315_143022",
  "execution_timestamp_utc": "2024-03-15T14:32:45.123456+00:00",
  "input_path": "/data/cdr_data.csv",
  "output_path": "/output/top_callers_by_spend/20240315_143022",
  "input_record_count": 2100000,
  "output_record_count": 100,
  "status": "SUCCESS"
}
```

---

## Healthchecks

All services implement healthchecks per spec:

| Service | Health Command |
|---------|----------------|
| data-generator | `test -f /data/cdr_data.csv` |
| spark-master | `curl -f http://localhost:8081` |
| namenode | `curl -f http://localhost:9870` |
| airflow | `curl -f http://localhost:8080/health` |

---

## Startup Dependency Order

```
namenode (healthy) → datanode starts
namenode (healthy) → spark-master starts
spark-master (healthy) → spark-worker starts
data-generator (healthy) → airflow starts
```

---

## Troubleshooting

**Airflow takes too long to start**
The first startup downloads Spark binaries (~300MB). Be patient — allow 5 minutes.

**`run_pipeline.sh` can't connect to Airflow**
Ensure `docker-compose up` is running. The script auto-waits for the health endpoint.

**Out of memory in anomalous_calls job**
Increase `SPARK_WORKER_MEMORY` in docker-compose.yml and Docker's memory allocation.

**Check logs**
```bash
docker logs airflow -f
docker logs spark-master -f
docker logs data-generator -f
```

---

## Requirements Checklist

- ✅ Single `docker-compose up` startup
- ✅ All services have healthchecks (correct test commands, 30s/10s/5 retries)
- ✅ Correct dependency ordering with `condition: service_healthy`
- ✅ 2,100,000 CDR rows generated
- ✅ Whale caller: 210,000 records (10%)
- ✅ `top_callers_by_spend` job (100 records, sorted desc)
- ✅ `tower_utilization_heatmap` job (tower_id, hour 0-23, call_count)
- ✅ `anomalous_calls` job with custom partitioner (repartition by caller_id)
- ✅ `revenue_reconciliation` job (single float output)
- ✅ `run_pipeline.sh` triggers Airflow DAG with RUN_ID
- ✅ `_MANIFEST.json` in every output directory
- ✅ All 4 Airflow DAGs auto-discovered from `dags/` mount
