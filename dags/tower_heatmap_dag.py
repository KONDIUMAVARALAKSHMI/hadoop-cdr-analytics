"""
dags/tower_heatmap_dag.py
=========================
Airflow DAG: tower_utilization_heatmap_dag
Submits jobs/tower_heatmap.py via spark-submit.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

INPUT_CSV    = "/data/cdr_data.csv"
OUTPUT_DIR   = "/output"
SPARK_MASTER = "spark://spark-master:7077"
JOB_PATH     = "/jobs/tower_heatmap.py"

default_args = {
    "owner":            "cdr_pipeline",
    "depends_on_past":  False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=2),
}

with DAG(
    dag_id="tower_utilization_heatmap_dag",
    default_args=default_args,
    description="Tower utilization heatmap: calls per tower per hour",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdr", "batch"],
    params={"run_id": "manual"},
) as dag:

    create_output_dir = BashOperator(
        task_id="create_output_dir",
        bash_command=(
            'mkdir -p /output/tower_utilization_heatmap/"{{ params.run_id }}"'
        ),
    )

    spark_submit = BashOperator(
        task_id="spark_submit_tower_heatmap",
        bash_command=(
            f"spark-submit "
            f"--master {SPARK_MASTER} "
            f"--deploy-mode client "
            f"--conf spark.driver.host=airflow "
            f"--conf spark.driver.bindAddress=0.0.0.0 "
            f"{JOB_PATH} "
            f"{INPUT_CSV} "
            f"{OUTPUT_DIR} "
            '"{{ params.run_id }}"'
        ),
        execution_timeout=timedelta(minutes=30),
    )

    create_output_dir >> spark_submit
