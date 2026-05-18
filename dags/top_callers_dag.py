"""
dags/top_callers_dag.py
=======================
Airflow DAG: top_callers_by_spend_dag
Submits jobs/top_callers.py via spark-submit.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

INPUT_CSV   = "/data/cdr_data.csv"
OUTPUT_DIR  = "/output"
SPARK_MASTER = "spark://spark-master:7077"
JOB_PATH    = "/jobs/top_callers.py"

default_args = {
    "owner":            "cdr_pipeline",
    "depends_on_past":  False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=2),
}

with DAG(
    dag_id="top_callers_by_spend_dag",
    default_args=default_args,
    description="Top 100 callers by total spend",
    schedule_interval=None,       # triggered manually via run_pipeline.sh
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdr", "batch"],
    params={"run_id": "manual"},
) as dag:

    # Step 1 – ensure output directory exists on the local/shared volume
    create_output_dir = BashOperator(
        task_id="create_output_dir",
        bash_command=(
            'mkdir -p /output/top_callers_by_spend/"{{ params.run_id }}"'
        ),
    )

    # Step 2 – spark-submit the job
    spark_submit = BashOperator(
        task_id="spark_submit_top_callers",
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
