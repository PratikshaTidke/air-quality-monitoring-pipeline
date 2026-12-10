
from datetime import datetime, timezone
from pathlib import Path
import os
import re
import subprocess
import sys

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator


PROJECT_DIR = Path("/opt/airflow/air-quality-pipeline")
SRC_DIR = PROJECT_DIR / "src"
DBT_PROJECT_DIR = PROJECT_DIR / "dbt" / "air_quality_dbt"
DBT_PROFILES_DIR = PROJECT_DIR / "dbt"
DBT_EXECUTABLE = "/opt/dbt-venv/bin/dbt"


def run_command(command, cwd, env=None):
    result = subprocess.run(
        command,
        cwd=str(cwd),
        env=env or os.environ.copy(),
        capture_output=True,
        text=True,
    )

    if result.stdout:
        print(result.stdout)

    if result.stderr:
        print(result.stderr)

    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed with exit code {result.returncode}"
        )

    return result.stdout + "\n" + result.stderr


def extract_openaq():
    output = run_command(
        [
            sys.executable,
            str(SRC_DIR / "extract_openaq_incremental.py"),
            "--granularity",
            "both",
        ],
        PROJECT_DIR,
    )

    match = re.search(
        r"Incremental run ID:\s*(\S+)",
        output,
    )

    if not match:
        raise ValueError("OpenAQ run ID not found in output")

    return match.group(1)


def extract_precip():
    output = run_command(
        [
            sys.executable,
            str(SRC_DIR / "extract_precip_incremental.py"),
        ],
        PROJECT_DIR,
    )

    match = re.search(
        r"Run ID\s*:\s*(\S+)",
        output,
    )

    if not match:
        raise ValueError("Precipitation run ID not found in output")

    return match.group(1)


def load_incremental(table, upstream_task):
    from airflow.operators.python import get_current_context

    context = get_current_context()
    run_id = context["ti"].xcom_pull(task_ids=upstream_task)

    if not run_id:
        raise ValueError(f"Run ID missing from {upstream_task}")

    run_command(
        [
            sys.executable,
            str(SRC_DIR / "load_incremental_to_bigquery.py"),
            "--table",
            table,
            "--run-id",
            run_id,
        ],
        PROJECT_DIR,
    )


def run_dbt(command):
    env = os.environ.copy()
    env["DBT_PROFILES_DIR"] = str(DBT_PROFILES_DIR)

    run_command(
        [
            DBT_EXECUTABLE,
            command,
            "--project-dir",
            str(DBT_PROJECT_DIR),
        ],
        DBT_PROJECT_DIR,
        env,
    )


with DAG(
    dag_id="air_quality_incremental_pipeline",
    description="Incremental OpenAQ and precipitation ingestion with dbt transformations",
    start_date=pendulum.datetime(2026, 11, 26, tz="Asia/Kolkata"),
    schedule="0 13 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "air-quality",
        "retries": 0,
    },
    tags=["air-quality", "incremental", "dbt"],
) as dag:

    openaq_extraction = PythonOperator(
        task_id="extract_openaq_incremental",
        python_callable=extract_openaq,
    )

    precipitation_extraction = PythonOperator(
        task_id="extract_precipitation_incremental",
        python_callable=extract_precip,
    )

    load_days = PythonOperator(
        task_id="load_openaq_days",
        python_callable=load_incremental,
        op_kwargs={
            "table": "days",
            "upstream_task": "extract_openaq_incremental",
        },
    )

    load_hours = PythonOperator(
        task_id="load_openaq_hours",
        python_callable=load_incremental,
        op_kwargs={
            "table": "hours",
            "upstream_task": "extract_openaq_incremental",
        },
    )

    load_precip = PythonOperator(
        task_id="load_precipitation",
        python_callable=load_incremental,
        op_kwargs={
            "table": "precip",
            "upstream_task": "extract_precipitation_incremental",
        },
    )

    dbt_run = PythonOperator(
        task_id="dbt_run",
        python_callable=run_dbt,
        op_kwargs={"command": "run"},
    )

    dbt_test = PythonOperator(
        task_id="dbt_test",
        python_callable=run_dbt,
        op_kwargs={"command": "test"},
    )

    openaq_extraction >> [load_days, load_hours]
    precipitation_extraction >> load_precip

    [load_days, load_hours, load_precip] >> dbt_run >> dbt_test
