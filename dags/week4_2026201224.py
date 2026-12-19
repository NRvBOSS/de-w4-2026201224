import os
import sys
from datetime import date, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path("/opt/airflow/project")
sys.path.insert(0, str(PROJECT_ROOT))


def run_extract(date):
    os.chdir(PROJECT_ROOT)
    from src.extract import extract
    extract(date)


def run_transform(date):
    os.chdir(PROJECT_ROOT)
    from src.transform import transform
    transform(date)


def run_gold(date):
    os.chdir(PROJECT_ROOT)
    from src.gold import create_gold
    create_gold(date)


def run_load(date):
    os.chdir(PROJECT_ROOT)
    from src.load import load
    load(date)


default_args = {
    "owner": "student",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="week4_2026201224",
    default_args=default_args,
    description="Week 4 idempotent data pipeline",
    start_date=date(2026, 11, 1),
    end_date=date(2026, 11, 7),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["week4", "data-engineering"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=run_extract,
        op_kwargs={"date": "{{ ds }}"},
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=run_transform,
        op_kwargs={"date": "{{ ds }}"},
    )

    gold_task = PythonOperator(
        task_id="gold_aggregation",
        python_callable=run_gold,
        op_kwargs={"date": "{{ ds }}"},
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=run_load,
        op_kwargs={"date": "{{ ds }}"},
    )

    extract_task >> transform_task >> gold_task >> load_task