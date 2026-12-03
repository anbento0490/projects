# File: pre_market_gappers_dag.py | Last Modified: 2026-12-03 | Version: V1.1
"""Airflow DAG — pre-market gappers screener (EODHD) plus a daily email report."""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

import emailer
import screener

DEFAULT_ARGS = {
    "owner": "data-engineer",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pre_market_gappers",
    schedule="0 7 * * 1-5",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/New_York"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["eodhd", "pre-market"],
) as dag:

    scan = PythonOperator(
        task_id="scan_gappers",
        python_callable=screener.run_screener,
    )

    mail = PythonOperator(
        task_id="email_report",
        python_callable=emailer.email_report,
    )

    scan >> mail
