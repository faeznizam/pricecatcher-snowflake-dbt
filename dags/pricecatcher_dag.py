"""
Daily PriceCatcher pipeline: download > load to Snowflake > dbt build
"""

from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

# Airflow runs our scripts with the PROJECT's venv, not Airflow's venv
PROJECT = "/home/faeznizam/pricecatcher-snowflake-dbt"
PYTHON = f"{PROJECT}/.venv/bin/python"
DBT = f"{PROJECT}/.venv/bin/dbt"

with DAG(
    dag_id="pricecatcher_daily",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    # 1. get new/updated parquet files from data.gov.my into data/landing
    download = BashOperator(
        task_id="download",
        bash_command=f"cd {PROJECT} && {PYTHON} -m ingest.download",
    )

    # 2. PUT + COPY INTO Snowflake RAW (idempotent delete + reload)
    load = BashOperator(
        task_id="load",
        bash_command=f"cd {PROJECT} && {PYTHON} -m ingest.load",
    )

    # 3. build staging + marts and run all tests
    #    cd into the dbt folder so dbt finds dbt_project.yml + profiles.yml
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT}/pricecatcher_dbt && {DBT} build",   # CHANGED
    )

    # order: each task waits for the previous one to succeed
    download >> load >> dbt_build   # ADDED