"""
Daily PriceCatcher pipeline: download > load to Snowflake > dbt build
"""

from datetime import datetime, timedelta          # NEW: timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

# Airflow runs our scripts with the PROJECT's venv, not Airflow's venv
PROJECT = "/home/faeznizam/pricecatcher-snowflake-dbt"
PYTHON = f"{PROJECT}/.venv/bin/python"
DBT = f"{PROJECT}/.venv/bin/dbt"


# NEW: Airflow calls this when a task has FAILED after all its retries.
# In a company this would post to Slack/Teams or send an email;
# here we print it (shows in the task log) and append it to a file.
def alert_on_failure(context):
    ti = context["task_instance"]
    message = f"FAILED: dag={ti.dag_id} task={ti.task_id} run={ti.run_id}"
    print(message)
    with open(f"{PROJECT}/logs/failures.log", "a") as f:   # "a" = append
        f.write(message + "\n")


# NEW: settings applied to every task in the DAG
default_args = {
    "retries": 2,                                  # try up to 2 more times
    "retry_delay": timedelta(minutes=5),           # wait 5 min between tries
    "execution_timeout": timedelta(minutes=30),    # kill a task that hangs
    "on_failure_callback": alert_on_failure,       # alert after final failure
}


with DAG(
    dag_id="pricecatcher_daily",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,                     # NEW
) as dag:

    # 1. get new/updated parquet files from data.gov.my into data/landing
    download = BashOperator(
        task_id="download",
        #bash_command="exit 1",
        bash_command=f"cd {PROJECT} && {PYTHON} -m ingest.download",
    )

    # 2. PUT + COPY INTO Snowflake RAW (idempotent delete + reload)
    load = BashOperator(
        task_id="load",
        bash_command=f"cd {PROJECT} && {PYTHON} -m ingest.load",
    )

    # 3. build staging + marts and run all tests
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT}/pricecatcher_dbt && {DBT} build",
    )

    # order: each task waits for the previous one to succeed
    download >> load >> dbt_build