from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="daily_receipts",
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 6, 2, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10)},
) as dag:
    day = {"DAY": "{{ data_interval_start | ds }}"}
    check = BashOperator(
        task_id="check_input",
        bash_command='python /lab/jobs/control.py check "$DAY"',
        env=day, append_env=True,
    )
    compute = BashOperator(
        task_id="spark_stage",
        bash_command='spark-submit /lab/jobs/etl.py "$DAY"',
        execution_timeout=timedelta(minutes=5),
        env=day, append_env=True,
    )
    publish = BashOperator(
        task_id="publish_checked",
        bash_command='python /lab/jobs/control.py publish "$DAY"',
        env=day, append_env=True,
    )
    check >> compute >> publish
