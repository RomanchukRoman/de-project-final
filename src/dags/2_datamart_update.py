from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

from common import execute_sql, read_sql, validate_ds

DEFAULT_ARGS = {
    "owner": "student",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
}


def update_global_metrics(**context) -> None:
    ds = validate_ds(context["ds"])
    execute_sql("greenplum_dwh", read_sql("04_mart_global_metrics.sql", ds))


with DAG(
    dag_id="2_datamart_update",
    default_args=DEFAULT_ARGS,
    description="Daily incremental update of student__dwh.global_metrics",
    start_date=datetime(2022, 10, 1),
    end_date=datetime(2022, 10, 31),
    schedule_interval="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["greenplum", "dwh", "mart"],
) as dag:
    wait_for_staging = ExternalTaskSensor(
        task_id="wait_for_staging",
        external_dag_id="1_data_import",
        allowed_states=["success"],
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 60,
    )
    build_mart = PythonOperator(
        task_id="update_global_metrics",
        python_callable=update_global_metrics,
    )
    wait_for_staging >> build_mart
