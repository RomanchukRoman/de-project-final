from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from common import execute_sql, read_sql

DEFAULT_ARGS = {
    "owner": "student",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def init_dwh() -> None:
    execute_sql("greenplum_dwh", read_sql("01_ddl_greenplum.sql"))


with DAG(
    dag_id="0_init_dwh",
    default_args=DEFAULT_ARGS,
    description="Create Greenplum staging schemas and global_metrics mart",
    start_date=datetime(2022, 10, 1),
    schedule_interval=None,
    catchup=False,
    tags=["greenplum", "ddl"],
) as dag:
    PythonOperator(
        task_id="create_schemas_and_tables",
        python_callable=init_dwh,
    )
