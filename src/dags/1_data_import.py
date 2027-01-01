from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from common import copy_query_to_greenplum, read_sql, validate_ds

DEFAULT_ARGS = {
    "owner": "student",
    "depends_on_past": False,
    "retries": 4,
    "retry_delay": timedelta(minutes=1),
}


def load_transactions(**context) -> None:
    ds = validate_ds(context["ds"])
    copy_query_to_greenplum(
        source_conn_id="postgres_source",
        target_conn_id="greenplum_dwh",
        extract_sql=read_sql("02_load_staging_transactions.sql", ds),
        delete_sql=(
            "DELETE FROM student__staging.transactions "
            f"WHERE transaction_dt >= '{ds}'::timestamp "
            f"AND transaction_dt < ('{ds}'::date + INTERVAL '1 day')"
        ),
        copy_sql=(
            "COPY student__staging.transactions ("
            "operation_id, account_number_from, account_number_to, "
            "currency_code, country, status, transaction_type, amount, transaction_dt"
            ") FROM STDIN WITH CSV"
        ),
    )


def load_currencies(**context) -> None:
    ds = validate_ds(context["ds"])
    copy_query_to_greenplum(
        source_conn_id="postgres_source",
        target_conn_id="greenplum_dwh",
        extract_sql=read_sql("03_load_staging_currencies.sql", ds),
        delete_sql=(
            "DELETE FROM student__staging.currencies "
            f"WHERE date_update >= '{ds}'::timestamp "
            f"AND date_update < ('{ds}'::date + INTERVAL '1 day')"
        ),
        copy_sql=(
            "COPY student__staging.currencies ("
            "date_update, currency_code, currency_code_with, currency_with_div"
            ") FROM STDIN WITH CSV"
        ),
    )


with DAG(
    dag_id="1_data_import",
    default_args=DEFAULT_ARGS,
    description="Daily incremental load from PostgreSQL to Greenplum staging",
    start_date=datetime(2022, 10, 1),
    end_date=datetime(2022, 10, 31),
    schedule_interval="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["greenplum", "staging", "postgres"],
) as dag:
    load_transactions_task = PythonOperator(
        task_id="load_transactions",
        python_callable=load_transactions,
    )
    load_currencies_task = PythonOperator(
        task_id="load_currencies",
        python_callable=load_currencies,
    )
    load_transactions_task >> load_currencies_task
