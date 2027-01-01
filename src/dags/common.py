from __future__ import annotations

import logging
import re
import time
from datetime import datetime
from io import StringIO
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import OperationalError

SQL_DIR = Path("/opt/airflow/sql")
DS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def validate_ds(ds: str) -> str:
    if not DS_RE.match(ds):
        raise ValueError(f"Invalid ds value: {ds}")
    datetime.strptime(ds, "%Y-%m-%d")
    return ds


def read_sql(filename: str, ds: str | None = None) -> str:
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    if ds is None:
        return sql
    return sql.format(ds=validate_ds(ds))


def split_sql(sql: str) -> list[str]:
    statements = []
    for chunk in sql.split(";"):
        statement = chunk.strip()
        if statement:
            statements.append(statement)
    return statements


def get_conn(conn_id: str, attempts: int = 5):
    hook = PostgresHook(postgres_conn_id=conn_id)
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            return hook.get_conn()
        except OperationalError as exc:
            last_error = exc
            logging.warning(
                "Connection %s failed on attempt %s/%s: %s",
                conn_id,
                attempt,
                attempts,
                exc,
            )
            time.sleep(min(5 * attempt, 20))
    raise last_error


def execute_sql(conn_id: str, sql: str) -> None:
    conn = get_conn(conn_id)
    try:
        with conn.cursor() as cursor:
            for statement in split_sql(sql):
                cursor.execute(statement)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def copy_query_to_greenplum(
    *,
    source_conn_id: str,
    target_conn_id: str,
    extract_sql: str,
    delete_sql: str,
    copy_sql: str,
) -> int:
    buffer = StringIO()

    source_conn = get_conn(source_conn_id)
    try:
        with source_conn.cursor() as cursor:
            cursor.copy_expert(
                f"COPY ({extract_sql.rstrip().rstrip(';')}) TO STDOUT WITH CSV",
                buffer,
            )
    finally:
        source_conn.close()

    payload = buffer.getvalue()
    row_count = 0 if not payload else payload.count("\n")
    buffer = StringIO(payload)

    target_conn = get_conn(target_conn_id)
    try:
        with target_conn.cursor() as cursor:
            cursor.execute(delete_sql)
            if row_count:
                cursor.copy_expert(copy_sql, buffer)
        target_conn.commit()
    except Exception:
        target_conn.rollback()
        raise
    finally:
        target_conn.close()

    logging.info("Loaded %s rows into Greenplum", row_count)
    return row_count
