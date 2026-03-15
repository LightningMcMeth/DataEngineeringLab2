from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import mysql.connector

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator

pipeline_name = "support_call_enrichment"
duckdb_path = "/opt/airflow/duckdb/analytics.duckdb"
telephony_dir = Path("/opt/airflow/data/telephony")
sql_conn_id = "mysql_support_db"


def get_mysql_config():
    conn = BaseHook.get_connection(sql_conn_id)

    config = {
        "host": conn.host,
        "port": conn.port or 3306,
        "user": conn.login,
        "password": conn.password,
        "database": conn.schema,
}

    return config


def get_duckdb_connection():
    return duckdb.connect(duckdb_path)


def task_failure_alert(context):
    task_instance = context["task_instance"]

    logging.error( "Task failed. dag_id=%s, task_id=%s, run_id=%s, try_number=%s", task_instance.dag_id, task_instance.task_id, task_instance.run_id, task_instance.try_number)


def read_watermark(duck_conn):
    result = duck_conn.execute(
        """
        SELECT last_loaded_call_time
        FROM pipeline_metadata
        WHERE pipeline_name = ?
        """,[pipeline_name],).fetchone()

    if result is None or result[0] is None:
        return datetime(1970, 1, 1)

    return result[0]


def build_call_id_list(rows):
    call_ids = []

    for row in rows:
        call_ids.append(int(row["call_id"]))

    return call_ids


def build_telephony_map(telephony_records):
    telephony_by_call_id = {}
    duplicate_count = 0

    for record in telephony_records:
        call_id = int(record["call_id"])

        if call_id in telephony_by_call_id:
            duplicate_count += 1

            logging.warning("Found duplicate telephony record for call_id = %s", call_id)

        telephony_by_call_id[call_id] = record

    if duplicate_count > 0:
        logging.warning("Found %s duplicate telephony records", duplicate_count)

    return telephony_by_call_id


def detect_new_calls(**context):
    logging.info("Starting detect_new_calls")

    duck_conn = get_duckdb_connection()
    last_loaded_call_time = read_watermark(duck_conn)

    logging.info("Last loaded watermark: %s", last_loaded_call_time)

    mysql_conn = mysql.connector.connect(**get_mysql_config())
    mysql_cursor = mysql_conn.cursor(dictionary=True)

    mysql_cursor.execute(
    """
    SELECT
    call_id,
    employee_id,
    call_time,
    phone,
    direction,
    status
    FROM calls
    WHERE call_time > %s
    ORDER BY call_time
    """,
    (last_loaded_call_time,),)

    rows = mysql_cursor.fetchall()
    row_count = len(rows)
    call_ids = build_call_id_list(rows)

    logging.info("Fetched %s candidate rows from calls table", row_count)
    logging.info("Detected %s new calls", len(call_ids))

    context["ti"].xcom_push(key="new_call_ids", value=call_ids)

    if row_count > 0:
        max_call_time = rows[0]["call_time"]

        for row in rows:
            if row["call_time"] > max_call_time:
                max_call_time = row["call_time"]

        context["ti"].xcom_push(key="batch_max_call_time", value=max_call_time.isoformat(),)
        logging.info("Batch max call_time: %s", max_call_time)
    else:
        context["ti"].xcom_push(key="batch_max_call_time", value=None)

    mysql_cursor.close()
    mysql_conn.close()
    duck_conn.close()


def load_telephony_details(**context):
    logging.info("Starting load_telephony_details")

    ti = context["ti"]
    call_ids = ti.xcom_pull(task_ids="detect_new_calls", key="new_call_ids")

    if not call_ids:
        logging.info("No new call ids received")
        ti.xcom_push(key="telephony_records", value=[])

        return

    valid_records = []
    missing_file_num = 0
    invalid_json_num = 0
    missing_field_num = 0
    negative_duration_num = 0

    for call_id in call_ids:
        file_path = telephony_dir / f"call_{call_id}.json"

        if not file_path.exists():
            logging.warning("missing telephony json file for call_id = %s", call_id)
            missing_file_num += 1

            continue

        try:
            with open(file_path, "r", encoding="utf-8") as file:
                record = json.load(file)

        except json.JSONDecodeError:
            logging.warning("json decode error for call_id = %s", call_id)
            invalid_json_num += 1

            continue

        required_fields = ["call_id", "duration_sec", "short_description"]
        missing_fields = []

        for field_name in required_fields:
            if field_name not in record:
                missing_fields.append(field_name)

        if missing_fields:
            logging.warning("Invalid json for call_id = %s.  missing fields = %s", call_id, missing_fields)
            missing_field_num += 1

            continue

        if int(record["duration_sec"]) < 0:
            logging.warning("negative duration of call_id = %s", call_id)
            negative_duration_num += 1
            continue

        cleaned_record = {"call_id": int(record["call_id"]), "duration_sec": int(record["duration_sec"]), "short_description": str(record["short_description"]),}
        valid_records.append(cleaned_record)

    rejected_count = missing_file_num + invalid_json_num + missing_field_num + negative_duration_num

    logging.info("Telephony files requested: %s", len(call_ids))
    logging.info("Loaded %s valid telephony records", len(valid_records))
    logging.info("Rejected %s telephony records", rejected_count)
    logging.info("Rejected missing files: %s", missing_file_num)
    logging.info("Rejected because of invalid JSON: %s", invalid_json_num)
    logging.info("Rejected because of missing fields: %s", missing_field_num)
    logging.info("Rejected because of negative duration: %s", negative_duration_num)

    ti.xcom_push(key="telephony_records", value = valid_records)


def transform_and_load_duckdb(**context):
    logging.info("Starting transform_and_load_duckdb")

    ti = context["ti"]
    call_ids = ti.xcom_pull(task_ids="detect_new_calls", key="new_call_ids")
    batch_max_call_time = ti.xcom_pull(task_ids="detect_new_calls", key="batch_max_call_time")
    telephony_records = ti.xcom_pull(task_ids="load_telephony_details", key="telephony_records")

    if not call_ids:
        logging.info("no new calls to process")
        return

    if not telephony_records:
        logging.info("No valid telephony records to load")
        return

    telephony_by_call_id = build_telephony_map(telephony_records)

    mysql_conn = mysql.connector.connect(**get_mysql_config())
    mysql_cursor = mysql_conn.cursor(dictionary=True)

    placeholders = []
    for _ in call_ids:
        placeholders.append("%s")

    placeholder_string = ", ".join(placeholders)

    query = f"""
    SELECT
    calls.call_id,
    calls.employee_id,
    emp.full_name,
    emp.team,
    emp.role,
    emp.hire_date,
    calls.call_time,
    calls.phone,
    calls.direction,
    calls.status
    FROM calls
    JOIN employees AS emp
    ON calls.employee_id = emp.employee_id
    WHERE calls.call_id IN ({placeholder_string})
    """

    mysql_cursor.execute(query, tuple(call_ids))
    source_rows = mysql_cursor.fetchall()

    logging.info("Fetched %s source rows from MySQL join", len(source_rows))

    final_rows = []
    dropped_count = 0

    for row in source_rows:
        call_id = int(row["call_id"])
        telephony = telephony_by_call_id.get(call_id)

        if telephony is None:
            logging.warning("No telephony record for call_id=%s", call_id)
            dropped_count += 1

            continue

        final_row = (
            call_id,
            int(row["employee_id"]),
            str(row["full_name"]),
            str(row["team"]),
            str(row["role"]),
            row["hire_date"],
            row["call_time"],
            str(row["phone"]),
            str(row["direction"]),
            str(row["status"]),
            int(telephony["duration_sec"]),
            str(telephony["short_description"]),)

        final_rows.append(final_row)

    duck_conn = get_duckdb_connection()

    if final_rows:
        duck_conn.executemany(
            """
            INSERT OR REPLACE INTO support_call_enriched (
            call_id,
            employee_id,
            full_name,
            team,
            role,
            hire_date,
            call_time,
            phone,
            direction,
            status,
            duration_sec,
            short_description
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            final_rows,)

        logging.info("Loaded %s rows into Duckdb", len(final_rows))

        if batch_max_call_time is not None:
            duck_conn.execute(
                """
                UPDATE pipeline_metadata
                SET last_loaded_call_time = ?
                WHERE pipeline_name = ?
                """,
                [batch_max_call_time, pipeline_name])
            
            logging.info("Updated watermark to %s", batch_max_call_time)

    logging.info("Dropped %s rows during transform", dropped_count)

    duck_conn.close()
    mysql_cursor.close()
    mysql_conn.close()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": task_failure_alert,
}

with DAG(
    dag_id="support_call_enrichment_dag",
    default_args=default_args,
    description="Hourly support call enrichment pipeline or something like that",
    start_date=datetime(2026, 3, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["I_love_airflow_fr_fr_ong"]
) as dag:

    detect_new_calls_task = PythonOperator(
        task_id="detect_new_calls",
        python_callable=detect_new_calls
    )

    load_telephony_details_task = PythonOperator(
        task_id="load_telephony_details",
        python_callable=load_telephony_details
    )

    transform_and_load_duckdb_task = PythonOperator(
        task_id="transform_and_load_duckdb",
        python_callable= transform_and_load_duckdb
    )

    detect_new_calls_task >> load_telephony_details_task >> transform_and_load_duckdb_task