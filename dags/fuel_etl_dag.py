"""
Airflow DAG: Fuel Exports ETL

Checks for new Parquet files in the data/ directory every minute,
reads them, and loads the data into a PostgreSQL table.
"""
import os
import glob
import logging
from datetime import datetime, timedelta

import pandas as pd
import pyarrow.parquet as pq
import psycopg2
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.operators.python import PythonOperator

DATA_DIR = os.environ.get("FUEL_DATA_DIR", "/opt/airflow/data")
PG_CONN = {
    "host": os.environ.get("PG_HOST", "localhost"),
    "port": int(os.environ.get("PG_PORT", 5432)),
    "dbname": os.environ.get("PG_DB", "airflow"),
    "user": os.environ.get("PG_USER", "airflow"),
    "password": os.environ.get("PG_PASSWORD", "airflow"),
}

log = logging.getLogger(__name__)


def get_new_files(**context):
    """Find parquet files not yet processed."""
    conn = psycopg2.connect(**PG_CONN)
    cur = conn.cursor()
    cur.execute("SELECT filename FROM processed_files")
    processed = {row[0] for row in cur.fetchall()}
    cur.close()
    conn.close()

    all_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.parquet")))
    new_files = [f for f in all_files if os.path.basename(f) not in processed]

    log.info("Found %d new files out of %d total", len(new_files), len(all_files))
    return new_files


def load_files(**context):
    """Read new parquet files and insert into PostgreSQL."""
    ti = context["ti"]
    new_files = ti.xcom_pull(task_ids="find_new_files")

    if not new_files:
        log.info("No new files to process")
        return

    conn = psycopg2.connect(**PG_CONN)
    cur = conn.cursor()

    total_rows = 0
    for filepath in new_files:
        filename = os.path.basename(filepath)
        log.info("Processing %s", filename)

        table = pq.read_table(filepath)
        df = table.to_pandas()

        # Flatten the dock struct
        df["dock_bay"] = df["dock"].apply(lambda d: d["bay"] if d else None)
        df["dock_level"] = df["dock"].apply(lambda d: d["level"] if d else None)

        # Convert services list to PostgreSQL array format
        df["services_pg"] = df["services"].apply(lambda s: s if isinstance(s, list) else [])

        rows = []
        for _, r in df.iterrows():
            rows.append((
                r["transaction_id"],
                int(r["station_id"]),
                int(r["dock_bay"]) if r["dock_bay"] is not None else None,
                r["dock_level"],
                r["ship_name"],
                r["franchise"],
                r["captain_name"],
                r["species"],
                r["fuel_type"],
                float(r["fuel_units"]),
                float(r["price_per_unit"]),
                float(r["total_cost"]),
                r["services_pg"],
                bool(r["is_emergency"]),
                r["visited_at"],
                r["arrival_date"],
                float(r["coords_x"]),
                float(r["coords_y"]),
                filename,
            ))

        insert_sql = """
            INSERT INTO fuel_transactions (
                transaction_id, station_id, dock_bay, dock_level,
                ship_name, franchise, captain_name, species,
                fuel_type, fuel_units, price_per_unit, total_cost,
                services, is_emergency, visited_at, arrival_date,
                coords_x, coords_y, source_file
            ) VALUES %s
            ON CONFLICT (transaction_id) DO NOTHING
        """
        execute_values(cur, insert_sql, rows)

        # Mark file as processed
        cur.execute(
            "INSERT INTO processed_files (filename) VALUES (%s) ON CONFLICT DO NOTHING",
            (filename,)
        )
        conn.commit()
        total_rows += len(rows)
        log.info("Loaded %d rows from %s", len(rows), filename)

    cur.close()
    conn.close()
    log.info("Total: loaded %d rows from %d files", total_rows, len(new_files))


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="fuel_exports_etl",
    default_args=default_args,
    description="ETL: load new Parquet fuel exports into PostgreSQL",
    schedule="* * * * *",  # every minute
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "fuel", "lab5"],
) as dag:

    find_new = PythonOperator(
        task_id="find_new_files",
        python_callable=get_new_files,
    )

    load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_files,
    )

    find_new >> load
