import json
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import dag


TABLES_FILE = Path(__file__).resolve().parents[1] / "jobs" / "bronze_tables.json"
with TABLES_FILE.open(encoding="utf-8") as config_file:
    TABLES: dict[str, list[list[str]]] = json.load(config_file)


@dag(
    dag_id="source_csv_to_bronze",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_tasks=2,
    max_active_runs=1,
    params={"ingest_date": ""},
    tags=["source", "bronze", "spark"],
)
def source_csv_to_bronze() -> None:
    for table_name in sorted(TABLES):
        SparkSubmitOperator(
            task_id=f"spark_{table_name}_to_bronze",
            conn_id="spark_default",
            application="/opt/airflow/jobs/csv_to_bronze.py",
            name=f"csv_to_bronze_{table_name}",
            application_args=[
                "--table",
                table_name,
                "--input",
                f"file:///opt/lakehouse/inbox/{table_name}.csv",
                "--output",
                f"s3a://lakehouse/bronze/{table_name}",
                "--ingest-date",
                "{{ params.ingest_date or ds }}",
            ],
            retries=1,
            retry_delay=timedelta(minutes=2),
        )


source_csv_to_bronze()
