import logging
from datetime import date, datetime

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import BaseHook, dag, task

log = logging.getLogger(__name__)

SALES_PREFIX = "raw/sales"
SALES_STRUCTURE = "sale_date Date, order_id Int64, customer_id Int32, product String, amount Float64"
RUN_DATE = "{{ params.run_date or (dag_run.logical_date or dag_run.run_after).strftime('%Y-%m-%d') }}"


def clickhouse_client():
    import clickhouse_connect

    conn = BaseHook.get_connection("clickhouse_default")
    return clickhouse_connect.get_client(
        host=conn.host,
        port=conn.port or 8123,
        username=conn.login,
        password=conn.password,
    )


def minio_partition(run_date: str) -> str:
    day = date.fromisoformat(run_date).isoformat()
    return (
        f"s3(minio_lakehouse, filename='{SALES_PREFIX}/sale_date={day}/*.parquet', "
        f"format='Parquet', structure='{SALES_STRUCTURE}')"
    )


@dag(
    dag_id="lakehouse_sales_pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    params={"run_date": "", "rows": 100000},
    tags=["spark", "minio", "clickhouse"],
)
def lakehouse_sales_pipeline():
    spark_generate_sales = SparkSubmitOperator(
        task_id="spark_generate_sales",
        conn_id="spark_default",
        application="/opt/airflow/jobs/generate_sales.py",
        name="generate_sales",
        application_args=[
            "--run-date", RUN_DATE,
            "--rows", "{{ params.rows }}",
            "--output", f"s3a://lakehouse/{SALES_PREFIX}",
        ],
    )

    @task
    def clickhouse_query_minio(run_date: str) -> dict:
        client = clickhouse_client()
        orders, revenue = client.query(
            f"SELECT count(), round(sum(amount), 2) FROM {minio_partition(run_date)}"
        ).first_row
        log.info("clickhouse read %s orders, revenue %s, directly from minio for %s", orders, revenue, run_date)
        return {"run_date": run_date, "orders": int(orders), "revenue": float(revenue)}

    @task
    def clickhouse_load_partition(summary: dict) -> int:
        run_date = date.fromisoformat(summary["run_date"]).isoformat()
        client = clickhouse_client()
        client.command("CREATE DATABASE IF NOT EXISTS lakehouse")
        client.command(
            "CREATE TABLE IF NOT EXISTS lakehouse.sales ("
            "sale_date Date, order_id Int64, customer_id Int32, "
            "product LowCardinality(String), amount Float64"
            ") ENGINE = MergeTree PARTITION BY sale_date ORDER BY (sale_date, order_id)"
        )
        client.command(f"ALTER TABLE lakehouse.sales DROP PARTITION '{run_date}'")
        client.command(
            f"INSERT INTO lakehouse.sales "
            f"SELECT toDate('{run_date}'), order_id, customer_id, product, amount "
            f"FROM {minio_partition(run_date)}"
        )
        loaded = client.query(
            "SELECT count() FROM lakehouse.sales WHERE sale_date = {d:Date}",
            parameters={"d": run_date},
        ).first_row[0]
        if loaded != summary["orders"]:
            raise ValueError(f"loaded {loaded} rows but minio holds {summary['orders']}")
        log.info("lakehouse.sales partition %s holds %s rows", run_date, loaded)
        return int(loaded)

    minio_summary = clickhouse_query_minio(RUN_DATE)
    spark_generate_sales >> minio_summary
    clickhouse_load_partition(minio_summary)


lakehouse_sales_pipeline()
