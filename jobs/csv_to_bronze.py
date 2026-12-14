import argparse
import json
import logging
import re
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

with Path(__file__).with_name("bronze_tables.json").open(encoding="utf-8") as config_file:
    TABLES: dict[str, list[list[str]]] = json.load(config_file)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", required=True, choices=sorted(TABLES))
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--ingest-date", required=True, type=date.fromisoformat)
    return parser.parse_args()


def spark_type(type_name: str) -> DataType:
    fixed_types = {
        "date": DateType,
        "integer": IntegerType,
        "long": LongType,
        "string": StringType,
    }
    if type_name in fixed_types:
        return fixed_types[type_name]()

    decimal_match = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", type_name)
    if decimal_match:
        precision, scale = (int(value) for value in decimal_match.groups())
        return DecimalType(precision, scale)

    raise ValueError(f"Unsupported Spark type in bronze table config: {type_name}")


def table_schema(table_name: str) -> StructType:
    return StructType([
        StructField(column_name, spark_type(type_name), nullable=True)
        for column_name, type_name in TABLES[table_name]
    ])


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName(f"csv-to-bronze-{args.table}").getOrCreate()

    try:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        source = (
            spark.read
            .schema(table_schema(args.table))
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option("mode", "FAILFAST")
            .csv(args.input)
        )

        bronze = (
            source
            .withColumn("ingest_date", F.lit(args.ingest_date.isoformat()).cast("date"))
            .withColumn("ingest_timestamp", F.current_timestamp())
            .withColumn("source_file", F.input_file_name())
        )

        (
            bronze.write
            .mode("overwrite")
            .partitionBy("ingest_date")
            .parquet(args.output)
        )

        log.info(
            "Wrote table %s to %s for ingest_date=%s",
            args.table,
            args.output,
            args.ingest_date,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
