import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PRODUCTS = ["laptop", "phone", "tablet", "monitor", "keyboard", "headset"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--output", default="s3a://lakehouse/raw/sales")
    return parser.parse_args()


def build_sales(spark: SparkSession, run_date: date, rows: int) -> DataFrame:
    products = F.array(*[F.lit(name) for name in PRODUCTS])
    return spark.range(rows).select(
        F.col("id").alias("order_id"),
        (F.rand(seed=7) * 10_000).cast("int").alias("customer_id"),
        F.element_at(products, (F.rand(seed=11) * len(PRODUCTS)).cast("int") + 1).alias("product"),
        F.round(F.rand(seed=13) * 500 + 1, 2).alias("amount"),
        F.lit(run_date.isoformat()).cast("date").alias("sale_date"),
    )


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName(f"generate_sales_{args.run_date:%Y%m%d}").getOrCreate()
    partition_path = f"{args.output}/sale_date={args.run_date.isoformat()}"

    build_sales(spark, args.run_date, args.rows).repartition(4).write.mode("overwrite").partitionBy("sale_date").parquet(args.output)

    written = spark.read.parquet(partition_path).count()
    executors = len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1
    print(f"wrote {written} rows to {partition_path} using {executors} executors")

    spark.stop()


if __name__ == "__main__":
    main()
