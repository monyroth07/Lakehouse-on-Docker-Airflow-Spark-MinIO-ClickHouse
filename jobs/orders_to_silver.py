from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

schema = StructType([
    StructField("o_orderkey", LongType(), nullable=False),
    StructField("o_custkey", LongType(), nullable=False),
    StructField("o_orderstatus", StringType(), nullable=True),
    StructField("o_totalprice", DecimalType(18, 2), nullable=True),
    StructField("o_orderdate", DateType(), nullable=True),
    StructField("o_orderpriority", StringType(), nullable=True),
    StructField("o_clerk", StringType(), nullable=True),
    StructField("o_shippriority", IntegerType(), nullable=True),
    StructField("o_comment", StringType(), nullable=True),
])

spark = SparkSession.builder.appName("orders-to-silver").getOrCreate()

orders = (
    spark.read
    .parquet("s3a://lakehouse/bronze/orders")
    .select(*[field.name for field in schema.fields])
)

partitioned_orders = (
    orders
    .withColumn("order_year", F.year("o_orderdate"))
    .withColumn("order_month", F.month("o_orderdate"))
)

(
    partitioned_orders.write
    .mode("overwrite")
    .partitionBy("order_year", "order_month")
    .parquet("s3a://lakehouse/silver/orders")
)

spark.stop()