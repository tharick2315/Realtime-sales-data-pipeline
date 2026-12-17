"""Batch job: clean HDFS data, aggregate, and load results into MySQL."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS = os.getenv("HDFS_URL", "hdfs://localhost:9000")
JDBC_URL = f"jdbc:mysql://{os.getenv('MYSQL_HOST', 'localhost')}:3306/analytics_db"

spark = SparkSession.builder.appName("ProcessOrders").getOrCreate()

orders = (
    spark.read.parquet(f"{HDFS}/data/raw/orders")
    .dropna(subset=["event_id", "product", "quantity", "price", "created_at"])
    .filter((F.col("quantity") > 0) & (F.col("price") > 0))
    .dropDuplicates(["event_id"])
    .withColumn("product", F.initcap(F.trim("product")))
    .withColumn("revenue",
                (F.col("quantity") * F.col("price")).cast("decimal(18,2)"))
    .withColumn("order_date", F.to_date("created_at"))
)

daily = orders.groupBy("order_date", "source").agg(
    F.count("*").alias("total_orders"),
    F.sum("quantity").alias("total_quantity"),
    F.sum("revenue").alias("total_revenue"),
)

products = orders.groupBy("product").agg(
    F.sum("quantity").alias("total_quantity"),
    F.sum("revenue").alias("total_revenue"),
)


def save(df, table):
    (df.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table)
        .option("user", os.getenv("MYSQL_USER", "root"))
        .option("password", os.environ["MYSQL_PASSWORD"])
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("truncate", "true")  # keep table schema on reload
        .mode("overwrite")
        .save())


save(daily, "daily_sales")
save(products, "product_sales")
spark.stop()
