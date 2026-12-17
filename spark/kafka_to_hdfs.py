"""Streams raw events from Kafka into HDFS as Parquet."""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

HDFS = os.getenv("HDFS_URL", "hdfs://localhost:9000")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("source", StringType()),
    StructField("customer", StringType()),
    StructField("product", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", DoubleType()),
    StructField("created_at", StringType()),
])

spark = SparkSession.builder.appName("KafkaToHDFS").getOrCreate()

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("created_at", to_timestamp("created_at"))
)

(events.writeStream.format("parquet")
    .option("path", f"{HDFS}/data/raw/orders")
    .option("checkpointLocation", f"{HDFS}/checkpoints/orders")
    .trigger(processingTime="30 seconds")
    .start()
    .awaitTermination())
