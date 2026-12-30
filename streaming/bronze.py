"""Kafka -> bronze Delta table. Raw text is kept so it can be re-parsed later."""
from pyspark.sql.functions import col, current_timestamp

from spark_session import get_spark

spark = get_spark("bronze")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "app-logs")
    .option("startingOffsets", "earliest")
    .load()
)

bronze = raw.select(
    col("value").cast("string").alias("raw"),
    "topic", "partition", "offset",
    col("timestamp").alias("kafka_time"),
    current_timestamp().alias("ingested_at"),
)

(bronze.writeStream.format("delta")
    .option("checkpointLocation", "data/checkpoints/bronze")
    .trigger(processingTime="10 seconds")
    .start("data/bronze")
    .awaitTermination())
