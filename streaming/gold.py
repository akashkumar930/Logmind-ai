"""Silver -> per-service metrics each minute (gold) + alerts."""
from pyspark.sql.functions import avg, col, count, lit, when, window
from pyspark.sql.functions import sum as total

from spark_session import get_spark

spark = get_spark("gold")

metrics = (
    spark.readStream.format("delta").load("data/silver")
    .withWatermark("event_time", "1 minute")
    .groupBy(window("event_time", "1 minute"), "service")
    .agg(
        count(lit(1)).alias("logs"),
        total(when(col("level") == "ERROR", 1).otherwise(0)).alias("errors"),
        avg("latency_ms").alias("avg_latency_ms"),
    )
    .select("window.start", "window.end", "service", "logs", "errors", "avg_latency_ms")
    .withColumn("error_rate", col("errors") / col("logs"))
)

# Simple first rule; a per-service baseline can replace it later
alerts = metrics.filter((col("error_rate") > 0.2) & (col("logs") >= 100))


def write(df, name):
    (df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"data/checkpoints/{name}")
        .trigger(processingTime="10 seconds")
        .start(f"data/{name}"))


write(metrics, "gold_metrics")
write(alerts, "alerts")
spark.streams.awaitAnyTermination()
