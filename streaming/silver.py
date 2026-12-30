"""Bronze -> silver (clean, de-duplicated) + rejected (broken lines)."""
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import LongType, StringType, StructField, StructType

from spark_session import get_spark

spark = get_spark("silver")

fields = ["event_id", "timestamp", "service", "level", "message"]
schema = StructType(
    [StructField(f, StringType()) for f in fields]
    + [StructField("latency_ms", LongType())]
)

parsed = (
    spark.readStream.format("delta").load("data/bronze")
    .withColumn("log", from_json(col("raw"), schema))
    .select("raw", "ingested_at", "log.*")
    .withColumn("event_time", to_timestamp("timestamp"))
)

is_valid = (
    col("event_id").isNotNull()
    & col("event_time").isNotNull()
    & col("service").isNotNull()
    & col("level").isNotNull()
)


def write(df, name):
    (df.writeStream.format("delta")
        .option("checkpointLocation", f"data/checkpoints/{name}")
        .trigger(processingTime="10 seconds")
        .start(f"data/{name}"))


clean = (
    parsed.filter(is_valid)
    .drop("raw", "timestamp")
    .withWatermark("event_time", "10 minutes")
    .dropDuplicatesWithinWatermark(["event_id"])
)

write(clean, "silver")
write(parsed.filter(~is_valid).select("raw", "ingested_at"), "rejected")
spark.streams.awaitAnyTermination()
