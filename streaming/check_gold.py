from spark_session import get_spark

spark = get_spark("check-gold")

for name in ["gold_metrics", "alerts"]:
    df = spark.read.format("delta").load(f"data/{name}")
    print(name, "rows:", df.count())
    df.orderBy("start", ascending=False).show(10, truncate=False)
