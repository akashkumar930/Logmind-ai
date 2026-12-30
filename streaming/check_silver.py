from spark_session import get_spark

spark = get_spark("check-silver")

for name in ["silver", "rejected"]:
    df = spark.read.format("delta").load(f"data/{name}")
    print(name, "rows:", df.count())
    df.show(5, truncate=False)
