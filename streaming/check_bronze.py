from spark_session import get_spark

df = get_spark("check").read.format("delta").load("data/bronze")
print("rows:", df.count())
df.select("raw", "offset").show(5, truncate=False)
