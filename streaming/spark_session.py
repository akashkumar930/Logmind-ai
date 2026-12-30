from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(name):
    builder = (
        SparkSession.builder.appName(name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
    )
    kafka = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    return configure_spark_with_delta_pip(builder, extra_packages=[kafka]).getOrCreate()
