from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Ingestion")
    .master("local[*]")
    .getOrCreate()
)

# Read raw parquet
df = spark.read.parquet("data/raw/yellow_tripdata_2026-01.parquet")

print("Row count:", df.count())

df.printSchema()

df.show(5)

# Write Bronze layer
df.write.mode("overwrite").parquet("data/bronze/yellow_taxi")

print("Bronze layer written!")

spark.stop()