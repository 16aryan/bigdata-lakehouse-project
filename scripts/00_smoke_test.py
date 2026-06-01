from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
import os

# =========================================================
# MinIO Configuration
# =========================================================
MINIO_ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

# =========================================================
# Local CSV Path
# =========================================================
csv_path = os.path.abspath("data/sample/trips.csv")

# =========================================================
# Spark Session
# =========================================================
spark = (
    SparkSession.builder
    .appName("smoke-test")
    .master("local[*]")

    # =====================================================
    # Required Packages
    # =====================================================
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.6,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.367"
    )

    # =====================================================
    # S3A / MinIO Configuration
    # =====================================================
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )

    .config(
        "spark.hadoop.fs.s3a.endpoint",
        MINIO_ENDPOINT
    )

    .config(
        "spark.hadoop.fs.s3a.access.key",
        ACCESS_KEY
    )

    .config(
        "spark.hadoop.fs.s3a.secret.key",
        SECRET_KEY
    )

    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    .config(
        "spark.hadoop.fs.s3a.path.style.access",
        "true"
    )

    .config(
        "spark.hadoop.fs.s3a.connection.ssl.enabled",
        "false"
    )

    # =====================================================
    # FIX ALL TIME-BASED CONFIG ISSUES
    # =====================================================

    # Fix: "24h"
    .config(
        "spark.hadoop.fs.s3a.multipart.purge.age",
        "86400"
    )

    # Fix: connection ttl
    .config(
        "spark.hadoop.fs.s3a.connection.ttl",
        "86400000"
    )

    # Fix: "30m"
    .config(
        "spark.hadoop.fs.s3a.assumed.role.session.duration",
        "1800"
    )

    # Fix: "500ms"
    .config(
        "spark.hadoop.fs.s3a.retry.interval",
        "500"
    )

    # Fix: "100ms"
    .config(
        "spark.hadoop.fs.s3a.retry.throttle.interval",
        "100"
    )

    # =====================================================
    # Standard Timeout Settings
    # =====================================================
    .config(
        "spark.hadoop.fs.s3a.connection.establish.timeout",
        "60000"
    )

    .config(
        "spark.hadoop.fs.s3a.connection.timeout",
        "60000"
    )

    .config(
        "spark.hadoop.fs.s3a.socket.timeout",
        "60000"
    )

    .config(
        "spark.hadoop.fs.s3a.attempts.maximum",
        "3"
    )

    .config(
        "spark.hadoop.fs.s3a.threads.keepalivetime",
        "60"
    )

    .config(
        "spark.hadoop.fs.s3a.connection.maximum",
        "100"
    )

    .config(
        "spark.hadoop.fs.s3a.paging.maximum",
        "1000"
    )

    .config(
        "spark.hadoop.fs.s3a.multipart.size",
        "104857600"
    )

    .config(
        "spark.hadoop.fs.s3a.multipart.threshold",
        "104857600"
    )

    # =====================================================
    # Local Warehouse
    # =====================================================
    .config(
        "spark.sql.warehouse.dir",
        os.path.abspath("spark-warehouse")
    )

    .getOrCreate()
)

# =========================================================
# Reduce Log Noise
# =========================================================
spark.sparkContext.setLogLevel("WARN")

# =========================================================
# DEBUG ALL S3A CONFIGS
# =========================================================
print("\n================ S3A CONFIG DEBUG ================\n")

hconf = spark.sparkContext._jsc.hadoopConfiguration()
it = hconf.iterator()

while it.hasNext():
    e = it.next()

    key = e.getKey()
    value = str(e.getValue())

    if "s3a" in key:
        print(f"{key} = {value}")

print("\n==================================================\n")

# =========================================================
# Read CSV
# =========================================================
print("Reading CSV from:")
print(csv_path)

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(csv_path)
)

# =========================================================
# Show Data
# =========================================================
print("\nColumns:")
print(df.columns)

print("\nPreview:")
df.show(5, truncate=False)

print("\nSchema:")
df.printSchema()

# =========================================================
# Transform Data
# =========================================================
df2 = (
    df
    .withColumn(
        "passenger_count",
        col("passenger_count").cast("int")
    )
    .withColumn(
        "trip_distance",
        col("trip_distance").cast("double")
    )
    .withColumn(
        "fare_amount",
        col("fare_amount").cast("double")
    )
    .withColumn(
        "tip_amount",
        col("tip_amount").cast("double")
    )
    .withColumn(
        "pickup_ts",
        to_timestamp("pickup_datetime")
    )
    .withColumn(
        "dropoff_ts",
        to_timestamp("dropoff_datetime")
    )
)

# =========================================================
# Output Path
# =========================================================
out_path = "s3a://bronze/trips_parquet/"

print("\nWriting parquet to:")
print(out_path)

# =========================================================
# Write to MinIO
# =========================================================
(
    df2.write
    .mode("overwrite")
    .parquet(out_path)
)

# =========================================================
# Success Output
# =========================================================
print("\n================ SUCCESS ================\n")

print("Parquet written successfully!")
print("Output Path:", out_path)

print("\nRow Count:")
print(df2.count())

print("\n=========================================\n")

# =========================================================
# Stop Spark
# =========================================================
spark.stop()