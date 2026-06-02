from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, hour, dayofweek, month, year, unix_timestamp
)

# ==================================================
# MINIO CONFIG
# ==================================================
MINIO_ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

# ==================================================
# SPARK SESSION (IMPORTANT FIXED)
# ==================================================
spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Silver-Layer")
    .master("local[*]")

    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
    )

    # S3A (CRITICAL)
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    # Credentials provider (stable)
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ==================================================
# READ FROM BRONZE (CORRECT PATH)
# ==================================================
bronze_path = "s3a://bronze/yellow_taxi/"

print("Reading Bronze data...")
bronze_df = spark.read.parquet(bronze_path)

print("Bronze rows:", bronze_df.count())

# ==================================================
# SILVER CLEANING
# ==================================================
silver_df = bronze_df.dropDuplicates()

silver_df = silver_df.filter(
    col("tpep_pickup_datetime").isNotNull() &
    col("tpep_dropoff_datetime").isNotNull()
)

silver_df = silver_df.filter(
    (col("passenger_count") > 0) &
    (col("trip_distance") > 0) &
    (col("fare_amount") >= 0) &
    (col("total_amount") >= 0)
)

# ==================================================
# FEATURE ENGINEERING
# ==================================================
silver_df = silver_df.withColumn(
    "trip_duration_minutes",
    (unix_timestamp("tpep_dropoff_datetime") -
     unix_timestamp("tpep_pickup_datetime")) / 60
)

silver_df = silver_df.filter(
    (col("trip_duration_minutes") > 0) &
    (col("trip_duration_minutes") <= 300)
)

silver_df = silver_df.withColumn("pickup_hour", hour("tpep_pickup_datetime"))
silver_df = silver_df.withColumn("pickup_day_of_week", dayofweek("tpep_pickup_datetime"))
silver_df = silver_df.withColumn("pickup_month", month("tpep_pickup_datetime"))
silver_df = silver_df.withColumn("pickup_year", year("tpep_pickup_datetime"))

silver_df = silver_df.withColumn(
    "is_weekend",
    when(col("pickup_day_of_week").isin([1, 7]), 1).otherwise(0)
)

silver_df = silver_df.withColumn(
    "tip_percentage",
    when(col("fare_amount") > 0,
         (col("tip_amount") / col("fare_amount")) * 100
    ).otherwise(0)
)

silver_df = silver_df.withColumn(
    "avg_speed_mph",
    col("trip_distance") / (col("trip_duration_minutes") / 60)
)

silver_df = silver_df.filter(col("avg_speed_mph") <= 100)

# ==================================================
# WRITE SILVER (FIXED STRUCTURE)
# ==================================================
silver_output = "s3a://silver/silver_yellow_taxi/"

print("Writing Silver data to MinIO...")
silver_df.write.mode("overwrite").parquet(silver_output)

print("Silver rows:", silver_df.count())
print("✅ Silver Layer written successfully to MinIO")

spark.stop()