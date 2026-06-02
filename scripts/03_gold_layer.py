from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, avg, count, to_date
)

# ==================================================
# MINIO CONFIG
# ==================================================
MINIO_ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

# ==================================================
# SPARK SESSION (CLEAN + FIXED)
# ==================================================
spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Gold-Layer")
    .master("local[*]")

    # REQUIRED JARS (CRITICAL FIX)
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
    )

    # REQUIRED S3A CLASS FIX
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")

    # MINIO CONNECTION
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("🚀 Starting Gold Layer Pipeline")

# ==================================================
# READ SILVER DATA (FROM MINIO)
# ==================================================
silver_path = "s3a://silver/silver_yellow_taxi/"

print("Reading Silver data from:", silver_path)

silver_df = spark.read.parquet(silver_path)

print(f"Silver rows loaded: {silver_df.count():,}")

# ==================================================
# GOLD LAYER 1: DAILY REVENUE
# ==================================================
daily_revenue = (
    silver_df
    .withColumn("trip_date", to_date("tpep_pickup_datetime"))
    .groupBy("trip_date")
    .agg(
        sum("total_amount").alias("total_revenue"),
        count("*").alias("total_trips"),
        avg("trip_distance").alias("avg_trip_distance")
    )
)

# ==================================================
# GOLD LAYER 2: PAYMENT ANALYSIS
# ==================================================
payment_analysis = (
    silver_df
    .groupBy("payment_type")
    .agg(
        count("*").alias("trip_count"),
        sum("total_amount").alias("total_revenue"),
        avg("tip_amount").alias("avg_tip")
    )
)

# ==================================================
# GOLD LAYER 3: ZONE ANALYSIS
# ==================================================
zone_analysis = (
    silver_df
    .groupBy("PULocationID")
    .agg(
        count("*").alias("trip_count"),
        avg("total_amount").alias("avg_fare"),
        sum("total_amount").alias("total_revenue")
    )
)

# ==================================================
# WRITE TO MINIO (GOLD LAYER)
# ==================================================
print("Writing Gold tables to MinIO...")

daily_revenue.write.mode("overwrite").parquet(
    "s3a://gold/daily_revenue/"
)

payment_analysis.write.mode("overwrite").parquet(
    "s3a://gold/payment_analysis/"
)

zone_analysis.write.mode("overwrite").parquet(
    "s3a://gold/zone_analysis/"
)

print("✅ Gold Layer successfully written to MinIO!")

spark.stop()