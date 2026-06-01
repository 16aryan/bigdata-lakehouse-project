from pyspark.sql import SparkSession

# =========================
# MINIO CONFIG
# =========================
MINIO_ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

# =========================
# SPARK SESSION (ICEBERG + S3A)
# =========================
spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Lakehouse-Bronze")
    .master("local[*]")

    # =========================
    # DEPENDENCIES
    # =========================
    .config(
        "spark.jars.packages",
        ",".join([
            "org.apache.hadoop:hadoop-aws:3.3.4",
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"
        ])
    )

    # =========================
    # S3A / MINIO CONFIG
    # =========================
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    # =========================
    # ICEBERG CATALOG (LAKEHOUSE)
    # =========================
    .config(
        "spark.sql.catalog.lakehouse",
        "org.apache.iceberg.spark.SparkCatalog"
    )
    .config(
        "spark.sql.catalog.lakehouse.type",
        "hadoop"
    )
    .config(
        "spark.sql.catalog.lakehouse.warehouse",
        "s3a://bronze/"
    )

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =========================
# INPUT DATA (LOCAL FILE)
# =========================
input_path = "data/raw/yellow_tripdata_2026-01.parquet"

df = spark.read.parquet(input_path)

print("Row count:", df.count())
df.printSchema()

# =========================
# BRONZE LAYER → ICEBERG TABLE
# =========================
df.writeTo("lakehouse.bronze_yellow_taxi") \
    .createOrReplace()

print("✅ Bronze layer written to Iceberg Lakehouse")

spark.stop()