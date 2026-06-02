from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("MinIO-Test")
    .master("local[*]")

    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
    )

    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")

    .config("spark.hadoop.fs.s3a.endpoint",
            "http://localhost:9000")

    .config("spark.hadoop.fs.s3a.access.key",
            "minioadmin")

    .config("spark.hadoop.fs.s3a.secret.key",
            "minioadmin")

    .config("spark.hadoop.fs.s3a.path.style.access",
            "true")

    .config("spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false")

    .getOrCreate()
)

df = spark.read.parquet(
    "s3a://bronze/yellow_taxi/"
)

print("Rows:", df.count())

df.show(5)

spark.stop()