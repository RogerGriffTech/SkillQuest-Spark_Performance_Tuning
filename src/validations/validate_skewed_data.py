from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("StreamFlix Skewed Data Validation")
    .master("local[*]")
    .getOrCreate()
)

catalog = spark.read.parquet("data/content_catalog")
sessions = spark.read.parquet("data/viewing_sessions_skewed")

# Validate record count
total_sessions = sessions.count()

print(f"\nTotal viewing sessions: {total_sessions}")

# Calculate sessions per content ID
content_distribution = sessions.groupBy("content_id").agg(
    F.count("*").alias("session_count")
)

# Calculate distribution statistics
print("\nContent distribution statistics:")

content_distribution.agg(
    F.count("*").alias("unique_content_ids"),
    F.min("session_count").alias("min_sessions"),
    F.max("session_count").alias("max_sessions"),
    F.avg("session_count").alias("avg_sessions"),
    F.stddev("session_count").alias("stddev_sessions")
).show(truncate=False)

# Identify the 10 most popular content IDs
print("\nTop 10 most popular content IDs:")

content_distribution.withColumn(
    "percentage_of_sessions",
    F.round(
        F.col("session_count") / total_sessions * 100,
        4
    )
).orderBy(
    F.desc("session_count")
).show(10, truncate=False)

# Validate referential integrity
unmatched_records = sessions.join(
    catalog,
    on="content_id",
    how="left_anti"
).count()

print(f"\nUnmatched records: {unmatched_records}")

input("\nPress Enter to stop Spark...")
spark.stop()