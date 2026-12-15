from pathlib import Path
from pyspark.sql import functions as F
from common import create_spark_session

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

spark = create_spark_session("StreamFlix Data Validation")

catalog = spark.read.parquet(
    str(DATA_DIR / "content_catalog")
)

sessions = spark.read.parquet(
    str(DATA_DIR / "viewing_sessions")
)

# Verify Counts
print("Content catalog count:", catalog.count())
print("Viewing sessions count:", sessions.count())

# Verify Schemas
print("\nContent catalog schema:")
catalog.printSchema()
print("\nViewing sessions schema:")
sessions.printSchema()

# Output sample records
print("\nSample content records:")
catalog.show(5, truncate=False)
print("\nSample viewing sessions:")
sessions.show(5, truncate=False)

# Check for skew in initial dataset
content_distribution = (
    sessions
    .groupBy("content_id")
    .count()
)

print("\nContent distribution statistics:")

content_distribution.agg(
    F.count("*").alias("unique_content_ids"),
    F.min("count").alias("min_sessions"),
    F.max("count").alias("max_sessions"),
    F.avg("count").alias("avg_sessions"),
    F.stddev("count").alias("stddev_sessions")
).show()

print("\nTop 10 most watched titles:")

content_distribution.orderBy(
    F.desc("count")
).show(10)

# Check for duplicate keys
print("\nDuplicate catalog keys:")

catalog.groupBy("content_id").count().filter(
    F.col("count") > 1
).show()

print("\nUnmatched viewing sessions:")

unmatched = sessions.join(
    catalog.select("content_id"),
    on="content_id",
    how="left_anti"
)

print("Unmatched records:", unmatched.count())

input("Press Enter to stop Spark...")

spark.stop()