from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("StreamFlix Skewed Data Generation")
    .master("local[*]")
    .getOrCreate()
)

catalog = spark.read.parquet("data/content_catalog")
sessions = spark.read.parquet("data/viewing_sessions")

# Select an existing content ID as our popular movie
popular_content_id = catalog.agg(
    F.min("content_id")
).first()[0]

print(f"Popular content ID: {popular_content_id}")

# Redirect approximately 60% of sessions to the popular movie
skewed_sessions = sessions.withColumn(
    "content_id",
    F.when(
        F.rand(seed=42) < 0.60,
        F.lit(popular_content_id)
    ).otherwise(F.col("content_id"))
)

# Save the skewed dataset separately
skewed_sessions.write.mode("overwrite").parquet(
    "data/viewing_sessions_skewed"
)

print("Skewed dataset generated successfully.")

spark.stop()