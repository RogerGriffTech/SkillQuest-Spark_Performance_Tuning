from pathlib import Path
from time import perf_counter
from pyspark.sql import functions as F
from common import create_spark_session

# Global Variables
DATA_DIR = Path(__file__).resolve().parent.parent / "data"
# Salting configuration
SALT_BUCKETS = 8
SKEWED_CONTENT_ID = 1

spark = create_spark_session("StreamFlix Skewed Salting")
spark.conf.set("spark.sql.adaptive.enabled", "false") # Disable AQE
spark.conf.set(
    "spark.sql.autoBroadcastJoinThreshold", "-1" # Disable Broadcast Join
)
spark.conf.set(
    "spark.sql.shuffle.partitions", "200"
)
spark.conf.set(
    "spark.sql.join.preferSortMergeJoin", "true"
)

# Read data
catalog = spark.read.parquet(
    str(DATA_DIR / "content_catalog")
)

sessions = spark.read.parquet(
    str(DATA_DIR / "viewing_sessions_skewed")
)

# Distribute skewed viewing sessions across salt values
salted_sessions = sessions.withColumn(
    "salt",
    F.when(
        F.col("content_id") == SKEWED_CONTENT_ID,
        F.floor(F.rand(seed=42) * SALT_BUCKETS).cast("int")
    ).otherwise(F.lit(0))
)

# Replicate the skewed catalog record across all salt values
salted_catalog = (
    catalog
    .withColumn(
        "salt",
        F.when(
            F.col("content_id") == SKEWED_CONTENT_ID,
            F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))
        ).otherwise(F.array(F.lit(0)))
    )
    .withColumn("salt", F.explode("salt"))
)

# Join using the composite salted key
joined_df = salted_sessions.hint("MERGE").join(
    salted_catalog,
    on=["content_id", "salt"],
    how="inner"
).drop("salt")

result_df = (
    joined_df
    .groupBy("genre")
    .agg(
        F.count("*").alias("total_sessions"),

        F.round(
            F.sum("watch_duration_minutes") / 60, 2
        ).alias("total_watch_hours"),

        F.round(
            F.avg("watch_duration_minutes"), 2
        ).alias("avg_watch_duration"),

        F.sum(
            F.col("completed").cast("int")
        ).alias("completed_sessions")
    )
    .withColumn(
        "completion_rate",
        F.round(
            F.col("completed_sessions") /
            F.col("total_sessions") * 100,
            2
        )
    )
)

# Print the Execution Plan for the result_df
print("\nSalting Execution Plan:")
result_df.explain("formatted")

print("\nExecuting workload...")
start_time = perf_counter()
results = result_df.collect()
end_time = perf_counter()
execution_time = end_time - start_time

print(f"\nExecution time: {execution_time:.2f} seconds")

print("\nBusiness results:")
for row in sorted(results, key=lambda row: row.genre):
    print(row)
print(
    "\nTotal sessions after aggregation:",
    sum(row.total_sessions for row in results)
)

input("\nPress Enter to stop Spark...")
spark.stop()