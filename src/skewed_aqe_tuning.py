from pathlib import Path
from time import perf_counter
from pyspark.sql import functions as F
from common import create_spark_session

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

spark = create_spark_session("StreamFlix Skewed AQE")
# Enable Adaptive Query Execution
spark.conf.set(
    "spark.sql.adaptive.enabled", "true"
)

# Disable coalescing to isolate skew optimization
spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.enabled", "false"
)

# Enable skew join optimization
spark.conf.set(
    "spark.sql.adaptive.skewJoin.enabled", "true"
)

# Disable automatic broadcast joins
spark.conf.set(
    "spark.sql.autoBroadcastJoinThreshold", "-1"
)

spark.conf.set(
    "spark.sql.adaptive.autoBroadcastJoinThreshold", "-1"
)

# Maintain the original shuffle partition count
spark.conf.set(
    "spark.sql.shuffle.partitions", "200"
)

# Prefer sort-merge joins
spark.conf.set(
    "spark.sql.join.preferSortMergeJoin", "true"
)

# Configure skew detection
spark.conf.set(
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5"
)

spark.conf.set(
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
    "5MB"
)

# Target smaller partitions when splitting skewed data
spark.conf.set(
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "4MB"
)
# Read data
catalog = spark.read.parquet(
    str(DATA_DIR / "content_catalog")
)

sessions = spark.read.parquet(
    str(DATA_DIR / "viewing_sessions_skewed")
)

joined_df = sessions.hint("MERGE").join(
    catalog,
    on="content_id",
    how="inner"
)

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

print("\nInitial Execution Plan:")
result_df.explain("formatted")

print("\nExecuting workload...")

start_time = perf_counter()
results = result_df.collect()
end_time = perf_counter()

execution_time = end_time - start_time

print(f"\nExecution time: {execution_time:.2f} seconds")

print("\nFinal Execution Plan:")
result_df.explain("formatted")

print("\nBusiness results:")
for row in sorted(results, key=lambda row: row.genre):
    print(row)

print(
    "\nTotal sessions after aggregation:",
    sum(row.total_sessions for row in results)
)

input("\nPress Enter to stop Spark...")
spark.stop()