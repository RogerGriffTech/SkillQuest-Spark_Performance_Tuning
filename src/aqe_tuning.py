from pathlib import Path
from time import perf_counter
from pyspark.sql import functions as F
from common import create_spark_session

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

spark = create_spark_session("StreamFlix AQE Coalescing")

spark.conf.set(
    "spark.sql.adaptive.enabled", "true" # Enable AQE
)
spark.conf.set(
    "spark.sql.shuffle.partitions", "200"
)
# Enable partition coalescing
spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.enabled", "true"
)
# Disable Broadcast Join
spark.conf.set(
    "spark.sql.autoBroadcastJoinThreshold", "-1"
)
spark.conf.set(
    "spark.sql.adaptive.autoBroadcastJoinThreshold", "-1"
)

spark.conf.set(
    "spark.sql.join.preferSortMergeJoin", "true"
)
spark.conf.set(
    "spark.sql.adaptive.skewJoin.enabled", "false" # Disable skew optimization for this experiment
)

# Read data
catalog = spark.read.parquet(
    str(DATA_DIR / "content_catalog")
)

sessions = spark.read.parquet(
    str(DATA_DIR / "viewing_sessions")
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

# Print the initial execution plan before AQE optimization
print("\nInitial AQE Execution Plan:")
result_df.explain("formatted")

print("\nExecuting workload...")
start_time = perf_counter()
results = result_df.collect()
end_time = perf_counter()
execution_time = end_time - start_time

print(f"\nExecution time: {execution_time:.2f} seconds")

# Print the final execution plan after AQE optimization
print("\nFinal AQE Execution Plan:")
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