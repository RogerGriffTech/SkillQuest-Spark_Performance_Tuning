from pathlib import Path
from pyspark.sql import functions as F
from common import create_spark_session

# Global Variable Declarations
DATA_DIR = Path(__file__).resolve().parent.parent / "data"

NUM_SESSIONS = 5_000_000
NUM_CONTENT = 10_000
NUM_USERS = 500_000
NUM_PARTITIONS = 32

GENRES = [
    "Action",
    "Comedy",
    "Drama",
    "Horror",
    "Documentary",
    "Sci-Fi",
    "Romance",
    "Thriller",
    "Animation",
    "Fantasy"
]

DEVICES = [
    "Smart TV",
    "Mobile",
    "Tablet",
    "Desktop",
    "Gaming Console"
]

COUNTRIES = [
    "United States",
    "Canada",
    "United Kingdom",
    "Germany",
    "Australia"
]

MATURITY_RATINGS = [
    "G",
    "PG",
    "PG-13",
    "R",
    "TV-MA"
]

# Generate content records based on the global variables we have established
def generate_content_catalog(spark):

    genres = F.array(*[F.lit(g) for g in GENRES])

    ratings = F.array(
        *[F.lit(r) for r in MATURITY_RATINGS]
    )

    catalog = (
        spark.range(1, NUM_CONTENT + 1)
        .withColumnRenamed("id", "content_id")
        .withColumn(
            "content_id",
            F.col("content_id").cast("int")
        )
        .withColumn(
            "title",
            F.concat(F.lit("Title "), F.col("content_id"))
        )
        .withColumn(
            "content_type",
            F.when(F.rand(10) < 0.6, "Movie")
            .otherwise("TV Show")
        )
        .withColumn(
            "genre",
            F.element_at(
                genres,
                (F.rand(20) * len(GENRES)).cast("int") + 1
            )
        )
        .withColumn(
            "release_year",
            (F.rand(30) * 27).cast("int") + 2000
        )
        .withColumn(
            "duration_minutes",
            F.when(
                F.col("content_type") == "Movie",
                (F.rand(40) * 91).cast("int") + 90
            ).otherwise(
                (F.rand(50) * 41).cast("int") + 20
            )
        )
        .withColumn(
            "maturity_rating",
            F.element_at(
                ratings,
                (F.rand(60) * len(MATURITY_RATINGS))
                .cast("int") + 1
            )
        )
    )

    return catalog

# Generate viewing sessions based on Global Variables
def generate_viewing_sessions(spark):

    devices = F.array(*[F.lit(d) for d in DEVICES])

    countries = F.array(*[F.lit(c) for c in COUNTRIES])

    sessions = (
        spark.range(
            1,
            NUM_SESSIONS + 1,
            numPartitions=NUM_PARTITIONS
        )
        .withColumnRenamed("id", "session_id")
        .withColumn(
            "user_id",
            (F.rand(100) * NUM_USERS).cast("int") + 1
        )
        .withColumn(
            "content_id",
            (F.rand(200) * NUM_CONTENT).cast("int") + 1
        )
        .withColumn(
            "session_date",
            F.date_add(
                F.lit("2026-01-01").cast("date"),
                (F.rand(300) * 90).cast("int")
            )
        )
        .withColumn(
            "watch_duration_minutes",
            F.round(F.rand(400) * 119 + 1, 2)
        )
        .withColumn(
            "device_type",
            F.element_at(
                devices,
                (F.rand(500) * len(DEVICES)).cast("int") + 1
            )
        )
        .withColumn(
            "country",
            F.element_at(
                countries,
                (F.rand(600) * len(COUNTRIES)).cast("int") + 1
            )
        )
        .withColumn(
            "completed",
            F.rand(700) < 0.7
        )
    )

    return sessions

# Entry point to the program
if __name__ == "__main__":

    spark = create_spark_session(
        "StreamFlix Data Generation"
    )

    print("Generating content catalog...")

    catalog = generate_content_catalog(spark)

    catalog.write.mode("overwrite").parquet(
        str(DATA_DIR / "content_catalog")
    )

    print("Content catalog generated successfully.")

    print("Generating viewing sessions...")

    sessions = generate_viewing_sessions(spark)

    sessions.write.mode("overwrite").parquet(
        str(DATA_DIR / "viewing_sessions")
    )

    print("Viewing sessions generated successfully.")

    print("Data generation complete.")

    spark.stop()