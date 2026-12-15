from pyspark.sql import SparkSession

# setting up a common environment to use to see the difference in how data is handled, not how the session is made.
def create_spark_session(app_name):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[8]")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.ui.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


if __name__ == "__main__":
    spark = create_spark_session("StreamFlix Environment Test")

    print(f"Spark Version: {spark.version}")
    print(f"Spark Master: {spark.sparkContext.master}")
    print(f"Spark UI: {spark.sparkContext.uiWebUrl}")

    df = spark.range(1000)

    print(f"Record Count: {df.count()}")

    input("Press Enter to stop Spark...")

    spark.stop()