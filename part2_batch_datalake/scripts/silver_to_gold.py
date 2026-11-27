import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = os.getenv("DATALAKE_DIR", "/opt/airflow/datalake")


def main():
    spark = SparkSession.builder.appName("SilverToGold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    bio_path = os.path.join(BASE_DIR, "silver", "athlete_bio")
    results_path = os.path.join(BASE_DIR, "silver", "athlete_event_results")

    df_bio = spark.read.parquet(bio_path)
    df_results = spark.read.parquet(results_path)

    num_pattern = r"^\d+(\.\d+)?$"
    df_bio_valid = (
        df_bio.withColumn("height_str", F.trim(F.col("height").cast("string")))
        .withColumn("weight_str", F.trim(F.col("weight").cast("string")))
        .filter(
            F.col("height_str").isNotNull()
            & F.col("height_str").rlike(num_pattern)
            & F.col("weight_str").isNotNull()
            & F.col("weight_str").rlike(num_pattern)
        )
        .withColumn("height", F.col("height_str").cast("double"))
        .withColumn("weight", F.col("weight_str").cast("double"))
        .filter((F.col("height") > 0) & (F.col("weight") > 0))
        .select("athlete_id", "sex", "height", "weight")
    )

    df_joined = df_results.join(df_bio_valid, on="athlete_id", how="inner")

    df_gold = (
        df_joined.groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.round(F.avg("weight"), 4).alias("avg_weight"),
            F.round(F.avg("height"), 4).alias("avg_height"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )

    gold_path = os.path.join(BASE_DIR, "gold", "avg_stats")
    df_gold.write.mode("overwrite").parquet(gold_path)
    print(f"Saved gold table to {gold_path}:")
    df_gold.show()

    spark.stop()


if __name__ == "__main__":
    main()
