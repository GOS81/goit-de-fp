import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = os.getenv("DATALAKE_DIR", "/opt/airflow/datalake")
TABLES = ["athlete_bio", "athlete_event_results"]


def clean_text_columns(df):
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            col_name = field.name
            df = df.withColumn(
                col_name,
                F.trim(F.regexp_replace(F.col(col_name), r"[^a-zA-Z0-9,.\"' ]", "")),
            )
    return df


def main():
    spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table in TABLES:
        bronze_path = os.path.join(BASE_DIR, "bronze", table)
        df = spark.read.parquet(bronze_path)
        df_clean = clean_text_columns(df).dropDuplicates()

        silver_path = os.path.join(BASE_DIR, "silver", table)
        df_clean.write.mode("overwrite").parquet(silver_path)
        print(f"Saved cleaned table '{table}' to {silver_path}:")
        df_clean.show()

    spark.stop()


if __name__ == "__main__":
    main()
