import os
import requests
from pyspark.sql import SparkSession

BASE_DIR = os.getenv("DATALAKE_DIR", "/opt/airflow/datalake")
FTP_BASE_URL = "https://ftp.goit.study/neoversity"
TABLES = ["athlete_bio", "athlete_event_results"]


def download_data(table_name: str, landing_dir: str) -> str:
    os.makedirs(landing_dir, exist_ok=True)
    url = f"{FTP_BASE_URL}/{table_name}.csv"
    local_path = os.path.join(landing_dir, f"{table_name}.csv")
    print(f"Downloading {url} -> {local_path}")
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    with open(local_path, "wb") as f:
        f.write(response.content)
    return local_path


def main():
    spark = SparkSession.builder.appName("LandingToBronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    landing_dir = os.path.join(BASE_DIR, "landing")
    for table in TABLES:
        csv_path = download_data(table, landing_dir)
        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(csv_path)
        )
        bronze_path = os.path.join(BASE_DIR, "bronze", table)
        df.write.mode("overwrite").parquet(bronze_path)
        print(f"Saved table '{table}' to {bronze_path}:")
        df.show()

    spark.stop()


if __name__ == "__main__":
    main()
