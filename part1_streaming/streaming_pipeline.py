import os

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark_ver = pyspark.__version__
scala_ver = "2.13" if spark_ver.startswith("4.") else "2.12"
packages = (
    f"org.apache.spark:spark-sql-kafka-0-10_{scala_ver}:{spark_ver},"
    "com.mysql:mysql-connector-j:8.4.0"
)

spark = (
    SparkSession.builder.master("local[*]")
    .appName("OlympicStreamingPipeline")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.jars.packages", packages)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

MYSQL_USER = "root"
MYSQL_PASSWORD = "root"
MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver"
OLYMPIC_JDBC_URL = "jdbc:mysql://127.0.0.1:3306/olympic_dataset"
TARGET_JDBC_URL = "jdbc:mysql://127.0.0.1:3306/golubchyk"
KAFKA_BOOTSTRAP = "127.0.0.1:9092"

INPUT_TOPIC = "athlete_event_results"
OUTPUT_TOPIC = "athlete_enriched_agg_golubchyk"
TARGET_TABLE = "athlete_enriched_agg"

# Етап 1: зчитування фізичних показників атлетів з MySQL таблиці olympic_dataset.athlete_bio
df_bio_raw = (
    spark.read.format("jdbc")
    .option("url", OLYMPIC_JDBC_URL)
    .option("driver", MYSQL_DRIVER)
    .option("dbtable", "athlete_bio")
    .option("user", MYSQL_USER)
    .option("password", MYSQL_PASSWORD)
    .load()
)

# Етап 2: фільтрація даних, де показники зросту та ваги є порожніми або не є числами
num_pattern = r"^\d+(\.\d+)?$"
df_bio_clean = (
    df_bio_raw.withColumn("height_str", F.trim(F.col("height")))
    .withColumn("weight_str", F.trim(F.col("weight")))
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

# Етап 3 (частина 1): зчитування даних з MySQL таблиці athlete_event_results та запис у Kafka-топік
df_events_mysql = (
    spark.read.format("jdbc")
    .option("url", OLYMPIC_JDBC_URL)
    .option("driver", MYSQL_DRIVER)
    .option("dbtable", "athlete_event_results")
    .option("user", MYSQL_USER)
    .option("password", MYSQL_PASSWORD)
    .load()
)

(
    df_events_mysql.select(F.to_json(F.struct("*")).alias("value"))
    .write.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("topic", INPUT_TOPIC)
    .save()
)
print(f"Дані з MySQL успішно відправлено у Kafka-топік '{INPUT_TOPIC}'.")

# Етап 3 (частина 2): потокове зчитування результатів змагань із Kafka-топіку та парсинг JSON у колонки
event_schema = StructType(
    [
        StructField("edition", StringType(), True),
        StructField("edition_id", StringType(), True),
        StructField("country_noc", StringType(), True),
        StructField("sport", StringType(), True),
        StructField("event", StringType(), True),
        StructField("result_id", StringType(), True),
        StructField("athlete", StringType(), True),
        StructField("athlete_id", StringType(), True),
        StructField("pos", StringType(), True),
        StructField("medal", StringType(), True),
        StructField("isTeamSport", StringType(), True),
    ]
)

df_kafka_raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 100000)
    .load()
)

df_events_stream = (
    df_kafka_raw.select(
        F.from_json(F.col("value").cast("string"), event_schema).alias("data")
    )
    .select("data.*")
    .fillna({"medal": "nan"})
)

# Етап 4: об'єднання результатів змагань із Kafka-топіку з біологічними даними за ключем athlete_id
df_joined = df_events_stream.join(df_bio_clean, on="athlete_id", how="inner")

# Етап 5: обчислення середнього зросту і ваги за sport, medal, sex, country_noc + timestamp розрахунку
df_agg = (
    df_joined.groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.round(F.avg("height"), 4).alias("avg_height"),
        F.round(F.avg("weight"), 4).alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)


# Етап 6: стрим даних через forEachBatch у вихідний Kafka-топік (6.а) та базу даних MySQL (6.b)
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    batch_df.persist()
    try:
        # Етап 6.а): запис у вихідний Kafka-топік
        (
            batch_df.select(F.to_json(F.struct("*")).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("topic", OUTPUT_TOPIC)
            .save()
        )

        # Етап 6.b): запис у базу даних MySQL
        (
            batch_df.write.format("jdbc")
            .option("url", TARGET_JDBC_URL)
            .option("driver", MYSQL_DRIVER)
            .option("dbtable", TARGET_TABLE)
            .option("user", MYSQL_USER)
            .option("password", MYSQL_PASSWORD)
            .mode("append")
            .save()
        )
        print(
            f"[Batch {batch_id}] Записано {batch_df.count()} агрегованих рядків у Kafka та MySQL."
        )
    finally:
        batch_df.unpersist()


query = (
    df_agg.writeStream.foreachBatch(process_batch)
    .outputMode("update")
    .option("checkpointLocation", "part1_streaming/checkpoint_fp")
    .start()
)

query.awaitTermination()
