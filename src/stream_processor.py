import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, when
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

def main():
    print("Initializing Spark Session...")
    
    spark_version = pyspark.__version__
    scala_version = "2.13" if spark_version.startswith("4") else "2.12"
    kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"
    print(f"Using Kafka package: {kafka_package}")

    spark = SparkSession.builder \
        .appName("EcommerceStreamProcessor") \
        .config("spark.jars.packages", kafka_package) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("timestamp", TimestampType(), True)
    ])

    print("Connecting to Kafka topic 'clickstream_topic'...")
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "clickstream_topic") \
        .option("startingOffsets", "latest") \
        .load()

    parsed_df = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")


    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    raw_path = os.path.join(base_dir, "data", "raw_logs")
    raw_checkpoint_path = os.path.join(base_dir, "data", "checkpoints", "raw_logs")
    
    raw_query = parsed_df \
        .writeStream \
        .format("json") \
        .option("path", raw_path) \
        .option("checkpointLocation", raw_checkpoint_path) \
        .trigger(processingTime="1 minute") \
        .start()

    windowed_counts = parsed_df \
        .withWatermark("timestamp", "2 minutes") \
        .groupBy(
            window(col("timestamp"), "10 minutes", "1 minute"),
            col("product_id")
        ) \
        .agg(
            count(when(col("event_type") == "view", True)).alias("total_views"),
            count(when(col("event_type") == "purchase", True)).alias("total_purchases")
        )


    flash_sale_df = windowed_counts \
        .filter((col("total_views") > 20) & (col("total_purchases") < 2))


    alert_query = flash_sale_df \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    print("Stream Processor is running. Wait for data... Press Ctrl+C to stop.")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
