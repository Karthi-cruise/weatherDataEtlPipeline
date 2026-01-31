"""
Spark Structured Streaming — real-time weather processing with windowing.
Handles late events via watermarking. Writes to cleaned zone.
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "raw.weather.events"
OUTPUT_PATH = os.getenv("STREAM_OUTPUT_PATH", "data_lake/cleaned/streaming")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "data_lake/checkpoints/stream")


WEATHER_SCHEMA = StructType([
    StructField("timestamp", LongType()),
    StructField("source", StringType()),
    StructField("city", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("temp_c", DoubleType()),
    StructField("humidity", IntegerType()),
    StructField("pressure_hpa", DoubleType()),
    StructField("wind_speed_ms", DoubleType()),
    StructField("conditions", StringType()),
    StructField("trust_score", DoubleType()),
])


def main():
    spark = SparkSession.builder \
        .appName("aurora-wx-stream") \
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_PATH) \
        .getOrCreate()

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parse JSON value
    from pyspark.sql.functions import from_json
    value_df = df.select(
        from_json(F.col("value").cast("string"), WEATHER_SCHEMA).alias("data"),
        F.col("timestamp").alias("kafka_ts"),
    ).select("data.*", "kafka_ts")

    # Event-time watermark for late arrivals (10 min)
    watermarked = value_df.withWatermark("timestamp", "10 minutes")

    # Tumbling 5-min windows, aggregate by window
    windowed = watermarked.groupBy(
        F.window(F.from_unixtime(F.col("timestamp") / 1000), "5 minutes"),
        F.col("source"),
    ).agg(
        F.avg("temp_c").alias("avg_temp_c"),
        F.avg("humidity").alias("avg_humidity"),
        F.avg("pressure_hpa").alias("avg_pressure_hpa"),
        F.count("*").alias("event_count"),
    )

    # Filter by trust score
    filtered = value_df.filter(F.col("trust_score") >= 0.7)

    query = filtered.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", OUTPUT_PATH) \
        .option("checkpointLocation", CHECKPOINT_PATH) \
        .trigger(processingTime="1 minute") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
