"""
Daily aggregation batch job — incremental processing.
Aggregates weather by geo-hash and day for analytics.
"""
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

RAW_PATH = os.getenv("RAW_PATH", "data_lake/raw")
CURATED_PATH = os.getenv("CURATED_PATH", "data_lake/curated/daily")
CHECKPOINT = os.getenv("BATCH_CHECKPOINT", "data_lake/checkpoints/batch")


def get_schema():
    return StructType([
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


def geo_hash(lat: float, lon: float, precision: int = 4) -> str:
    """Simple geo-hash for partitioning (production: use pygeohash)."""
    return f"{round(lat, precision)}_{round(lon, precision)}"


def main():
    spark = SparkSession.builder \
        .appName("aurora-wx-daily-agg") \
        .getOrCreate()

    # Read raw (Parquet or JSON)
    raw = spark.read.schema(get_schema()).json(RAW_PATH)

    # Filter valid data
    df = raw.filter(
        (F.col("temp_c") >= -50) & (F.col("temp_c") <= 60) &
        (F.col("humidity") >= 0) & (F.col("humidity") <= 100) &
        (F.col("trust_score") >= 0.7)
    )

    # Geo-hash partition
    df = df.withColumn(
        "geo_hash",
        F.concat(
            F.round(F.col("lat"), 4).cast("string"),
            F.lit("_"),
            F.round(F.col("lon"), 4).cast("string"),
        )
    ).withColumn(
        "date",
        F.to_date(F.from_unixtime(F.col("timestamp") / 1000))
    )

    # Daily aggregates
    daily = df.groupBy("date", "geo_hash", "source").agg(
        F.avg("temp_c").alias("avg_temp_c"),
        F.min("temp_c").alias("min_temp_c"),
        F.max("temp_c").alias("max_temp_c"),
        F.avg("humidity").alias("avg_humidity"),
        F.avg("pressure_hpa").alias("avg_pressure_hpa"),
        F.count("*").alias("event_count"),
    )

    daily.write.mode("overwrite").partitionBy("date").parquet(CURATED_PATH)
    print(f"Wrote daily aggregates to {CURATED_PATH}")


if __name__ == "__main__":
    main()
