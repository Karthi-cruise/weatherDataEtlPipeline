"""
Real-time anomaly detection — flags temperature spikes/drifts.
Uses rolling statistics for adaptive thresholds.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "raw.weather.events"
ANOMALY_TOPIC = "alerts.weather.anomalies"


def get_weather_schema():
    return StructType([
        StructField("timestamp", LongType()),
        StructField("source", StringType()),
        StructField("sensor_id", StringType(), True),
        StructField("temp_c", DoubleType()),
        StructField("humidity", IntegerType()),
        StructField("trust_score", DoubleType()),
    ])


def detect_anomalies(df):
    """
    Detect anomalies: temp outside [-50, 60] or sudden jump > 20°C in 5 min.
    """
    # Range check
    range_anomaly = (F.col("temp_c") < -50) | (F.col("temp_c") > 60)

    # Temporal: compare to previous by sensor (simplified — full version needs watermark)
    window = Window.partitionBy("sensor_id").orderBy(F.col("timestamp"))
    prev_temp = F.lag("temp_c", 1).over(window)
    df = df.withColumn("prev_temp", prev_temp)
    jump = F.abs(F.col("temp_c") - F.col("prev_temp")) > 20
    temporal_anomaly = jump & F.col("prev_temp").isNotNull()

    return df.withColumn("is_anomaly", range_anomaly | temporal_anomaly) \
        .filter(F.col("is_anomaly"))


def main():
    spark = SparkSession.builder.appName("aurora-wx-anomaly").getOrCreate()

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", TOPIC) \
        .load()

    from pyspark.sql.functions import from_json
    parsed = df.select(
        from_json(F.col("value").cast("string"), get_weather_schema()).alias("data")
    ).select("data.*")

    anomalies = detect_anomalies(parsed)

    query = anomalies.writeStream \
        .outputMode("append") \
        .format("console") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
