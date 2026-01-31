"""
Climate trends — compute rolling averages and trend metrics.
For climate trend analysis dashboards.
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CURATED_PATH = os.getenv("CURATED_PATH", "data_lake/curated/daily")
TRENDS_PATH = os.getenv("TRENDS_PATH", "data_lake/curated/climate_trends")


def main():
    spark = SparkSession.builder.appName("aurora-wx-climate-trends").getOrCreate()

    daily = spark.read.parquet(CURATED_PATH)

    window = Window.partitionBy("geo_hash", "source").orderBy(F.col("date"))

    trends = daily.withColumn(
        "avg_temp_7d",
        F.avg("avg_temp_c").over(window.rowsBetween(-6, 0))
    ).withColumn(
        "avg_temp_30d",
        F.avg("avg_temp_c").over(window.rowsBetween(-29, 0))
    ).withColumn(
        "trend_7d",
        F.col("avg_temp_c") - F.lag("avg_temp_c", 7).over(window)
    )

    trends.write.mode("overwrite").partitionBy("date").parquet(TRENDS_PATH)
    print(f"Wrote climate trends to {TRENDS_PATH}")


if __name__ == "__main__":
    main()
