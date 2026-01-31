"""
Geo-enrichment — add city, region, timezone from lat/lon.
In production: use reverse geocoding API or GeoIP DB.
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CLEANED_PATH = os.getenv("CLEANED_PATH", "data_lake/cleaned")
ENRICHED_PATH = os.getenv("ENRICHED_PATH", "data_lake/enriched")


# Simplified lookup (production: broadcast join with geo DB)
def get_region_udf():
    def _region(lat, lon):
        if lat is None or lon is None:
            return "unknown"
        if -90 <= lat <= 90 and -180 <= lon <= 180:
            if lon < -30:
                return "Americas"
            if lon < 60:
                return "Europe_Africa"
            return "Asia_Pacific"
        return "invalid"
    return F.udf(_region, StringType())


def main():
    spark = SparkSession.builder.appName("aurora-wx-geo-enrich").getOrCreate()

    df = spark.read.parquet(CLEANED_PATH)
    region_udf = get_region_udf()

    enriched = df.withColumn(
        "region",
        region_udf(F.col("lat"), F.col("lon"))
    ).withColumn(
        "geo_hash",
        F.concat(
            F.round(F.col("lat"), 3).cast("string"),
            F.lit("_"),
            F.round(F.col("lon"), 3).cast("string"),
        )
    )

    enriched.write.mode("overwrite").parquet(ENRICHED_PATH)
    print(f"Wrote enriched data to {ENRICHED_PATH}")


if __name__ == "__main__":
    main()
