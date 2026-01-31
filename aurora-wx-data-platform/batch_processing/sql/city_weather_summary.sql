-- City-level weather summary for dashboards
-- Assumes enriched zone has city/region

CREATE EXTERNAL TABLE IF NOT EXISTS city_weather_summary (
    date DATE,
    city STRING,
    region STRING,
    avg_temp_c DOUBLE,
    max_temp_c DOUBLE,
    min_temp_c DOUBLE,
    avg_humidity DOUBLE,
    dominant_conditions STRING,
    event_count BIGINT
)
STORED AS PARQUET
LOCATION 's3://aurora-wx-datalake/curated/city_summary/';

-- Top 10 hottest cities yesterday
SELECT city, avg_temp_c, max_temp_c
FROM city_weather_summary
WHERE date = current_date - 1
ORDER BY avg_temp_c DESC
LIMIT 10;
