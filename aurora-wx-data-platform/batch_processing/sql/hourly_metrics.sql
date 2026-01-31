-- Hourly weather metrics (Athena / Redshift / Trino)
-- Run against curated Parquet tables

CREATE EXTERNAL TABLE IF NOT EXISTS hourly_weather (
    hour_ts TIMESTAMP,
    geo_hash STRING,
    source STRING,
    avg_temp_c DOUBLE,
    min_temp_c DOUBLE,
    max_temp_c DOUBLE,
    avg_humidity DOUBLE,
    event_count BIGINT
)
STORED AS PARQUET
LOCATION 's3://aurora-wx-datalake/curated/hourly/';

-- Sample query
SELECT
    date_trunc('hour', hour_ts) AS hour,
    geo_hash,
    avg(avg_temp_c) AS avg_temp,
    sum(event_count) AS total_events
FROM hourly_weather
WHERE hour_ts >= current_timestamp - INTERVAL '7' DAY
GROUP BY 1, 2
ORDER BY 1 DESC
LIMIT 100;
