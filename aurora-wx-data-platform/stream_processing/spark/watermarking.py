"""
Watermarking utilities for late-arriving weather events.
Interview flex: "We used watermarking to handle late-arriving weather events."
"""
from pyspark.sql import functions as F


def with_weather_watermark(df, event_time_col="timestamp", delay="10 minutes"):
    """
    Apply event-time watermark for late data.
    Events older than 10 min past watermark are dropped from windowed aggregations.
    """
    # timestamp is in milliseconds
    df = df.withColumn("event_time", F.from_unixtime(F.col(event_time_col) / 1000).cast("timestamp"))
    return df.withWatermark("event_time", delay)


def tumbling_window(df, window_duration="5 minutes", slide_duration=None):
    """Tumbling window aggregation (non-overlapping)."""
    if slide_duration is None:
        slide_duration = window_duration
    return df.groupBy(
        F.window(F.col("event_time"), window_duration, slide_duration)
    )


def sliding_window(df, window_duration="10 minutes", slide_duration="5 minutes"):
    """Sliding window for overlapping aggregates (e.g., rolling avg)."""
    return df.groupBy(
        F.window(F.col("event_time"), window_duration, slide_duration)
    )
