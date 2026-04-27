"""Shared feature transforms — same code drives streaming and batch.

Input: DataFrame of parsed Transaction events (matching `Transaction` schema
from `smartpipe.schema`, with `ts` as a TimestampType).

Output: DataFrame of per-user, per-window features (one row per user x window
end). Columns are listed in `smartpipe.schema.FEATURE_COLUMNS`.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from smartpipe.config import StreamingSettings
from smartpipe.schema import LABEL_COLUMN


def parse_kafka_value(df: DataFrame, json_schema: StructType | str) -> DataFrame:
    """Decode Kafka `value` JSON bytes into typed columns."""
    return (
        df.selectExpr("CAST(value AS STRING) AS json_str", "timestamp AS kafka_ts")
        .withColumn("event", F.from_json(F.col("json_str"), json_schema))
        .filter(F.col("event").isNotNull())
        .select("event.*", "kafka_ts")
    )


def with_event_time(events: DataFrame, watermark: str) -> DataFrame:
    """Apply the watermark on `ts` so windowed aggregates can drop late state."""
    return events.withWatermark("ts", watermark)


def compute_features(events: DataFrame, cfg: StreamingSettings) -> DataFrame:
    """Apply rolling aggregations matching `FEATURE_COLUMNS`.

    A single sliding window of `rolling_window_long` width and
    `rolling_window_slide` slide is used so the same code works in both
    streaming (with watermark) and batch (over a bounded DataFrame).
    """
    grouped = events.groupBy(
        F.col("user_id"),
        F.window(F.col("ts"), cfg.rolling_window_long, cfg.rolling_window_slide).alias("w"),
    ).agg(
        F.count(F.lit(1)).alias("txn_count_long"),
        F.sum(F.col("amount")).cast("double").alias("amount_sum_long"),
        F.avg(F.col("amount")).cast("double").alias("amount_mean_long"),
        F.max(F.col("amount")).cast("double").alias("amount_max_long"),
        F.max((F.col("country") != F.col("merchant_country")).cast("int")).alias(
            "country_mismatch_int"
        ),
        F.approx_count_distinct(F.col("merchant_id")).alias("merchant_velocity_long"),
        F.approx_count_distinct(F.col("device_id")).alias("device_count_long"),
        F.last(F.col("amount"), ignorenulls=True).cast("double").alias("current_amount"),
    )

    return grouped.select(
        F.col("user_id"),
        F.col("w.end").alias("event_ts"),
        F.col("txn_count_long"),
        F.col("amount_sum_long"),
        F.col("amount_mean_long"),
        F.col("amount_max_long"),
        F.col("country_mismatch_int").cast("boolean").alias("country_mismatch"),
        F.col("merchant_velocity_long"),
        F.col("device_count_long"),
        F.col("current_amount"),
    )


def compute_labeled_features(events: DataFrame, cfg: StreamingSettings) -> DataFrame:
    """Return model-training rows with the same feature vector plus a label."""
    labels = events.groupBy(
        F.col("user_id"),
        F.window(F.col("ts"), cfg.rolling_window_long, cfg.rolling_window_slide).alias("w"),
    ).agg(F.max(F.col("is_fraud").cast("int")).alias(LABEL_COLUMN))

    features = compute_features(events, cfg)
    labeled = labels.select(
        F.col("user_id"),
        F.col("w.end").alias("event_ts"),
        F.col(LABEL_COLUMN),
    )
    return features.join(labeled, on=["user_id", "event_ts"], how="inner")
