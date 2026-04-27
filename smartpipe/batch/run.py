"""Batch feature pipeline.

Reads the raw parquet archive on S3 for a `lookback` window, applies the same
feature transforms as the streaming job, and writes batch-features parquet
to S3. Triggered hourly by Airflow; can also be run manually for backfills.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import click
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smartpipe.config import AppSettings, settings
from smartpipe.logging import configure_logging, get_logger
from smartpipe.schema import SPARK_SCHEMA_DDL
from smartpipe.streaming.features import compute_labeled_features
from smartpipe.streaming.spark import build_spark


@dataclass(frozen=True, slots=True)
class BatchRunResult:
    window_start: datetime
    window_end: datetime
    events_read: int
    features_written: int
    sink_uri: str


def _read_raw(spark: SparkSession, raw_uri: str, since: datetime, until: datetime) -> DataFrame:
    """Load the raw archive partitions overlapping [since, until)."""
    if not _spark_path_exists(spark, raw_uri):
        return spark.createDataFrame([], SPARK_SCHEMA_DDL)
    try:
        df = spark.read.parquet(raw_uri)
    except AnalysisException as exc:
        if "PATH_NOT_FOUND" in str(exc) or "Path does not exist" in str(exc):
            return spark.createDataFrame([], SPARK_SCHEMA_DDL)
        raise
    return df.filter((F.col("ts") >= F.lit(since)) & (F.col("ts") < F.lit(until)))


def _spark_path_exists(spark: SparkSession, uri: str) -> bool:
    jvm = cast(Any, spark._jvm)
    jsc = cast(Any, spark.sparkContext._jsc)
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return bool(path.getFileSystem(jsc.hadoopConfiguration()).exists(path))


def _parse_lookback(lookback: str) -> timedelta:
    """Convert e.g. '1 hour' / '30 minutes' / '7 days' to a timedelta."""
    parts = lookback.strip().split()
    if len(parts) != 2:
        raise click.BadParameter(f"unrecognised lookback: {lookback!r}")
    quantity = int(parts[0])
    unit = parts[1].rstrip("s").lower()
    if unit == "minute":
        return timedelta(minutes=quantity)
    if unit == "hour":
        return timedelta(hours=quantity)
    if unit == "day":
        return timedelta(days=quantity)
    raise click.BadParameter(f"unsupported lookback unit: {unit!r}")


def _coerce_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def run_batch_window(app: AppSettings, end_ts: datetime, lookback: str) -> BatchRunResult:
    """Run one bounded batch feature refresh and return write metrics."""
    end = _coerce_utc(end_ts)
    delta = _parse_lookback(lookback)
    start = end - delta
    log = get_logger("smartpipe.batch")

    spark = build_spark(app, app_suffix="batch")
    log.info(
        "batch.starting",
        raw_uri=app.s3.raw_uri,
        sink_uri=app.s3.batch_features_uri,
        window_start=start.isoformat(),
        window_end=end.isoformat(),
        lookback=str(delta),
    )

    try:
        raw = _read_raw(spark, app.s3.raw_uri, start, end)
        n_events = raw.count()
        if n_events == 0:
            log.warning("batch.no_events", window_start=start.isoformat(), window_end=end.isoformat())
            return BatchRunResult(start, end, n_events, 0, app.s3.batch_features_uri)

        features = compute_labeled_features(raw, app.streaming)
        features = features.withColumn("event_date", F.to_date(F.col("event_ts")))
        features = features.withColumn("ingestion_ts", F.lit(end.isoformat()).cast("timestamp"))

        n_features = features.count()
        features.write.mode("append").partitionBy("event_date").parquet(app.s3.batch_features_uri)
        log.info(
            "batch.written",
            n_events=n_events,
            n_feature_rows=n_features,
            sink_uri=app.s3.batch_features_uri,
        )
        return BatchRunResult(start, end, n_events, n_features, app.s3.batch_features_uri)
    finally:
        spark.stop()


@click.command()
@click.option(
    "--end-ts",
    type=click.DateTime(formats=["%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z"]),
    default=None,
    help="upper bound of the batch window (UTC). Defaults to now.",
)
@click.option(
    "--lookback",
    default=None,
    help="batch window (e.g. '1 hour'). Defaults to BATCH_WINDOW_LOOKBACK from .env.",
)
def main(end_ts: datetime | None, lookback: str | None) -> None:
    app = settings()
    configure_logging(app.log_level)
    end = end_ts or datetime.now(tz=UTC)
    run_batch_window(app=app, end_ts=end, lookback=lookback or app.batch.window_lookback)


if __name__ == "__main__":
    main()
