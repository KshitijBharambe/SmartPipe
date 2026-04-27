"""Batch benchmark: raw archive window to materialized online features."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from typing import Any

import click
from pyspark.sql import functions as F

from smartpipe.batch.run import _read_raw, run_batch_window
from smartpipe.benchmark.common import (
    BATCH_METRICS_FILE,
    LATENCY_PERCENTILES,
    SECONDS_PER_MINUTE,
    write_metrics,
)
from smartpipe.config import AppSettings, settings
from smartpipe.features.refresh import refresh_features
from smartpipe.logging import configure_logging
from smartpipe.streaming.spark import build_spark


def _batch_latency_summary(app: AppSettings, start: datetime, end: datetime, available_at: datetime) -> dict[str, float]:
    spark = build_spark(app, app_suffix="batch-benchmark-latency")
    try:
        raw = _read_raw(spark, app.s3.raw_uri, start, end)
        observed = raw.select(
            (
                F.lit(available_at.isoformat()).cast("timestamp").cast("double")
                - F.col("ts").cast("double")
            ).alias("latency_seconds")
        ).filter(F.col("latency_seconds") >= F.lit(0.0))
        if observed.rdd.isEmpty():
            raise RuntimeError("batch benchmark has no raw events for latency calculation")
        quantiles = observed.approxQuantile(
            "latency_seconds",
            [percentile / 100.0 for _, percentile in LATENCY_PERCENTILES],
            app.benchmark.quantile_relative_error,
        )
        max_latency = observed.agg(F.max("latency_seconds").alias("max_latency_seconds")).collect()[0][
            "max_latency_seconds"
        ]
    finally:
        spark.stop()
    summary = {name: float(quantiles[index]) for index, (name, _) in enumerate(LATENCY_PERCENTILES)}
    summary["max_latency_seconds"] = float(max_latency)
    return summary


def run_batch_benchmark(app: AppSettings, end_ts: datetime | None = None) -> dict[str, Any]:
    end = end_ts or datetime.now(tz=UTC)
    started = time.monotonic()
    result = run_batch_window(app=app, end_ts=end, lookback=app.batch.window_lookback)
    if result.events_read == 0 or result.features_written == 0:
        raise RuntimeError("batch benchmark found no archived events/features in the configured window")
    refresh_result = refresh_features(app=app, end_ts=result.window_end)
    if refresh_result.rows_written == 0:
        raise RuntimeError("batch benchmark materialized no online feature rows")
    materialized_until = refresh_result.end_ts
    elapsed = time.monotonic() - started
    latency = _batch_latency_summary(app, result.window_start, result.window_end, materialized_until)
    payload: dict[str, Any] = {
        "path": "batch",
        "configured_event_count": app.benchmark.batch_event_count,
        "events_read": result.events_read,
        "features_written": result.features_written,
        "window_start": result.window_start.isoformat(),
        "window_end": result.window_end.isoformat(),
        "materialized_until": materialized_until.isoformat(),
        "wall_clock_seconds": elapsed,
        "throughput_eps": result.events_read / elapsed,
        "compute_minutes": elapsed / SECONDS_PER_MINUTE,
        "feedback_loop_seconds": latency["p95_latency_seconds"],
        **latency,
    }
    write_metrics(app, BATCH_METRICS_FILE, payload)
    return payload


@click.command()
@click.option(
    "--end-ts",
    type=click.DateTime(formats=["%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z"]),
    default=None,
    help="upper bound of the batch benchmark window. Defaults to now.",
)
def main(end_ts: datetime | None) -> None:
    app = settings()
    configure_logging(app.log_level)
    payload = run_batch_benchmark(app=app, end_ts=end_ts)
    click.echo(json.dumps(payload, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
