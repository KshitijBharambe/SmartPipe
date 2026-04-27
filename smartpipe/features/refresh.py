"""Feature materialization helper for Airflow and manual refreshes."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime

import click
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from smartpipe.config import AppSettings, settings
from smartpipe.features.online import make_partition_writer
from smartpipe.logging import configure_logging, get_logger
from smartpipe.schema import LABEL_COLUMN
from smartpipe.streaming.spark import build_spark


@dataclass(frozen=True, slots=True)
class RefreshResult:
    end_ts: datetime
    rows_available: int
    rows_written: int
    source_uri: str


def _coerce_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def refresh_features(app: AppSettings, end_ts: datetime | None = None) -> RefreshResult:
    """Materialize latest batch feature rows up to `end_ts` into Redis."""
    end = _coerce_utc(end_ts or datetime.now(tz=UTC))
    log = get_logger("smartpipe.features.refresh")
    spark = build_spark(app, app_suffix="feature-refresh")
    try:
        try:
            features = spark.read.parquet(app.s3.batch_features_uri)
        except AnalysisException as exc:
            if "PATH_NOT_FOUND" in str(exc) or "Path does not exist" in str(exc):
                result = RefreshResult(end, 0, 0, app.s3.batch_features_uri)
                log.warning("features.refresh.no_source", **asdict(result))
                return result
            raise

        bounded = features.filter(F.col("event_ts") <= F.lit(end))
        rows_available = bounded.count()
        if rows_available == 0:
            result = RefreshResult(end, rows_available, 0, app.s3.batch_features_uri)
            log.warning("features.refresh.no_rows", **asdict(result))
            return result

        latest = (
            bounded.withColumn(
                "_rank",
                F.row_number().over(
                    Window.partitionBy("user_id").orderBy(
                        F.col("event_ts").desc(), F.col("ingestion_ts").desc()
                    )
                ),
            )
            .filter(F.col("_rank") == F.lit(1))
            .drop("_rank", "event_date", LABEL_COLUMN)
        )
        rows_written = latest.count()
        latest.foreachPartition(
            make_partition_writer(
                redis_url=app.redis.url,
                project=app.feast.project,
                ttl_seconds=app.redis.feature_ttl_seconds,
                flush_size=app.redis.pipeline_flush_size,
            )
        )
        result = RefreshResult(end, rows_available, rows_written, app.s3.batch_features_uri)
        log.info("features.refresh.materialized", **asdict(result))
        return result
    finally:
        spark.stop()


@click.command()
@click.option(
    "--end-ts",
    type=click.DateTime(formats=["%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z"]),
    default=None,
    help="materialize features up to this UTC timestamp. Defaults to now.",
)
def main(end_ts: datetime | None) -> None:
    app = settings()
    configure_logging(app.log_level)
    result = refresh_features(app=app, end_ts=end_ts)
    click.echo(result)


if __name__ == "__main__":
    main()
