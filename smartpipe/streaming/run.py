"""Streaming feature pipeline.

Reads transactions from Kafka, computes rolling features, and writes:
  - Parquet to s3a://<bucket>/features/streaming/  (offline copy for audit/train)
  - Redis hash per user (online lookup, the path the model reads at score time)

Checkpoint dir on S3 makes the job restartable. Two writeStream targets share
one micro-batch via foreachBatch.
"""

from __future__ import annotations

from contextlib import suppress
from typing import Any

import click
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smartpipe.config import settings
from smartpipe.features.online import make_partition_writer
from smartpipe.logging import configure_logging, get_logger
from smartpipe.schema import SPARK_SCHEMA_DDL
from smartpipe.streaming.features import compute_features, parse_kafka_value, with_event_time
from smartpipe.streaming.spark import build_spark


def _read_kafka_stream(spark: SparkSession, broker: str, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def _attach_runtime_columns(features: DataFrame) -> DataFrame:
    return features.withColumn("ingestion_ts", F.current_timestamp())


def _foreach_batch_factory(
    parquet_uri: str,
    redis_url: str,
    project: str,
    ttl: int,
    redis_flush_size: int,
) -> Any:
    def _write_batch(batch_df: DataFrame, _batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        batch_df = batch_df.cache()
        try:
            (
                batch_df.write.mode("append")
                .partitionBy("event_date")
                .parquet(parquet_uri)
            )
            (
                batch_df.drop("event_date")
                .foreachPartition(_make_partition_writer(redis_url, project, ttl, redis_flush_size))
            )
        finally:
            batch_df.unpersist()

    _write_batch.__name__ = "write_features_batch"
    return _write_batch


def _make_partition_writer(redis_url: str, project: str, ttl: int, flush_size: int) -> Any:
    return make_partition_writer(redis_url, project, ttl, flush_size)


@click.command()
@click.option("--starting", default="latest", show_default=True, help="kafka startingOffsets")
def main(starting: str) -> None:
    app = settings()
    configure_logging(app.log_level)
    log = get_logger("smartpipe.streaming")

    spark = build_spark(app, app_suffix="streaming")
    log.info(
        "streaming.starting",
        broker=app.kafka.broker,
        topic=app.kafka.topic_transactions,
        watermark=app.streaming.watermark,
        long_window=app.streaming.rolling_window_long,
        slide=app.streaming.rolling_window_slide,
        sink_uri=app.s3.streaming_features_uri,
        starting=starting,
    )

    kafka_df = _read_kafka_stream(spark, app.kafka.broker, app.kafka.topic_transactions)
    if starting != "latest":
        kafka_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", app.kafka.broker)
            .option("subscribe", app.kafka.topic_transactions)
            .option("startingOffsets", starting)
            .option("maxOffsetsPerTrigger", app.streaming.max_offsets_per_trigger)
            .option("failOnDataLoss", "false")
            .load()
        )

    parsed = parse_kafka_value(kafka_df, SPARK_SCHEMA_DDL)
    parsed = with_event_time(parsed, app.streaming.watermark)
    features = compute_features(parsed, app.streaming)
    features = features.withColumn("event_date", F.to_date(F.col("event_ts")))
    features = _attach_runtime_columns(features)

    write_batch = _foreach_batch_factory(
        parquet_uri=app.s3.streaming_features_uri,
        redis_url=app.redis.url,
        project=app.feast.project,
        ttl=app.redis.feature_ttl_seconds,
        redis_flush_size=app.redis.pipeline_flush_size,
    )

    query = (
        features.writeStream.queryName("smartpipe-streaming-features")
        .outputMode("append")
        .trigger(processingTime=app.streaming.trigger_interval)
        .option("checkpointLocation", f"{app.s3.checkpoint_uri}streaming-features/")
        .foreachBatch(write_batch)
        .start()
    )

    try:
        query.awaitTermination()
    finally:
        with suppress(Exception):
            spark.stop()


if __name__ == "__main__":
    main()
