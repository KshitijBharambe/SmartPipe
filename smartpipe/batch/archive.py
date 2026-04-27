"""Raw event archive job for the batch baseline.

Reads the transactions Kafka topic and persists every raw event to the MinIO
parquet archive. The batch path consumes this archive so streaming and batch
benchmark the same source events.
"""

from __future__ import annotations

import click
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smartpipe.config import settings
from smartpipe.logging import configure_logging, get_logger
from smartpipe.schema import SPARK_SCHEMA_DDL
from smartpipe.streaming.features import parse_kafka_value
from smartpipe.streaming.spark import build_spark


def read_transactions_stream(
    spark: SparkSession,
    broker: str,
    topic: str,
    starting: str,
    max_offsets_per_trigger: int,
) -> DataFrame:
    """Build the raw Kafka stream with bounded micro-batch intake."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", starting)
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )


@click.command()
@click.option("--starting", default="earliest", show_default=True)
def main(starting: str) -> None:
    app = settings()
    configure_logging(app.log_level)
    log = get_logger("smartpipe.batch.archive")

    spark = build_spark(app, app_suffix="raw-archive")
    log.info(
        "archive.starting",
        broker=app.kafka.broker,
        topic=app.kafka.topic_transactions,
        sink_uri=app.s3.raw_uri,
        archive_window=app.streaming.archive_window,
        starting=starting,
    )

    kafka_df = read_transactions_stream(
        spark=spark,
        broker=app.kafka.broker,
        topic=app.kafka.topic_transactions,
        starting=starting,
        max_offsets_per_trigger=app.streaming.max_offsets_per_trigger,
    )
    parsed = parse_kafka_value(kafka_df, SPARK_SCHEMA_DDL)
    archive_df = (
        parsed.withColumn("event_date", F.to_date(F.col("ts")))
        .withColumn("ingestion_ts", F.current_timestamp())
        .drop("kafka_ts")
    )

    query = (
        archive_df.writeStream.queryName("smartpipe-raw-archive")
        .outputMode("append")
        .partitionBy("event_date")
        .trigger(processingTime=app.streaming.archive_window)
        .option("checkpointLocation", f"{app.s3.checkpoint_uri}raw-archive/")
        .format("parquet")
        .option("path", app.s3.raw_uri)
        .start()
    )

    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
