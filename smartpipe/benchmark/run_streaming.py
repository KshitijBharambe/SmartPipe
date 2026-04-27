"""Streaming benchmark: event timestamp to online feature availability."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from typing import Any

import click
from confluent_kafka import KafkaError, Producer

from smartpipe.benchmark.common import (
    SECONDS_PER_MINUTE,
    STREAMING_METRICS_FILE,
    latency_summary,
    parse_datetime,
    write_metrics,
)
from smartpipe.config import AppSettings, settings
from smartpipe.features.online import fetch_online_features
from smartpipe.logging import configure_logging, get_logger
from smartpipe.producer.generator import TransactionGenerator
from smartpipe.producer.run import _build_producer_config


def _serialize_records(frame: Any) -> list[dict[str, Any]]:
    records_frame = frame.drop(columns=["merchant_country"])
    records_frame["ts"] = records_frame["ts"].dt.strftime("%Y-%m-%dT%H:%M:%S.%f%z")
    records_frame["amount"] = records_frame["amount"].astype(str)
    return list(records_frame.to_dict(orient="records"))


def _produce_probe_events(app: AppSettings, duration_seconds: int, target_rate: int) -> dict[str, datetime]:
    log = get_logger("smartpipe.benchmark.streaming")
    generator = TransactionGenerator(app.generator)
    producer = Producer(_build_producer_config(app, "smartpipe-bench-streaming"))
    total_events = duration_seconds * target_rate
    chunk_size = min(app.benchmark.sample_size, target_rate)
    sample_start = max(total_events - app.benchmark.sample_size, 0)
    samples: dict[str, datetime] = {}
    sent = 0
    failed = 0
    started = time.monotonic()
    next_deadline = started

    def _delivery(err: KafkaError | None, _msg: Any) -> None:
        nonlocal failed
        if err is not None:
            failed += 1

    while sent < total_events:
        batch_size = min(chunk_size, total_events - sent)
        frame = generator.next_batch(batch_size)
        records = _serialize_records(frame)
        for offset, record in enumerate(records):
            key = record["user_id"].encode("utf-8")
            value = json.dumps(record, separators=(",", ":")).encode("utf-8")
            while True:
                try:
                    producer.produce(app.kafka.topic_transactions, key=key, value=value, on_delivery=_delivery)
                    break
                except BufferError:
                    producer.poll(app.benchmark.poll_interval_seconds)
            global_index = sent + offset
            if global_index >= sample_start and record["user_id"] not in samples:
                parsed_ts = parse_datetime(record["ts"])
                if parsed_ts is not None:
                    samples[record["user_id"]] = parsed_ts
        sent += batch_size
        producer.poll(0)
        next_deadline += batch_size / target_rate
        sleep_seconds = next_deadline - time.monotonic()
        if sleep_seconds > 0:
            time.sleep(sleep_seconds)

    producer.flush(timeout=app.benchmark.poll_timeout_seconds)
    if failed:
        raise RuntimeError(f"Kafka delivery failures during streaming benchmark: {failed}")
    log.info("benchmark.streaming.produced", sent=sent, sampled_users=len(samples))
    return samples


def _wait_for_features(app: AppSettings, samples: dict[str, datetime]) -> list[float]:
    pending = dict(samples)
    latencies: list[float] = []
    deadline = time.monotonic() + app.benchmark.poll_timeout_seconds
    while pending and time.monotonic() < deadline:
        for user_id, event_ts in list(pending.items()):
            try:
                features = fetch_online_features(app, user_id)
            except KeyError:
                continue
            feature_event_ts = parse_datetime(features.get("event_ts"))
            ingestion_ts = parse_datetime(features.get("ingestion_ts"))
            if feature_event_ts is None or feature_event_ts < event_ts:
                continue
            observed_ts = ingestion_ts or datetime.now(tz=UTC)
            latencies.append(max((observed_ts - event_ts).total_seconds(), 0.0))
            pending.pop(user_id)
        if pending:
            time.sleep(app.benchmark.poll_interval_seconds)
    if pending:
        raise TimeoutError(f"timed out waiting for {len(pending)} sampled streaming features")
    return latencies


def run_streaming_benchmark(
    app: AppSettings,
    duration_seconds: int | None = None,
    target_rate: int | None = None,
) -> dict[str, Any]:
    duration = duration_seconds or app.benchmark.streaming_duration_seconds
    rate = target_rate or app.benchmark.target_rate
    started = time.monotonic()
    samples = _produce_probe_events(app, duration_seconds=duration, target_rate=rate)
    latencies = _wait_for_features(app, samples)
    elapsed = time.monotonic() - started
    total_events = duration * rate
    summary = latency_summary(latencies)
    payload: dict[str, Any] = {
        "path": "streaming",
        "duration_seconds": duration,
        "target_rate_eps": rate,
        "events_produced": total_events,
        "sampled_users": len(samples),
        "features_observed": len(latencies),
        "throughput_eps": total_events / elapsed,
        "compute_minutes": elapsed / SECONDS_PER_MINUTE,
        "feedback_loop_seconds": summary["p95_latency_seconds"],
        **summary,
    }
    write_metrics(app, STREAMING_METRICS_FILE, payload)
    return payload


@click.command()
@click.option("--duration", type=int, default=None, help="override BENCH_STREAMING_DURATION_SECONDS")
@click.option("--rate", type=int, default=None, help="override BENCH_TARGET_RATE")
def main(duration: int | None, rate: int | None) -> None:
    app = settings()
    configure_logging(app.log_level)
    payload = run_streaming_benchmark(app=app, duration_seconds=duration, target_rate=rate)
    click.echo(json.dumps(payload, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
