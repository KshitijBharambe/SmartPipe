"""Kafka producer CLI driver.

Pumps `TransactionGenerator` events into the configured Kafka topic at a
target throughput. Multi-process worker pool splits the rate target across N
producers. Raw S3 archival is owned by the streaming job (one parquet sink),
so producer code stays focused on throughput.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import signal
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import click
import structlog
from confluent_kafka import KafkaError, Producer

from smartpipe.config import AppSettings, settings
from smartpipe.logging import configure_logging, get_logger
from smartpipe.producer.generator import TransactionGenerator


@dataclass(frozen=True, slots=True)
class WorkerPlan:
    worker_id: int
    target_rate: int
    duration_seconds: float
    seed: int


def _build_producer_config(app: AppSettings, client_id: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": app.kafka.broker,
        "client.id": client_id,
        "compression.type": app.kafka.producer_compression,
        "linger.ms": app.kafka.producer_linger_ms,
        "batch.num.messages": app.kafka.producer_batch_num_messages,
        "acks": app.kafka.producer_acks,
        "queue.buffering.max.messages": (
            app.kafka.producer_batch_num_messages
            * app.kafka.producer_queue_buffering_max_messages_multiplier
        ),
        "queue.buffering.max.kbytes": app.kafka.producer_queue_buffering_max_kbytes,
        "enable.idempotence": app.kafka.producer_idempotence,
    }


def _produce_loop(
    producer: Producer,
    topic: str,
    stream: Iterator[tuple[bytes, bytes]],
    target_rate: int,
    duration_seconds: float,
    log: structlog.stdlib.BoundLogger,
    chunk: int,
    poll_interval_seconds: float,
    report_interval_seconds: float,
    flush_timeout_seconds: float,
) -> tuple[int, int]:
    sent = 0
    failed = 0
    start = time.monotonic()
    deadline = start + duration_seconds
    last_report = start
    next_chunk_deadline = start + chunk / target_rate

    def _on_delivery(err: KafkaError | None, _msg: Any) -> None:
        nonlocal failed
        if err is not None:
            failed += 1

    while time.monotonic() < deadline:
        for _ in range(chunk):
            key, value = next(stream)
            while True:
                try:
                    producer.produce(topic, key=key, value=value, on_delivery=_on_delivery)
                    break
                except BufferError:
                    producer.poll(poll_interval_seconds)
            sent += 1
        producer.poll(0)

        now = time.monotonic()
        if now < next_chunk_deadline:
            time.sleep(next_chunk_deadline - now)
        next_chunk_deadline += chunk / target_rate

        now = time.monotonic()
        if now - last_report >= report_interval_seconds:
            elapsed = now - start
            log.info(
                "producer.progress",
                sent=sent,
                failed=failed,
                rate_eps=round(sent / elapsed, 1),
                target_eps=target_rate,
            )
            last_report = now

    log.info("producer.flushing", sent=sent)
    producer.flush(timeout=flush_timeout_seconds)
    return sent, failed


def _run_worker(plan: WorkerPlan) -> tuple[int, int]:
    app = settings()
    configure_logging(app.log_level)
    log = get_logger("smartpipe.producer").bind(worker_id=plan.worker_id)

    cfg = app.generator.model_copy(update={"seed": plan.seed})
    generator = TransactionGenerator(cfg)
    stream = generator.stream_json(
        batch_size=cfg.n_devices_per_user * app.kafka.producer_batch_size_multiplier
    )

    producer = Producer(_build_producer_config(app, f"smartpipe-prod-{plan.worker_id}"))
    sent, failed = _produce_loop(
        producer=producer,
        topic=app.kafka.topic_transactions,
        stream=stream,
        target_rate=plan.target_rate,
        duration_seconds=plan.duration_seconds,
        log=log,
        chunk=app.kafka.producer_chunk_size,
        poll_interval_seconds=app.kafka.producer_poll_interval_seconds,
        report_interval_seconds=app.kafka.producer_report_interval_seconds,
        flush_timeout_seconds=app.kafka.producer_flush_timeout_seconds,
    )
    log.info("producer.done", sent=sent, failed=failed)
    return sent, failed


def _install_signal_handler() -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)


@click.command()
@click.option("--rate", type=int, required=True, help="target events/sec across all workers")
@click.option("--duration", type=float, required=True, help="run duration in seconds")
@click.option("--workers", type=int, default=os.cpu_count() or 1, show_default=True)
def main(rate: int, duration: float, workers: int) -> None:
    """Drive synthetic credit-card events into Kafka."""
    if rate <= 0 or duration <= 0:
        raise click.BadParameter("rate and duration must be positive")
    if workers <= 0:
        raise click.BadParameter("workers must be positive")

    app = settings()
    configure_logging(app.log_level)
    log = get_logger("smartpipe.producer.cli")

    per_worker = max(rate // workers, 1)
    actual_total = per_worker * workers
    if actual_total != rate:
        log.warning(
            "producer.rate_rounded",
            requested=rate,
            actual=actual_total,
            workers=workers,
            per_worker=per_worker,
        )

    plans = [
        WorkerPlan(
            worker_id=i,
            target_rate=per_worker,
            duration_seconds=duration,
            seed=app.generator.seed + i,
        )
        for i in range(workers)
    ]

    log.info(
        "producer.starting",
        workers=workers,
        per_worker_eps=per_worker,
        total_eps=actual_total,
        duration=duration,
        topic=app.kafka.topic_transactions,
        broker=app.kafka.broker,
        utc_start=datetime.now(tz=UTC).isoformat(),
    )

    if workers == 1:
        results: list[tuple[int, int]] = [_run_worker(plans[0])]
    else:
        ctx = mp.get_context("spawn")
        with ctx.Pool(processes=workers, initializer=_install_signal_handler) as pool:
            results = pool.map(_run_worker, plans)

    total_sent = sum(s for s, _ in results)
    total_failed = sum(f for _, f in results)
    log.info(
        "producer.summary",
        total_sent=total_sent,
        total_failed=total_failed,
        achieved_rate=round(total_sent / duration, 1),
        target_rate=actual_total,
    )

if __name__ == "__main__":
    main()
