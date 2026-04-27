"""Generate the streaming-vs-batch benchmark report."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import click

from smartpipe.benchmark.common import (
    BATCH_METRICS_FILE,
    REPORT_FILE,
    SECONDS_PER_HOUR,
    SECONDS_PER_MINUTE,
    STREAMING_METRICS_FILE,
    benchmark_dir,
    read_metrics,
)
from smartpipe.config import AppSettings, settings
from smartpipe.logging import configure_logging, get_logger


def _duration(seconds: float) -> str:
    if seconds >= SECONDS_PER_HOUR:
        return f"{seconds / SECONDS_PER_HOUR:.2f} hr"
    if seconds >= SECONDS_PER_MINUTE:
        return f"{seconds / SECONDS_PER_MINUTE:.2f} min"
    return f"{seconds:.2f} sec"


def _number(value: Any, suffix: str = "") -> str:
    if isinstance(value, int):
        return f"{value:,}{suffix}"
    if isinstance(value, float):
        return f"{value:,.2f}{suffix}"
    return f"{value}{suffix}"


def build_report(app: AppSettings, batch: dict[str, Any], streaming: dict[str, Any]) -> str:
    batch_feedback = float(batch["feedback_loop_seconds"])
    streaming_feedback = float(streaming["feedback_loop_seconds"])
    reduction = batch_feedback / streaming_feedback
    lines = [
        "# SmartPipe Benchmark Report",
        "",
        f"Report run: `{app.benchmark.report_subdir}`",
        "",
        "| Metric | Batch | Streaming |",
        "|--------|-------|-----------|",
        f"| Feedback loop (event -> online feature) | {_duration(batch_feedback)} | {_duration(streaming_feedback)} |",
        f"| p95 latency | {_duration(float(batch['p95_latency_seconds']))} | {_duration(float(streaming['p95_latency_seconds']))} |",
        f"| Throughput | {_number(batch['throughput_eps'], ' events/sec')} | {_number(streaming['throughput_eps'], ' events/sec')} |",
        f"| Cost (compute-min) | {_number(batch['compute_minutes'])} | {_number(streaming['compute_minutes'])} |",
        "",
        f"Feedback-loop reduction: `{reduction:.2f}x`.",
        "",
        "## Raw Metrics",
        "",
        "```json",
        json.dumps({"batch": batch, "streaming": streaming}, indent=2, sort_keys=True),
        "```",
        "",
    ]
    return "\n".join(lines)


def write_report(app: AppSettings) -> Path:
    batch = read_metrics(app, BATCH_METRICS_FILE)
    streaming = read_metrics(app, STREAMING_METRICS_FILE)
    report = build_report(app=app, batch=batch, streaming=streaming)
    path = benchmark_dir(app) / REPORT_FILE
    path.write_text(report, encoding="utf-8")
    get_logger("smartpipe.benchmark.compare").info("benchmark.report_written", path=str(path))
    return path


@click.command()
def main() -> None:
    app = settings()
    configure_logging(app.log_level)
    path = write_report(app)
    click.echo(str(path))


if __name__ == "__main__":
    main()
