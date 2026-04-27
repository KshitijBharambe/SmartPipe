"""Shared benchmark file and metric helpers."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

from smartpipe.config import AppSettings

STREAMING_METRICS_FILE = "streaming_metrics.json"
BATCH_METRICS_FILE = "batch_metrics.json"
REPORT_FILE = "benchmark_report.md"
SECONDS_PER_MINUTE = 60.0
SECONDS_PER_HOUR = SECONDS_PER_MINUTE * SECONDS_PER_MINUTE
LATENCY_PERCENTILES: tuple[tuple[str, float], ...] = (
    ("p50_latency_seconds", 50.0),
    ("p95_latency_seconds", 95.0),
    ("p99_latency_seconds", 99.0),
)


def benchmark_dir(app: AppSettings) -> Path:
    directory = app.benchmark.output_dir / app.benchmark.report_subdir
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def write_metrics(app: AppSettings, file_name: str, payload: dict[str, Any]) -> Path:
    path = benchmark_dir(app) / file_name
    payload = {"generated_at": datetime.now(tz=UTC).isoformat(), **payload}
    path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    return path


def read_metrics(app: AppSettings, file_name: str) -> dict[str, Any]:
    path = benchmark_dir(app) / file_name
    if not path.is_file():
        raise FileNotFoundError(
            f"benchmark metrics file is missing: {path}. Run the corresponding benchmark "
            "or remove the skip flag."
        )
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise TypeError(f"metrics payload must be a JSON object: {path}")
    return payload


def latency_summary(seconds: list[float]) -> dict[str, float]:
    if not seconds:
        raise ValueError("cannot summarize an empty latency sample")
    values = np.array(seconds, dtype=float)
    summary = {name: float(np.percentile(values, percentile)) for name, percentile in LATENCY_PERCENTILES}
    summary["max_latency_seconds"] = float(values.max())
    return summary


def parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if not isinstance(value, str):
        return None
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
