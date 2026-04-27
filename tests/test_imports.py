"""Smoke test: every critical runtime dep imports under the active interpreter.

Phase 1 done-criteria. Failure here means the dependency tree on this Python
version is broken before any pipeline code runs.
"""

from __future__ import annotations

import importlib

import pytest

CRITICAL_MODULES: list[str] = [
    "pydantic",
    "pydantic_settings",
    "dotenv",
    "confluent_kafka",
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
    "pyarrow",
    "pandas",
    "numpy",
    "lightgbm",
    "redis",
    "boto3",
    "s3fs",
    "feast",
    "sklearn",
    "click",
    "structlog",
    "rich",
    "smartpipe",
    "smartpipe.config",
    "smartpipe.logging",
    "smartpipe.batch.archive",
    "smartpipe.batch.features",
    "smartpipe.batch.job",
    "smartpipe.batch.run",
    "smartpipe.features.refresh",
    "smartpipe.features.online",
    "smartpipe.model.train",
    "smartpipe.model.score",
    "smartpipe.streaming.consumer",
    "smartpipe.streaming.sink",
    "smartpipe.benchmark.run_streaming",
    "smartpipe.benchmark.run_batch",
    "smartpipe.benchmark.compare",
]


@pytest.mark.parametrize("module", CRITICAL_MODULES)
def test_critical_module_imports(module: str) -> None:
    importlib.import_module(module)
