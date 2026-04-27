"""Shared pytest fixtures."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from smartpipe.streaming.spark import _ensure_compatible_java_home


@pytest.fixture(scope="session")
def spark() -> Iterator[object]:
    """Local SparkSession reused by every spark-touching integration test."""
    _ensure_compatible_java_home()
    session = (
        SparkSession.builder.appName("smartpipe-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    try:
        yield session
    finally:
        session.stop()
