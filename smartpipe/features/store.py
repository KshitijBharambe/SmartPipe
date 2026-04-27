"""Programmatic Feast definitions.

We build the FeatureStore via the Python API rather than committing a static
`feature_store.yaml`. That lets every connection string flow from the
SmartPipe settings layer (single source of truth) and avoids stale YAML when
ports or hosts change between environments.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, PushSource, ValueType
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Bool, Float64, Int64

from smartpipe.config import AppSettings
from smartpipe.schema import MODEL_FEATURE_COLUMNS

USER = Entity(
    name="user",
    join_keys=["user_id"],
    value_type=ValueType.STRING,
    description="The end-user whose transactions we evaluate.",
)


def offline_source(app: AppSettings) -> FileSource:
    """Batch features parquet on S3 — used as Feast's offline source.

    Streaming writes Redis directly for low latency. The hourly batch path
    writes this parquet source, which Feast materializes into the online store
    for the baseline comparison.
    """
    return FileSource(
        name="batch_features_parquet",
        path=app.s3.batch_features_uri,
        timestamp_field="event_ts",
        s3_endpoint_override=app.s3.endpoint_url,
    )


def push_source(app: AppSettings) -> PushSource:
    return PushSource(
        name="streaming_features_push",
        batch_source=offline_source(app),
    )


def feature_view(app: AppSettings) -> FeatureView:
    return FeatureView(
        name="user_transaction_features",
        entities=[USER],
        ttl=timedelta(seconds=app.redis.feature_ttl_seconds),
        source=push_source(app),
        schema=[
            Field(name=MODEL_FEATURE_COLUMNS[0], dtype=Int64),
            Field(name=MODEL_FEATURE_COLUMNS[1], dtype=Float64),
            Field(name=MODEL_FEATURE_COLUMNS[2], dtype=Float64),
            Field(name=MODEL_FEATURE_COLUMNS[3], dtype=Float64),
            Field(name=MODEL_FEATURE_COLUMNS[4], dtype=Bool),
            Field(name=MODEL_FEATURE_COLUMNS[5], dtype=Int64),
            Field(name=MODEL_FEATURE_COLUMNS[6], dtype=Int64),
            Field(name=MODEL_FEATURE_COLUMNS[7], dtype=Float64),
        ],
        online=True,
        description="Per-user rolling features over a 5-minute window.",
        tags={"owner": "smartpipe", "source": "batch"},
    )


def build_repo_config(app: AppSettings) -> RepoConfig:
    repo_path = Path(app.feast.repo_path)
    repo_path.mkdir(parents=True, exist_ok=True)
    return RepoConfig(
        project=app.feast.project,
        registry=RegistryConfig(
            registry_type="file",
            path=str((repo_path / "registry.db").resolve()),
        ),
        provider="local",
        online_store={
            "type": "redis",
            "connection_string": app.redis.url.removeprefix("redis://"),
        },
        offline_store={"type": "file"},
        entity_key_serialization_version=3,
        repo_path=str(repo_path.resolve()),
    )


def build_feature_store(app: AppSettings) -> FeatureStore:
    return FeatureStore(config=build_repo_config(app))


__all__ = [
    "USER",
    "build_feature_store",
    "build_repo_config",
    "feature_view",
    "offline_source",
    "push_source",
]
