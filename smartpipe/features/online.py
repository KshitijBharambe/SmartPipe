"""Shared Redis online-feature contract.

Streaming, batch refresh, scoring, and benchmark polling all use this module so
the online-store key format cannot drift between paths.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import datetime
from typing import Any

import redis

from smartpipe.config import AppSettings


def feature_key(project: str, user_id: str) -> str:
    return f"{project}:user:{user_id}"


def redis_feature_key(app: AppSettings, user_id: str) -> str:
    return feature_key(app.feast.project, user_id)


def encode_feature_value(value: Any) -> bytes:
    return json.dumps(value, default=str).encode("utf-8")


def decode_feature_value(value: str) -> Any:
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def feature_timestamp(features: dict[str, Any]) -> str | None:
    for key in ("event_ts", "ingestion_ts"):
        value = features.get(key)
        if isinstance(value, str):
            return value
        if isinstance(value, datetime):
            return value.isoformat()
    return None


def fetch_online_features(app: AppSettings, user_id: str) -> dict[str, Any]:
    client = redis.Redis.from_url(app.redis.url, decode_responses=True)
    try:
        raw = client.hgetall(redis_feature_key(app, user_id))
    finally:
        client.close()
    if not raw:
        raise KeyError(f"no online features found for user_id={user_id!r}")
    return {key: decode_feature_value(value) for key, value in raw.items()}


def make_partition_writer(redis_url: str, project: str, ttl_seconds: int, flush_size: int) -> Any:
    """Return a Spark `foreachPartition` writer for online feature rows."""

    def _write_partition(rows: Iterable[Any]) -> None:
        client = redis.Redis.from_url(redis_url, decode_responses=False)
        try:
            pipe = client.pipeline(transaction=False)
            buffered = 0
            for row in rows:
                data = row.asDict()
                user_id = data.pop("user_id", None)
                if user_id is None:
                    continue
                mapping = {key: encode_feature_value(value) for key, value in data.items()}
                pipe.hset(feature_key(project, str(user_id)), mapping=mapping)
                pipe.expire(feature_key(project, str(user_id)), ttl_seconds)
                buffered += 1
                if buffered >= flush_size:
                    pipe.execute()
                    pipe = client.pipeline(transaction=False)
                    buffered = 0
            pipe.execute()
        finally:
            client.close()

    return _write_partition
