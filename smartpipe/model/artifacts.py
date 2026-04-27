"""Model artifact storage helpers backed by the configured S3 bucket."""

from __future__ import annotations

import json
from typing import Any, cast

import boto3

from smartpipe.config import AppSettings

MODEL_FILE_NAME = "model.lgb"
METADATA_FILE_NAME = "metadata.json"


def artifact_key(app: AppSettings, file_name: str) -> str:
    prefix = app.s3.model_prefix.strip("/")
    return f"{prefix}/{app.model.name}/{app.model.version}/{file_name}"


def artifact_uri(app: AppSettings, file_name: str) -> str:
    return f"s3://{app.s3.bucket}/{artifact_key(app, file_name)}"


def s3_client(app: AppSettings) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=app.s3.endpoint_url,
        region_name=app.s3.region,
        aws_access_key_id=app.s3.access_key,
        aws_secret_access_key=app.s3.secret_key,
    )


def put_text(app: AppSettings, file_name: str, body: str, content_type: str) -> str:
    s3_client(app).put_object(
        Bucket=app.s3.bucket,
        Key=artifact_key(app, file_name),
        Body=body.encode("utf-8"),
        ContentType=content_type,
    )
    return artifact_uri(app, file_name)


def get_text(app: AppSettings, file_name: str) -> str:
    response = s3_client(app).get_object(Bucket=app.s3.bucket, Key=artifact_key(app, file_name))
    body = cast(bytes, response["Body"].read())
    return body.decode("utf-8")


def put_json(app: AppSettings, file_name: str, payload: dict[str, Any]) -> str:
    return put_text(
        app=app,
        file_name=file_name,
        body=json.dumps(payload, indent=2, sort_keys=True),
        content_type="application/json",
    )


def get_json(app: AppSettings, file_name: str) -> dict[str, Any]:
    payload = json.loads(get_text(app, file_name))
    if not isinstance(payload, dict):
        raise TypeError(f"expected object metadata in {artifact_uri(app, file_name)}")
    return payload
