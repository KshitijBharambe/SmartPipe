#!/usr/bin/env sh
# Create the SmartPipe MinIO bucket and configure read access for local Spark.

set -eu

: "${S3_ACCESS_KEY:?missing S3_ACCESS_KEY}"
: "${S3_SECRET_KEY:?missing S3_SECRET_KEY}"
: "${S3_BUCKET:?missing S3_BUCKET}"
: "${MINIO_ENDPOINT:?missing MINIO_ENDPOINT}"

MINIO_ALIAS="local"

mc alias set "${MINIO_ALIAS}" "${MINIO_ENDPOINT}" "${S3_ACCESS_KEY}" "${S3_SECRET_KEY}"
if ! mc ls "${MINIO_ALIAS}/${S3_BUCKET}" >/dev/null 2>&1; then
    mc mb "${MINIO_ALIAS}/${S3_BUCKET}"
fi
mc anonymous set download "${MINIO_ALIAS}/${S3_BUCKET}" || true
mc ls "${MINIO_ALIAS}/${S3_BUCKET}"
