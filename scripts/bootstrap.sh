#!/usr/bin/env bash
# Bring up the SmartPipe local stack: Kafka, MinIO, Redis, Airflow.
# Spark runs in-process from the SmartPipe driver (local[*]) so there is no
# Spark service in compose. Script is idempotent.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if [[ ! -f .env ]]; then
    echo "Creating .env from .env.example. Edit it to override defaults."
    cp .env.example .env
fi

while IFS= read -r line; do
    [[ -z "${line}" || "${line}" == \#* || "${line}" != *=* ]] && continue
    key="${line%%=*}"
    if ! grep -q "^${key}=" .env; then
        printf '\n%s\n' "${line}" >> .env
    fi
done < .env.example

set -a
# shellcheck disable=SC1091
source .env
set +a

echo "==> docker compose pull"
docker compose pull --quiet

echo "==> bringing up core services and waiting for health"
docker compose up -d --wait kafka redis minio

echo "==> creating Kafka topics"
docker compose run --rm kafka-init

echo "==> creating MinIO bucket"
docker compose run --rm minio-init

echo "==> starting Kafka UI + Airflow standalone"
docker compose up -d --wait kafka-ui airflow

echo "==> stack is up:"
docker compose ps

cat <<EOF

Endpoints:
  Kafka bootstrap : localhost:${PORT_KAFKA_HOST}
  Kafka UI        : http://localhost:${PORT_KAFKA_UI}
  MinIO console   : http://localhost:${PORT_MINIO_CONSOLE}
  Redis           : localhost:${PORT_REDIS}
  Spark driver UI : http://localhost:${PORT_SPARK_DRIVER_UI} (only while a job is running)
  Airflow         : http://localhost:${PORT_AIRFLOW_API}

MinIO credentials come from S3_ACCESS_KEY / S3_SECRET_KEY in .env.
Airflow admin password (SimpleAuthManager) is printed on first 'standalone' boot:
  docker compose logs airflow | grep -i "password"
EOF
