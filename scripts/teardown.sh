#!/usr/bin/env bash
# Stop and remove the SmartPipe local stack.
# Pass --volumes to also wipe persistent volumes (Kafka/MinIO/Redis/Airflow data).

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if [[ "${1:-}" == "--volumes" ]]; then
    docker compose down -v
else
    docker compose down
fi

echo "stack stopped."
