#!/usr/bin/env bash
# Create SmartPipe Kafka topics in the local KRaft broker.

set -euo pipefail

: "${KAFKA_TOPIC_TRANSACTIONS:?missing KAFKA_TOPIC_TRANSACTIONS}"
: "${KAFKA_TOPIC_PREDICTIONS:?missing KAFKA_TOPIC_PREDICTIONS}"
: "${KAFKA_TOPIC_PARTITIONS:?missing KAFKA_TOPIC_PARTITIONS}"
: "${KAFKA_TOPIC_REPLICATION_FACTOR:?missing KAFKA_TOPIC_REPLICATION_FACTOR}"
: "${KAFKA_BOOTSTRAP_SERVER:?missing KAFKA_BOOTSTRAP_SERVER}"

KAFKA_BIN_DIR="/opt/bitnami/kafka/bin"

for topic in "${KAFKA_TOPIC_TRANSACTIONS}" "${KAFKA_TOPIC_PREDICTIONS}"; do
    "${KAFKA_BIN_DIR}/kafka-topics.sh" \
        --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
        --create --if-not-exists \
        --topic "${topic}" \
        --partitions "${KAFKA_TOPIC_PARTITIONS}" \
        --replication-factor "${KAFKA_TOPIC_REPLICATION_FACTOR}"
done

"${KAFKA_BIN_DIR}/kafka-topics.sh" --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" --list
