#!/usr/bin/env bash
set -euo pipefail

# Ожидание готовности Kafka secondary (PLAINTEXT_HOST 29092) и Kafka Connect (8083)

HOST=${HOST:-localhost}
KAFKA_PORT=${KAFKA_PORT:-29092}
CONNECT_URL=${CONNECT_URL:-http://localhost:8083/connectors}

echo "[wait] Ждём kafka-secondary на ${HOST}:${KAFKA_PORT}..."
for i in {1..60}; do
  if nc -z ${HOST} ${KAFKA_PORT} 2>/dev/null; then
    echo "[wait] kafka-secondary доступен"
    break
  fi
  sleep 2
  if [[ $i -eq 60 ]]; then
    echo "[wait] timeout ожидания kafka-secondary" >&2
    exit 1
  fi
done

echo "[wait] Ждём Kafka Connect REST ${CONNECT_URL}..."
for i in {1..60}; do
  if curl -sf "${CONNECT_URL}" >/dev/null; then
    echo "[wait] Kafka Connect доступен"
    exit 0
  fi
  sleep 2
done

echo "[wait] timeout ожидания Kafka Connect" >&2
exit 1


