#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${1:-localhost:9092}"
TOPIC="dr.incidents"
TOTAL_MESSAGES=10000

/opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic "${TOPIC}" \
  --num-records "${TOTAL_MESSAGES}" \
  --record-size 256 \
  --throughput -1 \
  --producer-props bootstrap.servers="${BOOTSTRAP_SERVER}" acks=1
