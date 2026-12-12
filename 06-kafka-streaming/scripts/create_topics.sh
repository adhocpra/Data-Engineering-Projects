#!/usr/bin/env bash
# Create the raw + dead-letter topics. Idempotent (--if-not-exists).
#
# Partitioning choice: 3 partitions on the raw topic, keyed by claim_id in
# the producer — per-claim ordering is preserved, claims parallelize across
# partitions, and the Spark job can use up to 3 concurrent Kafka readers.
# The DLQ topic needs only 1 partition (low volume, order irrelevant).
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
CONTAINER="${KAFKA_CONTAINER:-claim-stream-kafka}"

run_kafka_topics() {
  if command -v kafka-topics.sh >/dev/null 2>&1; then
    kafka-topics.sh "$@"
  else
    docker exec "$CONTAINER" /opt/kafka/bin/kafka-topics.sh "$@"
  fi
}

run_kafka_topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic claim-status-events-raw \
  --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000

run_kafka_topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic claim-status-events-dlq \
  --partitions 1 --replication-factor 1 \
  --config retention.ms=2592000000

echo "topics:"
run_kafka_topics --bootstrap-server "$BOOTSTRAP" --list
