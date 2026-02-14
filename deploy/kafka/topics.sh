#!/bin/bash
# Create Kafka/Redpanda topics with appropriate partitioning.
# 6 partitions per topic allows scaling to 6 consumer instances per group.

BROKER="${KAFKA_BROKERS:-localhost:9092}"

rpk topic create logs.raw \
  --brokers "$BROKER" \
  -p 6 -r 1 \
  -c retention.ms=86400000 \
  -c cleanup.policy=delete

rpk topic create logs.normalized \
  --brokers "$BROKER" \
  -p 6 -r 1 \
  -c retention.ms=86400000 \
  -c cleanup.policy=delete

rpk topic create logs.enriched \
  --brokers "$BROKER" \
  -p 6 -r 1 \
  -c retention.ms=172800000 \
  -c cleanup.policy=delete

echo "Topics created successfully"
rpk topic list --brokers "$BROKER"
