#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-localhost:9092}"

echo "Waiting for Kafka to be ready..."
until kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --list &>/dev/null; do
    sleep 2
done
echo "Kafka is ready."

declare -A TOPICS=(
    ["backtest.tasks.high"]="4"
    ["backtest.tasks.normal"]="8"
    ["backtest.tasks.low"]="4"
    ["backtest.results"]="8"
    ["backtest.progress"]="8"
    ["backtest.dlq"]="4"
)

COMPACT_TOPICS=("backtest.progress")

for TOPIC in "${!TOPICS[@]}"; do
    PARTITIONS="${TOPICS[$TOPIC]}"
    CLEANUP_POLICY="delete"

    for CT in "${COMPACT_TOPICS[@]}"; do
        if [[ "$TOPIC" == "$CT" ]]; then
            CLEANUP_POLICY="compact"
            break
        fi
    done

    if kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$TOPIC" &>/dev/null; then
        echo "Topic $TOPIC already exists, skipping."
    else
        echo "Creating topic $TOPIC (partitions=$PARTITIONS, cleanup.policy=$CLEANUP_POLICY)..."
        kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
            --create \
            --topic "$TOPIC" \
            --partitions "$PARTITIONS" \
            --replication-factor 1 \
            --config cleanup.policy="$CLEANUP_POLICY"
    fi
done

echo "All topics created:"
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --list
