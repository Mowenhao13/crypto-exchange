#!/usr/bin/env bash
set -euo pipefail

bootstrap="${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}"
topics_bin="${KAFKA_TOPICS_BIN:-/opt/kafka/bin/kafka-topics.sh}"
configs_bin="${KAFKA_CONFIGS_BIN:-/opt/kafka/bin/kafka-configs.sh}"

if [[ ! -x "$topics_bin" || ! -x "$configs_bin" ]]; then
    printf 'Kafka admin scripts not found: %s %s\n' "$topics_bin" "$configs_bin" >&2
    exit 1
fi

create_topic() {
    local name="$1"
    local partitions="$2"
    local retention_ms="$3"

    "$topics_bin" \
        --bootstrap-server "$bootstrap" \
        --create \
        --if-not-exists \
        --topic "$name" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --config "cleanup.policy=delete" \
        --config "retention.ms=$retention_ms" \
        --config "min.insync.replicas=1"

    "$configs_bin" \
        --bootstrap-server "$bootstrap" \
        --alter \
        --entity-type topics \
        --entity-name "$name" \
        --add-config "cleanup.policy=delete,retention.ms=$retention_ms,min.insync.replicas=1"
}

# Main stream: seven days is enough while the durable local outbox retains
# unmatched events until the broker acknowledges them.
create_topic "trade-events" 12 604800000

# Poison messages are retained for fourteen days for inspection and replay.
create_topic "trade-events.clickhouse.dlq" 6 1209600000
create_topic "trade-events.mysql.dlq" 6 1209600000

printf 'Kafka topics are ready on %s\n' "$bootstrap"
"$topics_bin" --bootstrap-server "$bootstrap" --list
