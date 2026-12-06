#!/usr/bin/env bash
set -euo pipefail
CONTAINER="${KAFKA_CONTAINER:-kafka}"
KT=/opt/kafka/bin/kafka-topics.sh
BS=localhost:9092
RAW_PARTITIONS="${RAW_PARTITIONS:-4}"
OUT_PARTITIONS="${OUT_PARTITIONS:-4}"
TOPICS="sensor-raw:$RAW_PARTITIONS sensor-analytics:$OUT_PARTITIONS sensor-alerts:$OUT_PARTITIONS"

if [ "${1:-}" = "--reset" ]; then
  for t in $TOPICS; do
    echo "Deleting ${t%%:*}"
    MSYS_NO_PATHCONV=1 docker exec "$CONTAINER" $KT --bootstrap-server $BS --delete --if-exists --topic "${t%%:*}"
  done
  sleep 3
fi

for t in $TOPICS; do
  MSYS_NO_PATHCONV=1 docker exec "$CONTAINER" $KT --bootstrap-server $BS --create --if-not-exists \
    --topic "${t%%:*}" --partitions "${t##*:}" --replication-factor 1 --config retention.ms=-1
done
MSYS_NO_PATHCONV=1 docker exec "$CONTAINER" $KT --bootstrap-server $BS --describe \
  --topic sensor-raw,sensor-analytics,sensor-alerts | grep PartitionCount
