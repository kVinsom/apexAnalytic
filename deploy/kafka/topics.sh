#!/bin/bash
set -euo pipefail

describe_topic() {
  local topic=$1 description attempt
  for ((attempt = 1; attempt <= 5; attempt++)); do
    # The broker can take a moment to expose newly created topic metadata.
    if description=$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$topic" 2>&1); then
      printf '%s\n' "$description"
      return 0
    fi
    if ((attempt < 5)); then sleep 1; fi
  done
  printf '%s\n' "$description" >&2
  return 1
}

for topic in apex.events.v1 apex.audit.v1 apex.dlq.v1; do
  retention=604800000
  [ "$topic" != apex.audit.v1 ] || retention=1209600000
  [ "$topic" != apex.dlq.v1 ] || retention=2592000000
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$topic" --partitions 6 --replication-factor 1 --config min.insync.replicas=1 --config retention.ms="$retention" --config retention.bytes=53687091200 --config max.message.bytes=2097152 --config unclean.leader.election.enable=false
  description=$(describe_topic "$topic")
  echo "$description"
  for expected in 'PartitionCount: 6' 'ReplicationFactor: 1' "retention.ms=$retention" 'min.insync.replicas=1'; do
    grep -q "$expected" <<< "$description" || { echo "Incompatible topic: $expected" >&2; exit 1; }
  done
done
