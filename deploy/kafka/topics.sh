#!/bin/bash
set -euo pipefail
for topic in apex.events.v1 apex.audit.v1 apex.dlq.v1; do
  retention=604800000
  [ "$topic" != apex.audit.v1 ] || retention=1209600000
  [ "$topic" != apex.dlq.v1 ] || retention=2592000000
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$topic" --partitions 6 --replication-factor 1 --config min.insync.replicas=1 --config retention.ms="$retention" --config retention.bytes=53687091200 --config max.message.bytes=2097152 --config unclean.leader.election.enable=false
  description=$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$topic")
  echo "$description"
  for expected in 'PartitionCount: 6' 'ReplicationFactor: 1' "retention.ms=$retention" 'min.insync.replicas=1'; do
    grep -q "$expected" <<< "$description" || { echo "Incompatible topic: $expected" >&2; exit 1; }
  done
done
