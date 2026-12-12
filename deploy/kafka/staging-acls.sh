#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 || ! -r "$2" ]]; then
  echo 'Usage: bash staging-acls.sh broker:port admin-client.properties' >&2
  exit 2
fi

broker=$1
properties=$2
acl() {
  /opt/kafka/bin/kafka-acls.sh --bootstrap-server "$broker" \
    --command-config "$properties" --add --allow-principal "User:$1" "${@:2}"
}

for user in apex-receiver apex-indexer apex-audit-indexer apex-replay; do
  acl "$user" --operation IdempotentWrite --cluster
done
for topic in apex.events.v1 apex.audit.v1 apex.dlq.v1; do
  acl apex-receiver --operation Write --topic "$topic"
done
acl apex-indexer --operation Read --topic apex.events.v1
acl apex-indexer --operation Read --group apex-indexer-v1
acl apex-audit-indexer --operation Read --topic apex.audit.v1
acl apex-audit-indexer --operation Read --group apex-audit-indexer-v1
for user in apex-indexer apex-audit-indexer; do
  acl "$user" --operation Write --topic apex.dlq.v1
done
acl apex-replay --operation Write --topic apex.events.v1
acl apex-replay --operation Write --topic apex.audit.v1
acl apex-ops --operation Read --topic apex.dlq.v1
acl apex-verifier --operation Read --topic apex.dlq.v1
