#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
umask 077
fixture=$(mktemp -d "${TMPDIR:-/tmp}/apex-kafka-acls.XXXXXXXX")
container=''
cleanup() {
  if [ -n "$container" ]; then docker rm -f "$container" >/dev/null; fi
  rm -rf -- "$fixture"
}
trap cleanup EXIT

password=$(openssl rand -hex 16)
openssl req -x509 -newkey rsa:2048 -noenc -days 1 -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost -keyout "$fixture/tls.key" -out "$fixture/tls.crt" 2>/dev/null
openssl pkcs12 -export -inkey "$fixture/tls.key" -in "$fixture/tls.crt" \
  -out "$fixture/tls.p12" -passout "pass:$password"

cat > "$fixture/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093,CLIENT://127.0.0.1:9094
advertised.listeners=INTERNAL://localhost:9092,CLIENT://localhost:9094
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,CLIENT:SASL_SSL
log.dirs=/tmp/apex-kafka-data
offsets.topic.replication.factor=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:ANONYMOUS;User:bootstrap
sasl.enabled.mechanisms=PLAIN
ssl.keystore.type=PKCS12
ssl.keystore.location=/fixture/tls.p12
ssl.keystore.password=$password
ssl.key.password=$password
EOF

login=org.apache.kafka.common.security.plain.PlainLoginModule
jaas="$login required"
for principal in bootstrap apex-receiver apex-indexer apex-audit-indexer apex-replay apex-ops apex-verifier; do
  secret=$(openssl rand -hex 16)
  jaas="$jaas user_$principal=\"$secret\""
  cat > "$fixture/$principal.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=$login required username="$principal" password="$secret";
ssl.truststore.type=PEM
ssl.truststore.location=/fixture/tls.crt
request.timeout.ms=5000
default.api.timeout.ms=8000
EOF
done
printf 'listener.name.client.plain.sasl.jaas.config=%s;\n' "$jaas" >> "$fixture/server.properties"
container=$(docker run --detach --network none --user 0:0 --env 'KAFKA_HEAP_OPTS=-Xms128m -Xmx256m' \
  --mount "type=bind,source=$fixture,target=/fixture,readonly" \
  --mount "type=bind,source=$PWD/deploy/kafka/staging-acls.sh,target=/staging-acls.sh,readonly" \
  --entrypoint /bin/bash apache/kafka:4.1.2 -ec '
    id=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
    /opt/kafka/bin/kafka-storage.sh format -t "$id" -c /fixture/server.properties
    exec /opt/kafka/bin/kafka-server-start.sh /fixture/server.properties')

broker=localhost:9094
kafka() {
  local tool=$1
  shift
  docker exec -i "$container" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server "$broker" "$@"
}

ready=false
for attempt in {1..16}; do
  if kafka topics --command-config /fixture/bootstrap.properties --list >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 2
done
if [ "$ready" != true ]; then
  docker logs "$container" 2>&1 | tail -30 >&2
  exit 1
fi
for topic in apex.events.v1 apex.audit.v1 apex.dlq.v1; do
  kafka topics --command-config /fixture/bootstrap.properties --create \
    --topic "$topic" --partitions 1 --replication-factor 1
done
docker exec "$container" bash /staging-acls.sh "$broker" /fixture/bootstrap.properties

publish() {
  printf '%s\n' "$3" | kafka console-producer --producer.config "/fixture/$1.properties" \
    --producer-property delivery.timeout.ms=8000 --sync --topic "$2"
}
read_one() {
  kafka console-consumer --consumer.config "/fixture/$1.properties" \
    --topic "$2" --group "$3" --from-beginning --max-messages 1 --timeout-ms 8000
}
for topic in apex.events.v1 apex.audit.v1 apex.dlq.v1; do
  publish apex-receiver "$topic" "$topic"
done
test "$(read_one apex-indexer apex.events.v1 apex-indexer-v1)" = apex.events.v1
test "$(read_one apex-audit-indexer apex.audit.v1 apex-audit-indexer-v1)" = apex.audit.v1
publish apex-replay apex.events.v1 replay
publish apex-replay apex.audit.v1 replay

failures=$(read_one apex-indexer apex.audit.v1 apex-indexer-v1 2>&1 || :)
case "$failures" in *TopicAuthorizationException*) ;; *) echo 'Expected audit topic denial' >&2; exit 1 ;; esac
failures=$(read_one apex-indexer apex.events.v1 apex-audit-indexer-v1 2>&1 || :)
case "$failures" in *GroupAuthorizationException*) ;; *) echo 'Expected audit group denial' >&2; exit 1 ;; esac
failures=$(publish apex-replay apex.dlq.v1 denied 2>&1 || :)
case "$failures" in *TopicAuthorizationException*) ;; *) echo 'Expected replay DLQ write denial' >&2; exit 1 ;; esac
echo 'TLS-authenticated Kafka receiver, worker and replay ACL checks passed'
