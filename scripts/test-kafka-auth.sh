#!/usr/bin/env bash
# One disposable KRaft broker. The authenticated listener is bound to host
# loopback only; the controller and inter-broker ports are not published.
set -euo pipefail
cd "$(dirname "$0")/.."
image=$(APP_IMAGE=unused docker compose -f deploy/e2e/compose.yml config --images kafka)
dir=$(mktemp -d)
broker=""
cleanup() {
  if [[ -n "$broker" ]]; then docker rm -fv "$broker" >/dev/null; fi
  rm -rf "$dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext subjectAltName=IP:127.0.0.1 -keyout "$dir/key" -out "$dir/cert.pem" 2>/dev/null
openssl pkcs12 -export -in "$dir/cert.pem" -inkey "$dir/key" -out "$dir/server.p12" -passout pass:fixture
# Metadata, topic creation and writes must reach the same advertised endpoint.
port=$(python3 -c 'import socket
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])')
cat > "$dir/server.properties" <<CONFIG
node.id=1
process.roles=broker,controller
offsets.topic.replication.factor=1
group.initial.rebalance.delay.ms=0
log.dirs=/tmp/logs
controller.quorum.voters=1@127.0.0.1:9093
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093,SECURE://:9094
advertised.listeners=INTERNAL://127.0.0.1:9092,SECURE://127.0.0.1:$port
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,SECURE:SASL_SSL
listener.name.secure.sasl.enabled.mechanisms=PLAIN
listener.name.secure.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_fixture="local-test";
ssl.keystore.type=PKCS12
ssl.keystore.location=/fixture/server.p12
ssl.keystore.password=fixture
ssl.key.password=fixture
CONFIG
# Only the throwaway container needs to read the generated key store.
chmod 644 "$dir/server.p12" "$dir/server.properties"
mkdir "$dir/fixture"
mv "$dir/server.p12" "$dir/server.properties" "$dir/fixture/"
broker=$(docker run -d -v "$dir/fixture:/fixture:ro" -p "127.0.0.1:$port:9094" --entrypoint /bin/bash "$image" -ec '
  cd /opt/kafka/bin
  ./kafka-storage.sh format -t "$(./kafka-storage.sh random-uuid)" -c /fixture/server.properties
  exec ./kafka-server-start.sh /fixture/server.properties')
export IOT_TEST_KAFKA_TLS="$(docker port "$broker" 9094/tcp)"
export KAFKA_TLS=true KAFKA_CA_PEM="$(cat "$dir/cert.pem")"
export KAFKA_SASL_MECHANISM=PLAIN KAFKA_USERNAME=fixture KAFKA_PASSWORD=local-test
go test -count=1 -v ./internal/kafkaclient -run '^TestSecureBroker$' | tee "$dir/result"
if [[ -n ${IOT_TEST_EVENTS:-} ]]; then
  go tool test2json -p iot/internal/kafkaclient < "$dir/result" > "$IOT_TEST_EVENTS/broker.jsonl"
fi
grep -q '^--- PASS: TestSecureBroker ' "$dir/result"
IOT_KAFKA_SECURE_TEST_BROKER="$IOT_TEST_KAFKA_TLS" go test -count=1 -v ./internal/pipeline -run '^TestKafkaAuthenticatedRoundTrip$' | tee "$dir/roundtrip"
if [[ -n ${IOT_TEST_EVENTS:-} ]]; then
  go tool test2json -p iot/internal/pipeline < "$dir/roundtrip" > "$IOT_TEST_EVENTS/roundtrip.jsonl"
fi
grep -q '^--- PASS: TestKafkaAuthenticatedRoundTrip ' "$dir/roundtrip"
