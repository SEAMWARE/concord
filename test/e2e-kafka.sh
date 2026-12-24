#!/bin/bash
#
# FILE            e2e-kafka.sh - the Kafka sink, and Kafka down for a while
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Needs a Kafka on localhost:9092 in the docker container KAFKA_CONTAINER (default concord-kafka):
#   docker run -d --name concord-kafka -p 9092:9092 apache/kafka:latest
#
#   1  a create: four records, the messages keyed by the entity id
#   2  an update: one record more
#      (a record's message may come twice - a write that timed out is made again: at least once - counted, not failed)
#   3  Kafka paused (docker pause) while three updates come, longer than --kafkaFlushTimeout: the write fails and is
#      made again. Unpaused: the three records, none lost. A message of the failed write may still be delivered
#      (Kafka acknowledged it late): the same record twice, same key - at least once, as promised. Counted, not failed.
#
#   test/e2e-kafka.sh <workDir>
#
set -u

#
# The broker runs from a copy named coraine-e2e: a "killall coraine" (a coraine rebuild, "make di") does not reach it,
# and a rebuild does not change the binary under the test
#
brokerBin=""

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-1036}
concordPort=${CONCORD_PORT_E2E:-8668}
kc=${KAFKA_CONTAINER:-concord-kafka}
topic=concord.e2e.$$
url=http://localhost:$brokerPort/ngsi-ld/v1
failures=0

\rm -rf "$work"; mkdir -p "$work/log"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
req()    { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$url$2" -H 'Content-Type: application/json' ${3:+--data-binary "$3"}; }

consume()   # all the topic's messages, "key<TAB>value" per line
{
  docker exec $kc /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $topic \
    --from-beginning --timeout-ms 4000 --formatter-property print.key=true 2>/dev/null | command grep "^urn:" > "$work/messages"
}
count()  { consume; wc -l < "$work/messages" | tr -d ' '; }
keys()   { command grep -o '"key":"[0-9a-f]*"' "$work/messages" | sort -u | wc -l | tr -d ' '; }
keysUntil() { for i in $(seq 1 15); do consume; [ "$(keys)" -ge "$1" ] && break; sleep 1; done; keys; }   # a new topic, a new consumer: seconds before the first message shows
twice()  { echo "        ($(($(wc -l < "$work/messages") - $(keys))) message(s) twice, same key)"; }

mkdir -p "$work"; brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"
"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine.out" 2>&1 &
brokerPid=$!
for i in $(seq 1 50); do curl -s -o /dev/null "$url/types" && break; sleep 0.1; done

"$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl http://localhost:$concordPort \
               --journalDir "$work/journal" --sinks kafka --pluginDir "$here/sinks" --kafkaTopic $topic \
               --kafkaFlushTimeout 5 --logDir "$work/log" > "$work/concord.out" 2>&1 &
concordPid=$!
for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$concordPort/health && break; sleep 0.1; done
sleep 0.5

E=urn:ngsi-ld:Machine:M1
temp() { req PATCH /entities/$E/attrs "{\"temperature\":{\"type\":\"Property\",\"value\":$1}}" > /dev/null; }

check "1 create: 201" "$(req POST /entities "{\"id\":\"$E\",\"type\":\"Machine\",\"temperature\":{\"type\":\"Property\",\"value\":20},\"status\":{\"type\":\"Property\",\"value\":\"running\"},\"location\":{\"type\":\"GeoProperty\",\"value\":{\"type\":\"Point\",\"coordinates\":[2.1,41.4]}},\"line\":{\"type\":\"Relationship\",\"object\":\"urn:ngsi-ld:Line:L1\"}}")" 201
check "1 create: four records"         "$(keysUntil 4)" 4
twice
check "1 keyed by the entity id"       "$(cut -f1 "$work/messages" | sort -u)" "$E"

temp 21
check "2 update: one record more"      "$(keysUntil 5)" 5
twice

docker pause $kc > /dev/null
temp 22; sleep 0.3; temp 23; sleep 0.3; temp 24
sleep 8                                       # past --kafkaFlushTimeout: the write fails at least once
docker unpause $kc > /dev/null
for i in $(seq 1 30); do consume; [ "$(keys)" -ge 8 ] && break; sleep 2; done
n=$(count)
check "3 Kafka back: the eight records" "$(keys)" 8
check "3 the values 22, 23, 24"        "$(command grep -o '"value":2[234]' "$work/messages" | sort -u | tr '\n' ' ')" '"value":22 "value":23 "value":24 '
echo "        ($((n - 8)) message(s) twice, same key)"
check "3 a failed write was logged"    "$(command grep -q 'not written\|not delivered\|flush' "$work/log/concord.log" && echo yes || echo no)" yes

kill $concordPid; wait $concordPid 2>/dev/null
kill $brokerPid; wait $brokerPid 2>/dev/null
docker exec $kc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $topic > /dev/null 2>&1

[ $failures = 0 ] && echo "e2e-kafka: all OK" || echo "e2e-kafka: $failures FAILED"
exit $failures
