#!/bin/bash
#
# FILE            e2e-ivm.sh - concord's Kafka topic into an IVM engine (RisingWave): views kept up to date incrementally
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Needs a Kafka on localhost:9092 in the docker container KAFKA_CONTAINER (default concord-kafka), and a RisingWave
# (RISINGWAVE_HOST, default localhost; RISINGWAVE_PORT, 4566) that reaches that Kafka as localhost:9092:
#   docker run -d --name concord-risingwave --network host risingwavelabs/risingwave:v3.1.2 single_node
#
# A coraine that keeps the history (the gap is filled), concord into the kafka sink, and in a RisingWave database of
# its own the views of doc/ivm/risingwave.sql - the file as the documentation gives it:
#
#   1  entities created and updated, an attribute instance with a datasetId, an attribute deleted, an entity deleted:
#      concord_now - each attribute instance's value now - equal to the broker's entities
#   2  concord stopped; three updates, an entity deleted (its only change in the gap's time), an entity created;
#      started: the gap filled. The fill's records came after the change that closed the gap (newer than them) - on the
#      topic, records of the temperature after a newer one - and concord_now is the broker's entities again: by the change's time, not by arrival. The gap
#      in concord_gaps, filled; the changes of the hour count each change once, the late ones too
#   3  a record put on the topic a second time (at least once delivery): concord_changes has it once, and concord_now
#      is unchanged
#   4  concord_numbers_now: the temperatures' count and average, as the broker's entities give them
#
#   test/e2e-ivm.sh <workDir>      (default: a new directory under /tmp)
#
# Ports: BROKER_PORT (1036), CONCORD_PORT_E2E (8668).
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-1036}
concordPort=${CONCORD_PORT_E2E:-8668}
kc=${KAFKA_CONTAINER:-concord-kafka}
rwHost=${RISINGWAVE_HOST:-localhost}
rwPort=${RISINGWAVE_PORT:-4566}
topic=concord.ivm.$$
db=concord_ivm_$$
url=http://localhost:$brokerPort/ngsi-ld/v1
brokerDb=/tmp/concord-e2e-ivm-db.$brokerPort     # corDB's directory: /tmp, which the broker's container has too (CI)
failures=0
concordPid=
brokerPid=

\rm -rf "$work"; mkdir -p "$work"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
req()    { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$url$2" -H 'Content-Type: application/json' ${3:+--data-binary "$3"}; }
temp()   { req PATCH /entities/urn:ngsi-ld:Machine:M1/attrs "{\"temperature\":{\"type\":\"Property\",\"value\":$1}}" > /dev/null; }
rw()     { psql -h "$rwHost" -p "$rwPort" -U root -d "$1" -v ON_ERROR_STOP=1 -tA "${@:2}"; }
sql()    { rw $db -c "$1"; }

#
# now - concord_now, one line an attribute instance: entity|attr|datasetId|value (a Relationship: its object), sorted
#
now()
{
  sql "SELECT \"entityId\" || '|' || \"attr\" || '|' || COALESCE(\"datasetId\", '') || '|' || COALESCE(\"value\"::VARCHAR, \"object\"::VARCHAR, '')
       FROM concord_now" | sort
}

#
# broker - the broker's entities, as now() gives concord_now (JSON as RisingWave renders a JSONB: sorted keys, ", ", ": ")
#
broker()
{
  curl -s "$url/entities?type=Machine&limit=1000" | python3 -I -c '
import json, sys
lines = []
for e in json.load(sys.stdin):
    for name, attr in e.items():
        if name in ("id", "type", "@context", "scope", "createdAt", "modifiedAt", "expiresAt"):
            continue
        for inst in (attr if isinstance(attr, list) else [attr]):
            v = inst.get("object", inst.get("value"))
            lines.append("|".join([e["id"], name, inst.get("datasetId", ""), json.dumps(v, sort_keys=True)]))
print("\n".join(sorted(lines)))'
}

#
# converged <what> - until concord_now is the broker's entities (at most 30 s); the difference otherwise
#
converged()
{
  local end=$((SECONDS + 30))
  broker > "$work/broker.$1"
  while [ $SECONDS -lt $end ]; do
    now > "$work/now.$1"
    cmp -s "$work/broker.$1" "$work/now.$1" && { echo equal; return; }
    sleep 1
  done
  diff "$work/broker.$1" "$work/now.$1" | tr '\n' ' '
}

#
# sqlUntil <seconds> <sql> <expected> - until the query gives the expected answer; the last answer
#
sqlUntil()
{
  local end=$((SECONDS + $1)) got=""
  while [ $SECONDS -lt $end ]; do
    got=$(sql "$2")
    [ "$got" = "$3" ] && break
    sleep 1
  done
  echo "$got"
}

brokerStart()
{
  "$brokerBin" -p $brokerPort "$@" > "$work/coraine.out" 2>&1 &
  brokerPid=$!
  for i in $(seq 1 50); do curl -s -o /dev/null "$url/types" && break; sleep 0.1; done
}

n=0
concordStart()
{
  n=$((n + 1)); mkdir -p "$work/log$n"
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl http://localhost:$concordPort \
                 --journalDir "$work/journal" --sinks kafka --pluginDir "$here/sinks" --kafkaTopic $topic \
                 --kafkaFlushTimeout 5 --logDir "$work/log$n" --checkInterval 2 > "$work/concord$n.out" 2>&1 &
  concordPid=$!
  for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$concordPort/health && break; sleep 0.1; done
  sleep 0.5
}

concordStop()
{
  kill $concordPid 2>/dev/null; wait $concordPid 2>/dev/null
  concordPid=
}

cleanup()
{
  [ -n "$concordPid" ] && concordStop
  [ -n "$brokerPid" ] && { kill $brokerPid 2>/dev/null; wait $brokerPid 2>/dev/null; }
  rw dev -c "DROP DATABASE IF EXISTS $db" > /dev/null 2>&1
  \rm -rf "$brokerDb"
}
trap cleanup EXIT

docker exec $kc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic > /dev/null \
  || { echo "FAILED  no topic $topic"; exit 1; }      # RisingWave's source needs it (concord's first record would make it)
rw dev -c "CREATE DATABASE $db" > /dev/null || { echo "FAILED  no RisingWave at $rwHost:$rwPort"; exit 1; }
rw $db -v topic=$topic -v kafka=localhost:9092 -f "$here/doc/ivm/risingwave.sql" > "$work/risingwave.out" 2>&1 \
  || { cat "$work/risingwave.out"; echo "FAILED  doc/ivm/risingwave.sql"; exit 1; }

#
# The broker runs from a copy named coraine-e2e: a "killall coraine" does not reach it (CI: the image's wrapper)
#
brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"
\rm -rf "$brokerDb"
brokerStart --database corDB --troe corDB --dbDir "$brokerDb"
concordStart

#
# 1 - live
#
check "1 M1 created" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temperature":{"type":"Property","value":20},
  "status":{"type":"Property","value":"running"},"location":{"type":"GeoProperty","value":{"type":"Point","coordinates":[2.1,41.4]}},
  "line":{"type":"Relationship","object":"urn:ngsi-ld:Line:L1"},
  "power":[{"type":"Property","value":7},{"type":"Property","value":8,"datasetId":"urn:ngsi-ld:Dataset:backup"}]}')" 201
check "1 M2 created" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M2","type":"Machine","temperature":{"type":"Property","value":30}}')" 201
check "1 M3 created" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M3","type":"Machine","temperature":{"type":"Property","value":40.5}}')" 201
temp 21
check "1 M1's status deleted" "$(req DELETE /entities/urn:ngsi-ld:Machine:M1/attrs/status)" 204
check "1 M2 deleted"          "$(req DELETE /entities/urn:ngsi-ld:Machine:M2)" 204
check "1 concord_now is the broker's entities" "$(converged 1)" equal
sleep 3                    # M3's only change in the gap's time (and its margin) will be its deletion
check "1 M2 gone, M1's status gone" "$(command grep -c 'Machine:M2\|status' "$work/now.1")" 0
check "1 a deletion's change time is its deletedAt, not the modifiedAt it has (its value's before)" \
  "$(sql "SELECT count(*) FILTER (WHERE \"modifiedAt\" IS NOT NULL) || ' ' || count(*) FILTER (WHERE \"changedAt\" <> \"deletedAt\") FROM concord_changes WHERE \"op\" = 'deleted'")" "2 0"

#
# 2 - a gap, filled; its records after newer ones
#
concordStop
temp 101; temp 102; temp 103
check "2 M3 deleted in the gap" "$(req DELETE /entities/urn:ngsi-ld:Machine:M3)" 204
check "2 M4 created in the gap" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M4","type":"Machine","temperature":{"type":"Property","value":50}}')" 201
concordStart

#
# The change that closes the gap: an update a second until one is in concord_changes (the first notifications after
# the start may still fail - the broker's cool-down); then the fill
#
closing=none
for v in $(seq 200 230); do
  temp $v; sleep 1
  [ "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" = 'temperature' AND \"value\" = '$v'::JSONB")" != 0 ] && { closing=$v; break; }
done
check "2 the gap closed by an update" "$([ $closing != none ] && echo yes)" yes
check "2 the gap filled" "$(sqlUntil 60 "SELECT count(*) FROM concord_gaps WHERE \"filled\"" 1)" 1
check "2 concord_now is the broker's entities" "$(converged 2)" equal
check "2 M1's temperature now: the closing update's" "$(command grep 'Machine:M1|temperature' "$work/now.2" | cut -d'|' -f4)" "$closing"

docker exec $kc /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $topic --from-beginning \
  --timeout-ms 5000 2>/dev/null | command grep '^{' > "$work/messages"
check "2 on the topic, filled records of M1's temperature after a newer one: arrival is not change order" "$(python3 -I -c '
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1])]
t = [r for r in recs if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temperature"]
print(sorted({r["value"] for i, r in enumerate(t) if any(p["modifiedAt"] > r["modifiedAt"] for p in t[:i])}))' "$work/messages")" "[101, 102, 103]"

check "2 each change of M1's temperature once (20, 21, 101-103, the updates from 200 to $closing)" \
  "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" = 'temperature' AND \"entityId\" = 'urn:ngsi-ld:Machine:M1'")" "$((5 + closing - 199))"
check "2 the changes of the hour: each change once, the late ones too" \
  "$(sql "SELECT sum(\"changes\") FROM concord_changes_hourly")" "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" IS NOT NULL")"

#
# 3 - a record twice on the topic
#
changes=$(sql "SELECT count(*) FROM concord_changes")
key=$(head -1 "$work/messages" | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["key"])')
copies=$(sql "SELECT count(*) FROM concord_records WHERE \"key\" = '$key'")      # after the gap, already 2: see doc/records.md
head -1 "$work/messages" | docker exec -i $kc /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $topic 2>/dev/null
check "3 the record once more in concord_records" "$(sqlUntil 30 "SELECT count(*) FROM concord_records WHERE \"key\" = '$key'" $((copies + 1)))" $((copies + 1))
check "3 once in concord_changes" "$(sql "SELECT count(*) FROM concord_changes")" "$changes"
check "3 concord_now is the broker's entities" "$(converged 3)" equal

#
# 4 - an aggregate over the values now
#
check "4 concord_numbers_now: the temperatures' count and average, as the broker's" "$(python3 -I -c '
import sys
v = [float(l.split("|")[3]) for l in open(sys.argv[1]) if "|temperature|" in l]
n, avg = sys.argv[2].split()
print(int(n) == len(v) and abs(float(avg) - sum(v) / len(v)) < 1e-9, len(v))' "$work/broker.3" \
  "$(sql "SELECT \"instances\" || ' ' || \"avg\" FROM concord_numbers_now WHERE \"attr\" = 'temperature'")")" "True 2"

echo
[ $failures = 0 ] && echo "e2e-ivm: all passed (files in $work)" || { echo "e2e-ivm: $failures FAILED (files in $work)"; exit 1; }
