#!/bin/bash
#
# FILE            e2e-ivm.sh - concord's Kafka topic into an IVM engine (RisingWave, Materialize): views kept up to date incrementally
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Needs a Kafka on localhost:9092 in the docker container KAFKA_CONTAINER (default concord-kafka), and the engine,
# reaching that Kafka as localhost:9092:
#   risingwave    RISINGWAVE_HOST (default localhost), RISINGWAVE_PORT (4566)
#                   docker run -d --name concord-risingwave --network host risingwavelabs/risingwave:v3.1.2 single_node
#   materialize   MATERIALIZE_HOST (default localhost), MATERIALIZE_PORT (6875)
#                   docker run -d --name concord-materialize --network host materialize/materialized:v26.56.0
#   feldera       FELDERA_URL (default http://localhost:8080)
#                   docker run -d --name concord-feldera --network host images.feldera.com/feldera/pipeline-manager:0.400.0
#   flink         a Flink with the Kafka and JDBC connectors (its jobmanager's container FLINK_CONTAINER, default
#                 concord-flink-jobmanager; REST FLINK_URL, http://localhost:8081) and the PostgreSQL its views go to
#                 (POSTGRES_HOST, localhost; POSTGRES_PORT, 5433; user and password postgres) - doc/testing.md
#
# A coraine that keeps the history (the gap is filled), concord into the kafka sink, and in a database of its own in
# the engine (Feldera: a pipeline of its own) the views of doc/ivm/<engine>.sql - the file as the documentation gives
# it (Feldera's: with this test's topic in its connector; Flink's: with this test's topic and database, and a table
# of the test's own, concord_test_records, the key of each record the job read - Flink keeps no concord_records). The
# test's own queries are plain SQL, a column each, for every engine to answer the same way (Flink's: PostgreSQL's):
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
#   test/e2e-ivm.sh [<workDir> [risingwave|materialize|feldera|flink]]      (default: a new directory under /tmp; risingwave)
#
# Ports: BROKER_PORT (2036), CONCORD_PORT_E2E (18668).
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-2036}
concordPort=${CONCORD_PORT_E2E:-18668}
kc=${KAFKA_CONTAINER:-concord-kafka}
engine=${2:-risingwave}
case $engine in
  risingwave)  dbHost=${RISINGWAVE_HOST:-localhost};  dbPort=${RISINGWAVE_PORT:-4566};  dbUser=root;        adminDb=dev; dropCascade="";         pgOptions="";;
  flink)       dbHost=${POSTGRES_HOST:-localhost};    dbPort=${POSTGRES_PORT:-5433};    dbUser=postgres;    adminDb=postgres; dropCascade=" WITH (FORCE)"; pgOptions="";
               flinkContainer=${FLINK_CONTAINER:-concord-flink-jobmanager}; flinkUrl=${FLINK_URL:-http://localhost:8081}; flinkJob=;;
  materialize) dbHost=${MATERIALIZE_HOST:-localhost}; dbPort=${MATERIALIZE_PORT:-6875}; dbUser=materialize; adminDb=materialize; dropCascade=" CASCADE"; pgOptions="-c welcome_message=off";;
  feldera)     felderaUrl=${FELDERA_URL:-http://localhost:8080}/v0;;
  *)           echo "FAILED  no such engine: $engine"; exit 1;;
esac
topic=concord.ivm.$$
db=concord_ivm_$$
records=concord_records; [ "$engine" = flink ] && records=concord_test_records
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
ivm()    { PGOPTIONS="$pgOptions" PGPASSWORD=postgres psql -h "$dbHost" -p "$dbPort" -U $dbUser -d "$1" -v ON_ERROR_STOP=1 -tA "${@:2}"; }

#
# sql <query> - the rows, a line each, the columns separated by |: as psql -tA gives them (NULL empty, a boolean t or
# f, JSON as text). Feldera: its ad-hoc query, as JSON lines, written that way
#
sql()
{
  if [ "$engine" != feldera ]; then ivm $db -c "$1"; return; fi
  curl -s -G "$felderaUrl/pipelines/$db/query" --data-urlencode "sql=$1" --data-urlencode format=json | python3 -I -c '
import json, sys
def text(v):
    return "" if v is None else ("t" if v else "f") if isinstance(v, bool) else v if isinstance(v, str) else json.dumps(v)
for line in sys.stdin.read().splitlines():
    if not line.strip():
        continue
    row = json.loads(line)
    if "error_code" in row:
        sys.exit("feldera: " + row.get("message", line))
    print("|".join(text(v) for v in row.values()))'
}

#
# feldera <what> - the pipeline's status member: program_status, deployment_status, storage_status
#
feldera() { curl -s "$felderaUrl/pipelines/$db" | python3 -I -c 'import json, sys; print(json.load(sys.stdin).get(sys.argv[1]))' "$1"; }

#
# felderaUntil <seconds> <what> <value> - until the pipeline's status member has the value; the last one
#
felderaUntil()
{
  local end=$((SECONDS + $1)) got=""
  while [ $SECONDS -lt $end ]; do
    got=$(feldera "$2")
    [ "$got" = "$3" ] && break
    case "$got" in *Error*) break;; esac
    sleep 1
  done
  echo "$got"
}

#
# now - concord_now, one line an attribute instance: entity|attr|datasetId|value (a Relationship: its object), sorted;
# the value as JSON with sorted keys (each engine renders a JSONB its own way)
#
now()
{
  sql "SELECT \"entityId\", \"attr\", COALESCE(\"datasetId\", ''), COALESCE(\"value\", \"object\") FROM concord_now" | python3 -I -c '
import json, sys
for line in sys.stdin.read().splitlines():
    f = line.split("|", 3)
    print("|".join(f[:3] + [json.dumps(json.loads(f[3]), sort_keys=True)]))' | sort
}

#
# broker - the broker's entities, as now() gives concord_now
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
  "$here/test/httpWait" "$url/types" || echo "FAILED  the broker at $url not answering"
}

n=0
concordStart()
{
  n=$((n + 1)); mkdir -p "$work/log$n"
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl http://localhost:$concordPort \
                 --journalDir "$work/journal" --sinks kafka --pluginDir "$here/sinks" --kafkaTopic $topic \
                 --kafkaFlushTimeout 5 --logDir "$work/log$n" --checkInterval 2 > "$work/concord$n.out" 2>&1 &
  concordPid=$!
  "$here/test/concordWait" $concordPort "$work/log$n" || echo "FAILED  concord on port $concordPort not ready"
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
  [ -n "${flinkJob:-}" ] && curl -s -X PATCH "$flinkUrl/jobs/$flinkJob?mode=cancel" > /dev/null
  if [ "$engine" = feldera ]; then
    curl -s -X POST "$felderaUrl/pipelines/$db/stop?force=true" > /dev/null; felderaUntil 60 deployment_status Stopped > /dev/null
    curl -s -X POST "$felderaUrl/pipelines/$db/clear" > /dev/null;           felderaUntil 60 storage_status Cleared > /dev/null
    curl -s -X DELETE "$felderaUrl/pipelines/$db" > /dev/null
  else
    ivm $adminDb -c "DROP DATABASE IF EXISTS $db$dropCascade" > /dev/null 2>&1
  fi
  \rm -rf "$brokerDb"
}
trap cleanup EXIT

docker exec $kc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic > /dev/null \
  || { echo "FAILED  no topic $topic"; exit 1; }      # the engine's source needs it (concord's first record would make it)
if [ "$engine" = feldera ]; then
  #
  # The program, the topic its connector names this test's; the pipeline made, compiled, started
  #
  python3 -I -c 'import json, sys; print(json.dumps({"name": sys.argv[2], "program_code": open(sys.argv[1]).read().replace("\"concord.records\"", "\"" + sys.argv[3] + "\"")}))' \
    "$here/doc/ivm/feldera.sql" $db $topic > "$work/feldera.json"
  curl -sf -X PUT "$felderaUrl/pipelines/$db" -H 'Content-Type: application/json' --data-binary @"$work/feldera.json" > "$work/feldera.out" \
    || { echo "FAILED  no feldera at $felderaUrl"; exit 1; }
  [ "$(felderaUntil 600 program_status Success)" = Success ] \
    || { curl -s "$felderaUrl/pipelines/$db" > "$work/feldera.out"; echo "FAILED  doc/ivm/feldera.sql (feldera.out)"; exit 1; }
  curl -s -X POST "$felderaUrl/pipelines/$db/start" > /dev/null
  [ "$(felderaUntil 120 deployment_status Running)" = Running ] || { echo "FAILED  the feldera pipeline not running"; exit 1; }
elif [ "$engine" = flink ]; then
  #
  # The PostgreSQL tables; the program with this test's topic, consumer group and database, and the test's own sink in
  # the same job; submitted, until the job runs
  #
  ivm $adminDb -c "CREATE DATABASE $db" > /dev/null || { echo "FAILED  no PostgreSQL at $dbHost:$dbPort"; exit 1; }
  ivm $db -f "$here/doc/ivm/flink-postgres.sql" > "$work/flink-postgres.out" 2>&1 \
    || { cat "$work/flink-postgres.out"; echo "FAILED  doc/ivm/flink-postgres.sql"; exit 1; }
  ivm $db -c 'CREATE TABLE concord_test_records ("key" TEXT)' > /dev/null
  python3 -I - "$here/doc/ivm/flink.sql" "$work/flink.sql" $topic $db "$dbPort" <<'EOF'
import sys
src, dst, topic, db, port = sys.argv[1:]
s = open(src).read()
for old, new in [("'concord.records'", "'" + topic + "'"), ("'concord-flink'", "'" + db + "'"),
                 ("jdbc:postgresql://localhost:5432/concord?", "jdbc:postgresql://localhost:" + port + "/" + db + "?")]:
    if old not in s:
        sys.exit("flink.sql: no " + old)
    s = s.replace(old, new)
table = ("CREATE TEMPORARY TABLE pg_concord_test_records (`key` STRING) WITH ('connector' = 'jdbc', "
         "'url' = 'jdbc:postgresql://localhost:" + port + "/" + db + "', 'username' = 'postgres', 'password' = 'postgres', "
         "'table-name' = 'concord_test_records');\n\n")
s = s.replace("EXECUTE STATEMENT SET\nBEGIN\n", table + "EXECUTE STATEMENT SET\nBEGIN\n"
              "INSERT INTO pg_concord_test_records SELECT `key` FROM concord_records;\n")
open(dst, "w").write(s)
EOF
  [ -f "$work/flink.sql" ] || { echo "FAILED  doc/ivm/flink.sql: not as the test knows it"; exit 1; }
  docker cp "$work/flink.sql" "$flinkContainer:/tmp/$db.sql" > /dev/null
  docker exec "$flinkContainer" bin/sql-client.sh -f "/tmp/$db.sql" > "$work/flink.out" 2>&1
  flinkJob=$(command grep -o 'Job ID: [0-9a-f]*' "$work/flink.out" | tail -1 | cut -d' ' -f3)
  [ -n "$flinkJob" ] || { echo "FAILED  doc/ivm/flink.sql: no job (flink.out)"; exit 1; }
  end=$((SECONDS + 60))
  until curl -s "$flinkUrl/jobs/$flinkJob" | command grep -q '"state":"RUNNING"' || [ $SECONDS -ge $end ]; do sleep 1; done
  curl -s "$flinkUrl/jobs/$flinkJob" | command grep -q '"state":"RUNNING"' || { echo "FAILED  the flink job not running"; exit 1; }
else
  ivm $adminDb -c "CREATE DATABASE $db" > /dev/null || { echo "FAILED  no $engine at $dbHost:$dbPort"; exit 1; }
  ivm $db -v topic=$topic -v kafka=localhost:9092 -f "$here/doc/ivm/$engine.sql" > "$work/$engine.out" 2>&1 \
    || { cat "$work/$engine.out"; echo "FAILED  doc/ivm/$engine.sql"; exit 1; }
fi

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
  "$(sql "SELECT count(*) FROM concord_changes WHERE \"op\" = 'deleted' AND \"modifiedAt\" IS NOT NULL") $(sql "SELECT count(*) FROM concord_changes WHERE \"op\" = 'deleted' AND \"changedAt\" <> \"deletedAt\"")" "2 0"

#
# 2 - a gap, filled; its records after newer ones
#
concordStop
temp 101; temp 102; temp 103
check "2 M3 deleted in the gap" "$(req DELETE /entities/urn:ngsi-ld:Machine:M3)" 204
check "2 M4 created in the gap" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M4","type":"Machine","temperature":{"type":"Property","value":50}}')" 201
concordStart

#
# The change that closes the gap: an update, then up to 10 s for it (or an earlier one) in concord_changes; none - the
# notification failed (the broker's cool-down after the start) - the next update. No update after the one that closed
# the gap: the fill's records are then the last of M1's temperature on the topic, older than the update. last: the
# last update made - M1's temperature now
#
closed=no
for last in $(seq 200 215); do
  temp $last
  end=$((SECONDS + 10))
  while [ $SECONDS -lt $end ]; do
    sql "SELECT \"value\" FROM concord_changes WHERE \"entityId\" = 'urn:ngsi-ld:Machine:M1' AND \"attr\" = 'temperature'" > "$work/temperatures"
    [ "$(awk '$1 >= 200' "$work/temperatures")" != "" ] && { closed=yes; break; }
    sleep 1
  done
  [ $closed = yes ] && break
done
check "2 the gap closed by an update" $closed yes
check "2 the gap filled" "$(sqlUntil 60 "SELECT count(*) FROM concord_gaps WHERE \"filled\"" 1)" 1
check "2 concord_now is the broker's entities" "$(converged 2)" equal
check "2 M1's temperature now: the last update's" "$(command grep 'Machine:M1|temperature' "$work/now.2" | cut -d'|' -f4)" "$last"

docker exec $kc /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $topic --from-beginning \
  --timeout-ms 5000 2>/dev/null | command grep '^{' > "$work/messages"
check "2 on the topic, filled records of M1's temperature after a newer one: arrival is not change order" "$(python3 -I -c '
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1])]
t = [r for r in recs if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temperature"]
print(sorted({r["value"] for i, r in enumerate(t) if any(p["modifiedAt"] > r["modifiedAt"] for p in t[:i])}))' "$work/messages")" "[101, 102, 103]"
check "2 on the topic, M1's temperature's last record is not its newest change (a view by arrival would be wrong)" "$(python3 -I -c '
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1])]
t = [r for r in recs if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temperature"]
print(t[-1]["value"], max(t, key=lambda r: r["modifiedAt"])["value"])' "$work/messages")" "103 $last"

check "2 each change of M1's temperature once (20, 21, 101-103, the updates from 200 to $last)" \
  "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" = 'temperature' AND \"entityId\" = 'urn:ngsi-ld:Machine:M1'")" "$((5 + last - 199))"
check "2 the changes of the hour: each change once, the late ones too" \
  "$(sql "SELECT sum(\"changes\") FROM concord_changes_hourly")" "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" IS NOT NULL")"

#
# 3 - a record twice on the topic
#
changes=$(sql "SELECT count(*) FROM concord_changes")
key=$(head -1 "$work/messages" | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["key"])')
copies=$(sql "SELECT count(*) FROM $records WHERE \"key\" = '$key'")      # after the gap, already 2: see doc/records.md
head -1 "$work/messages" | docker exec -i $kc /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $topic 2>/dev/null
check "3 the record once more in $records" "$(sqlUntil 30 "SELECT count(*) FROM $records WHERE \"key\" = '$key'" $((copies + 1)))" $((copies + 1))
[ "$engine" = flink ] && sleep 3        # the job's other tables: written by the JDBC sink's flush, each second
check "3 once in concord_changes" "$(sql "SELECT count(*) FROM concord_changes")" "$changes"
check "3 concord_now is the broker's entities" "$(converged 3)" equal

#
# 4 - an aggregate over the values now
#
check "4 concord_numbers_now: the temperatures' count and average, as the broker's" "$(python3 -I -c '
import sys
v = [float(l.split("|")[3]) for l in open(sys.argv[1]) if "|temperature|" in l]
n, avg = sys.argv[2].split("|")
print(int(n) == len(v) and abs(float(avg) - sum(v) / len(v)) < 1e-9, len(v))' "$work/broker.3" \
  "$(sql "SELECT \"instances\", \"avg\" FROM concord_numbers_now WHERE \"attr\" = 'temperature'")")" "True 2"

echo
[ $failures = 0 ] && echo "e2e-ivm ($engine): all passed (files in $work)" || { echo "e2e-ivm ($engine): $failures FAILED (files in $work)"; exit 1; }
