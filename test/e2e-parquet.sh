#!/bin/bash
#
# FILE            e2e-parquet.sh - the parquet sink, beside the jsonl sink
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Both sinks on the same journal; the Parquet files read back with the duckdb CLI.
#
#   1  a create and an update: the same records in both sinks (by key); each value in its typed column; a
#      Relationship's several targets under "object" (jsonl), in valueJson (parquet); the entity's Scope and expiresAt, an instance's expiresAt, in their columns
#   2  the parquet sink down (--parquetFailWhile) for three updates while jsonl goes on; back: the rows of both
#      sinks the same, none twice (a retried batch rewrites its file, named after its first record)
#   3  the times: TIMESTAMP WITH TIME ZONE, the instant of the jsonl record's ISO string
#
#   test/e2e-parquet.sh <workDir>
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-2036}
concordPort=${CONCORD_PORT_E2E:-18668}
url=http://localhost:$brokerPort/ngsi-ld/v1
records=$work/records.jsonl
pdir=$work/parquet
failFile=$work/parquet-down
failures=0

\rm -rf "$work"; mkdir -p "$work/log"

#
# The broker runs from a copy named coraine-e2e: a "killall coraine" (a coraine rebuild) does not reach it
#
brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
req()    { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$url$2" -H 'Content-Type: application/json' ${3:+--data-binary "$3"}; }
q()      { duckdb -no-agent -noheader -csv -c "SET TimeZone='UTC'; $1" 2>&1; }
pq="read_parquet('$pdir/*/*.parquet', hive_partitioning = true)"
jsonlKeys()   { command grep -o '"key":"[0-9a-f]*"' "$records" | cut -d'"' -f4 | sort; }
parquetKeys() { q "SELECT key FROM $pq ORDER BY key" | sort; }

#
# written <n> - until jsonl has <n> records and parquet the same keys, up to 120 s: a sink's write takes its time
# (DuckDB's first one, under valgrind, seconds) - the checks after it say what is missing
#
written() {
  for i in $(seq 1 1200); do
    [ "$(wc -l < "$records" 2>/dev/null | tr -d ' ')" = "$1" ] && [ "$(parquetKeys | tr '\n' ' ')" = "$(jsonlKeys | tr '\n' ' ')" ] && return
    sleep 0.1
  done
}

"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine.out" 2>&1 &
brokerPid=$!
"$here/test/httpWait" "$url/types" || echo "FAILED  the broker at $url not answering"

"$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl http://localhost:$concordPort \
               --journalDir "$work/journal" --sinks jsonl,parquet --pluginDir "$here/sinks" --jsonlFile "$records" \
               --parquetDir "$pdir" --parquetFailWhile "$failFile" --logDir "$work/log" > "$work/concord.out" 2>&1 &
concordPid=$!
"$here/test/concordWait" $concordPort "$work/log" || echo "FAILED  concord on port $concordPort not ready"
sleep 0.5

E=urn:ngsi-ld:Machine:M1
temp() { req PATCH /entities/$E/attrs "{\"temperature\":{\"type\":\"Property\",\"value\":$1}}" > /dev/null; }

req POST /entities "{\"id\":\"$E\",\"type\":\"Machine\",\"scope\":[\"/a\",\"/b\"],\"expiresAt\":\"2099-01-01T00:00:00Z\",\"temperature\":{\"type\":\"Property\",\"value\":20,\"unitCode\":\"CEL\"},\"speed\":{\"type\":\"Property\",\"value\":1.5,\"expiresAt\":\"2098-01-01T00:00:00Z\"},\"on\":{\"type\":\"Property\",\"value\":true},\"status\":{\"type\":\"Property\",\"value\":\"running\"},\"location\":{\"type\":\"GeoProperty\",\"value\":{\"type\":\"Point\",\"coordinates\":[2.1,41.4]}},\"line\":{\"type\":\"Relationship\",\"object\":\"urn:ngsi-ld:Line:L1\"},\"feeds\":{\"type\":\"Relationship\",\"object\":[\"urn:ngsi-ld:Machine:M2\",\"urn:ngsi-ld:Machine:M3\"]}}" > /dev/null
temp 21
written 8

check "1 seven + one records in jsonl" "$(wc -l < "$records" | tr -d ' ')" 8
check "1 the same keys in parquet"     "$(parquetKeys | tr '\n' ' ')" "$(jsonlKeys | tr '\n' ' ')"
check "1 integer"   "$(q "SELECT valueInteger, unitCode FROM $pq WHERE attr = 'temperature' ORDER BY modifiedAt")" "$(printf '20,CEL\n21,NULL')"      # the PATCH replaces the attribute: no unitCode
check "1 number"    "$(q "SELECT valueNumber FROM $pq WHERE attr = 'speed'")" 1.5
check "1 bool"      "$(q "SELECT valueBool FROM $pq WHERE attr = 'on'")" true
check "1 text"      "$(q "SELECT valueText FROM $pq WHERE attr = 'status'")" running
check "1 object"    "$(q "SELECT object, attrType FROM $pq WHERE attr = 'line'")" "urn:ngsi-ld:Line:L1,Relationship"
check "1 several targets: jsonl object" "$(command grep '"attr":"feeds"' "$records" | python3 -c 'import sys, json; print(json.load(sys.stdin).get("object"))')" "['urn:ngsi-ld:Machine:M2', 'urn:ngsi-ld:Machine:M3']"
check "1 several targets: parquet"     "$(q "SELECT object IS NULL AND valueJson = '[\"urn:ngsi-ld:Machine:M2\",\"urn:ngsi-ld:Machine:M3\"]' FROM $pq WHERE attr = 'feeds'")" true
check "1 geometry"  "$(q "SELECT json_extract(geometry, '\$.coordinates[0]')::DOUBLE FROM $pq WHERE attr = 'location'")" 2.1
check "1 expiresAt, the entity's and the instance's" "$(q "SELECT strftime(entityExpiresAt, '%Y'), strftime(expiresAt, '%Y') FROM $pq WHERE attr = 'speed'")" "2099,2098"
check "1 the Scope"   "$(q "SELECT DISTINCT scope FROM $pq")" '"/a,/b"'      # CSV: quoted for its comma
check "1 the day partition" "$(q "SELECT DISTINCT date FROM $pq")" "$(date -u +%Y-%m-%d)"

touch "$failFile"
temp 22; sleep 0.3; temp 23; sleep 0.3; temp 24
sleep 4                                       # the failed batch retried at 1 s, 2 s
\rm -f "$failFile"
written 11
check "2 jsonl went on: eleven records" "$(wc -l < "$records" | tr -d ' ')" 11
check "2 parquet back: the same keys"  "$(parquetKeys | tr '\n' ' ')" "$(jsonlKeys | tr '\n' ' ')"
check "2 none twice"                   "$(q "SELECT count(*) - count(DISTINCT key) FROM $pq")" 0
check "2 the failures were logged"     "$(command grep -q 'parquetFailWhile' "$work/log/concord.log" && echo yes || echo no)" yes

iso=$(tail -1 "$records" | python3 -c 'import sys, json; print(json.load(sys.stdin)["modifiedAt"])')
key=$(tail -1 "$records" | python3 -c 'import sys, json; print(json.load(sys.stdin)["key"])')
check "3 a timestamp with time zone"   "$(q "SELECT typeof(modifiedAt) FROM $pq LIMIT 1")" "TIMESTAMP WITH TIME ZONE"
check "3 the same instant as jsonl"    "$(q "SELECT strftime(modifiedAt, '%Y-%m-%dT%H:%M:%S.%fZ') FROM $pq WHERE key = '$key'")" "$iso"

kill $concordPid; wait $concordPid 2>/dev/null
kill $brokerPid; wait $brokerPid 2>/dev/null

[ $failures = 0 ] && echo "e2e-parquet: all OK" || echo "e2e-parquet: $failures FAILED"
exit $failures
