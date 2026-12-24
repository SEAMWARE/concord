#!/bin/bash
#
# FILE            e2e-keys.sh - a record's key tells sources apart
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Two concord instances on one broker, as --source a and --source b: the same notifications, the same times. Their
# records must have different keys - a reader that removes duplicates by key would otherwise drop one source's
# history. (Two brokers holding the same data with the same system times - copied with them - are the real case.)
#
#   1  the same number of records from each source
#   2  no key in both
#
#   test/e2e-keys.sh <workDir>
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-1036}
url=http://localhost:$brokerPort/ngsi-ld/v1
failures=0

\rm -rf "$work"; mkdir -p "$work/logA" "$work/logB"
brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"      # out of reach of a "killall coraine"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
keys()   { command grep -o '"key":"[0-9a-f]*"' "$1" | sort -u; }

"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine.out" 2>&1 &
brokerPid=$!
for i in $(seq 1 50); do curl -s -o /dev/null "$url/types" && break; sleep 0.1; done

pids=""
for s in a b; do
  port=$([ $s = a ] && echo 8668 || echo 8669)
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $port --notifyUrl http://localhost:$port --source $s \
                 --journalDir "$work/journal-$s" --sinks jsonl --pluginDir "$here/sinks" --jsonlFile "$work/records-$s.jsonl" \
                 --logDir "$work/log${s^^}" > "$work/concord-$s.out" 2>&1 &
  pids="$pids $!"
  for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$port/health && break; sleep 0.1; done
done
sleep 0.5

curl -s -o /dev/null "$url/entities" -H 'Content-Type: application/json' \
     -d '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temperature":{"type":"Property","value":20},"status":{"type":"Property","value":"on"}}'
curl -s -o /dev/null -X PATCH "$url/entities/urn:ngsi-ld:Machine:M1/attrs" -H 'Content-Type: application/json' \
     -d '{"temperature":{"type":"Property","value":21}}'
curl -s -o /dev/null -X DELETE "$url/entities/urn:ngsi-ld:Machine:M1"
sleep 2

check "1 the same records from a and b" "$(wc -l < "$work/records-a.jsonl" | tr -d ' ') $(wc -l < "$work/records-b.jsonl" | tr -d ' ')" "4 4"
check "2 no key in both"                "$(comm -12 <(keys "$work/records-a.jsonl") <(keys "$work/records-b.jsonl") | wc -l | tr -d ' ')" 0

kill $pids; wait $pids 2>/dev/null
kill $brokerPid; wait $brokerPid 2>/dev/null

[ $failures = 0 ] && echo "e2e-keys: all OK" || echo "e2e-keys: $failures FAILED"
exit $failures
