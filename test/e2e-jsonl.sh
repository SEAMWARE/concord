#!/bin/bash
#
# FILE            e2e-jsonl.sh - concord against a throwaway coraine, into the jsonl sink
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Starts coraine (ramDB, nothing kept) and concord, makes changes, and prints the records concord wrote. Stops both.
#
#   test/e2e-jsonl.sh <workDir>      (default: a new directory under /tmp)
#
# Ports: BROKER_PORT (1036) and CONCORD_PORT_E2E (8668).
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
url=http://localhost:$brokerPort/ngsi-ld/v1

\rm -rf "$work/journal" "$work/records.jsonl"
mkdir -p "$work"

mkdir -p "$work"; brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"
"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine.out" 2>&1 &
brokerPid=$!

for i in $(seq 1 50); do curl -s -o /dev/null "$url/types" && break; sleep 0.1; done

"$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl http://localhost:$concordPort \
               --journalDir "$work/journal" --sinks jsonl --pluginDir "$here/sinks" --jsonlFile "$work/records.jsonl" \
               --logDir "$work" --checkInterval 2 > "$work/concord.out" 2>&1 &
concordPid=$!

for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$concordPort/health && break; sleep 0.1; done
sleep 0.5

post()   { curl -s -o /dev/null -w "$1 %{http_code}\n" -X "$2" "$url$3" -H 'Content-Type: application/json' ${4:+-d "$4"}; }

post "create E1          " POST   /entities '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temperature":{"type":"Property","value":21.5,"unitCode":"CEL","observedAt":"2026-12-21T10:00:00Z","accuracy":{"type":"Property","value":0.1}},"status":{"type":"Property","value":"running"},"location":{"type":"GeoProperty","value":{"type":"Point","coordinates":[-3.7,40.4]}},"line":{"type":"Relationship","object":"urn:ngsi-ld:Line:L1"}}'
sleep 0.3
post "patch temperature  " PATCH  /entities/urn:ngsi-ld:Machine:M1/attrs '{"temperature":{"type":"Property","value":22.0,"observedAt":"2026-12-21T10:01:00Z"}}'
sleep 0.3
post "delete status      " DELETE /entities/urn:ngsi-ld:Machine:M1/attrs/status
sleep 0.3
post "delete E1          " DELETE /entities/urn:ngsi-ld:Machine:M1
sleep 1.5

kill $concordPid;  wait $concordPid 2>/dev/null
kill $brokerPid;  wait $brokerPid 2>/dev/null

echo "--- records ($work/records.jsonl)"
cat "$work/records.jsonl" 2>/dev/null
