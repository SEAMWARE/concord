#!/bin/bash
#
# FILE            e2e-order.sh - notifications out of order
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# With several broker instances behind a load balancer, a later change can reach concord before an earlier one. The
# notifications are posted to concord directly (as a broker would), no broker needed:
#
#   1  the newer first (temperature at t2, location at t0): a record each
#   2  then the older (temperature at t1, location still t0): the temperature at t1 is a change - written; the
#      location is not
#   3  the newer again: nothing
#   4  a change after them (t3): written
#
#   test/e2e-order.sh <workDir>
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
port=${CONCORD_PORT_E2E:-8668}
failures=0

\rm -rf "$work"; mkdir -p "$work/log"
records=$work/records.jsonl

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
count()  { [ -f "$records" ] && wc -l < "$records" | tr -d ' ' || echo 0; }
last()   { tail -n 1 "$records" | python3 -c 'import sys, json; r = json.load(sys.stdin); print(r["attr"], r["value"], r["modifiedAt"])'; }

"$here/test/concordRun" --brokerUrl http://localhost:1 --port $port --journalDir "$work/journal" --sinks jsonl \
                --pluginDir "$here/sinks" --jsonlFile "$records" --logDir "$work/log" > "$work/concord.out" 2>&1 &
pid=$!
for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$port/health && break; sleep 0.1; done

notify()    # notify <temperature> <its modifiedAt>
{
  curl -s -o /dev/null -X POST http://localhost:$port/notify/broker -H 'Content-Type: application/json' \
       -d "{\"id\":\"urn:x:n\",\"type\":\"Notification\",\"subscriptionId\":\"urn:x:s\",\"notifiedAt\":\"2026-12-22T10:00:00Z\",\"data\":[{\"id\":\"urn:ngsi-ld:Sensor:S1\",\"type\":\"Sensor\",
            \"temperature\":{\"type\":\"Property\",\"value\":$1,\"modifiedAt\":\"$2\"},
            \"location\":{\"type\":\"GeoProperty\",\"value\":{\"type\":\"Point\",\"coordinates\":[2.1,41.4]},\"modifiedAt\":\"2026-12-22T09:00:00.000Z\"}}]}"
  sleep 0.5
}

notify 22 2026-12-22T10:00:02.000Z
check "1 the newer first: a record each"      "$(count)" 2
notify 21 2026-12-22T10:00:01.000Z
check "2 then the older: its change written"  "$(count)" 3
check "2 it is the temperature at t1"         "$(last)" "temperature 21 2026-12-22T10:00:01.000000Z"
notify 22 2026-12-22T10:00:02.000Z
check "3 the newer again: nothing"            "$(count)" 3
notify 23 2026-12-22T10:00:03.000Z
check "4 a change after them: written"        "$(count)" 4
check "4 it is the temperature at t3"         "$(last)" "temperature 23 2026-12-22T10:00:03.000000Z"

kill -TERM $pid; wait $pid 2>/dev/null

[ $failures = 0 ] && echo "e2e-order: all OK" || echo "e2e-order: $failures FAILED"
exit $failures
