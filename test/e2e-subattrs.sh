#!/bin/bash
#
# FILE            e2e-subattrs.sh - a name given twice in a sub-attribute: the first one kept
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# JSON lets an object name a member twice. coraine wrote a second createdAt/modifiedAt pair into kept sub-attributes
# (fixed in corNgsild#206), and the history it recorded before the fix keeps both: the first is the original time.
# The notifications are posted to concord directly (as a broker would), no broker needed:
#
#   1  NGSI-LD: a sub-attribute with createdAt and modifiedAt twice: subAttrs has each once, the first
#   2  NGSI-LD: a sub-attribute given twice, and a name twice one level further down: the first of each
#   3  NGSIv2: a metadata given twice: the first
#
#   test/e2e-subattrs.sh <workDir>
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
port=${CONCORD_PORT_E2E:-8668}
failures=0

\rm -rf "$work"; mkdir -p "$work/log"
records=$work/records.jsonl

ok()       { echo "OK      $1"; }
failed()   { echo "FAILED  $1"; failures=$((failures + 1)); }
check()    { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
subAttrs()  # the last record's subAttrs as written: a name given twice stays twice (json.loads would keep the last)
{
  tail -n 1 "$records" | python3 -c '
import sys, json
class Pairs(list): pass
def dump(n):
  if isinstance(n, Pairs): return "{" + ",".join(json.dumps(k) + ":" + dump(v) for k, v in n) + "}"
  if isinstance(n, list):  return "[" + ",".join(dump(v) for v in n) + "]"
  return json.dumps(n, separators=(",", ":"))
r = json.loads(sys.stdin.read(), object_pairs_hook=Pairs)
print(dump(dict(r)["subAttrs"]))'
}

"$here/test/concordRun" --brokerUrl http://localhost:1 --port $port --journalDir "$work/journal" --sinks jsonl \
                --pluginDir "$here/sinks" --jsonlFile "$records" --logDir "$work/log" > "$work/concord.out" 2>&1 &
pid=$!
for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$port/health && break; sleep 0.1; done

notify()    # notify <path> <entity>
{
  curl -s -o /dev/null -X POST "http://localhost:$port$1" -H 'Content-Type: application/json' \
       -d "{\"id\":\"urn:x:n\",\"type\":\"Notification\",\"subscriptionId\":\"urn:x:s\",\"notifiedAt\":\"2026-12-23T10:00:00Z\",\"data\":[$2]}"
  sleep 0.5
}

t0=2026-12-23T09:00:00.000Z
t1=2026-12-23T10:00:00.000Z

notify /notify/broker "{\"id\":\"urn:ngsi-ld:Sensor:S1\",\"type\":\"Sensor\",\"temperature\":{\"type\":\"Property\",\"value\":21,\"modifiedAt\":\"$t1\",
  \"accuracy\":{\"type\":\"Property\",\"value\":0.1,\"createdAt\":\"$t0\",\"modifiedAt\":\"$t0\",\"createdAt\":\"$t1\",\"modifiedAt\":\"$t1\"}}}"
check "1 each time once, the first" "$(subAttrs)" "{\"accuracy\":{\"type\":\"Property\",\"value\":0.1,\"createdAt\":\"$t0\",\"modifiedAt\":\"$t0\"}}"

notify /notify/broker "{\"id\":\"urn:ngsi-ld:Sensor:S1\",\"type\":\"Sensor\",\"temperature\":{\"type\":\"Property\",\"value\":22,\"modifiedAt\":\"2026-12-23T10:00:01.000Z\",
  \"accuracy\":{\"type\":\"Property\",\"value\":0.2,\"source\":{\"type\":\"Property\",\"value\":\"a\",\"value\":\"b\"}},
  \"accuracy\":{\"type\":\"Property\",\"value\":0.3}}}"
check "2 the first of each, nested too" "$(subAttrs)" '{"accuracy":{"type":"Property","value":0.2,"source":{"type":"Property","value":"a"}}}'

notify /notify/broker/v2 '{"id":"S2","type":"Sensor","temperature":{"type":"Number","value":23,"metadata":{"unit":{"type":"Text","value":"CEL"},"unit":{"type":"Text","value":"FAR"}}}}'
check "3 NGSIv2: the first metadata" "$(subAttrs)" '{"unit":{"type":"Text","value":"CEL"}}'

kill -TERM $pid; wait $pid 2>/dev/null

[ $failures = 0 ] && echo "e2e-subattrs: all OK" || echo "e2e-subattrs: $failures FAILED"
exit $failures
