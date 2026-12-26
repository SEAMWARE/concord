#
# FILE            guaranteesHelpers.sh - the helpers of the guarantees tests (guarantees_sink, _journal, _broker)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Sourced by a test's --RUN-- with d set: the concord's directory (/tmp/concordTest/<name>).
#
records=$d/records.jsonl
E=urn:ngsi-ld:Machine:M1
count()   { [ -f $records ] && wc -l < $records || echo 0; }
keys()    { [ -f $records ] && command grep -o '"key":"[0-9a-f]*"' $records | sort -u | wc -l || echo 0; }
lastOps() { tail -n "$1" $records | python3 -I -c 'import sys, json; print(" ".join(r["op"] + ":" + r.get("attr", "-") for r in map(json.loads, sys.stdin)))'; }
logged()  { command grep -q -- "$1" $d/concord.log && echo yes || echo no; }
logWait() { local i; for i in $(seq 1 ${2:-300}); do [ "$(logged "$1")" = yes ] && return; sleep 0.1; done; }   # logWait <text> [tenths]
temp()    { req PATCH /entities/$E/attrs '{"temperature":{"type":"Property","value":'$1'}}' > /dev/null; }
untilThrough()   # untilThrough <first value> - a temperature update every 2 s until one is written (at most 45 s); its value
{                # (a broker that saw a notification fail may drop the next ones for a while: its cooldown)
  local v=$1 end=$((SECONDS + 45))
  while [ $SECONDS -lt $end ]; do
    temp $v
    sleep 2
    command grep -q "\"value\":$v[,}]" $records && { echo $v; return; }
    v=$((v + 1))
  done
  echo none
}
