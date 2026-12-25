#!/bin/bash
#
# FILE            e2e-fill.sh - a gap filled from the broker's history (its temporal API)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Against a throwaway coraine that keeps the history (--database corDB --troe corDB), into the jsonl sink:
#
#   1  concord stopped; meanwhile three updates, an attribute deleted, an entity deleted (its only change in the gap's
#      time - the history query must give it for its deletion alone), an entity created; concord started: the gap
#      record, then the changes of the gap - each update, the deletion, the new entity - then one gapFilled record with
#      the gap's gapFrom and receivedAt; the change that closed the gap written once (a fill brings it again: the
#      same key, no record). In the same gap an attribute with a sub-attribute, then updated through NGSI-LD and
#      NGSIv2: filled with its sub-attribute, createdAt and modifiedAt once in it (coraine before corNgsild#206 wrote
#      a second pair at a v2 update, and its history keeps both: concord keeps the first). The deleted attribute's
#      record with the createdAt and modifiedAt of its value before, as the notification has them; an entity with a
#      Scope of two created in the gap: its records with the Scope, comma-separated, and none a "scope" attribute
#   2  more than one page: 25 entities created and one of them updated 150 times while concord is stopped (the fill's
#      pages hold 20 entities, 100 instances an attribute): every change filled
#   3  concord stopped in the middle of a fill (--testFillDelay): the gap is kept in "fills" in the journal directory;
#      started again, it is filled ("left by the last run" in the log). That start's own gap stays open - no change
#      comes - and closes in 4, as one gap with the stop before 4
#   4  --noGapFill: a gap, and no fill
#   5  a broker without history (--troe none: the temporal API answers 422): the gap is not filled, and the log says so
#
#   test/e2e-fill.sh <workDir>      (default: a new directory under /tmp)
#
# Ports: BROKER_PORT (2036), CONCORD_PORT_E2E (18668).
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-2036}
concordPort=${CONCORD_PORT_E2E:-18668}
url=http://localhost:$brokerPort/ngsi-ld/v1
records=$work/records.jsonl
failures=0
concordPid=
brokerPid=
brokerDb=/tmp/concord-e2e-fill-db.$brokerPort     # corDB's directory: /tmp, which the broker's container has too (CI)

\rm -rf "$work/journal" "$records" "$work"/concord*.out "$work"/log* "$brokerDb"
mkdir -p "$work"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }

count()  { [ -f "$records" ] && wc -l < "$records" | tr -d ' ' || echo 0; }
ops()    { [ -f "$records" ] || { echo 0; return; }; command grep -c "\"op\":\"$1\"" "$records"; }     # grep -c prints 0 for none
logged() { cat "$work"/log*/concord.log 2>/dev/null | command grep -q -- "$1" && echo yes || echo no; }

req()    { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$url$2" -H 'Content-Type: application/json' ${3:+--data-binary "$3"}; }
temp()   { req PATCH /entities/urn:ngsi-ld:Machine:M1/attrs "{\"temp\":{\"type\":\"Property\",\"value\":$1}}" > /dev/null; }

#
# py <script> - a python3 check over the records, one JSON object a line in `R`
#
py()     { python3 -I -c "import json, sys; R = [json.loads(l) for l in open(sys.argv[1])]
$1" "$records"; }

#
# untilThrough <first value> - a temperature update every 2 s until one is written (at most 45 s); echoes its value
#
untilThrough()
{
  local v=$1 end=$((SECONDS + 45))
  while [ $SECONDS -lt $end ]; do
    temp $v
    sleep 2
    command grep -q "\"value\":$v[,}]" "$records" && { echo $v; return; }
    v=$((v + 1))
  done
  echo none
}

waitFor()   # waitFor <op> <n> <seconds>: until the records hold n records of op
{
  local end=$((SECONDS + $3))
  while [ $SECONDS -lt $end ]; do [ "$(ops $1)" -ge "$2" ] && return; sleep 0.2; done
}

brokerStart()
{
  "$brokerBin" -p $brokerPort "$@" > "$work/coraine.out" 2>&1 &
  brokerPid=$!
  "$here/test/httpWait" "$url/types" || echo "FAILED  the broker at $url not answering"
}

brokerStop()
{
  kill $brokerPid 2>/dev/null; wait $brokerPid 2>/dev/null
  brokerPid=
}

n=0
concordStart()
{
  n=$((n + 1)); mkdir -p "$work/log$n"
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl http://localhost:$concordPort \
                 --journalDir "$work/journal" --sinks jsonl --pluginDir "$here/sinks" --jsonlFile "$records" \
                 --logDir "$work/log$n" --checkInterval 2 "$@" > "$work/concord$n.out" 2>&1 &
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
  [ -n "$brokerPid" ] && brokerStop
  \rm -rf "$brokerDb"
}
trap cleanup EXIT

#
# The broker runs from a copy named coraine-e2e: a "killall coraine" does not reach it (CI: the image's wrapper)
#
brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"
brokerStart --database corDB --troe corDB --dbDir "$brokerDb" --apiPlugins ngsiv2
v2=yes        # a coraine without its ngsiv2 API plugin (release image up to 0.11.1): case 1's NGSIv2 update not made
command grep -q "API plugin 'ngsiv2'.*not found" "$work/coraine.out" && { v2=no; brokerStop; brokerStart --database corDB --troe corDB --dbDir "$brokerDb"; }

concordStart
check "a create" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temp":{"type":"Property","value":1},"name":{"type":"Property","value":"a"}}')" "201"
check "another" "$(req POST /entities '{"id":"urn:ngsi-ld:Machine:M0","type":"Machine","temp":{"type":"Property","value":0}}')" "201"
sleep 3                    # M0's only change in the gap's time (and its margin) is its deletion
check "their three records" "$(count)" "3"

#
# 1 - a gap filled
#
concordStop
temp 101; temp 102; temp 103
req DELETE /entities/urn:ngsi-ld:Machine:M1/attrs/name > /dev/null
req DELETE /entities/urn:ngsi-ld:Machine:M0 > /dev/null
req POST /entities '{"id":"urn:ngsi-ld:Machine:M2","type":"Machine","temp":{"type":"Property","value":7}}' > /dev/null
req POST /entities '{"id":"urn:ngsi-ld:Machine:M3","type":"Machine","scope":["/a","/b"],"temp":{"type":"Property","value":8}}' > /dev/null
req PATCH /entities/urn:ngsi-ld:Machine:M1/attrs '{"speed":{"type":"Property","value":5,"accuracy":{"type":"Property","value":0.5}}}' > /dev/null
req PATCH /entities/urn:ngsi-ld:Machine:M1/attrs/speed '{"type":"Property","value":6}' > /dev/null
[ $v2 = yes ] && check "1: the NGSIv2 update" "$(curl -s -o /dev/null -w '%{http_code}' -X PATCH "http://localhost:$brokerPort/v2/entities/urn:ngsi-ld:Machine:M1/attrs" \
                                   -H 'Content-Type: application/json' --data-binary '{"speed":{"type":"Number","value":7}}')" "204"
concordStart
through=$(untilThrough 200)
check "1: a change after the restart came through" "$([ "$through" != none ] && echo yes)" "yes"
waitFor gapFilled 1 20
check "1: one gap, one gapFilled" "$(ops gap) $(ops gapFilled)" "1 1"
check "1: the gap's changes, each once" "$(py '
v = [r["value"] for r in R if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temp" and r["op"] == "updated"]
print(" ".join(str(v.count(x)) for x in (101, 102, 103)))')" "1 1 1"
check "1: the attribute deleted in the gap" "$(py 'print(sum(1 for r in R if r["op"] == "deleted" and r.get("attr") == "name"))')" "1"
check "1: its record with the times of its value before" "$(py '
c = [r for r in R if r.get("attr") == "name" and r["op"] == "updated"][0]; d = [r for r in R if r.get("attr") == "name" and r["op"] == "deleted"][0]
print(d.get("createdAt") == c["createdAt"], d.get("modifiedAt") == c["modifiedAt"], d["deletedAt"] > c["modifiedAt"])')" "True True True"
check "1: the Scope of two, on each record of its entity" "$(py '
print(sorted({str(r.get("scope")) for r in R if r.get("entityId") == "urn:ngsi-ld:Machine:M3"}))')" "['/a,/b']"
check "1: no record is a scope attribute" "$(py 'print(sum(1 for r in R if r.get("attr") == "scope"))')" "0"
check "1: an entity deleted in the gap, no other change of it there: its deletion" "$(py '
print(sum(1 for r in R if r["op"] == "deleted" and r.get("entityId") == "urn:ngsi-ld:Machine:M0" and "attr" not in r))')" "1"
check "1: the entity created in the gap" "$(py 'print(sum(1 for r in R if r.get("entityId") == "urn:ngsi-ld:Machine:M2" and r.get("value") == 7))')" "1"
check "1: gapFilled names the gap (gapFrom, receivedAt)" "$(py '
g = [r for r in R if r["op"] == "gap"][0]; f = [r for r in R if r["op"] == "gapFilled"][0]
print(g["gapFrom"] == f["gapFrom"] and g["receivedAt"] == f["receivedAt"])')" "True"
check "1: gapFilled after the gap's changes, which come after the gap" "$(py '
ix = {k: [i for i, r in enumerate(R) if p(r)] for k, p in (("gap", lambda r: r["op"] == "gap"), ("filled", lambda r: r["op"] == "gapFilled"),
      ("changes", lambda r: r.get("value") in (101, 102, 103) or r["op"] == "deleted"))}
print(ix["gap"][0] < min(ix["changes"]) and max(ix["changes"]) < ix["filled"][0])')" "True"
check "1: gapFilled counts the instances the broker gave" "$(py 'print([r for r in R if r["op"] == "gapFilled"][0]["value"] >= 5)')" "True"
check "1: the change that closed the gap: once" "$(command grep -c "\"value\":$through[,}]" "$records")" "1"
check "1: the sub-attribute filled, each update" "$(py '
print(" ".join(sorted({str(r["value"]) + ":" + str(r["subAttrs"]["accuracy"]["value"]) for r in R if r.get("attr") == "speed"})))')" \
      "5:0.5 6:0.5$([ $v2 = yes ] && echo ' 7:0.5')"
check "1: its createdAt and modifiedAt once each" "$(command grep '"attr":"speed"' "$records" | python3 -I -c '
import sys, json
def names(pairs):
  k = [n for n, v in pairs]
  if len(k) != len(set(k)): print("twice:", k); sys.exit()
  return dict(pairs)
for l in sys.stdin: json.loads(l, object_pairs_hook=names)
print("once")')" "once"
check "1: a key twice is the same record twice" "$(py '
seen = {}
for r in R:
  k = r["key"]; c = {x: y for x, y in r.items() if x != "receivedAt"}
  if k in seen and seen[k] != c: print("differs:", k); break
  seen[k] = c
else: print("none differ")')" "none differ"
check "1: the log says it" "$(logged "filled from the broker's history")" "yes"

#
# 2 - more than one page: entities (20 a page) and instances (100 an attribute a page)
#
concordStop
for i in $(seq 1 25); do req POST /entities "{\"id\":\"urn:ngsi-ld:Pump:P$i\",\"type\":\"Pump\",\"flow\":{\"type\":\"Property\",\"value\":0}}" > /dev/null; done
for v in $(seq 1 150); do req PATCH /entities/urn:ngsi-ld:Pump:P1/attrs "{\"flow\":{\"type\":\"Property\",\"value\":$v}}" > /dev/null; done
concordStart
through=$(untilThrough 300)
waitFor gapFilled 2 30
check "2: filled" "$(ops gapFilled)" "2"
check "2: all 25 entities" "$(py 'print(len({r["entityId"] for r in R if r.get("entityType") == "Pump"}))')" "25"
check "2: all 150 changes of one attribute" "$(py '
print(len({r["value"] for r in R if r.get("entityId") == "urn:ngsi-ld:Pump:P1" and isinstance(r.get("value"), int) and r["value"] > 0}))')" "150"

#
# 3 - stopped in the middle of a fill: filled at the next start
#
concordStop
temp 401
concordStart --testFillDelay 15000
through=$(untilThrough 500)
waitFor gap 3 10
check "3: the gap's record" "$(ops gap)" "3"
check "3: the gap kept to fill" "$(wc -l < "$work/journal/fills" | tr -d ' ')" "1"
concordStop
check "3: not filled before the stop" "$(ops gapFilled)" "2"
check "3: still kept" "$(wc -l < "$work/journal/fills" | tr -d ' ')" "1"
concordStart
waitFor gapFilled 3 30
check "3: filled at the start" "$(py '
g = [r for r in R if r["op"] == "gap"][2]
print(sum(1 for r in R if r["op"] == "gapFilled" and r["gapFrom"] == g["gapFrom"] and r["receivedAt"] == g["receivedAt"]))')" "1"
check "3: its change" "$(command grep -c '"value":401[,}]' "$records")" "1"
check "3: the log says so" "$(logged "left by the last run")" "yes"
sleep 1
check "3: nothing left to fill" "$(wc -c < "$work/journal/fills" | tr -d ' ')" "0"

#
# 4 - --noGapFill
#
concordStop
temp 601
gaps=$(ops gap); filled=$(ops gapFilled)
concordStart --noGapFill
through=$(untilThrough 700)
sleep 4
check "4: a gap, no fill" "$(ops gap) $(ops gapFilled)" "$((gaps + 1)) $filled"
check "4: the gap's change not filled" "$(command grep -c '"value":601[,}]' "$records")" "0"
concordStop

#
# 5 - a broker without history
#
brokerStop
brokerStart --database ramDB --troe none
req POST /entities '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temp":{"type":"Property","value":1}}' > /dev/null
gaps=$(ops gap); filled=$(ops gapFilled)
concordStart
through=$(untilThrough 800)
sleep 4
check "5: a gap, no fill" "$(ops gap) $(ops gapFilled)" "$((gaps + 1)) $filled"
check "5: the log says why" "$(logged "the broker answered 422")" "yes"

echo
if [ $failures -eq 0 ]; then echo "e2e-fill: all passed (files in $work)"; exit 0; fi
echo "e2e-fill: $failures failed (files in $work)"; exit 1
