#!/bin/bash
#
# FILE            e2e-v2-fill.sh - an NGSIv2 gap filled from coraine's history (the NGSI-LD temporal API), beside an NGSI-LD one
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Two concords on one coraine that keeps the history (--database corDB --troe corDB --apiPlugins ngsiv2), tenant acme,
# each with two selections of the same entities - NGSI-LD's first, then NGSIv2's: "live" runs all along and takes the
# changes from notifications; "fill" is stopped while they are made and fills its gap - the NGSIv2 selection's part
# too, after the NGSI-LD one brought the same instances:
#
#   0  before: an entity in /floor0, both concords take it
#   1  while "fill" is stopped, through NGSIv2: the /floor0 entity updated and an attribute of it deleted (its service
#      path and the deleted attribute's times are from before the gap: the fill's "before" query); an entity in /floor1 created with an attribute of each kind (metadata,
#      geo:point, geo:json, an application's type, Boolean, StructuredValue, DateTime, Relationship, Text, None), its
#      temperature updated twice (the metadata kept), an attribute deleted; an entity in /floor2; an entity in /floor3,
#      moved to /floor4 (its NGSI-LD Scope), updated and deleted; the /floor0 entity deleted; through NGSI-LD, an entity
#      and an attribute instance of another that expire (expiresAt), read after it: coraine removes them at that read,
#      reported as deletions
#   2  "fill" started: one gap, one gapFilled; each change of the gap (NGSIv2's records and NGSI-LD's): a record equal to
#      live's (but key, source and receivedAt - the source is the other concord's), and no record live has not; the
#      change that closed the gap written once (the fill brings it again: the same key, no record); a key twice is the
#      same record twice; NGSI-LD's records with the entity's Scope of the time, and none a "scope" attribute; the
#      expiries a deletion each, once an API; expiresAt - the entity's (entityExpiresAt) and the instance's - on the
#      NGSI-LD records, no attribute and no sub-attribute
#
#   3  a second gap, each attribute changed once in it (the NGSI-LD selection's fill has seen every instance: only a
#      fill of the NGSIv2 selection's own finds them new): filled, equal to live's
#
#   test/e2e-v2-fill.sh <workDir>      (default: a new directory under /tmp)
#
# Ports: BROKER_PORT (1036), CONCORD_PORT_E2E (8668) and the next one. Exit 77: a coraine without the ngsiv2 plugin.
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-1036}
livePort=${CONCORD_PORT_E2E:-8668}
fillPort=$((livePort + 1))
failures=0
brokerPid=
livePid=
fillPid=
brokerDb=/tmp/concord-e2e-v2-fill-db.$brokerPort     # corDB's directory: /tmp, which the broker's container has too (CI)

\rm -rf "$work/live" "$work/fill" "$brokerDb"
mkdir -p "$work"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }

V=http://localhost:$brokerPort/v2
v2()     { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$V$2" -H 'Fiware-Service: acme' -H "Fiware-ServicePath: $3" ${4:+-H 'Content-Type: application/json' --data-binary "$4"}; }
ops()    { [ -f "$work/$1/records.jsonl" ] || { echo 0; return; }; command grep -c "\"op\":\"$2\"" "$work/$1/records.jsonl"; }
count()  { [ -f "$work/$1/records.jsonl" ] && command grep -c '"servicePath"' "$work/$1/records.jsonl" || echo 0; }     # NGSIv2's records
all()    { [ -f "$work/$1/records.jsonl" ] && wc -l < "$work/$1/records.jsonl" | tr -d ' ' || echo 0; }
waitFor() { local end=$((SECONDS + $4)); while [ $SECONDS -lt $end ]; do [ "$(ops $1 $2)" -ge "$3" ] && return; sleep 0.2; done; }

concordStart()   # concordStart live|fill <port>
{
  mkdir -p "$work/$1"
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --selectionFile "$work/selections.json" --tenants acme --source $1 --port $2 --notifyUrl http://localhost:$2 \
                 --journalDir "$work/$1/journal" --sinks jsonl --pluginDir "$here/sinks" --jsonlFile "$work/$1/records.jsonl" \
                 --checkInterval 1 --logDir "$work/$1" >> "$work/$1/concord.out" 2>&1 &
  eval ${1}Pid=$!
  for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$2/health && break; sleep 0.1; done
  sleep 1
}
concordStop() { local pid=$(eval echo \$${1}Pid); kill $pid 2>/dev/null; wait $pid 2>/dev/null; eval ${1}Pid=; }

cleanup()
{
  [ -n "$livePid" ] && concordStop live
  [ -n "$fillPid" ] && concordStop fill
  [ -n "$brokerPid" ] && { kill $brokerPid 2>/dev/null; wait $brokerPid 2>/dev/null; }
  \rm -rf "$brokerDb"
}
trap cleanup EXIT

echo '[{"entities": [{"type": "Room"}]}, {"ngsi": "v2", "entities": [{"idPattern": ".*", "type": "Room"}]}]' > "$work/selections.json"

brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"      # out of reach of a "killall coraine"
"$brokerBin" -p $brokerPort --database corDB --troe corDB --dbDir "$brokerDb" --apiPlugins ngsiv2 > "$work/coraine.out" 2>&1 &
brokerPid=$!
for i in $(seq 1 100); do curl -s -o /dev/null "$V/entities" -H 'Fiware-Service: acme' && break; sleep 0.1; done

if command grep -q "API plugin 'ngsiv2'.*not found" "$work/coraine.out"; then
  echo "        (skipped: this coraine has no ngsiv2 API plugin)"
  exit 77
fi

concordStart live $livePort
concordStart fill $fillPort
E0=urn:ngsi-ld:Room:R0
check "0 E0 created in /floor0" "$(v2 POST /entities /floor0 '{"id":"'$E0'","type":"Room","temperature":{"type":"Number","value":1},"status":{"type":"Text","value":"on"}}')" 201
sleep 1.5
check "0 both have it" "$(count live) $(count fill)" "2 2"
before=$(all live)
sleep 3                    # E0 well before the gap's time and its margin: what the fill knows of it is the "before" query's

#
# 1 - "fill" stopped; the changes
#
concordStop fill
check "1 E0 updated"              "$(v2 PATCH /entities/$E0/attrs /floor0 '{"temperature":{"type":"Number","value":2}}')" 204
check "1 an attribute of E0 deleted" "$(v2 DELETE /entities/$E0/attrs/status /floor0)" 204
E1=urn:ngsi-ld:Room:R1
check "1 E1 created in /floor1" "$(v2 POST /entities /floor1 '{"id":"'$E1'","type":"Room",
  "temperature":{"type":"Number","value":21.5,"metadata":{"accuracy":{"type":"Number","value":0.5},"unitCode":{"type":"Text","value":"CEL"},"observedAt":{"type":"DateTime","value":"2026-12-23T10:00:00.000Z"}}},
  "loc":{"type":"geo:point","value":"40.4, -3.7"},"area":{"type":"geo:json","value":{"type":"Point","coordinates":[1.5,2]}},
  "kind":{"type":"Temperature","value":3},"on":{"type":"Boolean","value":true},"info":{"type":"StructuredValue","value":{"a":1}},
  "list":{"type":"StructuredValue","value":[1,"x"]},"at":{"type":"DateTime","value":"2026-12-23T09:00:00.000Z"},
  "owner":{"type":"Relationship","value":"urn:ngsi-ld:Person:P1"},"name":{"type":"Text","value":"x"},"nothing":{"type":"None","value":null}}')" 201
sleep 0.1
check "1 its temperature updated" "$(v2 PATCH /entities/$E1/attrs /floor1 '{"temperature":{"type":"Number","value":22}}')" 204
sleep 0.1
check "1 and again"               "$(v2 PATCH /entities/$E1/attrs /floor1 '{"temperature":{"type":"Number","value":23}}')" 204
sleep 0.1
check "1 an attribute deleted"    "$(v2 DELETE /entities/$E1/attrs/on /floor1)" 204
check "1 E2 created in /floor2"   "$(v2 POST /entities /floor2 '{"id":"urn:ngsi-ld:Room:R2","type":"Room","name":{"type":"Text","value":"y"}}')" 201
E3=urn:ngsi-ld:Room:R3
check "1 E3 created in /floor3"   "$(v2 POST /entities /floor3 '{"id":"'$E3'","type":"Room","temperature":{"type":"Number","value":1}}')" 201
sleep 0.1
check "1 E3 moved to /floor4 (its Scope)" "$(curl -s -o /dev/null -w '%{http_code}' -X PATCH "http://localhost:$brokerPort/ngsi-ld/v1/entities/$E3" -H 'NGSILD-Tenant: acme' \
                                             -H 'Content-Type: application/json' --data-binary '{"scope":"/floor4"}')" 204
sleep 0.1
check "1 E3 updated in /floor4"   "$(v2 PATCH /entities/$E3/attrs /floor4 '{"temperature":{"type":"Number","value":2}}')" 204
sleep 0.1
check "1 E3 deleted"              "$(v2 DELETE /entities/$E3 /floor4)" 204
check "1 E0 deleted"              "$(v2 DELETE /entities/$E0 /floor0)" 204
LD=http://localhost:$brokerPort/ngsi-ld/v1
ld()     { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$LD$2" -H 'NGSILD-Tenant: acme' ${3:+-H 'Content-Type: application/json' --data-binary "$3"}; }
expires=$(date -u -d '+2 seconds' +%FT%T.%N | cut -c1-23)Z      # not %3N: uutils' date pads it on the right (.015 -> 150)
check "1 E4 created in /floor5, expiring" "$(ld POST /entities '{"id":"urn:ngsi-ld:Room:R4","type":"Room","scope":"/floor5","expiresAt":"'$expires'","temperature":{"type":"Property","value":4}}')" 201
check "1 E5 created in /floor5, an attribute expiring" "$(ld POST /entities '{"id":"urn:ngsi-ld:Room:R5","type":"Room","scope":"/floor5",
  "temperature":{"type":"Property","value":5},"visitor":{"type":"Property","value":"v","expiresAt":"'$expires'"}}')" 201
sleep 2.5
check "1 E4 read after its expiry: gone"           "$(ld GET /entities/urn:ngsi-ld:Room:R4)" 404
check "1 E5 read after the expiry: there"          "$(ld GET /entities/urn:ngsi-ld:Room:R5)" 200
sleep 1.5
gapChanges=$(all live)
check "1 live has them, through NGSIv2: 2 + 11 + 2 + 1 + 1 + 3 + 1 + 2 + 3" "$(($(count live) - 2))" 26
check "1 live's NGSI-LD record of E3 after the move: Scope /floor4" "$(python3 -I -c '
import json, sys
print([r.get("scope") for r in map(json.loads, open(sys.argv[1])) if "servicePath" not in r and r.get("entityId") == sys.argv[2] and r.get("value") == 2])' \
  "$work/live/records.jsonl" $E3)" "['/floor4']"

#
# 2 - "fill" started: its gap filled
#
concordStart fill $fillPort
through=none
for v in $(seq 100 120); do
  v2 PATCH /entities/$E1/attrs /floor1 '{"temperature":{"type":"Number","value":'$v'}}' > /dev/null
  sleep 1.5
  command grep -q "\"value\":$v[,}]" "$work/fill/records.jsonl" 2>/dev/null && { through=$v; break; }
done
check "2 a change after the restart came through" "$([ $through != none ] && echo yes)" yes
waitFor fill gapFilled 1 20
sleep 1
check "2 one gap, one gapFilled" "$(ops fill gap) $(ops fill gapFilled)" "1 1"

compare='
import json, sys
def load(p): return [json.loads(l) for l in open(p)]
live, fill = load(sys.argv[1]), load(sys.argv[2])
def same(r): return {k: v for k, v in r.items() if k not in ("key", "source", "receivedAt")}
fillSet = [same(r) for r in fill]
liveSet = [same(r) for r in live]
'
check "2 each change of the gap: a record equal to the live one" "$(python3 -I -c "$compare
live = [json.loads(l) for l in open(sys.argv[1])][$before:$gapChanges]
missing = [r for r in live if same(r) not in fillSet]
for r in missing: print('missing:', json.dumps(same(r)))
if not missing: print('all there')" "$work/live/records.jsonl" "$work/fill/records.jsonl")" "all there"
check "2 both APIs' records among them, the deletions too" "$(python3 -I -c "$compare
live = [json.loads(l) for l in open(sys.argv[1])][$before:$gapChanges]
print(sorted({('v2' if 'servicePath' in r else 'ld') + ' ' + r['op'] + ' ' + ('entity' if r.get('attr') is None else 'attr') for r in live}))" \
  "$work/live/records.jsonl" "$work/fill/records.jsonl")" "['ld deleted attr', 'ld deleted entity', 'ld updated attr', 'v2 deleted attr', 'v2 deleted entity', 'v2 updated attr']"
check "2 NGSI-LD's records carry the Scope, none is a scope attribute" "$(python3 -I -c '
import json, sys
R = [json.loads(l) for p in sys.argv[1:] for l in open(p)]
ld = [r for r in R if "servicePath" not in r and r["op"] == "updated"]
print(sum(1 for r in R if r.get("attr") == "scope"), sorted({r.get("scope") for r in ld}))' "$work/live/records.jsonl" "$work/fill/records.jsonl")" \
  "0 ['/floor0', '/floor1', '/floor2', '/floor3', '/floor4', '/floor5']"
check "2 the expiries: a deletion each, once an API" "$(python3 -I -c '
import json, sys
for p in sys.argv[1:]:
  R = [json.loads(l) for l in open(p)]
  print(sorted(("v2" if "servicePath" in r else "ld") + " " + r["entityId"][-2:] + " " + str(r.get("attr")) for r in R if r["op"] == "deleted" and r["entityId"][-2:] in ("R4", "R5")))' \
  "$work/live/records.jsonl" "$work/fill/records.jsonl")" "$(printf "['ld R4 None', 'ld R5 visitor', 'v2 R4 None', 'v2 R5 visitor']\n['ld R4 None', 'ld R5 visitor', 'v2 R4 None', 'v2 R5 visitor']")"
check "2 expiresAt: the entity's on its NGSI-LD records, the instance's on its own; neither an attribute nor a sub-attribute" "$(python3 -I -c '
import json, sys
exp = sys.argv[1][:-1] + "000Z"
for p in sys.argv[2:]:
  R = [json.loads(l) for l in open(p) if "servicePath" not in l]
  print([r.get("entityExpiresAt") == exp for r in R if r.get("entityId", "").endswith("R4") and r["op"] == "updated"],
        [r.get("expiresAt") == exp for r in R if r.get("attr") == "visitor" and r["op"] == "updated"],
        sum(1 for r in R if r.get("attr") == "expiresAt" or "expiresAt" in (r.get("subAttrs") or {})))' "$expires" \
  "$work/live/records.jsonl" "$work/fill/records.jsonl")" "$(printf "[True] [True] 0\n[True] [True] 0")"
check "2 no record live has not" "$(python3 -I -c "$compare
extra = [r for r in fill if r['op'] not in ('gap', 'gapFilled') and same(r) not in liveSet]
for r in extra: print('extra:', json.dumps(same(r)))
if not extra: print('none')" "$work/live/records.jsonl" "$work/fill/records.jsonl")" "none"
check "2 the change that closed the gap: once" "$(command grep '"servicePath"' "$work/fill/records.jsonl" | command grep -c "\"value\":$through[,}]")" 1
check "2 and once NGSI-LD's" "$(command grep -v '"servicePath"' "$work/fill/records.jsonl" | command grep -c "\"value\":$through[,}]")" 1
check "2 a key twice is the same record twice" "$(python3 -I -c '
import json, sys
seen = {}
for l in open(sys.argv[1]):
  r = json.loads(l); k = r["key"]; c = {x: y for x, y in r.items() if x != "receivedAt"}
  if k in seen and seen[k] != c: print("differs:", k); break
  seen[k] = c
else: print("none differ")' "$work/fill/records.jsonl")" "none differ"
check "2 the log says it" "$(command grep -q "filled from the broker's history" "$work/fill/concord.log" && echo yes)" yes

#
# 3 - a second gap, one change an attribute
#
sleep 2                    # the gap's changes out of the next gap's margin
concordStop fill
before3=$(all live)
check "3 E2 updated once"  "$(v2 PATCH /entities/urn:ngsi-ld:Room:R2/attrs /floor2 '{"name":{"type":"Text","value":"z"}}')" 204
sleep 1.5
after3=$(all live)
concordStart fill $fillPort
through3=none
for v in $(seq 300 320); do
  v2 PATCH /entities/$E1/attrs /floor1 '{"temperature":{"type":"Number","value":'$v'}}' > /dev/null
  sleep 1.5
  command grep -q "\"value\":$v[,}]" "$work/fill/records.jsonl" 2>/dev/null && { through3=$v; break; }
done
waitFor fill gapFilled 2 20
sleep 1
check "3 filled" "$(ops fill gapFilled)" 2
check "3 the change of the gap: a record equal to the live one" "$(python3 -I -c "$compare
live = [json.loads(l) for l in open(sys.argv[1])][$before3:$after3]
missing = [r for r in live if same(r) not in fillSet]
for r in missing: print('missing:', json.dumps(same(r)))
if not missing: print('all there')" "$work/live/records.jsonl" "$work/fill/records.jsonl")" "all there"

echo
if [ $failures -eq 0 ]; then echo "e2e-v2-fill: all passed (files in $work)"; exit 0; fi
echo "e2e-v2-fill: $failures failed (files in $work)"; exit 1
