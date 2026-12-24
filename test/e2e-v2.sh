#!/bin/bash
#
# FILE            e2e-v2.sh - NGSIv2 subscriptions (--ngsi v2), against coraine (its ngsiv2 API plugin) or Orion
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# concord with --ngsi v2 --tenants acme: two subscriptions per selection (changes, deletions), the service path in
# every record, and a v2 entity named by service path, type and id.
#
#   1  a creation: a record per attribute, the service path in each; a Relationship's target under object, a
#      geo:json's value the geometry, the metadata the sub-attributes
#   2  an update: only the attribute changed
#   3  the same id and type in another service path (Orion: a second entity) - its own records, no key in common
#      (coraine keeps one entity per id: not run)
#   4  an attribute deleted: a deletion record (coraine); none from Orion, which does not name the attribute
#   5  an entity deleted: a deletion record, no attribute
#   6  concord stopped, a change made, started: its two subscriptions found again (no third), one gap, then the next change
#   7  the changes subscription deleted on the broker: made again, a second gap, then the next change
#   8  the deletions subscription set inactive: active again, a third gap
#   9  the same NGSIv2 notification, its times fixed, posted to concord directly: again in the same service path, no
#      record (unchanged); in another service path, or for another type, a record each - and three keys
#  10  deletions with the builtin dateDeleted, posted to concord directly: an attribute ({"type": "None", "value": null},
#      actionType delete, the metadata dateDeleted) and an entity (alterationType entityDelete, the attribute
#      dateDeleted) - each record's deletedAt is the broker's dateDeleted, not the arrival
#
#   test/e2e-v2.sh <workDir> coraine|orion
#
# coraine: on the PATH, run as a copy on port 1036 with --apiPlugins ngsiv2 (exit 77, skipped, for a coraine without it). Orion: fiware/orion and mongo:8.2 in
# Docker (the containers concord-e2e-orion and concord-e2e-mongo), Orion on port 21036 (below the ephemeral range, 32768-60999, where an outgoing connection may hold a port); it reaches concord through
# host.docker.internal.
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerKind=${2:-coraine}
port=${CONCORD_PORT_E2E:-8668}
failures=0

\rm -rf "$work"; mkdir -p "$work"

ok()      { echo "OK      $1"; }
failed()  { echo "FAILED  $1"; failures=$((failures + 1)); }
check()   { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }
records() { if [ -f "$work/records.jsonl" ]; then wc -l < "$work/records.jsonl" | tr -d ' '; else echo 0; fi; }
lastRecords() { tail -n "$1" "$work/records.jsonl"; }
count()   { command grep -c -- "$1" "$work/records.jsonl"; }

H=(-H 'Fiware-Service: acme')
J=(-H 'Content-Type: application/json')

#
# The broker
#
if [ "$brokerKind" = orion ]; then
  brokerPort=21036
  notifyHost=host.docker.internal
  docker rm -f concord-e2e-orion concord-e2e-mongo > /dev/null 2>&1
  docker network create concord-e2e > /dev/null 2>&1
  docker run -d --name concord-e2e-mongo --network concord-e2e mongo:8.2 > /dev/null
  brokerStop() { docker rm -f concord-e2e-orion concord-e2e-mongo > /dev/null 2>&1; docker network rm concord-e2e > /dev/null 2>&1; }
  if ! docker run -d --name concord-e2e-orion --network concord-e2e --add-host=host.docker.internal:host-gateway -p $brokerPort:1026 \
              "${ORION_IMAGE:-fiware/orion:4.5.0}" -dbURI mongodb://concord-e2e-mongo > /dev/null; then
    echo "FAILED  the Orion container did not start (port $brokerPort in use?) - nothing tested"
    brokerStop
    exit 1
  fi
else
  brokerPort=${BROKER_PORT:-1036}
  notifyHost=localhost
  brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"      # out of reach of a "killall coraine"
  "$brokerBin" -p $brokerPort -db ramDB --apiPlugins ngsiv2 > "$work/coraine.out" 2>&1 &
  brokerPid=$!
  brokerStop() { kill $brokerPid; wait $brokerPid 2>/dev/null; }
fi

B=http://localhost:$brokerPort/v2
for i in $(seq 1 300); do curl -s -o /dev/null "${H[@]}" "$B/entities" && break; sleep 0.1; done

#
# A coraine without its ngsiv2 API plugin (its release image up to 0.11.1): not a failure of concord - exit 77, skipped
#
if [ "$brokerKind" = coraine ] && command grep -q "API plugin 'ngsiv2'.*not found" "$work/coraine.out"; then
  echo "        (skipped: this coraine has no ngsiv2 API plugin)"
  exit 77
fi

if ! curl -s -o /dev/null "${H[@]}" "$B/entities"; then
  echo "FAILED  the broker ($brokerKind) does not answer on $brokerPort - nothing tested"
  brokerStop
  exit 1
fi

subsList() { curl -s "${H[@]}" -H 'Fiware-ServicePath: /#' "$B/subscriptions?limit=1000"; }
subsConcord() { subsList | python3 -c 'import sys,json; print(sum(1 for s in json.load(sys.stdin) if s.get("description","").startswith("concord:")))'; }
subsId() { subsList | python3 -c 'import sys,json; print([s["id"] for s in json.load(sys.stdin) if s.get("description")==sys.argv[1]][0])' "$1"; }
subsStatus() { curl -s "${H[@]}" "$B/subscriptions/$1" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("status"))'; }

concordStart()
{
  mkdir -p "$work/$1"
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --ngsi v2 --tenants acme --port $port --notifyUrl http://$notifyHost:$port \
                 --journalDir "$work/journal" --sinks jsonl --pluginDir "$here/sinks" --jsonlFile "$work/records.jsonl" \
                 --checkInterval 1 --logDir "$work/$1" > "$work/$1.out" 2>&1 &
  concordPid=$!
  for i in $(seq 1 50); do curl -s -o /dev/null http://localhost:$port/health && break; sleep 0.1; done
  sleep 1
}
concordStop() { kill $concordPid; wait $concordPid 2>/dev/null; }
waitRecords() { for i in $(seq 1 50); do [ "$(records)" -ge "$1" ] && return; sleep 0.1; done; }

E=urn:ngsi-ld:Machine:M1
concordStart log1

#
# 1  a creation
#
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' "${J[@]}" -X POST "$B/entities" \
     -d '{"id":"'$E'","type":"Machine","temp":{"type":"Number","value":20,"metadata":{"unit":{"type":"Text","value":"CEL"}}},
          "feeds":{"type":"Relationship","value":"urn:ngsi-ld:Machine:M2"},"loc":{"type":"geo:json","value":{"type":"Point","coordinates":[1,2]}}}'
waitRecords 3; sleep 0.3
check "1 a creation: a record per attribute"     "$(records)" 3
check "1 the service path in each"               "$(count '"servicePath":"/plant1"')" 3
check "1 the tenant is the service"              "$(count '"tenant":"acme"')" 3
check "1 the Relationship's target is object"    "$(count '"attr":"feeds","attrType":"Relationship","object":"urn:ngsi-ld:Machine:M2"')" 1
check "1 the geo:json value is the geometry"     "$(count '"geometry":{"type":"Point","coordinates":\[1,2\]}')" 1
check "1 the metadata are the sub-attributes"    "$(count '"subAttrs":{"unit":{"type":"Text","value":"CEL"}}')" 1

#
# 2  an update
#
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' "${J[@]}" -X PATCH "$B/entities/$E/attrs" -d '{"temp":{"type":"Number","value":21}}'
waitRecords 4; sleep 0.5
check "2 an update: one record"                  "$(records)" 4
check "2 the attribute changed"                  "$(lastRecords 1 | command grep -c '"attr":"temp".*"value":21')" 1

#
# 3  the same id and type in another service path
#
if [ "$brokerKind" = orion ]; then
  curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant2' "${J[@]}" -X POST "$B/entities" -d '{"id":"'$E'","type":"Machine","temp":{"type":"Number","value":20}}'
  waitRecords 5; sleep 0.3
  check "3 another service path: its own record" "$(lastRecords 1 | command grep -c '"servicePath":"/plant2".*"attr":"temp".*"value":20')" 1
  first=$(head -1 "$work/records.jsonl" | command grep -o '"key":"[0-9a-f]*"'); second=$(lastRecords 1 | command grep -o '"key":"[0-9a-f]*"')
  check "3 not the first entity's key"           "$([ "$first" != "$second" ] && echo different || echo same)" different
  curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant2' -X DELETE "$B/entities/$E?type=Machine"
  waitRecords 6; sleep 0.3
else
  echo "        (3 not run: coraine keeps one entity per id)"
fi
base=$(records)

#
# 4  an attribute deleted
#
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' -X DELETE "$B/entities/$E/attrs/feeds"
sleep 1
if [ "$brokerKind" = orion ]; then
  check "4 an attribute deleted: no record (Orion does not name it)" "$(records)" $base
else
  check "4 an attribute deleted: a deletion record" "$(lastRecords 1 | command grep -c '"op":"deleted".*"attr":"feeds"')" 1
  base=$((base + 1))
fi

#
# 5  an entity deleted
#
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' -X DELETE "$B/entities/$E?type=Machine"
waitRecords $((base + 1)); sleep 0.3
check "5 an entity deleted: one record"          "$(records)" $((base + 1))
check "5 a deletion, no attribute"               "$(lastRecords 1 | command grep '"op":"deleted"' | command grep -c -v '"attr"')" 1

#
# 6  concord stopped, a change made, started
#
E2=urn:ngsi-ld:Machine:M3
concordStop
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' "${J[@]}" -X POST "$B/entities" -d '{"id":"'$E2'","type":"Machine","temp":{"type":"Number","value":30}}'
sleep 1
concordStart log2
check "6 the two subscriptions found again"      "$(subsConcord)" 2
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' "${J[@]}" -X PATCH "$B/entities/$E2/attrs" -d '{"temp":{"type":"Number","value":31}}'
sleep 1.5
check "6 one gap"                                "$(count '"op":"gap"')" 1
check "6 then the change"                        "$(lastRecords 1 | command grep -c '"value":31')" 1

#
# 7  the changes subscription deleted on the broker
#
curl -s -o /dev/null "${H[@]}" -X DELETE "$B/subscriptions/$(subsId "concord:broker:0:changes")"
sleep 3
check "7 made again"                             "$(subsConcord)" 2
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' "${J[@]}" -X PATCH "$B/entities/$E2/attrs" -d '{"temp":{"type":"Number","value":32}}'
sleep 1.5
check "7 a second gap"                           "$(count '"op":"gap"')" 2
check "7 then the change"                        "$(lastRecords 1 | command grep -c '"value":32')" 1

#
# 8  the deletions subscription set inactive
#
deletions=$(subsId "concord:broker:0:deletions")
curl -s -o /dev/null "${H[@]}" "${J[@]}" -X PATCH "$B/subscriptions/$deletions" -d '{"status":"inactive"}'
sleep 3
check "8 active again"                           "$(subsStatus $deletions)" active
curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /plant1' "${J[@]}" -X PATCH "$B/entities/$E2/attrs" -d '{"temp":{"type":"Number","value":33}}'
sleep 1.5
check "8 a third gap"                            "$(count '"op":"gap"')" 3

#
# 9  the same notification in two service paths, and for two types
#
notify()     # notify <service path> <type>
{
  curl -s -o /dev/null -w '%{http_code}' "${H[@]}" -H "Fiware-ServicePath: $1" "${J[@]}" -X POST http://localhost:$port/notify/broker/v2 \
       -d '{"subscriptionId":"x","data":[{"id":"urn:ngsi-ld:Machine:K1","type":"'$2'","temp":{"type":"Number","value":7,
            "metadata":{"dateModified":{"type":"DateTime","value":"2026-12-21T12:00:00.000Z"},"actionType":{"type":"Text","value":"update"}}}}]}'
  sleep 0.5
}
base=$(records)
notify /k Machine > /dev/null
check "9 a notification: a record"               "$(records)" $((base + 1))
notify /k Machine > /dev/null
check "9 the same again: no record (unchanged)"  "$(records)" $((base + 1))
notify /other Machine > /dev/null
check "9 another service path: a record"         "$(records)" $((base + 2))
notify /k Pump > /dev/null
check "9 another type: a record"                 "$(records)" $((base + 3))
check "9 three keys"                             "$(lastRecords 3 | command grep -o '"key":"[0-9a-f]*"' | sort -u | wc -l | tr -d ' ')" 3

#
# 10  deletions with dateDeleted
#
post() { curl -s -o /dev/null "${H[@]}" -H 'Fiware-ServicePath: /k' "${J[@]}" -X POST http://localhost:$port/notify/broker/v2 -d "$1"; sleep 0.5; }
post '{"subscriptionId":"x","data":[{"id":"urn:ngsi-ld:Machine:K1","type":"Machine","temp":{"type":"None","value":null,
       "metadata":{"actionType":{"type":"Text","value":"delete"},"dateDeleted":{"type":"DateTime","value":"2026-12-21T12:30:00.000Z"}}}}]}'
check "10 an attribute deleted at its dateDeleted" "$(lastRecords 1 | command grep -c '"op":"deleted".*"attr":"temp".*"deletedAt":"2026-12-21T12:30:00.000000Z"')" 1
post '{"subscriptionId":"x","data":[{"id":"urn:ngsi-ld:Machine:K1","type":"Machine",
       "alterationType":{"type":"Text","value":"entityDelete"},"dateDeleted":{"type":"DateTime","value":"2026-12-21T12:31:00.000Z"}}]}'
check "10 an entity deleted at its dateDeleted"    "$(lastRecords 1 | command grep '"op":"deleted"' | command grep -v '"attr"' | command grep -c '"deletedAt":"2026-12-21T12:31:00.000000Z"')" 1

concordStop
brokerStop

[ $failures = 0 ] && echo "e2e-v2 ($brokerKind): all OK" || echo "e2e-v2 ($brokerKind): $failures FAILED"
exit $failures
