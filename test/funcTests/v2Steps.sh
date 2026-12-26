#
# FILE            v2Steps.sh - the steps of the NGSIv2 tests (v2.test against coraine, v2_orion.test against Orion)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Sourced by the test's --RUN-- with the broker's kind and concord's name and broker URL set:
#   kind=coraine|orion  name=<concord name>  broker=http://localhost:<port>  notify=<notifyUrl>
# concord runs with --ngsi v2 --tenants acme --checkInterval 1 (started by the test's --INIT--); the steps print what
# they find, the test's --EXPECT-- says what is right for its broker.
#
#  01  a creation: a record per attribute, the service path in each; a Relationship's target under object, a
#      geo:json's value the geometry, the metadata the sub-attributes
#  02  an update: only the attribute changed
#  03  the same id and type in another service path (Orion: a second entity) - its own records, no key in common
#      (coraine keeps one entity per id: not run)
#  04  an attribute deleted, then the entity: a deletion record each (coraine); Orion does not name the attribute -
#      only the entity's
#  05  concord stopped, a change made, started: its two subscriptions found again (no third), a gap, then the change
#  06  the changes subscription deleted on the broker: made again, a gap, then the next change
#  07  the deletions subscription set inactive: active again, a gap, then the next change
#  08  the same NGSIv2 notification, its times fixed, posted to concord directly: again in the same service path, no
#      record (unchanged); in another service path, or for another type, a record each - three keys
#  09  deletions with the builtin dateDeleted, posted to concord directly: an attribute ({"type": "None", "value": null},
#      actionType delete, the metadata dateDeleted) and an entity (alterationType entityDelete, the attribute
#      dateDeleted) - each record's deletedAt is the broker's dateDeleted, not the arrival
#
d=/tmp/concordTest/$name
B=$broker/v2
H=(-H 'Fiware-Service: acme')
J=(-H 'Content-Type: application/json')
E=urn:ngsi-ld:Machine:M1
E2=urn:ngsi-ld:Machine:M3

count()  { [ -f $d/records.jsonl ] && wc -l < $d/records.jsonl || echo 0; }
v2()     # v2 <method> <service path> <path> [body] - a request to the broker's NGSIv2 API, its HTTP status (a
{        # Content-Type only with a body: Orion refuses one without)
  if [ $# -ge 4 ]; then
    curl -s -o /dev/null -w '%{http_code}\n' "${H[@]}" -H "Fiware-ServicePath: $2" "${J[@]}" -X "$1" "$B$3" -d "$4"
  else
    curl -s -o /dev/null -w '%{http_code}\n' "${H[@]}" -H "Fiware-ServicePath: $2" -X "$1" "$B$3"
  fi
}
rec()    # rec <first> - the records from the <first>, one line each: op, service path, entity, attribute and its value
{
  tail -n +"$1" $d/records.jsonl | python3 -I -c '
import json, sys
for line in sys.stdin:
    r = json.loads(line)
    out = [r["op"], r.get("servicePath", "-"), r.get("entityType", "-"), r.get("entityId", "-"), r.get("attr", "-"), r.get("attrType", "-")]
    for m in ("value", "object", "geometry", "subAttrs", "deletedAt"):
        if m in r: out.append(m + "=" + json.dumps(r[m], separators=(",", ":")))
    print(" ".join(out))'
}
subsList()    { curl -s "${H[@]}" -H 'Fiware-ServicePath: /#' "$B/subscriptions?limit=1000"; }
subsConcord() { subsList | python3 -I -c 'import sys, json; print(sum(1 for s in json.load(sys.stdin) if s.get("description", "").startswith("concord:")))'; }
subsId()      { subsList | python3 -I -c 'import sys, json; print([s["id"] for s in json.load(sys.stdin) if s.get("description") == sys.argv[1]][0])' "$1"; }
subsStatus()  { curl -s "${H[@]}" "$B/subscriptions/$1" | python3 -I -c 'import sys, json; print(json.load(sys.stdin).get("status"))'; }
until30()     # until30 <command> <expected> - until the command prints <expected> (at most 30 s); then what it printed
{
  local i out
  for i in $(seq 1 300); do out=$($1); [ "$out" = "$2" ] && break; sleep 0.1; done
  echo "$out"
}


echo "01. A creation - a record per attribute, the service path in each; target, geometry, metadata"
echo "================================================================================================"
v2 POST /plant1 /entities '{"id":"'$E'","type":"Machine","temp":{"type":"Number","value":20,"metadata":{"unit":{"type":"Text","value":"CEL"}}},
   "feeds":{"type":"Relationship","value":"urn:ngsi-ld:Machine:M2"},"loc":{"type":"geo:json","value":{"type":"Point","coordinates":[1,2]}}}'
recordsWait $name 3
caughtUp 18668
rec 1 | sort                    # one notification's attributes: in the broker's order
echo "tenants: $(command grep -o '"tenant":"[^"]*"' $d/records.jsonl | sort | uniq -c | tr -s ' ')"
echo
echo


echo "02. An update - only the attribute changed"
echo "=========================================="
v2 PATCH /plant1 /entities/$E/attrs '{"temp":{"type":"Number","value":21}}'
recordsWait $name 4
caughtUp 18668
rec 4
echo
echo


echo "03. The same id and type in another service path - its own records, its own key"
echo "================================================================================"
if [ $kind = orion ]; then
  v2 POST /plant2 /entities '{"id":"'$E'","type":"Machine","temp":{"type":"Number","value":20}}'
  recordsWait $name 5
  caughtUp 18668
  rec 5
  first=$(head -1 $d/records.jsonl | command grep -o '"key":"[0-9a-f]*"'); second=$(tail -1 $d/records.jsonl | command grep -o '"key":"[0-9a-f]*"')
  [ "$first" != "$second" ] && echo "not the first entity's key" || echo "the first entity's key: $first"
  v2 DELETE /plant2 "/entities/$E?type=Machine"
  recordsWait $name 6
  caughtUp 18668
  rec 6
else
  echo "(not run: coraine keeps one entity per id)"
fi
echo
echo


echo "04. An attribute deleted, then the entity - a deletion record each (Orion does not name the attribute)"
echo "======================================================================================================"
base=$(count)
v2 DELETE /plant1 /entities/$E/attrs/feeds
[ $kind = coraine ] && recordsWait $name $((base + 1))    # in order: the attribute's deletion before the entity's
v2 DELETE /plant1 "/entities/$E?type=Machine"
lineWait $name '"op":"deleted".*"servicePath":"/plant1","entityId":"urn:ngsi-ld:Machine:M1","entityType":"Machine","[cmd]'   # no attr
caughtUp 18668
rec $((base + 1))
echo
echo


echo "05. concord stopped, a change made, started - its two subscriptions found again, a gap, then the change"
echo "======================================================================================================="
concordStop $name
v2 POST /plant1 /entities '{"id":"'$E2'","type":"Machine","temp":{"type":"Number","value":30}}'
concordRestart $name 18668 --brokerUrl $broker --ngsi v2 --tenants acme --checkInterval 1 --notifyUrl $notify
echo "concord's subscriptions: $(subsConcord)"
base=$(count)
v2 PATCH /plant1 /entities/$E2/attrs '{"temp":{"type":"Number","value":31}}'
lineWait $name '"value":31'
caughtUp 18668
rec $((base + 1))
echo
echo


echo "06. The changes subscription deleted on the broker - made again, a gap, then the next change"
echo "============================================================================================"
v2 DELETE / /subscriptions/$(subsId concord:broker:0:changes)
echo "concord's subscriptions: $(until30 subsConcord 2)"
base=$(count)
v2 PATCH /plant1 /entities/$E2/attrs '{"temp":{"type":"Number","value":32}}'
lineWait $name '"value":32'
caughtUp 18668
rec $((base + 1))
echo
echo


echo "07. The deletions subscription set inactive - active again, a gap, then the next change"
echo "======================================================================================"
deletions=$(subsId concord:broker:0:deletions)
v2 PATCH / /subscriptions/$deletions '{"status":"inactive"}'
echo "its status: $(until30 "subsStatus $deletions" active)"
base=$(count)
v2 PATCH /plant1 /entities/$E2/attrs '{"temp":{"type":"Number","value":33}}'
lineWait $name '"value":33'
caughtUp 18668
rec $((base + 1))
echo
echo


echo "08. The same notification, its times fixed, posted directly - in two service paths, for two types"
echo "================================================================================================="
post()       # post <service path> <body> - an NGSIv2 notification to concord; the sink caught up after it
{
  curl -s -o /dev/null -w '%{http_code}\n' "${H[@]}" -H "Fiware-ServicePath: $1" "${J[@]}" -X POST http://localhost:18668/notify/broker/v2 -d "$2"
  caughtUp 18668
}
k1()         # k1 <type> - the notification of K1
{
  echo '{"subscriptionId":"x","data":[{"id":"urn:ngsi-ld:Machine:K1","type":"'$1'","temp":{"type":"Number","value":7,
         "metadata":{"dateModified":{"type":"DateTime","value":"2026-12-21T12:00:00.000Z"},"actionType":{"type":"Text","value":"update"}}}}]}'
}
base=$(count)
post /k "$(k1 Machine)"
echo "records: +$(($(count) - base))"
post /k "$(k1 Machine)"
echo "the same again: +$(($(count) - base))"
post /other "$(k1 Machine)"
echo "another service path: +$(($(count) - base))"
post /k "$(k1 Pump)"
echo "another type: +$(($(count) - base))"
rec $((base + 1))
echo "keys: $(tail -n +$((base + 1)) $d/records.jsonl | command grep -o '"key":"[0-9a-f]*"' | sort -u | wc -l)"
echo
echo


echo "09. Deletions with the builtin dateDeleted, posted directly - deletedAt is the broker's dateDeleted"
echo "=================================================================================================="
base=$(count)
post /k '{"subscriptionId":"x","data":[{"id":"urn:ngsi-ld:Machine:K1","type":"Machine","temp":{"type":"None","value":null,
          "metadata":{"actionType":{"type":"Text","value":"delete"},"dateDeleted":{"type":"DateTime","value":"2026-12-21T12:30:00.000Z"}}}}]}'
post /k '{"subscriptionId":"x","data":[{"id":"urn:ngsi-ld:Machine:K1","type":"Machine",
          "alterationType":{"type":"Text","value":"entityDelete"},"dateDeleted":{"type":"DateTime","value":"2026-12-21T12:31:00.000Z"}}]}'
rec $((base + 1))
echo
echo
