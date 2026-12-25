#!/bin/bash
#
# FILE            e2e-guarantees.sh - what concord promises, each case forced
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Against a throwaway coraine (ramDB), into the jsonl sink:
#
#   1  a create: one record per attribute
#   2  an update: a record for the changed attribute only (the notification carries all four)
#   3  the sink down (--jsonlFailWhile) while three updates come: nothing written meanwhile; when it is back, the
#      three records, and no other (the change cache rolled back with each failed batch)
#   4  concord stopped, an update made, concord started: the sink goes on from its cursor - none of the records of
#      before written again. The broker, having seen a notification fail, may drop the next ones for a while
#      (the endpoint's cooldown, --cooldown); updates every 2 s until one comes through, and just before it a gap record, from the last
#      check before the stop to that notification
#   5  a torn journal tail (bytes appended to the newest segment, as a crash in a write leaves them): cut at the
#      start, the journal goes on
#   6  the journal full (--journalMaxMb 1, the sink down): 503 to the broker, said in the log; the sink back, the
#      next change comes after one gap record (the broker does not send a refused notification again)
#   7  the broker down for two subscription checks: no gap record (a broker that does not answer says nothing of its
#      subscriptions); back, empty (ramDB): the subscription found gone, created again, and with the first change
#      one gap record
#   8  concord started while the broker is down: it stays up; when the broker comes, the subscription is made, and the
#      first change comes after a gap from concord's start (it was not subscribed)
#
#   9  the broker cannot reach concord while it runs (a relay in between, stopped): the broker's notifications fail,
#      and it does not send them again. concord learns it from the subscription's notification.lastFailure at its next
#      check, says so in the log, and the first change that comes through after the relay is back comes after a gap
#      record, from the check before the failure
#
#   test/e2e-guarantees.sh <workDir>      (default: a new directory under /tmp)
#
# Ports: BROKER_PORT (2036), CONCORD_PORT_E2E (18668) and the relay of case 9, CONCORD_PORT_E2E + 2.
#
set -u

#
# The broker runs from a copy named coraine-e2e: a "killall coraine" (a coraine rebuild, "make di") does not reach it,
# and a rebuild does not change the binary under the test
#
brokerBin=""

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
brokerPort=${BROKER_PORT:-2036}
concordPort=${CONCORD_PORT_E2E:-18668}
url=http://localhost:$brokerPort/ngsi-ld/v1
records=$work/records.jsonl
failFile=$work/sink-down
failures=0
concordPid=

\rm -rf "$work/journal" "$records" "$failFile" "$work"/concord*.log "$work"/concord*.out
mkdir -p "$work"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }

count()  { [ -f "$records" ] && wc -l < "$records" | tr -d ' ' || echo 0; }
keys()   { [ -f "$records" ] && command grep -o '"key":"[0-9a-f]*"' "$records" | sort | uniq | wc -l | tr -d ' ' || echo 0; }
lastOps(){ tail -n "$1" "$records" | python3 -c 'import sys, json; print(" ".join(r["op"] + ":" + r.get("attr", "-") for r in map(json.loads, sys.stdin)))'; }
logged() { command grep -q -- "$2" "$1" && echo yes || echo no; }

req()    { curl -s -o /dev/null -w '%{http_code}' -X "$1" "$url$2" -H 'Content-Type: application/json' ${3:+--data-binary "$3"}; }

#
# untilThrough <first value> - a temperature update every 2 s until one is written (at most 45 s); echoes its value
#
untilThrough()
{
  local v=$1 n=$(count) end=$((SECONDS + 45))
  while [ $SECONDS -lt $end ]; do
    temp $v
    sleep 2
    command grep -q "\"value\":$v[,}]" "$records" && { echo $v; return; }
    v=$((v + 1))
  done
  echo none
}

concordStart()
{
  local n=$1; shift
  "$here/test/concordRun" --brokerUrl http://localhost:$brokerPort --port $concordPort --notifyUrl "${notifyUrl:-http://localhost:$concordPort}" \
                 --journalDir "$work/journal" --sinks jsonl --pluginDir "$here/sinks" --jsonlFile "$records" \
                 --jsonlFailWhile "$failFile" --logDir "$work/log$n" --checkInterval 2 "$@" > "$work/concord$n.out" 2>&1 &
  concordPid=$!
  "$here/test/concordWait" $concordPort "$work/log$n" || echo "FAILED  concord on port $concordPort not ready"
  sleep 0.5
}

concordStop()
{
  kill $concordPid 2>/dev/null; wait $concordPid 2>/dev/null
  concordPid=
}

waitCount()   # waitCount <n> <seconds>: until the records file has n lines
{
  local end=$((SECONDS + $2))
  while [ $SECONDS -lt $end ]; do [ "$(count)" -ge "$1" ] && return; sleep 0.2; done
}

mkdir -p "$work/log1" "$work/log2" "$work/log3" "$work/log4" "$work/log5" "$work/log6" "$work/log7"

relayPort=$((concordPort + 2))
relayPid=
relayStart()   # a TCP relay from relayPort to concord: what the broker reaches concord through in case 9
{
  python3 -I -c '
import socket, sys, threading
def pump(a, b):
    try:
        while True:
            d = a.recv(65536)
            if not d: break
            b.sendall(d)
    except OSError: pass
    finally:
        for s in (a, b):
            try: s.shutdown(socket.SHUT_RDWR)
            except OSError: pass
l = socket.create_server(("::", int(sys.argv[1])), family=socket.AF_INET6, dualstack_ipv6=True, reuse_port=False, backlog=64)
while True:
    c, _ = l.accept()
    try:
        u = socket.create_connection(("127.0.0.1", int(sys.argv[2])))
    except OSError:
        c.close()
        continue
    threading.Thread(target=pump, args=(c, u), daemon=True).start()
    threading.Thread(target=pump, args=(u, c), daemon=True).start()
' $relayPort $concordPort >> "$work/relay.out" 2>&1 &
  relayPid=$!
  "$here/test/httpWait" http://localhost:$relayPort/health || echo "FAILED  the relay on port $relayPort not answering"
}

mkdir -p "$work"; brokerBin=$work/coraine-e2e; \cp "$(command -v coraine)" "$brokerBin"
"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine.out" 2>&1 &
brokerPid=$!
"$here/test/httpWait" "$url/types" || echo "FAILED  the broker at $url not answering"

E=urn:ngsi-ld:Machine:M1
temp() { req PATCH /entities/$E/attrs "{\"temperature\":{\"type\":\"Property\",\"value\":$1}}" > /dev/null; }

# ---------------------------------------------------------------------------------------------------------------
concordStart 1

check "1 create: 201"                   "$(req POST /entities "{\"id\":\"$E\",\"type\":\"Machine\",\"temperature\":{\"type\":\"Property\",\"value\":20},\"status\":{\"type\":\"Property\",\"value\":\"running\"},\"location\":{\"type\":\"GeoProperty\",\"value\":{\"type\":\"Point\",\"coordinates\":[2.1,41.4]}},\"line\":{\"type\":\"Relationship\",\"object\":\"urn:ngsi-ld:Line:L1\"}}")" 201
waitCount 4 5
check "1 create: four records"          "$(count)" 4

temp 21
waitCount 5 5
sleep 0.5
check "2 update: one record more"       "$(count)" 5
check "2 update: it is the temperature" "$(lastOps 1)" "updated:temperature"

# ---------------------------------------------------------------------------------------------------------------
touch "$failFile"
temp 22; sleep 0.2; temp 23; sleep 0.2; temp 24
sleep 2
check "3 sink down: nothing written"    "$(count)" 5
check "3 /health: failing, behind"     "$(curl -s http://localhost:$concordPort/health | python3 -c 'import sys, json; k = json.load(sys.stdin)["sinks"][0]; print(k["failures"] > 0, k["behind"] > 0)')" "True True"
\rm -f "$failFile"
waitCount 8 40
sleep 1
check "3 sink back: three records"      "$(count)" 8
check "3 sink back: all temperature"    "$(lastOps 3)" "updated:temperature updated:temperature updated:temperature"
check "3 no duplicates"                 "$(keys)" 8
check "3 /health: caught up"           "$(curl -s http://localhost:$concordPort/health | python3 -c 'import sys, json; k = json.load(sys.stdin)["sinks"][0]; print(k["failures"], k["behind"], k["lastWriteAt"] is not None)')" "0 0 True"
check "3 the failures were logged"      "$(logged "$work/log1/concord.log" 'not written')" yes

# ---------------------------------------------------------------------------------------------------------------
concordStop
temp 25                                  # notified to nobody
before=$(count)
concordStart 2
sleep 1
check "4 restart: nothing written again" "$(count)" $before
v=$(untilThrough 26)
check "4 an update comes through"        "$([ "$v" != none ] && echo yes || echo no)" yes
[ "$v" != none ] && echo "        (the first through: update $((v - 25)), 2 s apart)"
#
# Just before it, the gap. After a gap nothing is known to be unchanged: the notification gives every attribute -
# the temperature new, the three others with the keys of their earlier records (a sink that keys on them drops them)
#
check "4 the gap, then every attribute"  "$(tail -n 5 "$records" | python3 -c 'import sys, json; print(" ".join(sorted(r["op"] + ":" + r.get("attr", "-") for r in map(json.loads, sys.stdin))))')" "gap:- updated:line updated:location updated:status updated:temperature"
check "4 after the gap: one new key"     "$(keys)" $((before + 2))

# ---------------------------------------------------------------------------------------------------------------
concordStop
seg=$(ls "$work"/journal/*.jnl | tail -1)
printf 'CNUS\x40\x00\x00\x00torn' >> "$seg"
concordStart 3
check "5 torn tail: cut, said in the log" "$(logged "$work/log3/concord.log" 'cut off')" yes
v=$(untilThrough $((v + 100)))
check "5 torn tail: the journal goes on" "$([ "$v" != none ] && echo yes || echo no)" yes

# ---------------------------------------------------------------------------------------------------------------
concordStop
\rm -rf "$work/journal"
touch "$failFile"
concordStart 4 --journalMaxMb 1
big=$(head -c 300000 /dev/zero | tr '\0' 'x')
for i in 1 2 3 4 5; do
  echo "{\"blob\":{\"type\":\"Property\",\"value\":\"$i$big\"}}" > "$work/blob.json"
  req PATCH /entities/$E/attrs "@$work/blob.json" > /dev/null
  sleep 0.3
done
sleep 1
check "6 journal full: 503, logged"     "$(logged "$work/log4/concord.log" 'the journal is full')" yes
gaps=$(command grep -c '"op":"gap"' "$records")
\rm -f "$failFile"
sleep 8                                   # the sink back (its retry waits up to 4 s by now): the journal emptied
n=$(count)
v=$(untilThrough 600)
check "6 room again: a change comes through" "$([ "$v" != none ] && echo yes || echo no)" yes
check "6 the refused ones: one gap record" "$(( $(command grep -c '"op":"gap"' "$records") - gaps ))" 1

# ---------------------------------------------------------------------------------------------------------------
concordStop
\rm -rf "$work/journal" "$records"
mkdir -p "$work/log5"
concordStart 5
kill $brokerPid; wait $brokerPid 2>/dev/null
sleep 5                                   # two checks, --checkInterval 2
check "7 broker down: no gap record"    "$(count)" 0
"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine2.out" 2>&1 &
brokerPid=$!
"$here/test/httpWait" "$url/types" || echo "FAILED  the broker at $url not answering"
sleep 3                                   # a check: the subscription is gone, created again
check "7 broker back: recreated, logged" "$(logged "$work/log5/concord.log" 'is not on the broker')" yes
req POST /entities "{\"id\":\"$E\",\"type\":\"Machine\",\"temperature\":{\"type\":\"Property\",\"value\":30}}" > /dev/null
waitCount 2 5
sleep 0.5
check "7 one gap, then the create"      "$(lastOps 9)" "gap:- updated:temperature"

# ---------------------------------------------------------------------------------------------------------------
concordStop
kill $brokerPid; wait $brokerPid 2>/dev/null
\rm -rf "$work/journal" "$records"
mkdir -p "$work/log6"
concordStart 6
sleep 3
check "8 broker down at start: concord runs" "$(kill -0 $concordPid 2>/dev/null && echo yes || echo no)" yes
check "8 said in the log"                "$(logged "$work/log6/concord.log" 'does not answer')" yes
"$brokerBin" -p $brokerPort -db ramDB > "$work/coraine3.out" 2>&1 &
brokerPid=$!
"$here/test/httpWait" "$url/types" || echo "FAILED  the broker at $url not answering"
sleep 3                                   # a check: the subscription is made
req POST /entities "{\"id\":\"$E\",\"type\":\"Machine\",\"temperature\":{\"type\":\"Property\",\"value\":40}}" > /dev/null
waitCount 2 5
sleep 0.5
check "8 a gap, then the create"        "$(lastOps 9)" "gap:- updated:temperature"

# ---------------------------------------------------------------------------------------------------------------
concordStop
\rm -rf "$work/journal" "$records"
notifyUrl=http://localhost:$relayPort concordStart 7
relayStart
sleep 3                                   # a check: the subscription points at the relay
temp 50
waitCount 1 5
check "9 through the relay: the change"  "$(lastOps 1)" "updated:temperature"
kill $relayPid; wait $relayPid 2>/dev/null
temp 51                                   # the broker cannot deliver it
sleep 5                                   # two checks: the failure seen
check "9 the failure seen, logged"       "$(logged "$work/log7/concord.log" 'a notification failed')" yes
relayStart
v=$(untilThrough 52)
check "9 relay back: a change comes through" "$([ "$v" != none ] && echo yes || echo no)" yes
check "9 the failed one is not there"    "$(command grep -c '"value":51[,}]' "$records")" 0
check "9 a gap, then the change"         "$(tail -n 2 "$records" | python3 -c 'import sys, json; print(" ".join(r["op"] + ":" + r.get("attr", "-") for r in map(json.loads, sys.stdin)))')" "gap:- updated:temperature"
kill $relayPid; wait $relayPid 2>/dev/null

concordStop
kill $brokerPid; wait $brokerPid 2>/dev/null

[ $failures = 0 ] && echo "e2e-guarantees: all OK" || echo "e2e-guarantees: $failures FAILED"
exit $failures
