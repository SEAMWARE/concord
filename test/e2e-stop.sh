#!/bin/bash
#
# FILE            e2e-stop.sh - a stop in the middle of notifications
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Four clients post notifications to concord (as a broker would) while it gets SIGTERM; no broker (concord starts
# without one, and nothing here needs it). Each journal write is held 300 ms (--testJournalDelay), so the stop always
# finds notifications on their way into the journal.
#
#   1  no notification in the history that was not answered 200: a notification concord kept has had its 200 sent. A
#      notification kept but left without an answer - the broker counts it failed, though concord has it - fails this.
#      Notifications answered 503 (concord stopping), and connections still waiting to be accepted when the listener
#      closes (reset by the kernel: never read), are not in the history - the broker counts them failed, the restart's
#      gap covers them.
#   2  every notification answered 200 is in the history after a restart
#   3  a second concord on the same journal directory does not start, and the first goes on
#
#   test/e2e-stop.sh <workDir>
#
set -u

here=$(cd "$(dirname "$0")/.." && pwd)
work=${1:-$(mktemp -d)}
port=${CONCORD_PORT_E2E:-18668}
failures=0

\rm -rf "$work"; mkdir -p "$work/log1" "$work/log2" "$work/log3"

ok()     { echo "OK      $1"; }
failed() { echo "FAILED  $1"; failures=$((failures + 1)); }
check()  { if [ "$2" = "$3" ]; then ok "$1"; else failed "$1 (got '$2', expected '$3')"; fi; }

start()
{
  "$here/test/concordRun" --brokerUrl http://localhost:1 --port $port --journalDir "$work/journal" --sinks jsonl \
                 --pluginDir "$here/sinks" --jsonlFile "$work/records.jsonl" --logDir "$work/$1" $2 > "$work/$1.out" 2>&1 &
  pid=$!
  "$here/test/concordWait" $port "$work/$1" || echo "FAILED  concord on port $port not ready"
}

client()     # client <n>: notifications until concord is gone; "<entity id> <status> <curl's exit code>" per line
{
  local i=0 code
  while :; do
    i=$((i + 1))
    id="urn:ngsi-ld:T:c$1-$i"
    code=$(curl -s --max-time 10 -o /dev/null -w '%{http_code}' -X POST http://localhost:$port/notify/broker -H 'Content-Type: application/json' \
           -d "{\"id\":\"urn:x:n\",\"type\":\"Notification\",\"subscriptionId\":\"urn:x:s\",\"notifiedAt\":\"2026-12-21T00:00:00Z\",\"data\":[{\"id\":\"$id\",\"type\":\"T\",\"p\":{\"type\":\"Property\",\"value\":$i,\"modifiedAt\":\"2026-12-21T00:00:00.$(printf %06d $i)Z\"}}]}")
    rc=$?
    [ $rc = 7 ] && break          # could not connect: concord is gone, the notification never reached it
    echo "$id $code $rc"
  done > "$work/client$1"
}

start log1 "--testJournalDelay 300"      # each journal write held 300 ms: the stop lands in the middle of one
for c in 1 2 3 4; do client $c & done
sleep 1.5
kill -TERM $pid; wait $pid 2>/dev/null
wait

cat "$work"/client? > "$work/answers"

total=$(wc -l < "$work/answers" | tr -d ' ')
oks=$(command grep -c ' 200 0$' "$work/answers")
other=$(command grep -v -c ' 200 0$\| 503 0$' "$work/answers")
echo "        ($total notification(s): $oks answered 200, $(command grep -c ' 503 0$' "$work/answers") 503, $other no answer)"

start log2 ""
sleep 3
kill -TERM $pid; wait $pid 2>/dev/null

command grep -o '"entityId":"[^"]*"' "$work/records.jsonl" | cut -d'"' -f4 | sort -u > "$work/history"
kept=$(comm -12 <(command grep -v ' 200 0$' "$work/answers" | cut -d' ' -f1 | sort) "$work/history" | wc -l | tr -d ' ')
missing=$(comm -23 <(command grep ' 200 0$' "$work/answers" | cut -d' ' -f1 | sort) "$work/history" | wc -l | tr -d ' ')
check "1 nothing in the history without its 200" "$kept" 0
check "2 every 200 in the history"               "$missing" 0

#
# 3  one journal, one concord
#
start log1 ""
first=$pid
"$here/test/concordRun" --brokerUrl http://localhost:1 --port $((port + 1)) --journalDir "$work/journal" --sinks jsonl \
               --pluginDir "$here/sinks" --jsonlFile "$work/records2.jsonl" --logDir "$work/log3" > "$work/log3.out" 2>&1 &
second=$!
# Until it exits, or answers on its port (it started) - not a fixed time: under valgrind a start takes seconds
for i in $(seq 1 1200); do
  kill -0 $second 2>/dev/null || break
  curl -s -o /dev/null http://localhost:$((port + 1))/health && break
  sleep 0.1
done
if kill -0 $second 2>/dev/null; then secondState=running; kill -TERM $second; wait $second 2>/dev/null; else secondState=exited; fi
check "3 a second concord on the journal: it does not start" "$secondState" exited
check "3 it says why"         "$(command grep -c 'in use by another concord' "$work/log3/concord.log" 2>/dev/null)" 1
check "3 the first goes on"   "$(curl -s -o /dev/null -w '%{http_code}' http://localhost:$port/health)" 200
kill -TERM $first; wait $first 2>/dev/null

[ $failures = 0 ] && echo "e2e-stop: all OK" || echo "e2e-stop: $failures FAILED"
exit $failures
