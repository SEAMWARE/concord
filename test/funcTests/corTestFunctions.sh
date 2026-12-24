#
# FILE            corTestFunctions.sh - concord's verbs for corTest (sourced before each test)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# The tests are the e2e scripts in test/, one .test each: `corTest` runs them, `corTest --vt` runs them with concord
# under valgrind (test/concordRun reads the variables corTest sets).
#

#
# e2eRun <script> [arg ...] - test/e2e-<script>.sh, in the work directory /tmp/concordTest/<script><args>; prints
# the script's FAILED lines and its exit code (the compared output). Its whole output is in <work>.log.
#
e2eRun()
{
  local name=$1; shift
  local work="/tmp/concordTest/$name${1:+-$1}"
  \rm -rf "$work" "$work.log"
  mkdir -p "$work"
  "test/e2e-$name.sh" "$work" "$@" > "$work.log" 2>&1
  local rc=$?
  awk '/^FAILED/' "$work.log"
  echo "e2e-$name${1:+ ($1)}: exit code $rc"

  #
  # Under --vt each concord a script starts writes a report, and corTest judges those it finds - none found, it has
  # nothing to fail: a valgrind that did not run (test/concordRun not used, valgrind missing) would pass silently
  #
  if [ "${COR_VALGRIND:-0}" = 1 ] && ! ls "${COR_VALGRIND_LOG}".*.vg > /dev/null 2>&1; then
    echo "no valgrind report (${COR_VALGRIND_LOG}.*.vg): concord did not run under valgrind"
  fi
}
