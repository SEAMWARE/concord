#!/bin/bash
#
# FILE            run.sh - every e2e test, one after the other (make test)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Needs coraine on the PATH (each test runs a copy of it as its broker, on port 1036) and the ports 8668-8669 free.
# The parquet test runs where sinks/parquet.so was built; the kafka test where a Kafka answers on localhost:9092 in
# the docker container KAFKA_CONTAINER (default cornus-kafka) - otherwise each is skipped, and said so.
#
#   test/run.sh [workDir]        (default: a new directory under /tmp; each test's files in a sub-directory)
#
set -u

here=$(cd "$(dirname "$0")" && pwd)
work=${1:-$(mktemp -d)}
failed=""

command -v coraine > /dev/null || { echo "run.sh: coraine is not on the PATH"; exit 1; }

for t in guarantees keys stop parquet kafka; do
  if [ $t = parquet ] && [ ! -f "$here/../sinks/parquet.so" ]; then
    echo "=== e2e-$t: SKIPPED (no sinks/parquet.so - DuckDB not found at build time)"; continue
  fi
  if [ $t = kafka ] && ! docker exec "${KAFKA_CONTAINER:-cornus-kafka}" true 2> /dev/null; then
    echo "=== e2e-$t: SKIPPED (no Kafka container ${KAFKA_CONTAINER:-cornus-kafka})"; continue
  fi

  echo "=== e2e-$t"
  "$here/e2e-$t.sh" "$work/$t" || failed="$failed $t"
done

echo
[ -z "$failed" ] && echo "all e2e tests passed (files in $work)" || { echo "FAILED:$failed (files in $work)"; exit 1; }
