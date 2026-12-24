#!/bin/bash
#
# FILE            run.sh - every e2e test, one after the other (make test)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Needs coraine on the PATH (each test runs a copy of it as its broker, on port 1036) and the ports 8668-8669 free.
# The parquet test runs where sinks/parquet.so was built; the kafka test where a Kafka answers on localhost:9092 in
# the docker container KAFKA_CONTAINER (default concord-kafka); the IVM test where, beside that Kafka, a RisingWave
# answers (RISINGWAVE_HOST:RISINGWAVE_PORT, default localhost:4566); the NGSIv2 test runs against coraine (its ngsiv2 API
# plugin) and, where Docker runs, against Orion - otherwise each is skipped, and said so.
#
#   test/run.sh [workDir]        (default: a new directory under /tmp; each test's files in a sub-directory)
#
set -u

here=$(cd "$(dirname "$0")" && pwd)
work=${1:-$(mktemp -d)}
failed=""

command -v coraine > /dev/null || { echo "run.sh: coraine is not on the PATH"; exit 1; }

for t in guarantees keys stop order subattrs fill v2-fill v2 v2-orion parquet kafka ivm; do
  if [ $t = parquet ] && [ ! -f "$here/../sinks/parquet.so" ]; then
    echo "=== e2e-$t: SKIPPED (no sinks/parquet.so - DuckDB not found at build time)"; continue
  fi
  if [ $t = ivm ] && ! { docker exec "${KAFKA_CONTAINER:-concord-kafka}" true 2> /dev/null &&
                         psql -h "${RISINGWAVE_HOST:-localhost}" -p "${RISINGWAVE_PORT:-4566}" -U root -d dev -tAc "SELECT 1" > /dev/null 2>&1; }; then
    echo "=== e2e-$t: SKIPPED (no Kafka container ${KAFKA_CONTAINER:-concord-kafka}, or no RisingWave on ${RISINGWAVE_HOST:-localhost}:${RISINGWAVE_PORT:-4566})"; continue
  fi
  if [ $t = kafka ] && ! docker exec "${KAFKA_CONTAINER:-concord-kafka}" true 2> /dev/null; then
    echo "=== e2e-$t: SKIPPED (no Kafka container ${KAFKA_CONTAINER:-concord-kafka})"; continue
  fi

  if [ $t = v2-orion ] && ! docker info > /dev/null 2>&1; then
    echo "=== e2e-v2 (orion): SKIPPED (no Docker)"; continue
  fi

  echo "=== e2e-$t"
  case $t in
    v2)        "$here/e2e-v2.sh" "$work/$t" coraine; rc=$?
               if [ $rc = 77 ]; then echo "=== e2e-v2 (coraine): SKIPPED (no ngsiv2 API plugin)"; elif [ $rc != 0 ]; then failed="$failed $t"; fi ;;
    v2-orion)  "$here/e2e-v2.sh" "$work/$t" orion   || failed="$failed $t" ;;
    *)         "$here/e2e-$t.sh" "$work/$t"         || failed="$failed $t" ;;
  esac
done

echo
[ -z "$failed" ] && echo "all e2e tests passed (files in $work)" || { echo "FAILED:$failed (files in $work)"; exit 1; }
