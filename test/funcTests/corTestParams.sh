#
# FILE            corTestParams.sh - what this machine has for concord's tests (sourced by corTest)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# COR_TEST_FEATURES, matched against a test's REQUIRE_FEATURE: line - a test whose needs are not here is left out of
# the run, and the line below says what was found:
#   parquet      sinks/parquet.so was built (DuckDB found at build time)
#   kafka        a Kafka in the docker container KAFKA_CONTAINER (default concord-kafka), on localhost:9092
#   risingwave   a RisingWave answering psql on RISINGWAVE_HOST:RISINGWAVE_PORT (default localhost:4566)
#   materialize  a Materialize answering psql on MATERIALIZE_HOST:MATERIALIZE_PORT (default localhost:6875)
#   feldera      a Feldera answering its REST API on FELDERA_URL (default http://localhost:8080)
#   docker       docker runs (Orion's container, for the NGSIv2 test against Orion)
#
COR_TEST_FEATURES="base"
[ -f sinks/parquet.so ] && COR_TEST_FEATURES="$COR_TEST_FEATURES parquet"
docker exec "${KAFKA_CONTAINER:-concord-kafka}" true > /dev/null 2>&1 && COR_TEST_FEATURES="$COR_TEST_FEATURES kafka"
psql -h "${RISINGWAVE_HOST:-localhost}" -p "${RISINGWAVE_PORT:-4566}" -U root -d dev -tAc "SELECT 1" > /dev/null 2>&1 &&
  COR_TEST_FEATURES="$COR_TEST_FEATURES risingwave"
psql -h "${MATERIALIZE_HOST:-localhost}" -p "${MATERIALIZE_PORT:-6875}" -U materialize -d materialize -tAc "SELECT 1" > /dev/null 2>&1 &&
  COR_TEST_FEATURES="$COR_TEST_FEATURES materialize"
curl -sf "${FELDERA_URL:-http://localhost:8080}/healthz" > /dev/null 2>&1 && COR_TEST_FEATURES="$COR_TEST_FEATURES feldera"
docker info > /dev/null 2>&1 && COR_TEST_FEATURES="$COR_TEST_FEATURES docker"
export COR_TEST_FEATURES
echo "concord's tests: this machine has: $COR_TEST_FEATURES" >&2
