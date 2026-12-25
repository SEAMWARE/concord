#!/bin/bash
#
# FILE            flink-jars.sh - the jars doc/ivm/flink.sql needs in Flink's lib directory, from Maven Central
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
#   doc/ivm/flink-jars.sh <dir>
#
# For Flink 2.2: the Kafka connector, the JDBC connector (core and PostgreSQL), PostgreSQL's driver, and the two
# OpenLineage jars the JDBC connector needs (its POM's compile dependencies; without them a job that writes a JDBC
# table fails at submission: ClassNotFoundException io.openlineage.client.utils.jdbc.JdbcExtractor). Each checked
# against Maven Central's SHA-1; one already there and good is kept.
#
set -u

dir=${1:?usage: flink-jars.sh <dir>}
mkdir -p "$dir" || exit 1
maven=https://repo1.maven.org/maven2
failed=0

for path in org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar \
            org/apache/flink/flink-connector-jdbc-core/4.1.0-2.2/flink-connector-jdbc-core-4.1.0-2.2.jar \
            org/apache/flink/flink-connector-jdbc-postgres/4.1.0-2.2/flink-connector-jdbc-postgres-4.1.0-2.2.jar \
            org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
            io/openlineage/openlineage-java/1.32.0/openlineage-java-1.32.0.jar \
            io/openlineage/openlineage-sql-java/1.32.0/openlineage-sql-java-1.32.0.jar; do
  jar=$dir/$(basename "$path")
  sha1=$(curl -sf "$maven/$path.sha1" | cut -c1-40)
  [ -n "$sha1" ] || { echo "flink-jars.sh: no SHA-1 for $path" >&2; failed=1; continue; }
  [ -f "$jar" ] && [ "$(sha1sum < "$jar" | cut -d' ' -f1)" = "$sha1" ] && continue
  curl -sf -o "$jar" "$maven/$path" && [ "$(sha1sum < "$jar" | cut -d' ' -f1)" = "$sha1" ] \
    || { echo "flink-jars.sh: $path not fetched, or not as its SHA-1 says" >&2; \rm -f "$jar"; failed=1; }
done

exit $failed
