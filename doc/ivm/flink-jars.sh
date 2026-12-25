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
# against its SHA-1 (Maven Central's, kept here): one already there and good is kept, without asking Maven Central;
# a download that fails is tried 5 more times.
#
set -u

dir=${1:?usage: flink-jars.sh <dir>}
mkdir -p "$dir" || exit 1
maven=https://repo1.maven.org/maven2
failed=0

while read -r sha1 path; do
  jar=$dir/$(basename "$path")
  [ -f "$jar" ] && [ "$(sha1sum < "$jar" | cut -d' ' -f1)" = "$sha1" ] && continue
  curl -sSf --retry 5 --retry-all-errors -o "$jar" "$maven/$path" && [ "$(sha1sum < "$jar" | cut -d' ' -f1)" = "$sha1" ] \
    || { echo "flink-jars.sh: $path not fetched, or not as its SHA-1 says" >&2; \rm -f "$jar"; failed=1; }
done <<'EOF'
db882e3a71371b4d9bad018457eda5d49642a85b org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar
83eebccda65eb2312220e8d0f0c8207d41f32327 org/apache/flink/flink-connector-jdbc-core/4.1.0-2.2/flink-connector-jdbc-core-4.1.0-2.2.jar
b068b8e0e84a7a888d3a47427f26762dbf5fd6bf org/apache/flink/flink-connector-jdbc-postgres/4.1.0-2.2/flink-connector-jdbc-postgres-4.1.0-2.2.jar
b914f940d45e3a661e9faab38b0091f432b65c27 org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar
27c2e02ad51d2777c980ab86f76f61374f2bd98b io/openlineage/openlineage-java/1.32.0/openlineage-java-1.32.0.jar
8ce03a88284448529a8004eb676b5f3ac53cd37d io/openlineage/openlineage-sql-java/1.32.0/openlineage-sql-java-1.32.0.jar
EOF

exit $failed
