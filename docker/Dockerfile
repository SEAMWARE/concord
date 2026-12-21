#
# cornus - NGSI-LD history from any broker into data sinks
#
#   docker/vendor-libs.sh                                  (the cor-libs, from the local clones)
#   docker build -f docker/Dockerfile -t cornus:local .
#   docker run -e CORNUS_BROKERURL=http://broker:1026 -e CORNUS_SINKS=parquet -v cornus:/var/lib/cornus cornus:local
#
# Every option is an environment variable: CORNUS_<OPTION> (doc/options.md). The image runs as user 8668, keeps
# its journal and the files of the file sinks in the volume /var/lib/cornus, and listens on 8668 (CORNUS_PORT).
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
ARG BASE_IMAGE=ubuntu:26.04

FROM ${BASE_IMAGE} AS builder

ARG DUCKDB_VERSION=2.0.1
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates curl unzip \
      libmicrohttpd-dev libssl-dev zlib1g-dev librdkafka-dev \
 && rm -rf /var/lib/apt/lists/*

#
# DuckDB, for the parquet sink: the release's shared library and header
#
RUN set -eux; \
    arch=$(dpkg --print-architecture); \
    curl -fsSL -o /tmp/duckdb.tgz "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb-shared-libs-linux-${arch}.tar.gz"; \
    mkdir -p /tmp/duckdb && tar -xzf /tmp/duckdb.tgz -C /tmp/duckdb; \
    cp /tmp/duckdb/duckdb.h /usr/local/include/; \
    cp /tmp/duckdb/libduckdb.so /usr/local/lib/; \
    ldconfig

#
# The cor-libs, as docker/vendor-libs.sh staged them, built side by side - cornus finds them at ..
#
WORKDIR /src
COPY docker/vendor/ /tmp/vendor/
RUN set -eux; \
    cat /tmp/vendor/MANIFEST.txt; \
    for lib in corBase corLog corAlloc corArgs corTree corJson corHttp corRest; do \
      tar -xf /tmp/vendor/$lib.tar -C /src; \
      make -C /src/$lib -j"$(nproc)" all; \
    done

COPY . /src/cornus
WORKDIR /src/cornus
ARG GIT_COMMIT=unknown
RUN make -j"$(nproc)" GIT_COMMIT=${GIT_COMMIT} \
 && make install PREFIX=/usr/local \
 && cornus --version


FROM ${BASE_IMAGE}

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates libmicrohttpd12t64 libssl3t64 zlib1g librdkafka1 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/bin/cornus           /usr/local/bin/cornus
COPY --from=builder /usr/local/lib/cornus/          /usr/local/lib/cornus/
COPY --from=builder /usr/local/lib/libduckdb.so     /usr/local/lib/libduckdb.so
COPY docker/cornus-health                           /usr/local/bin/cornus-health
RUN ldconfig && cornus --version

RUN groupadd --system --gid 8668 cornus \
 && useradd --system --uid 8668 --gid 8668 --home-dir /var/lib/cornus --no-create-home cornus \
 && mkdir -p /var/lib/cornus \
 && chown 8668:8668 /var/lib/cornus

USER 8668:8668
VOLUME /var/lib/cornus
EXPOSE 8668

#
# Logs to stdout (docker logs) as well as the file
#
ENV CORNUS_LOGTOSCREEN=true \
    CORNUS_LOGDIR=/var/lib/cornus

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s CMD ["/usr/local/bin/cornus-health"]
ENTRYPOINT ["/usr/local/bin/cornus"]
