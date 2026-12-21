#
# FILE            makefile
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# cornus - NGSI-LD history into data sinks
#
#   make                 cornus and the sink plugins (in this directory: cornus, sinks/<name>.so)
#   make BUILD=debug     -g -O0 and the traces (COR_T)
#   make install         $(PREFIX)/bin/cornus and $(PREFIX)/lib/cornus/sinks/*.so (PREFIX=/usr/local, DESTDIR for packaging)
#   make c17             the C17 check (the arm64 nightly builds with gcc 13 and -std=c17)
#   make test            the e2e tests (test/run.sh): coraine on the PATH
#   make docs            the documentation site into html/ (mkdocs, as Read the Docs builds it: warnings fail)
#   make clean
#
# Built on the cor-libs as coraine and corCep are: SIBLING checkouts (../corRest, ../corJson, ...) built there,
# `-I..` and the archives linked by path. COR_LIBS=<dir> for checkouts elsewhere.
#
# A sink plugin links none of the cor-libs: it logs through the host (CornusSinkHost) and its options are plain
# CorArg data. So the same .so loads in cornus and in coraine.
#
CC          = gcc
COR_LIBS   ?= ..
PREFIX     ?= /usr/local
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
DESTDIR    ?=
BUILD      ?= release

ifeq ($(BUILD),debug)
  OPT       = -g -O0 -DCOR_T_ON
else
  OPT       = -O2
endif

CFLAGS      = $(OPT) -Wall -Werror -Wundef -Wno-format-truncation -fstack-protector-strong -Isink -I$(COR_LIBS) -MMD -MP -DCORNUS_PLUGIN_DIR='"$(PREFIX)/lib/cornus/sinks"' -DCORNUS_GIT_COMMIT='"$(GIT_COMMIT)"' $(EXTRA_CFLAGS)
OBJDIR      = obj/$(BUILD)
PICDIR      = obj/$(BUILD)-pic

SOURCES     = src/cornus.c src/journal.c src/envelope.c src/receiver.c src/isoTime.c src/flatten.c src/sinks.c src/subs.c
OBJECTS     = $(SOURCES:src/%.c=$(OBJDIR)/%.o)

#
# Link order: a library before the ones it uses
#
COR_ARCHIVES = $(COR_LIBS)/corRest/libcorRest.a   \
               $(COR_LIBS)/corHttp/libcorHttp.a   \
               $(COR_LIBS)/corJson/libcorJson.a   \
               $(COR_LIBS)/corTree/libcorTree.a   \
               $(COR_LIBS)/corArgs/libcorArgs.a   \
               $(COR_LIBS)/corLog/libcorLog.a     \
               $(COR_LIBS)/corAlloc/libcorAlloc.a \
               $(COR_LIBS)/corBase/libcorBase.a

#
# corRest's archive carries the HTTP server it was built with (COR_HTTP_SERVER): libmicrohttpd's, or corHttp's.
# cornus serves with corHttp itself and uses only corRest's client, but the archive's server objects come along.
#
COR_HTTP_SERVER ?= mhd
ifeq ($(COR_HTTP_SERVER),mhd)
  HTTP_SERVER_LIBS = -lmicrohttpd
else
  HTTP_SERVER_LIBS =
endif

LIBS        = -Wl,--start-group $(COR_ARCHIVES) -Wl,--end-group $(HTTP_SERVER_LIBS) -lssl -lcrypto -lz -ldl -lpthread -lm

#
# The sinks
#
SINKS       = jsonl kafka
SINK_COMMON = sink/cornusRecordJson.c
KAFKA_LIBS  = $(shell pkg-config --libs rdkafka 2>/dev/null || echo -lrdkafka)

#
# The parquet sink needs DuckDB (the release's libduckdb.so and duckdb.h, under DUCKDB_DIR); built only where it is
#
DUCKDB_DIR ?= /usr/local
ifneq ($(wildcard $(DUCKDB_DIR)/include/duckdb.h),)
  SINKS += parquet
endif

all: cornus $(SINKS:%=sinks/%.so)

cornus: $(OBJECTS) $(COR_ARCHIVES)
	$(CC) $(EXTRA_LDFLAGS) -o $@ $(OBJECTS) $(LIBS)

$(OBJDIR)/%.o: src/%.c
	@mkdir -p $(OBJDIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(PICDIR)/%.o: plugins/*/%.c
	@mkdir -p $(PICDIR)
	$(CC) $(CFLAGS) -fPIC -fvisibility=hidden -c $< -o $@

$(PICDIR)/cornusRecordJson.o: sink/cornusRecordJson.c
	@mkdir -p $(PICDIR)
	$(CC) $(CFLAGS) -fPIC -fvisibility=hidden -c $< -o $@

sinks/jsonl.so: $(PICDIR)/jsonlSink.o $(PICDIR)/cornusRecordJson.o
	@mkdir -p sinks
	$(CC) $(EXTRA_LDFLAGS) -shared -o $@ $^

sinks/kafka.so: $(PICDIR)/kafkaSink.o $(PICDIR)/cornusRecordJson.o
	@mkdir -p sinks
	$(CC) $(EXTRA_LDFLAGS) -shared -o $@ $^ $(KAFKA_LIBS)

$(PICDIR)/parquetSink.o: plugins/parquet/parquetSink.c
	@mkdir -p $(PICDIR)
	$(CC) $(CFLAGS) -I$(DUCKDB_DIR)/include -fPIC -fvisibility=hidden -c $< -o $@

sinks/parquet.so: $(PICDIR)/parquetSink.o
	@mkdir -p sinks
	$(CC) $(EXTRA_LDFLAGS) -shared -o $@ $^ -L$(DUCKDB_DIR)/lib -Wl,-rpath,$(DUCKDB_DIR)/lib -lduckdb

install: all
	mkdir -p $(DESTDIR)$(PREFIX)/bin $(DESTDIR)$(PREFIX)/lib/cornus/sinks
	cp -p cornus $(DESTDIR)$(PREFIX)/bin/cornus
	cp -p $(SINKS:%=sinks/%.so) $(DESTDIR)$(PREFIX)/lib/cornus/sinks/

c17:
	$(MAKE) BUILD=c17 EXTRA_CFLAGS="-std=c17 -D_GNU_SOURCE $(EXTRA_CFLAGS)" all

test: all
	test/run.sh

docs:
	mkdocs build --strict

clean:
	rm -rf obj sinks cornus

.PHONY: test docs all install c17 clean

-include $(wildcard obj/*/*.d)
