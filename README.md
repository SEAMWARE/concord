# concord

[![FIWARE Core Context Management](https://fiware.github.io/catalogue/badges/chapters/core.svg)](https://www.fiware.org/developers/catalogue/)
[![License badge](https://img.shields.io/github/license/SEAMWARE/concord.svg)](https://opensource.org/licenses/Apache-2.0)
[![Container badge](https://img.shields.io/badge/quay.io-seamware%2Fconcord-grey?logo=red%20hat&labelColor=EE0000)](https://quay.io/repository/seamware/concord)
[![Support badge](https://img.shields.io/badge/support-github%20issues-orange.svg?logo=github)](https://github.com/SEAMWARE/concord/issues)
[![Stack Overflow badge](https://img.shields.io/badge/tag-fiware-orange.svg?logo=stackoverflow)](https://stackoverflow.com/questions/tagged/fiware)
[![NGSI-LD badge](https://img.shields.io/badge/NGSI-LD-red.svg)](https://www.etsi.org/technical-groups/data/)
<br/>
[![CI badge](https://github.com/SEAMWARE/concord/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SEAMWARE/concord/actions/workflows/ci.yml)
[![Documentation badge](https://img.shields.io/readthedocs/fiware-concord.svg)](https://fiware-concord.readthedocs.io/en/latest/?badge=latest)

**concord keeps the history of an NGSI-LD broker.** It subscribes to any NGSI-LD broker through the standard API,
takes every change the broker notifies, and delivers it as flat records - one per attribute that changed; an unchanged
attribute writes nothing - to data sinks: **Kafka** topics, **Parquet** files, **JSON lines**. The sinks are where the
history is stored; Spark, Flink, Snowflake, DuckDB or a data lake read it from there.

- **Nothing lost once taken.** A notification is answered only when it is on disk, in concord's journal; each sink
  moves on only when its write is durable. Where the history may have a hole - concord down, a subscription lost, a
  notification refused - a gap record says so, with its start and end; where the broker keeps history (its temporal
  API), concord fills the gap from it.
- **One record per change**, with a key that is the same every time: duplicates are harmless.
- **Any broker** - concord needs nothing beyond NGSI-LD subscriptions, or NGSIv2's.
- **Sinks are plugins** with a small C interface.

Facts:

- **Version:** 0.1.0, released 2026-12-24 - see the [changelog](CHANGELOG.md)
- **Language / build:** C, `make`, on the [cor-libs](https://github.com/SEAMWARE-cor)
- **License:** [Apache License 2.0](LICENSE) - Copyright 2026 Seamware

This project is part of [FIWARE](https://www.fiware.org/). For more information check the FIWARE Catalogue entry
for [Core Context Management](https://github.com/FIWARE/catalogue/tree/master/core).

Questions, bugs and feature requests: [GitHub issues](https://github.com/SEAMWARE/concord/issues). General FIWARE
questions also reach people under the [`fiware`](https://stackoverflow.com/questions/tagged/fiware) tag on Stack
Overflow.

---

## Table of contents

- [Quick start](#quick-start)
- [Install](#install)
- [Usage](#usage)
- [API](#api)
- [Documentation](#documentation)
- [Testing](#testing)
- [Contributing](#contributing)
- [License](#license)

## Quick start

A broker, concord and a Parquet history, with Docker Compose:

    docker/vendor-libs.sh                                  # the cor-libs from clones beside this one
    docker build -f docker/Dockerfile -t concord:local .
    docker compose -f docker/docker-compose.yml up -d

    curl localhost:1026/ngsi-ld/v1/entities -H 'Content-Type: application/json' \
         -d '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temperature":{"type":"Property","value":20}}'
    docker compose -f docker/docker-compose.yml exec concord cat /var/lib/concord/records.jsonl

The whole walk-through, with the Parquet files read back: [Quick start](doc/quick-start.md).

## Install

- **Docker:** `docker/Dockerfile` - every sink, user 8668, state in the volume `/var/lib/concord`, every option an
  environment variable ([Installation](doc/installation.md)).
- **From source:** `make && make install`, with the cor-libs cloned beside concord ([Building](doc/building.md)).

## Usage

    concord --brokerUrl http://broker:1026 --notifyUrl http://concord-host:8668 \
           --journalDir /var/lib/concord --sinks parquet,kafka \
           --parquetDir /data/history --kafkaBrokers kafka:9092

- **What is kept:** every entity (`--entityTypes "*"`, the default), a list of types, or selections with `q`,
  `geoQ`, `watchedAttributes` ([selections](doc/selections.md)).
- **Every option** is also `CONCORD_<OPTION>` in the environment ([options](doc/options.md)); `concord -U` lists them.
- **The records** and their columns: [The record](doc/records.md), [Sinks](doc/sinks.md).
- **What "no loss" means**, gaps and duplicates: [Guarantees](doc/guarantees.md).

## API

concord is a client of the NGSI-LD API (ETSI GS CIM 009, now TS 104-175 and TS 104-176): it creates subscriptions
on the broker and takes the broker's notifications ([Brokers](doc/brokers.md) lists what it uses). Its own HTTP
interface is the notification endpoint, `POST /notify/<source>`, and `GET /health`
([Operating concord](doc/operations.md#what-to-watch)). For developers, its interface is the sink plugin's:
[Writing a sink](doc/writing-a-sink.md).

## Documentation

[fiware-concord.readthedocs.io](https://fiware-concord.readthedocs.io) - the same pages as [`doc/`](doc/index.md).

## Testing

    make test
    make valgrind

runs the end-to-end tests against a throwaway coraine broker: each promise forced - a sink down, a restart, a torn
journal, a full journal, the broker gone - and checked in the sinks ([Testing](doc/testing.md)). `make valgrind` runs
the same with concord under valgrind: a leak or a memory error fails the test.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) - the CLA, the code style, and the one rule that matters most: a change in
behaviour comes with the test that failed without it. [Code of conduct](CODE_OF_CONDUCT.md),
[security policy](SECURITY.md), [roadmap](doc/roadmap.md).

## License

concord is licensed under the [Apache License 2.0](LICENSE).

© 2026 Seamware
