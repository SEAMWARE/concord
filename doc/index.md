# cornus

[![FIWARE Core Context Management](https://fiware.github.io/catalogue/badges/chapters/core.svg)](https://www.fiware.org/developers/catalogue/)
[![License badge](https://img.shields.io/github/license/SEAMWARE/cornus.svg)](https://opensource.org/licenses/Apache-2.0)

> "cornus" is a working name: the project's name is not decided yet, and the repository, the program, its
> `CORNUS_*` variables and the sink interface's names will change with it.

**cornus keeps the history of an NGSI-LD broker.** It subscribes to the broker through the standard NGSI-LD API,
takes every change the broker notifies, and delivers it as flat records - one per attribute that changed; an
unchanged attribute writes nothing - to data sinks: Kafka topics, Parquet files, JSON lines. The sinks are where the
history is stored; Spark, Flink, Snowflake, DuckDB, a GIS or a data lake read it from there.

- **Any NGSI-LD broker.** cornus needs nothing from a broker beyond NGSI-LD subscriptions (TS 104-175); what it
  relies on is listed in [Brokers](brokers.md).
- **Nothing lost once taken.** A notification is answered only when it is on disk, in cornus's journal; each sink
  moves on only when its write is durable. Where the history may have a hole - cornus down, a subscription lost - a
  gap record says so, with its start and end. [What "no loss" means](guarantees.md), exactly.
- **One record per change.** A notification carries every attribute of an entity; cornus keeps the ones whose
  `modifiedAt` moved. A record has the entity, the attribute, its value in a typed member, the geometry of a
  GeoProperty, the sub-attributes and every timestamp. [The record](records.md).
- **Sinks are plugins.** A sink is a shared library with a small C interface and none of cornus's libraries inside -
  [writing one](writing-a-sink.md) is a few hundred lines.
- **One process, written in C**, on the same libraries as the [coraine](https://coraine.readthedocs.io) broker.

## Where cornus sits

```text
   applications, IoT Agents
            │ NGSI-LD
            ▼
   ┌─────────────────┐   subscriptions (created and kept by cornus)    ┌───────────────────────────────┐
   │  NGSI-LD broker │ ──────────── notifications ─────────────────▶ │ cornus                        │
   │  (any)          │                                                 │  receiver → journal (on disk) │
   └─────────────────┘                                                 │  → records → sinks            │
                                                                       └──────┬──────────┬─────────┬───┘
                                                                              │          │         │
                                                                            Kafka     Parquet    JSON lines
                                                                              │          │
                                                              Spark, Flink, Snowflake   Spark, DuckDB, a data lake
```

In the FIWARE architecture cornus is a context-data connector in the **Core Context Management** chapter, with
Draco, Cosmos and QuantumLeap: it turns the context a broker holds into its history, kept elsewhere. It talks to the
broker only through the NGSI-LD API - or NGSIv2's - so any broker of the chapter can be its source.

## Where to start

- [Quick start](quick-start.md) - a broker, cornus and a Parquet history in three commands
- [Installation & Administration](installation.md) - standalone, Docker, configuration
- [Command-line options](options.md) - every option, with its environment variable
- [Design](design.md) - how it works inside

## Support

Questions, bugs and feature requests: [GitHub issues](https://github.com/SEAMWARE/cornus/issues). General FIWARE
questions also reach people under the [`fiware`](https://stackoverflow.com/questions/tagged/fiware) tag on Stack
Overflow.

cornus is Apache 2.0 licensed - Copyright 2026 Seamware.
