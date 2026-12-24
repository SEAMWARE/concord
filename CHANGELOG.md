# Changelog

The changes of each release that a user would notice. The coming release's entries are files in
[`changelog.d/`](changelog.d/README.md) until it is made; `tools/changelog.sh` shows them as its section.

## 0.1.0 — 2026-12-24

The first release.

**concord keeps the history of an NGSI-LD broker.** It subscribes to the broker through the standard API, takes every
change the broker notifies, and writes it as flat records - one per attribute that changed - to data sinks: Kafka
topics, Parquet files, JSON lines. The sinks are where the history is kept; Spark, Flink, Snowflake, DuckDB, a GIS or a
data lake read it from there. ([Overview](doc/index.md), [Quick start](doc/quick-start.md))

- **Any broker.** concord needs nothing from a broker but NGSI-LD subscriptions (TS 104-175), or NGSIv2's
  (`--ngsi v2`); it is tested against coraine and, for NGSIv2, Orion 4.5.0. It creates its subscriptions and keeps
  them: everything, a list of entity types, or selections with `q`, `geoQ` and `watchedAttributes`, per tenant.
  ([Selections](doc/selections.md), [Brokers](doc/brokers.md))
- **Nothing lost once taken.** A notification is answered only when it is on disk, in concord's journal; each sink has
  its own position in the journal and moves on only when its write is durable - a sink that is down catches up, with
  none of the records twice. Where the history may have a hole - concord down, a subscription lost, a notification
  refused or undelivered - a gap record says so, with its start and end. ([What "no loss" means](doc/guarantees.md))
- **Gaps filled from the broker's history.** Where the broker keeps history (its temporal API), concord fills a gap
  when it closes: the attribute changes, the attributes and entities deleted, what expired - NGSIv2 selections too,
  from coraine's history - each with the record and key its notification would have given, then a `gapFilled`
  record. ([Filling a gap](doc/guarantees.md#filling-a-gap))
- **One record per change, the same key every time.** A record holds the entity, the attribute and its instance, the
  value in a typed member (a Relationship's targets, a GeoProperty's geometry), the sub-attributes, every time the
  broker gives (`observedAt`, `createdAt`, `modifiedAt`, `deletedAt`, `expiresAt`), the entity's Scope and expiry, and
  NGSIv2's service path. Its key is a hash of what names the change: a duplicate - a notification sent twice, a
  change both notified and filled - has the same key, and is harmless. Changes that arrive out of order are all
  written. ([The record](doc/records.md))
- **Three sinks, as plugins.** `kafka` (messages keyed by entity), `parquet` (typed columns, a directory per day) and
  `jsonl`. A sink is a shared library with a small C interface. ([Sinks](doc/sinks.md),
  [Writing a sink](doc/writing-a-sink.md))
- **Incremental views.** The Kafka topic is an IVM engine's input: `doc/ivm/risingwave.sql` keeps, in RisingWave, each
  change once, each attribute instance's value now and each gap, up to date as concord writes.
  ([Incremental views](doc/ivm.md))
- **Running it.** One process, written in C. The image is `quay.io/seamware/concord:0.1.0`, with a Docker Compose
  file for a broker and concord. `GET /health` reports each sink's position, backlog and failures; every option is
  also an environment variable (`CONCORD_*`). ([Installation & Administration](doc/installation.md),
  [Operating concord](doc/operations.md))
- **Tested end to end** against real brokers and sinks, every promise forced - a sink down, a restart, a torn or full
  journal, the broker gone - and again with concord under valgrind: no leak, no memory error.
  ([Testing](doc/testing.md))

**What comes next** ([Roadmap](doc/roadmap.md)): a PostGIS sink and GeoParquet for GIS tools; the parquet sink on
object storage (S3) and with fewer, larger files; IVM recipes for Materialize, Flink SQL and Feldera; the tests
against more brokers; Prometheus metrics; credentials toward the broker and for its notifications; more than one
instance. After that: the sink interface shared with the coraine broker, MQTT notifications, Snowflake, `.deb`
packages and arm64 images.

The changes made while concord was written, before this release: [the development log](doc/history/before-0.1.0.md).

---

