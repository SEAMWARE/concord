# cornus - NGSI-LD history into data sinks

cornus subscribes to an NGSI-LD broker (any broker, through the standard API) and turns every change it is notified
of into flat records - one per attribute instance per change - that it delivers to sink plugins: Kafka, Parquet
files, a JSON-lines file (PostGIS to come). "cornus" is a working name.

A notification is answered (200) only once it is in cornus's journal, on disk. Each sink reads the journal from its
own place and moves on only when its write is durable. From the moment the journal holds a notification, a
duplicate is possible and a loss is not.

- **Language:** C, on the [cor-libs](https://github.com/SEAMWARE-cor/corLibs)
- **License:** [Apache License 2.0](LICENSE) - Copyright 2026 Seamware

## Build

The cor-libs are sibling checkouts (`../corRest`, `../corJson`, ...), built there - as for coraine and corCep.
The Kafka sink needs librdkafka; the parquet sink DuckDB (the release's `libduckdb.so` and `duckdb.h` under
`DUCKDB_DIR`, default `/usr/local`), and is built only where DuckDB is.

    make                  # cornus, sinks/jsonl.so, sinks/kafka.so, sinks/parquet.so
    make BUILD=debug      # -g -O0 and the traces
    make c17              # the C17 check
    make install          # /usr/local/bin/cornus, /usr/local/lib/cornus/sinks/

## Run

    cornus --brokerUrl http://broker:1026 --notifyUrl http://cornus-host:8668 \
           --journalDir /var/lib/cornus --sinks kafka --pluginDir /usr/local/lib/cornus/sinks \
           --kafkaBrokers kafka:9092

`cornus -U` lists every option, the sinks' included (each option also as `CORNUS_<OPTION>`).

### What is kept

| option | subscription |
|---|---|
| `--entityTypes "*"` (default) | `entities: [{"type": "*"}]` - every entity (TS 104-175's EntitySelector; local scope implied) |
| `--entityTypes A,B` | `entities: [{"type": "A"}, {"type": "B"}]` |
| `--selectionFile f.json` | a JSON array of selections (`entities`, `watchedAttributes`, `q`, `geoQ`, ...), one subscription each |

A broker that refuses `type "*"` gets its own entity types (`GET /types`) instead, followed at each check.

Each subscription asks for `notificationTrigger` entityCreated, entityUpdated and entityDeleted, the normalized
format with `sysAttrs`, no throttling, an endpoint `cooldown` (`--cooldown`, 1000 ms: after a failed notification
the broker sends none for that long - TS 104-175 5.2.6.6.1; without it, the broker's own default applies), and an `expiresAt` renewed while cornus runs. Its id is cornus's own
(`urn:ngsi-ld:Subscription:cornus:<source>:<n>`), so a restart takes it up again. `--tenants` names the tenants
(`-` is the default tenant beside named ones).

## The record

One per attribute instance per change. A notification carries every attribute of the entity; an attribute whose
`modifiedAt` did not move makes no record.

| member | |
|---|---|
| `key` | a hash of entity id, attribute, datasetId and the change's time - the same change has the same key |
| `op` | `updated`, `deleted` (an attribute instance, or the entity: no `attr`), `gap` |
| `source`, `tenant`, `entityId`, `entityType`, `attr`, `attrType`, `datasetId` | |
| `value` / `object` | from the member the attribute type puts it in (value, object, languageMap, vocab, json, valueList, objectList) |
| `geometry` | a GeoProperty's value, GeoJSON |
| `unitCode`, `subAttrs` | the sub-attributes as one JSON object |
| `observedAt`, `createdAt`, `modifiedAt`, `deletedAt`, `receivedAt` | ISO 8601, UTC, microseconds |

### Gaps

NGSI-LD has no notification replay: what a broker could not notify is not sent again. cornus writes a `gap` record
(`gapFrom` to `receivedAt`) where its history may have a hole:

- cornus was stopped: from the last subscription check before the stop to the first notification that comes through
  after the start - not to the start itself, because a broker that saw a notification fail sends none for the
  endpoint's cooldown;
- a subscription was found gone (deleted, or lost in a broker restart): it is created again, and the gap runs from
  the last check that found it to the next notification.

A broker that does not answer a check makes no gap: it says nothing about its subscriptions.

After a gap, the next notification of an entity gives a record for every attribute (nothing is known to be unchanged).

## The sinks

| sink | writes | durable when |
|---|---|---|
| `jsonl` | one JSON record per line, `--jsonlFile` | written and fdatasync'd |
| `kafka` | one message per record: key the entity id, value the JSON record; `--kafkaTopic`, or one topic per type (`--kafkaTopicPerType`) | every message acknowledged (idempotent producer, acks=all) |
| `parquet` | per batch, one zstd Parquet file per day: `--parquetDir`/`date=YYYY-MM-DD/part-<first key>.parquet`; the value in typed columns, the times TIMESTAMP WITH TIME ZONE | written, fsync'd, renamed, the directory fsync'd |

A batch that failed comes again. Kafka may then hold a message twice: a message of the failed attempt that Kafka
acknowledged late (same key). A Parquet file of the failed attempt is replaced, not added to (the same first record,
the same name). Small batches make small files: `--batchRecords` sets the most records in one.

A sink is a `.so` exporting `sinkRegister`, which fills a `CornusSinkDriver` (`sink/CornusSink.h`): options,
`init`, `write`, `close`. `write` returns 0 only when the batch is durable; anything else and the batch comes again.
A sink links none of the cor-libs, so the same `.so` is to load in coraine too.

## Tests

    test/e2e-jsonl.sh <dir>          # a create, an update, deletions - the records printed
    test/e2e-guarantees.sh <dir>     # each promise forced: a sink down, a restart, a torn journal, a full journal,
                                     # the broker down and back empty
    test/e2e-kafka.sh <dir>          # Kafka on localhost:9092 (docker container cornus-kafka), paused mid-run
    test/e2e-parquet.sh <dir>        # parquet beside jsonl, parquet down mid-run; read back with the duckdb CLI

Each starts a throwaway coraine (ramDB) on port 1036 - a copy of the binary named coraine-e2e, out of reach of a
`killall coraine` - and cornus on 8668.
