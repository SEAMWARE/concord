# Sinks

A sink takes the records and keeps them somewhere. Sinks are plugins - `<name>.so` in `--pluginDir` - loaded by
`--sinks`, comma-separated; each brings its own options (`concord --sinks kafka -U` lists them).

Every sink reads concord's journal from its own place: a slow or failed sink holds back no other. A sink moves on
only when its `write` reports the batch durable; a batch that failed comes again, with the same records, after a
wait that doubles from 1 s to 30 s. A sink added later starts with the oldest notification the journal still holds.

| sink | writes | durable when | a retried batch |
|---|---|---|---|
| [`kafka`](#kafka) | a message per record | every message acknowledged by all in-sync replicas | may leave a message twice (same key) |
| [`parquet`](#parquet) | a Parquet file per batch and day | the file written, fsync'd, renamed, its directory fsync'd | replaces its own file: no row added |
| [`jsonl`](#jsonl) | a JSON line per record, appended to one file | written and fdatasync'd | a partly written batch is written again: those lines twice (same key) |

Whatever the sink, a record's [`key`](records.md#members) is the same every time it is written: a reader that needs
each change exactly once removes duplicates by it. The other [duplicates](guarantees.md#duplicates) - after a gap or
a restart - come in batches of their own, in every sink.

## kafka

Each record is a message:

- **topic** - `--kafkaTopic` (`concord.records`); with `--kafkaTopicPerType`, `<kafkaTopic>.<entity type>` (a gap
  and a gapFilled record go to `--kafkaTopic`). A character Kafka does not allow in a topic name becomes `_`.
- **key** - the entity id, so that one entity's changes stay in one partition, in order; a gap and a gapFilled
  record's key is the source.
- **value** - the record as JSON, the same as the jsonl sink's line.

The producer is librdkafka's idempotent producer with `acks=all`. A batch is written when every message has been
acknowledged; `write` waits for that up to `--kafkaFlushTimeout`, and counts a batch not acknowledged by then as not
written. Its messages may still arrive later - then a retried batch puts them there twice.

`--kafkaConfig` passes librdkafka properties, `name=value,name=value`: `security.protocol`, `sasl.mechanism`,
`sasl.username`, `compression.type`, ... For a password, `CONCORD_KAFKACONFIG_FILE` reads them from a file
([options](options.md)). librdkafka's own messages go to concord's log.

Read it with Spark Structured Streaming (`spark.readStream.format("kafka")`), Flink's Kafka source, or Snowflake's
Kafka connector; or with an IVM engine that keeps views of it up to date ([Incremental views](ivm.md)).

## parquet

`--parquetDir` is a directory of the file system: a local disk, or a network or object store mounted as one (NFS,
an S3 bucket through a FUSE mount). concord does not write to S3 or HDFS through their own APIs.

A batch is written as one Parquet file (zstd) per day it covers - the day of `receivedAt`, UTC - in Hive's layout:

    <parquetDir>/date=2026-12-21/part-<key of the batch's first record>.parquet

A file is written under a temporary name (`.part-*.parquet.tmp`), fsync'd, renamed, and its directory fsync'd. A
batch that comes again starts with the same record, so its file has the same name and replaces the one of the failed
attempt, or the one written before a crash (a sink saves its cursor before it writes its next batch: at most that one
batch is written again). A retry adds no row.

The columns are the [record](records.md)'s members, with the value in typed columns:

| column | type | |
|---|---|---|
| `key`, `op`, `source`, `tenant`, `servicePath`, `scope`, `entityId`, `entityType`, `attr`, `attrType`, `datasetId` | VARCHAR | |
| `valueNumber` | DOUBLE | a number with a fraction or exponent |
| `valueInteger` | BIGINT | a number without |
| `valueBool` | BOOLEAN | |
| `valueText` | VARCHAR | a string, a VocabProperty's term |
| `valueJson` | VARCHAR | JSON text: an object, an array, a LanguageProperty's map, a JsonProperty, a List; several Relationship targets |
| `object` | VARCHAR | a Relationship's target |
| `geometry` | VARCHAR | a GeoProperty's value, GeoJSON text |
| `unitCode` | VARCHAR | |
| `subAttrs` | VARCHAR | JSON text |
| `observedAt`, `createdAt`, `modifiedAt`, `deletedAt`, `expiresAt`, `entityExpiresAt`, `receivedAt`, `gapFrom` | TIMESTAMP WITH TIME ZONE | microseconds, UTC (Parquet `isAdjustedToUTC`) |

`date` is not a column in the files: it is the directory's, and readers that know Hive partitioning add it.

    spark.read.parquet("/var/lib/concord/parquet")
    duckdb -c "SELECT * FROM read_parquet('/var/lib/concord/parquet/*/*.parquet', hive_partitioning = true)"

A file has at most `--batchRecords` rows; how many it has depends on how many changes were waiting. A quiet broker
makes small files. The sink is built on [DuckDB](https://duckdb.org)'s C library, and is built only where DuckDB is
([Building](building.md)).

## jsonl

Each record is a JSON object on a line of its own, appended to `--jsonlFile`; a batch is written and fdatasync'd. For
looking at what concord makes of a broker, for tests, and for anything that reads JSON lines -
`spark.read.json(...)`, `jq`, DuckDB's `read_json`.

A write that fails part-way leaves the lines it wrote; the batch comes again whole, so those lines are in the file
twice, with the same keys.

## Writing one

A sink is a shared library with one exported function, and needs none of concord's libraries:
[Writing a sink](writing-a-sink.md).
