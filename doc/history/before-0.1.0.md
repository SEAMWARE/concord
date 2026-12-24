# Before 0.1.0: the development log

What changed while concord was written, before its first release - the entries the pull requests left in
`changelog.d/`, as they were. A version, an ABI or a name mentioned here was never released: 0.1.0 is the first, and
[the changelog](https://github.com/SEAMWARE/concord/blob/main/CHANGELOG.md) says what it is.

## New

- concord: NGSI-LD history from any broker into data sinks. Subscriptions created and kept on the broker
  (everything, a list of entity types, or selections with `q`, `geoQ`, `watchedAttributes`); each notification
  journalled on disk before the broker gets its 200; flat records, one per attribute instance per change, with
  deletions and gap records; a cursor per sink.
  ([Overview](../index.md))
- The sinks `kafka`, `parquet` and `jsonl`, as plugins with a C interface of their own.
  ([Sinks](../sinks.md))
- `concord --version` (`-V`): the version, the commit it was built from, and the sink interface's version.
  ([Command-line options](../options.md))
- `GET /health` reports each sink: its position in the journal, its backlog, the writes failed in a row, the last
  write that went through.
  ([Operating concord](../operations.md#what-to-watch))
- The Docker image (`docker/Dockerfile`) and `docker/docker-compose.yml`: a broker and concord, Kafka with
  `--profile kafka`.
  ([Installation](../installation.md))
- NGSIv2: `--ngsi v2`, or a selection's `"ngsi": "v2"`, subscribes through NGSIv2 - two subscriptions per selection
  (changes, deletions), found again after a restart by their description, made active again when they are not, with
  a gap. Tested with coraine's `ngsiv2` API plugin and with Orion 4.5.0.
  ([Selections](../selections.md#ngsiv2), [Brokers](../brokers.md#ngsiv2))
- The record's `servicePath` (NGSIv2's `Fiware-ServicePath`), in every sink: a column of the parquet sink, a member
  of the jsonl and kafka sinks' JSON. An NGSIv2 entity's keys include its service path and type.
  ([The record](../records.md#ngsiv2))
- A gap is filled from the broker's history: when a gap closes, concord asks the broker's temporal API
  (`GET /ngsi-ld/v1/temporal/entities`, by `modifiedAt`) for the gap's attribute changes, writes them as records with
  the keys their notifications would have given, and then a `gapFilled` record with the gap's `gapFrom` and
  `receivedAt`. Entity deletions are not filled. `--gapMargin` (1 s) widens the time
  asked for on each side, `--noGapFill` turns filling off. A fill cut short by a stop runs again at the next start.
  ([Filling a gap](../guarantees.md#filling-a-gap))
- An NGSIv2 selection's gap is filled from coraine's history, through the NGSI-LD temporal API: each attribute change
  of the gap is made the NGSIv2 notification it would have been (service path from the entity's Scope, attribute
  types, metadata, times in milliseconds) and written as the notification's record, with its key. A condition with an
  `expression` (`q`, `mq`, a geo-query) is not filled. ([NGSIv2](../guarantees.md#ngsiv2))
- The record's `scope`: an NGSI-LD entity's Scope when the change was notified (several comma-separated), on each of
  its records as its id and type are - a member of the jsonl and kafka sinks' JSON, a column of the parquet sink.
  ([The record](../records.md#members))
- A gap's entity deletions are filled, NGSI-LD's and NGSIv2's, where the broker's temporal answer gives the entity's
  `deletedAt` (coraine). ([Filling a gap](../guarantees.md#filling-a-gap))
- The record's `expiresAt` (the attribute instance's) and `entityExpiresAt` (the entity's, on each of its records as
  its Scope is), NGSI-LD's, filled from the history as the notifications give them (the entity's from coraine's
  `expiresAtHistory`). An expiry itself is the deletion
  the broker reports when it removes what expired (coraine). ([The record](../records.md#members))
- Incremental views (IVM): the kafka sink's topic into RisingWave, with views kept up to date as concord writes -
  each change once, each attribute instance's value now (by the change's time, so a gap's late fill and a duplicate
  change nothing), each gap and whether it was filled, and two example views. `doc/ivm/risingwave.sql`, tested end to
  end against the broker's entities (`test/e2e-ivm.sh`). ([Incremental views](../ivm.md))

## Changed behaviour

- concord starts when its broker does not answer yet, and makes its subscriptions at the first check the broker
  answers - a gap from its start. A broker that refuses a subscription still stops the start.
  ([Gaps](../guarantees.md#gaps))
- A notification refused - 503 (the journal full), 413, 500 - opens a gap: the broker does not send it again.
  ([Gaps](../guarantees.md#gaps))
- The sink interface is version 2 (`servicePath` in the record): a sink built for version 1 is refused - rebuild it.
  The journal's entries are version 2; a journal written by an earlier concord is read as it is.
  ([Writing a sink](../writing-a-sink.md))
- The name is **concord** (the working name was cornus): the repository SEAMWARE/concord, the program `concord`, the
  variables `CONCORD_*`, the default directories `/var/lib/concord` and `$PREFIX/lib/concord/sinks`, the Kafka topic
  `concord.records`, the subscription ids `urn:ngsi-ld:Subscription:concord:<source>:<n>` and the NGSIv2
  descriptions `concord:<source>:...`, the image `quay.io/seamware/concord`, the docs at
  fiware-concord.readthedocs.io.
- The sink interface is version 3: its names are `Concord*` (`ConcordSink.h`, `CONCORD_SINK_ABI_VERSION`) - a sink
  built for version 2 is refused; rebuild it.
- The sink ABI is 4: `ConcordOpGapFilled` is a new `op`. A sink built for ABI 3 is refused; rebuilt, it gets the new
  op's name from `concordOpName` (the parquet sink now does too, and wrote any `op` but `updated` and `deleted` as
  `gap`). ([Writing a sink](../writing-a-sink.md))
- An NGSI-LD entity's Scope is no attribute record any longer (it was one on every notification, keyed by its
  arrival). The sink interface is version 5 (`scope` in the record): a sink built for an earlier version is refused -
  rebuild it. ([Writing a sink](../writing-a-sink.md))
- The sink interface is version 6 (`expiresAt`, `entityExpiresAt` in the record): a sink built for an earlier version
  is refused - rebuild it. ([Writing a sink](../writing-a-sink.md))

## Fixed

- A record's key includes the source and the tenant: two brokers holding the same data with the same system times
  gave the same keys, and removing duplicates by key dropped one broker's history.
  ([The record](../records.md#members))
- A Relationship's several targets (an array, a ListRelationship's `objectList`) are under `object`, as one target
  is - they were written as `value`.
  ([The record](../records.md#members))
- A stop answers the notifications on their way into the journal - they were written but left unanswered, and the
  broker counted them as failed.
  ([Design](../design.md#stopping))
- `--pluginDir`'s default is where `make install` puts the sinks (`$PREFIX/lib/concord/sinks`).
- librdkafka's messages go to concord's log, not to stderr.
- A second concord started on a journal directory that one is already using exits with an error. Before, both ran and
  wrote the same journal segments, cursors and alive file.
- A notification the broker could not deliver while concord ran (the network, a wrong `--notifyUrl`, a proxy down)
  left a hole in the history with no gap record: the broker does not send it again, and concord only logged the
  subscription's failure. concord now opens a gap from its previous subscription check when the subscription's
  `notification.lastFailure` is new (NGSI-LD and NGSIv2).
- A change that reached concord after a newer change of the same attribute - notifications out of order, as from
  several broker instances behind a load balancer - was not written: the change detection kept only changes newer
  than the newest it had seen. A change with any `modifiedAt` but the newest is now written; the newest is kept.
- A name given twice in one object of a sub-attribute (or of an NGSIv2 metadata) is written once, the first
  occurrence, in `subAttrs`. coraine's history holds sub-attributes with a second `createdAt`/`modifiedAt` pair; the
  first is the original time. ([Records](../records.md))
- A filled NGSI-LD attribute deletion has the `createdAt` and `modifiedAt` of the attribute's value before it, as the
  notification has - not the deletion's time as `modifiedAt`; its record is the notification's.
- An entity deleted within a gap's time lost the gap's other changes of it from the fill: they are filled.
- An NGSI-LD entity's `expiresAt` is no attribute record any longer (it was one on every notification, keyed by its
  arrival), and an attribute instance's `expiresAt` no sub-attribute.

## Documentation

- The documentation site (`doc/`, MkDocs, for Read the Docs): quick start, installation, options, selections, the
  record, sinks, guarantees, operations, brokers, design, writing a sink, building, testing, roadmap, the FIWARE GE
  checklist.
- Operations: availability (one process, no standby; a concord that does not come back writes no gap; moving it to
  another host with its journal), and the trust domain (no credentials toward the broker).
- The record: one per attribute instance that changed - an unchanged attribute writes nothing.
- Selections: why local scope. Sinks: the parquet sink writes to a file system directory.
- What the records give an IVM engine and what its views do with them: the attribute instance's name, the change's
  time (a deletion's is its `deletedAt`), arrival not change order, duplicates, deletions, gaps. ([Incremental
  views](../ivm.md))
