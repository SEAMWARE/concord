### New

- `concord --version` (`-V`): the version, the commit it was built from, and the sink interface's version.
  ([Command-line options](doc/options.md))
- `GET /health` reports each sink: its position in the journal, its backlog, the writes failed in a row, the last
  write that went through.
  ([Operating concord](doc/operations.md#what-to-watch))
- The Docker image (`docker/Dockerfile`) and `docker/docker-compose.yml`: a broker and concord, Kafka with
  `--profile kafka`.
  ([Installation](doc/installation.md))

### Changed behaviour

- concord starts when its broker does not answer yet, and makes its subscriptions at the first check the broker
  answers - a gap from its start. A broker that refuses a subscription still stops the start.
  ([Gaps](doc/guarantees.md#gaps))
- A notification refused - 503 (the journal full), 413, 500 - opens a gap: the broker does not send it again.
  ([Gaps](doc/guarantees.md#gaps))

### Fixed

- A record's key includes the source and the tenant: two brokers holding the same data with the same system times
  gave the same keys, and removing duplicates by key dropped one broker's history.
  ([The record](doc/records.md#members))
- A Relationship's several targets (an array, a ListRelationship's `objectList`) are under `object`, as one target
  is - they were written as `value`.
  ([The record](doc/records.md#members))
- A stop answers the notifications on their way into the journal - they were written but left unanswered, and the
  broker counted them as failed.
  ([Design](doc/design.md#stopping))
- `--pluginDir`'s default is where `make install` puts the sinks (`$PREFIX/lib/concord/sinks`).
- librdkafka's messages go to concord's log, not to stderr.

### Documentation

- The documentation site (`doc/`, MkDocs, for Read the Docs): quick start, installation, options, selections, the
  record, sinks, guarantees, operations, brokers, design, writing a sink, building, testing, roadmap, the FIWARE GE
  checklist.
