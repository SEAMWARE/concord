### New

- NGSIv2: `--ngsi v2`, or a selection's `"ngsi": "v2"`, subscribes through NGSIv2 - two subscriptions per selection
  (changes, deletions), found again after a restart by their description, made active again when they are not, with
  a gap. Tested with coraine's `ngsiv2` API plugin and with Orion 4.5.0.
  ([Selections](doc/selections.md#ngsiv2), [Brokers](doc/brokers.md#ngsiv2))
- The record's `servicePath` (NGSIv2's `Fiware-ServicePath`), in every sink: a column of the parquet sink, a member
  of the jsonl and kafka sinks' JSON. An NGSIv2 entity's keys include its service path and type.
  ([The record](doc/records.md#ngsiv2))

### Changed behaviour

- The sink interface is version 2 (`servicePath` in the record): a sink built for version 1 is refused - rebuild it.
  The journal's entries are version 2; a journal written by an earlier concord is read as it is.
  ([Writing a sink](doc/writing-a-sink.md))
