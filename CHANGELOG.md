# Changelog

The changes of each release that a user would notice. The coming release's entries are files in
[`changelog.d/`](changelog.d/README.md) until it is made; `tools/changelog.sh` shows them as its section.

## 0.1.0 (not released yet)

### New

- concord: NGSI-LD history from any broker into data sinks. Subscriptions created and kept on the broker
  (everything, a list of entity types, or selections with `q`, `geoQ`, `watchedAttributes`); each notification
  journalled on disk before the broker gets its 200; flat records, one per attribute instance per change, with
  deletions and gap records; a cursor per sink.
  ([Overview](doc/index.md))
- The sinks `kafka`, `parquet` and `jsonl`, as plugins with a C interface of their own.
  ([Sinks](doc/sinks.md))
