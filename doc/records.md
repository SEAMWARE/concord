# The record

concord turns each notification into **records: one per attribute instance that changed.** An attribute that did not
change writes nothing: a sensor whose temperature changes every second, beside a location, a name and a firmware
version that do not, gives one record a second - the temperature's. An attribute with several instances (datasetIds)
gives a record per instance that changed.

A notification carries every attribute of the entity, changed or not. concord keeps, per sink, the newest `modifiedAt` of
each attribute instance it has written, and makes a record for an instance whose `modifiedAt` is not that one; a
create gives a record for every attribute. An older `modifiedAt` is a change that arrived late (see
[Order](guarantees.md#order)): it is written too. After a [gap](guarantees.md#gaps) nothing is known to be unchanged: the next
notification of an entity gives a record for every attribute, the unchanged ones with the key of their earlier
record.

## Members

As the [jsonl](sinks.md#jsonl) and [kafka](sinks.md#kafka) sinks write it - a JSON object; a member that has no
value is left out. The [parquet](sinks.md#parquet) sink has the same, as columns.

| member | |
|---|---|
| `key` | 16 hex digits: a hash of source, tenant, (NGSIv2: service path and entity type,) entity id, attribute, datasetId and the change's time (`modifiedAt`, or `deletedAt`). The same change has the same key - in every sink, after any retry - so a reader removes duplicates by it |
| `op` | `updated` (an attribute instance created or given a value - a notification does not tell the two apart), `deleted` (an attribute instance, or with no `attr` the entity), `gap`, `gapFilled` |
| `source` | `--source`: which broker |
| `tenant` | the tenant (NGSIv2: the service); absent for the default tenant |
| `servicePath` | NGSIv2: the entity's service path (`Fiware-ServicePath`, `/` when the broker gives none); absent for NGSI-LD |
| `scope` | NGSI-LD: the entity's Scope when the change was notified, several comma-separated; absent when it has none, for an entity deletion, and for NGSIv2. A Scope changed with no attribute changed makes no record: the next change's record has it |
| `entityId`, `entityType` | the entity; several types comma-separated |
| `attr` | the attribute's short name; absent for an entity deletion and a gap |
| `attrType` | `Property`, `Relationship`, `GeoProperty`, `LanguageProperty`, `VocabProperty`, `JsonProperty`, `ListProperty`, `ListRelationship`; NGSIv2: the attribute's type as the broker gives it (`Number`, `Text`, `Relationship`, `geo:json`, ...) |
| `datasetId` | absent for the default instance |
| `value` | the value: a number, a string, a boolean, or JSON - an object, an array, a LanguageProperty's map, a JsonProperty's `json`, a ListProperty's `valueList`, a VocabProperty's `vocab`; `gapFilled`: the number of attribute instances the broker gave |
| `object` | a Relationship's target; several targets (an array, a ListRelationship's `objectList`) as a JSON array |
| `geometry` | a GeoProperty's value - NGSIv2: a `geo:json` attribute's - GeoJSON (also in `value`) |
| `unitCode` | |
| `subAttrs` | the attribute's other sub-attributes (properties of properties, relationships of properties) as one JSON object, in the normalized format, as the broker gives them (their times too, as it writes them); NGSIv2: its metadata, without the builtin ones. A name given twice in one object keeps its first occurrence |
| `observedAt`, `createdAt`, `modifiedAt`, `deletedAt`, `expiresAt` | the instance's times, ISO 8601 UTC with microseconds |
| `entityExpiresAt` | NGSI-LD: the entity's `expiresAt` when the change was notified; absent when it has none, and for an entity deletion |
| `gapFrom` | a gap's start: the hole is from `gapFrom` to `receivedAt` (`gapFilled`: the gap's) |
| `receivedAt` | when concord took the notification in (a filled change: when concord took it from the broker's history; `gapFilled`: the gap's end) |

Example, an update of a temperature:

```json
{"key":"00c44a7d9ad0c38a","op":"updated","source":"broker","entityId":"urn:ngsi-ld:Machine:M1","entityType":"Machine",
 "attr":"temperature","attrType":"Property","value":21,"unitCode":"CEL",
 "createdAt":"2026-12-21T18:41:02.506541Z","modifiedAt":"2026-12-21T18:41:02.519916Z","receivedAt":"2026-12-21T18:41:02.520103Z"}
```

## Deletions

- **An attribute instance deleted**: `op` `deleted`, with `attr`, `datasetId` and `deletedAt`. The broker notifies
  it with the value `urn:ngsi-ld:null` (TS 104-175, clause 10); concord writes no value.
- **An entity deleted**: `op` `deleted`, no `attr`, `deletedAt`.
- **Expired** (`expiresAt`, of an entity or an attribute instance): the broker that removes what expired reports it
  as a deletion (coraine, when a request reaches it) - the deletion's record, timed by the removal.

## NGSIv2

An NGSIv2 entity is named by its service path, type and id - the same id in two types, or in two service paths, is
two entities, and their records have different keys. The times are the builtin metadata: `createdAt` from
`dateCreated`, `modifiedAt` from `dateModified`, which tells a changed attribute from an unchanged one as NGSI-LD's
`modifiedAt` does. `unitCode` is the metadata `unitCode`; the other metadata are `subAttrs`.

Deletions: an attribute deleted is notified with the metadata `actionType` `delete`; an entity deleted with the
builtin attribute `alterationType` `entityDelete`. `deletedAt` is the builtin `dateDeleted` where the broker gives
one; a deletion without one - Orion 4.5.0 gives none; coraine does since its build of 2026-12-22 - is timed at its arrival
(`deletedAt` = `receivedAt`). [Brokers](brokers.md#ngsiv2) says what each broker notifies.

## Gaps

`op` `gap`, with `source`, `tenant`, `gapFrom` and `receivedAt`, and no entity: concord may have missed changes of
that tenant between the two times. [Gaps](guarantees.md#gaps) says when it writes one.

`op` `gapFilled`, with the same `source`, `tenant`, `gapFrom` and `receivedAt` as the gap's record, and `value` the
number of attribute instances the broker gave: the gap's attribute changes, taken from the broker's history, are in
the records before it. [Filling a gap](guarantees.md#filling-a-gap).

## Names

Attribute and type names are as the broker sends them in the notification: short names under the subscription's
`jsonldContext` (`--jsonldContext`), or under the core context.
