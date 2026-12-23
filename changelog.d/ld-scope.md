### New

- The record's `scope`: an NGSI-LD entity's Scope when the change was notified (several comma-separated), on each of
  its records as its id and type are - a member of the jsonl and kafka sinks' JSON, a column of the parquet sink.
  ([The record](doc/records.md#members))
- A gap's entity deletions are filled, NGSI-LD's and NGSIv2's, where the broker's temporal answer gives the entity's
  `deletedAt` (coraine). ([Filling a gap](doc/guarantees.md#filling-a-gap))

### Changed behaviour

- An NGSI-LD entity's Scope is no attribute record any longer (it was one on every notification, keyed by its
  arrival). The sink interface is version 5 (`scope` in the record): a sink built for an earlier version is refused -
  rebuild it. ([Writing a sink](doc/writing-a-sink.md))

### Fixed

- A filled NGSI-LD attribute deletion has the `createdAt` and `modifiedAt` of the attribute's value before it, as the
  notification has - not the deletion's time as `modifiedAt`; its record is the notification's.
- An entity deleted within a gap's time lost the gap's other changes of it from the fill: they are filled.
