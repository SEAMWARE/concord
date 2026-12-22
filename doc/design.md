# Design

concord is one process with a thread per job: the HTTP listener (corHttp's event loop), the journal writer, a
delivery thread per sink, and the subscription checker.

```text
 broker ──POST /notify/<source>──▶ listener ──queue──▶ journal writer ──▶ journal (segments on disk)
                                     ▲ 200 / 503 / 500                         │
                                     └──────────── answers ───────────────────┤
                                                                               ▼
                                                     sink thread: read → records → write → cursor   (one per sink)

 subscription checker ──▶ broker: create, read back, renew; the "alive" file; gaps
```

## The listener

`POST /notify/<source>` copies the body into an **envelope** - a version byte, the time it was received, the kind
(`N` an NGSI-LD notification, `V` an NGSIv2 one, `G` a gap), the tenant (`NGSILD-Tenant`, or NGSIv2's `Fiware-Service`),
the source, NGSIv2's service path (`Fiware-ServicePath`) - queues it, and suspends the connection. NGSIv2's come to
`POST /notify/<source>/v2`, the URL concord wrote into its NGSIv2 subscriptions. The connection is suspended:
the event loop never waits for a disk. If the tenant has an open gap, a gap envelope is queued just before it.
`GET /health` is answered on the loop.

## The journal

The **journal writer** takes everything queued at once, writes it and syncs once for all of it (a group commit),
then answers each connection: 200, or 503 when the journal is full, 500 when it cannot be written. A refused
notification opens a gap for its tenant.

The journal is a directory of **segments**, `<offset>.jnl`, each named after the logical offset of its first byte
(offsets run on across segments). An entry is a 16-byte header - a magic number, the length, a CRC-32 of the data -
and the envelope. At start the newest segment is read through, and whatever follows the last whole entry (a write a
crash interrupted, never answered 200) is cut off.

Each sink has a **cursor**, `cursor.<sink>` in the journal directory: the offset up to which everything is written
in that sink. It is written to a temporary file, synced and renamed. Segments wholly before the slowest cursor are
deleted. The journal is full when what it holds past the slowest cursor would pass `--journalMaxMb`.

The journal keeps the notifications, not the records: a sink added later, or a change in how records are made,
reads the notifications as they came.

## A sink's thread

Each sink reads the journal from its cursor, on its own, so that a slow or failing sink holds back no other:

1. read entries until there are `--batchRecords` records, or no more entries for a moment (1 s for the first, 0.1 s
   after);
2. turn each entry into records (below);
3. call the sink's `write`;
4. 0: the batch is durable - the cursor moves past it and is saved, and the journal trimmed. Anything else: the
   reader goes back to the cursor, waits (1 s, doubling to 30 s) and reads the same entries again.

## From a notification to records

Each entity of the notification's `data`: one with `deletedAt` is a deletion; otherwise each attribute instance
(an attribute's array means several, by `datasetId`) is a record if it changed. The value is the first of `value`,
`object`, `languageMap`, `vocab`, `json`, `valueList`, `objectList` present, typed as the JSON is: integer, number,
string, boolean, or JSON text. An instance whose value is `urn:ngsi-ld:null`, or which has `deletedAt`, is a
deletion. The sub-attributes are rendered as one JSON object.

**Changed or not** is the **change cache**'s answer: per sink, a hash table of (tenant, entity, attribute,
datasetId) → the last `modifiedAt` written. An instance is a record when its `modifiedAt` is newer than the cache's.

The cache must answer the same way when a failed batch is read again, or the second reading takes the batch's
changes for "already seen" and leaves them out. So each change to the cache is logged (key, previous value) while a
batch is made, and the log is **committed** when the write goes through and **rolled back** when it fails. A gap
empties the cache: after it, nothing is known to be unchanged.

The **key** is a 64-bit FNV-1a hash of the source, the tenant, the entity id, the attribute, the datasetId and the
change's time - the same every time the same change is made into a record.

## The subscriptions

At start: each selection, for each tenant, is POSTed with concord's id; 409 (it exists) is answered with a PATCH to
what this run asks for. A broker that refuses one stops the start; a broker that does not answer does not.

Then the **checker**, every `--checkInterval`: reads each subscription back, makes it again when it is gone, renews
it when its `expiresAt` is near, and logs a `failed` status. It writes the time of each check to the `alive` file.

**Gaps** are kept per tenant: a gap opens at a time - the last check before a stop (from `alive`, at start), the
last check that found a lost subscription, a refused notification - and closes when the next notification of the
tenant is taken in, which carries the gap envelope just before it into the journal. While a gap is open, `alive`
keeps its start, so that a second restart does not shorten it.

## Stopping

SIGTERM: the checker stops; the listener refuses new notifications (503); the journal writer writes and answers
what is queued, and the event loop sends those answers before it stops - a connection the listener has not
accepted by then is reset by the kernel, unread; each sink finishes its write and is closed; the journal is closed.

## Sinks as plugins

A sink is a shared library that exports `sinkRegister`, which fills a `ConcordSinkDriver` - its options, `init`,
`write`, `close` (`sink/ConcordSink.h`). The record is plain C data; a sink links none of the cor-libs, so the same
`.so` can be loaded by another host - coraine, to come. [Writing a sink](writing-a-sink.md).

## Libraries

On the cor-libs, the libraries of the coraine broker: corHttp (the listener), corRest (the client to the broker),
corJson and corTree (parsing in place, rendering), corArgs (options and environment), corLog, corAlloc (arenas, reset
per batch), corBase.
