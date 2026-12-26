# Gaps, duplicates and what "no loss" means

**Once concord has answered a notification, its records reach every sink.** Before that point a change can be
missed, and where it may have been, concord writes a gap record. Every record can arrive more than once; its key is
the same each time.

## Taken in

A notification is answered **200 only once it is in the journal, on disk** (written and fsync'd). From then on:

- each sink is given its records until its `write` reports them durable - a sink that is down gets them when it is
  back, however long that takes, as long as the journal can hold the backlog;
- a concord that crashes or is killed reads the journal again from each sink's cursor when it starts;
- a half-written entry at the end of the journal (a crash in the middle of a write) is cut off at the start - it was
  never answered 200, so the broker counted that notification as failed.

The journal is deleted only up to the slowest sink's cursor. When it holds `--journalMaxMb` that the slowest sink has
not written, new notifications are answered **503**; a notification over 16 MiB is answered **413**. The broker does
not send a refused notification again: a [gap](#gaps).

## Gaps

NGSI-LD has no replay: a notification that failed is not sent again. What changed while concord could not take
notifications is not in its history. concord cannot know what it missed; it knows **when** it may have missed
something, and writes that down as a **gap record**: `op: gap`, the source, the tenant, and the hole from `gapFrom`
to `receivedAt`.

concord writes one:

- **after it was stopped** (or crashed): from the last subscription check before the stop to the first notification
  that comes through after the start;
- **after a subscription was found gone** - deleted, or lost by a broker that restarted without keeping it: from the
  last check that found it to the first notification after it was created again;
- **after a broker that did not answer at concord's start** answers: concord starts without its subscriptions and
  makes them at the first check the broker answers - the gap runs from concord's start to the first notification;
- **after the broker could not deliver a notification** - the broker could not reach concord (the network, a wrong
  `--notifyUrl`, a proxy down) while concord runs: concord learns it from the subscription's `notification.lastFailure`
  at its next check, and the gap runs from the check before;
- **after it refused a notification** - 503 (the journal full), 413 (over 16 MiB), 500 (the journal could not be
  written): from the first refused to the next notification taken in.

A gap ends with the first notification that comes through, not when concord starts or recreates the subscription:
after a notification failed, a broker sends none for the endpoint's cooldown (`--cooldown`, 1 s - concord sets it in
each subscription; a broker's own default may be much longer). A broker that does not answer concord's checks makes
no gap: that says nothing about its subscriptions, and a broker that is down changes nothing.

What concord cannot see, and writes no gap for: a change the broker never tried to notify. With several broker
instances behind a load balancer, a subscription made through one instance reaches the others after a short time;
a change made on another instance in that time is not notified and not counted as a failure. The same holds for any
broker that does not notify a change it should have. A broker that keeps history (the temporal API) holds such
changes; with no gap, concord does not ask it for them.

After a gap the next notification of each entity gives a record for every attribute: nothing is known to be
unchanged. The attributes that did not change come with the key of their earlier record.

## Filling a gap

A broker with the temporal API (TS 104-175, clause 11) keeps what a gap missed. When a gap closes, concord asks it
for the changes of the gap's time, for each selection - an NGSI-LD one's entity selectors, `q`, `geoQ`, `scopeQ`,
`lang`, `datasetId`; an NGSIv2 one's [below](#ngsiv2):

    GET /ngsi-ld/v1/temporal/entities?local=true&options=sysAttrs&timerel=between&timeproperty=modifiedAt
                                      &timeAt=<gapFrom - margin>&endTimeAt=<gap end + margin>&...

and writes what the broker gives: the changes of the gap - updates, attribute deletions, entity deletions - as records,
each made from the notification it would have been, with its key and its content, and then a **`gapFilled`** record,
with the gap's `gapFrom` and `receivedAt` and the number of attribute instances the broker gave. A gap with its
`gapFilled` record has its changes in the history; a gap without one has not.

- **The margin**, `--gapMargin` (1 s) on each side: a gap is timed by concord's clock, a change by the broker's. A
  change of the margin that concord had taken in comes again, with its key; the newest of an attribute, not at all.
- **Order**: a fill's records come after the notification that closed the gap - changes that arrived late
  ([Order](#order)).
- **What a notification has and the history has not** comes from one more query a page of entities: the last
  instance of each attribute before the gap (`timerel=before`, `lastN=1`). The entity's Scope at each change's time
  (NGSI-LD's `scope`, NGSIv2's service path) and its `expiresAt` (coraine's `expiresAtHistory`: the temporal entity's
  own `expiresAt` is only the current one); an attribute deleted, with the `createdAt` and `modifiedAt` of its value
  before (the history keeps the deletion as `urn:ngsi-ld:null` and `deletedAt`, TS 104-175 5.3.2.5); an entity
  deleted, with its `createdAt` and, as `modifiedAt`, its last change before the deletion.
- **Entity deletions** are filled where the broker's temporal answer gives the entity's `deletedAt` (coraine does).
- **`watchedAttributes`** is not part of the query: every change of a selected entity is filled.
- **NGSIv2** selections are filled from coraine's history ([below](#ngsiv2)); a broker without the NGSI-LD temporal
  API (Orion) leaves them unfilled.
- **What the broker holds**: a history kept for less time than the gap gives fewer changes, a broker that keeps none
  and answers gives none; the `gapFilled` record says how many it gave.
- **A broker that cannot answer the query** - no temporal API (404, 501; coraine without `--troe`: 422), a query it
  refuses (400) - leaves the gap without `gapFilled`, and concord logs why. A broker that does not answer, or answers
  5xx, is asked again (1 s, doubling to 60 s).
- **Kept across a stop**: the gaps to fill are in `<journalDir>/fills`, written before the gap's record goes into the
  journal; a gap leaves it when its `gapFilled` is in the journal. A fill cut short by a stop runs again from its
  start at the next: its records come again, with their keys.

`--noGapFill` turns filling off.

### NGSIv2

coraine serves its NGSI-LD entities through NGSIv2 too, and keeps their history: concord fills an NGSIv2 selection's
gap from the same temporal API, and makes each attribute instance the broker gives the NGSIv2 notification it would
have had - so its record is the notification's, with the same key - as coraine's NGSIv2 shows an NGSI-LD attribute:

- **The tenant** is the `Fiware-Service`; **the service path** the entity's Scope at the change's time (`/` with
  none; the first of several).
- **The attribute's type**: its `valueType`, else by its form (`Number`, `Text`, `Boolean`, `StructuredValue`, `None`,
  `DateTime`, `geo:json`, `Relationship`, ...); a `geo:point`, `geo:line`, `geo:polygon`, `geo:box` as its
  `"lat, lon"` points. Its metadata: the sub-attributes, `unitCode`, `observedAt`.
- **The times** `dateCreated`, `dateModified`, `dateDeleted` cut to milliseconds, as NGSIv2 shows them. An attribute
  deleted has the times of its instance before the deletion. An entity deleted is the builtin attributes
  `alterationType` (`entityDelete`), `dateDeleted`, `dateCreated` and `dateModified`, as concord's deletions
  subscription has them.
- **The selection**: its entities' `id`, `idPattern` and `type` are the query's, a `typePattern` is applied to the
  answer, `condition.attrs` keeps those attributes. A condition with an `expression` (`q`, `mq`, a geo-query) is not
  filled - the temporal API has nothing for NGSIv2's - and concord logs it. An instance with a `datasetId` is no
  NGSIv2 attribute: not filled.

## Duplicates

A record can be written more than once:

- a batch that a sink failed to write comes again - Kafka may then hold a message of the failed attempt too; the
  jsonl file may hold the lines a failed write got out;
- after a gap, unchanged attributes are written again (above);
- after a restart, the batch since a sink's saved cursor is written again, and with it every attribute its
  notifications carry: the change cache is in memory, a restart starts with it empty;
- after notifications that arrived out of order, an attribute that changed between them can come again with its
  earlier record's key ([Order](#order));
- a [filled gap](#filling-a-gap) brings again the changes of its margins that concord had taken in, and all of a fill
  that a stop cut short.

A batch written again adds no row to the parquet sink: it replaces its file. The other duplicates come in batches of
their own, in parquet too.

A record's `key` is the same every time: a hash of the source, the tenant, the entity, the attribute instance and the
change's time. A reader that needs each change once keeps one record per key.

## Order

A sink gets the records in the order concord took the notifications in. That is not always the order of the changes:
with several broker instances behind a load balancer, a later change can reach concord before an earlier one. No
change is lost to that - a change whose `modifiedAt` is older than the newest concord has seen is written too - but
the records of one entity are then not in time order, in a sink or on a Kafka partition. The order of the changes is
their `modifiedAt` (`observedAt` for a measurement's own time); a reader that needs the changes in order sorts by it.
`modifiedAt` comes from the broker instance that made the change, so across instances it is as good as their clocks.

## How it is tested

[`test/e2e-guarantees.sh`](testing.md) forces each case: a sink down while updates come; concord stopped and started; a
torn journal tail; a full journal, and the gap it leaves; the broker down and back without its subscriptions; concord
started before its broker. [`test/e2e-fill.sh`](testing.md) fills gaps from a broker that keeps history, and
[`test/e2e-v2-fill.sh`](testing.md) an NGSIv2 gap: each filled record equal to the one a running concord made of the
notification. Each check
was shown to fail against code without the behaviour it tests.
