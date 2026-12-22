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
changes.

After a gap the next notification of each entity gives a record for every attribute: nothing is known to be
unchanged. The attributes that did not change come with the key of their earlier record.

## Duplicates

A record can be written more than once:

- a batch that a sink failed to write comes again - Kafka may then hold a message of the failed attempt too; the
  jsonl file may hold the lines a failed write got out;
- after a gap, unchanged attributes are written again (above);
- after notifications that arrived out of order, an attribute that changed between them can come again with its
  earlier record's key ([Order](#order)).

The parquet sink writes no row twice: a retried batch replaces its file.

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
started before its broker. Each check was shown to fail against code without the behaviour it tests.
