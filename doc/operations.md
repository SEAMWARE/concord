# Operating concord

## Where it runs

concord needs two network paths:

- **to the broker** (`--brokerUrl`): to create, read and renew its subscriptions;
- **from the broker** (`--notifyUrl`): the broker's notifications to concord's port (`--port`, 8668). This is the one
  that goes wrong: the address must be the one *the broker* reaches concord at - a service name in Docker Compose or
  Kubernetes, a proxy's address - not `localhost`.

One concord per broker: two concord instances on one broker need different `--source` names (the subscription ids are
made of it), and each keeps its own history - their records have different keys, so a sink does not take one's as
the other's duplicates.

The journal (`--journalDir`) must be on a disk that survives a restart - a volume in a container - and is concord's
only state, with the `alive` file, the sinks' cursors and the gaps still to fill (`fills`) in the same directory. One journal, one concord: a concord
holds a lock on `<journalDir>/lock` while it runs, and a second one started on the same directory exits, saying so.

## Availability

One concord is one process, with no standby and no replica. While it is down, the broker's notifications to it fail;
when it is back, the time it was down is a [gap](guarantees.md#gaps) in every sink. A concord that does not come
back writes no gap: nothing in the history says that it stopped, so watch it - `GET /health`, or the broker's
subscriptions (`status`, `timesFailed`, `lastFailure`).

To run it elsewhere when its host fails, start it there with the same `--source` and the same journal directory - a
volume that moves with it, as a Kubernetes StatefulSet of one replica does. It takes up its subscriptions and its
sinks' cursors, and the outage is a gap. The lock keeps two from running on one journal; a network file system
must support `flock` (NFSv4 does).

## Starting and stopping

concord starts in this order: the journal (a torn tail cut off), the sinks (each from its cursor), the listener, then
the subscriptions - created, or brought up to date if they exist. A broker that does not answer yet does not stop
the start: the subscriptions are made at the first check it answers, after a [gap](guarantees.md#gaps). A broker
that **refuses** a subscription does: that is a configuration to correct, said in the log.

SIGTERM or SIGINT stop it cleanly: the subscription checks stop; the notifications on their way into the journal are
written and answered 200, and any that arrive after the signal are answered 503; connections still waiting to be
accepted when the listener closes are reset, unread. A notification concord keeps has had its 200; the broker counts
the others failed, and the restart's gap covers them. Each sink finishes the write it is in. Its subscriptions stay on the broker until their `expiresAt`
(`--subscriptionTtl`, a day): a concord started again within that time takes them up, and the time it was down is a
gap.

## Sizing the journal

The journal holds the notifications that the slowest sink has not written: it is the time a sink may be down, or
slow, before notifications are refused. Each notification takes its body plus about 50 bytes.

    backlog time  =  --journalMaxMb  /  (notifications per second  x  bytes per notification)

10 GiB (the default) with 500 notifications a second of 2 KiB each holds about 2.9 hours. A notification's size is
the entity's, with every attribute and its system times - `GET /ngsi-ld/v1/entities/<id>?options=sysAttrs` shows it.

When it is full, notifications are answered 503 - each refusal is a gap - until a sink catches up. The disk needs
`--journalMaxMb` plus one segment (`--segmentMb`, 64 MiB): the journal is deleted a segment at a time.

## What to watch

**`GET /health`** (concord's port):

```json
{"status":"ok","version":"0.1.0","journalStart":0,"journalEnd":2698,
 "sinks":[{"name":"parquet","cursor":2698,"behind":0,"failures":0,"lastWriteAt":"2026-12-21T18:42:10.104331Z"}]}
```

| member | |
|---|---|
| `journalStart`, `journalEnd` | the journal's offsets: `journalEnd - journalStart` is what it holds (bytes) |
| `sinks[].cursor` | the sink's position: everything before it is written |
| `sinks[].behind` | bytes of notifications the sink has not written: its backlog. Compare with `--journalMaxMb` |
| `sinks[].failures` | writes failed in a row; 0 once one goes through |
| `sinks[].lastWriteAt` | the last write that went through |

The Docker image's health check is this endpoint.

**The log** (`<logDir>/concord.log`, and stdout with `--logToScreen`). The lines worth an alert:

| line | meaning |
|---|---|
| `W: ... sink <name>: a batch of N record(s) was not written` | the sink is failing; the batch comes again |
| `W: ... the journal is full: N notification(s) refused with 503` | a sink is behind by `--journalMaxMb`: changes are being missed (a gap) |
| `W: ... subscription ... is not on the broker - created` | the subscription was deleted, or the broker lost it: a gap |
| `W: ... the broker's last notification failed` | the broker could not reach concord: check `--notifyUrl` |
| `W: ... the broker (...) did not answer` | the broker is down or unreachable |
| `W: ... a notification over the size limit was refused (413)` | an entity of more than 16 MiB: a gap |
| `I: ... the gap of tenant '...' from ... to ... filled from the broker's history: N attribute instance(s)` | a gap filled |
| `W: ... a gap's fill: the broker answered N to /temporal/entities?...` | 5xx: asked again later; anything else: the gap is not filled (a broker without the temporal API, a query it refuses) |
| `W: ... NGSIv2 selection N not filled - the temporal API has nothing for its condition's expression` | an NGSIv2 selection whose condition has `q`, `mq` or a geo-query: its part of a gap is not filled |
| `E: ...` | anything that is an error |

## The history's gaps

Every gap is a record in every sink (`op` `gap`, `gapFrom`, `receivedAt`). A reader that needs to know whether the
history of a time range is complete looks for gap records in it. Where the broker keeps history (its temporal API),
concord fills each gap from it, and a `gapFilled` record with the same `gapFrom` and `receivedAt` follows the gap's
changes; entity deletions are not filled ([Filling a gap](guarantees.md#filling-a-gap)).

## Upgrading

Stop concord, replace it, start it: the journal and the cursors are read by the new one. A journal entry of a format
the new version does not know is skipped and logged; within 0.x, the [changelog](https://github.com/SEAMWARE/concord/blob/main/CHANGELOG.md)
says when that changes. The time it was stopped is a gap.

## Security

concord runs in the broker's trust domain. It has no authentication on its port: anything that can reach it can post
notifications into the history. Keep the port on a network only the broker reaches, or behind a proxy that checks
the caller. Toward the broker it sends no credentials: a broker that requires them, or a proxy in front of one, does
not accept its subscriptions. It speaks HTTP; TLS belongs
to a proxy in front. See [SECURITY.md](https://github.com/SEAMWARE/concord/blob/main/SECURITY.md).
