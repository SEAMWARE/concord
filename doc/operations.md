# Operating cornus

## Where it runs

cornus needs two network paths:

- **to the broker** (`--brokerUrl`): to create, read and renew its subscriptions;
- **from the broker** (`--notifyUrl`): the broker's notifications to cornus's port (`--port`, 8668). This is the one
  that goes wrong: the address must be the one *the broker* reaches cornus at - a service name in Docker Compose or
  Kubernetes, a proxy's address - not `localhost`.

One cornus per broker: two cornus instances on one broker need different `--source` names (the subscription ids are
made of it), and each keeps its own history.

The journal (`--journalDir`) must be on a disk that survives a restart - a volume in a container - and is cornus's
only state, with the `alive` file and the sinks' cursors in the same directory.

## Starting and stopping

cornus starts in this order: the journal (a torn tail cut off), the sinks (each from its cursor), the listener, then
the subscriptions - created, or brought up to date if they exist. A broker that does not answer yet does not stop
the start: the subscriptions are made at the first check it answers, after a [gap](guarantees.md#gaps). A broker
that **refuses** a subscription does: that is a configuration to correct, said in the log.

SIGTERM or SIGINT stop it cleanly: the subscription checks stop; the notifications on their way into the journal are
written and answered 200, and any that arrive after the signal are answered 503; connections still waiting to be
accepted when the listener closes are reset, unread. A notification cornus keeps has had its 200; the broker counts
the others failed, and the restart's gap covers them. Each sink finishes the write it is in. Its subscriptions stay on the broker until their `expiresAt`
(`--subscriptionTtl`, a day): a cornus started again within that time takes them up, and the time it was down is a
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

**`GET /health`** (cornus's port):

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

**The log** (`<logDir>/cornus.log`, and stdout with `--logToScreen`). The lines worth an alert:

| line | meaning |
|---|---|
| `W: ... sink <name>: a batch of N record(s) was not written` | the sink is failing; the batch comes again |
| `W: ... the journal is full: N notification(s) refused with 503` | a sink is behind by `--journalMaxMb`: changes are being missed (a gap) |
| `W: ... subscription ... is not on the broker - created` | the subscription was deleted, or the broker lost it: a gap |
| `W: ... the broker's last notification failed` | the broker could not reach cornus: check `--notifyUrl` |
| `W: ... the broker (...) did not answer` | the broker is down or unreachable |
| `W: ... a notification over the size limit was refused (413)` | an entity of more than 16 MiB: a gap |
| `E: ...` | anything that is an error |

## The history's gaps

Every gap is a record in every sink (`op` `gap`, `gapFrom`, `receivedAt`). A reader that needs to know whether the
history of a time range is complete looks for gap records in it. The broker's temporal API
(`GET /ngsi-ld/v1/temporal/entities`), where it has one, holds what a gap missed.

## Upgrading

Stop cornus, replace it, start it: the journal and the cursors are read by the new one. A journal entry of a format
the new version does not know is skipped and logged; within 0.x, the [changelog](https://github.com/SEAMWARE/cornus/blob/main/CHANGELOG.md)
says when that changes. The time it was stopped is a gap.

## Security

cornus has no authentication on its port: anything that can reach it can post notifications into the history. Keep
the port on a network only the broker reaches, or behind a proxy that checks the caller. It speaks HTTP; TLS belongs
to a proxy in front. See [SECURITY.md](https://github.com/SEAMWARE/cornus/blob/main/SECURITY.md).
