# Brokers

cornus talks to a broker only through the NGSI-LD API (ETSI GS CIM 009, now TS 104-175 and TS 104-176), so any
broker that implements subscriptions can be its source. What it uses:

| | used for | without it |
|---|---|---|
| `POST /subscriptions` with an `id`, `409` for an id that exists | creating its subscriptions, and finding them again after a restart | each restart makes new subscriptions; the old ones expire (`expiresAt`) |
| `PATCH /subscriptions/{id}` | bringing an existing subscription up to what this run asks for | |
| `GET /subscriptions/{id}`, `404` when gone | the checks: a subscription lost is made again, with a gap | a lost subscription is not noticed |
| `notificationTrigger` `entityCreated`, `entityUpdated`, `entityDeleted` | every change, deletions included | the broker's default: attribute creations and updates only - no deletions in the history |
| `notification.sysAttrs` | `modifiedAt`, which tells a changed attribute from an unchanged one | every attribute of every notification is a record |
| deletions notified with `urn:ngsi-ld:null` and `deletedAt` (TS 104-175, clause 10) | deletion records | |
| `notification.endpoint.cooldown` | a short pause after a failed notification | the broker's own default pause, during which changes are not notified |
| `entities: [{"type": "*"}]` | every entity, with one subscription | cornus subscribes to the broker's types (`GET /types`) and follows the list |
| `expiresAt` | a cornus that is gone for good leaves no subscription behind | |
| `NGSILD-Tenant` | tenants | the default tenant only |

## Tested with

| broker | version | |
|---|---|---|
| [coraine](https://coraine.readthedocs.io) | 0.11.1 | every test of [Testing](testing.md); all of the table above |

Other brokers are not tested yet. A report of cornus with another broker - working or not - is welcome as a
[GitHub issue](https://github.com/SEAMWARE/cornus/issues).

## coraine

coraine is built on the same libraries as cornus, and is to load cornus's sinks as plugins of its own: the history
written by the broker itself, without notifications in between ([Roadmap](roadmap.md)).
