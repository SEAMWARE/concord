# Brokers

concord talks to a broker only through the NGSI-LD API (ETSI GS CIM 009, now TS 104-175 and TS 104-176) - or
NGSIv2's ([below](#ngsiv2)) - so any broker that implements subscriptions can be its source. What it uses of NGSI-LD:

| | used for | without it |
|---|---|---|
| `POST /subscriptions` with an `id`, `409` for an id that exists | creating its subscriptions, and finding them again after a restart | each restart makes new subscriptions; the old ones expire (`expiresAt`) |
| `PATCH /subscriptions/{id}` | bringing an existing subscription up to what this run asks for | |
| `GET /subscriptions/{id}`, `404` when gone | the checks: a subscription lost is made again, with a gap | a lost subscription is not noticed |
| `notification.lastFailure` in the subscription | a notification the broker could not deliver: a gap | such a notification is a hole with no gap record |
| `notificationTrigger` `entityCreated`, `entityUpdated`, `entityDeleted` | every change, deletions included | the broker's default: attribute creations and updates only - no deletions in the history |
| `notification.sysAttrs` | `modifiedAt`, which tells a changed attribute from an unchanged one | every attribute of every notification is a record |
| deletions notified with `urn:ngsi-ld:null` and `deletedAt` (TS 104-175, clause 10) | deletion records | |
| `notification.endpoint.cooldown` | a short pause after a failed notification | the broker's own default pause, during which changes are not notified |
| `entities: [{"type": "*"}]` | every entity, with one subscription | concord subscribes to the broker's types (`GET /types`) and follows the list |
| `expiresAt` | a concord that is gone for good leaves no subscription behind | |
| `NGSILD-Tenant` | tenants | the default tenant only |
| `GET /temporal/entities` (TS 104-175 11.3.3), by `modifiedAt`, `local=true`, with `firstN`/`offsetN` | [filling a gap](guarantees.md#filling-a-gap) from the broker's history | gaps are not filled |

## Tested with

| broker | version | |
|---|---|---|
| [coraine](https://coraine.readthedocs.io) | 0.11.1, and its build of 2026-12-22 (`0.11.1-post-2026-12-22-58341824`) for NGSIv2 | every test of [Testing](testing.md); all of the table above (the temporal API with `--troe corDB`); NGSIv2 with its `ngsiv2` API plugin |
| [Orion](https://fiware-orion.readthedocs.io) | 4.5.0 | NGSIv2 (`v2_orion.test`) |

Other brokers are not tested yet. A report of concord with another broker - working or not - is welcome as a
[GitHub issue](https://github.com/SEAMWARE/concord/issues).

## NGSIv2

With `--ngsi v2` (or a selection's `"ngsi": "v2"`), concord subscribes through NGSIv2 ([Selections](selections.md#ngsiv2)).
What it uses:

| | used for |
|---|---|
| `POST /v2/subscriptions`, the id in `Location`; `GET /v2/subscriptions` | creating its subscriptions, and finding them again after a restart (by `description`) |
| `PATCH` and `GET /v2/subscriptions/{id}` | bringing them up to date; the checks: gone, not `active`, `lastFailure` (a gap), `failsCounter`, `expires` |
| `condition.alterationTypes` | changes (`entityCreate`, `entityChange`) and deletions (`entityDelete`) apart |
| the builtin metadata `dateCreated`, `dateModified`, `actionType` | the times, and a changed attribute from an unchanged one |
| the builtin attribute `alterationType` | an entity deletion |
| `Fiware-Service`, `Fiware-ServicePath` (`/#` for the subscriptions) | tenants, and the service path of every record |
| NGSI-LD's `GET /temporal/entities` (coraine) | [filling an NGSIv2 gap](guarantees.md#ngsiv2): the history of the entities NGSIv2 serves, made NGSIv2 notifications; Orion has none - its gaps are not filled |

What the two tested brokers notify:

| | coraine 2026-12-22 build (`ngsiv2` plugin) | Orion 4.5.0 |
|---|---|---|
| an attribute created, updated | yes | yes |
| an attribute deleted | `actionType` `delete`: a deletion record | not named: **no record** - the history from Orion has no attribute deletions |
| an entity deleted | yes | yes |
| the time of a deletion (`dateDeleted`) | yes: `deletedAt` is the broker's | no: timed at arrival |
| the same id in two types or service paths | refused: one entity per id | two entities |
| entity ids | URIs only | any NGSIv2 id |

A broker that speaks both APIs gives the complete history - every deletion, with its time - through NGSI-LD.

## coraine

coraine is built on the same libraries as concord, and is to load concord's sinks as plugins of its own: the history
written by the broker itself, without notifications in between ([Roadmap](roadmap.md)).
