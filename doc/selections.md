# What is kept - subscriptions and selections

concord keeps the history of what it subscribes to. What that is, is a list of **selections**: each becomes one
NGSI-LD subscription per tenant - or two NGSIv2 subscriptions ([NGSIv2](#ngsiv2)) - created and kept on the broker
by concord.

| option | the selections |
|---|---|
| `--entityTypes "*"` (the default) | one: `entities: [{"type": "*"}]` - every entity of the broker |
| `--entityTypes Machine,Line` | one: `entities: [{"type": "Machine"}, {"type": "Line"}]` |
| `--selectionFile selections.json` | the file's: a JSON array, one subscription per element |

`type "*"` is the EntitySelector's "all entities" (TS 104-175); it implies local scope - the broker's own entities,
not those of the sources registered with it. That is what a history needs: in a federation, each broker's history is
taken from that broker, by a concord subscribed to it, and a change reached through a registration would otherwise
be recorded twice.

## The selection file

Each element is the selecting part of a subscription - any of `entities`, `watchedAttributes`, `q`, `geoQ`,
`scopeQ`, `lang`, `datasetId` - as TS 104-175 defines them for a subscription:

```json
[
  { "entities": [{ "type": "Machine" }], "q": "status==\"running\"" },
  { "entities": [{ "type": "Vehicle" }],
    "geoQ": { "geometry": "Polygon", "coordinates": [[[2.0,41.3],[2.3,41.3],[2.3,41.5],[2.0,41.5],[2.0,41.3]]],
              "georel": "within" } },
  { "watchedAttributes": ["temperature"] }
]
```

Names (types, attributes, the terms of `q`) are short names under `--jsonldContext`: concord sends the context with
the subscription, as a `Link` header, and the broker expands them. Without `--jsonldContext` they are under the core
context.

A selection decides which **changes** notify - the broker's matching - not which attributes a notification
carries: concord always asks for the whole entity, and keeps the attributes that changed. A selection with
`watchedAttributes` notifies when one of those attributes changes; the record is the changed attribute's.

## What concord adds

To each selection, the members that make a history right:

| member | value | why |
|---|---|---|
| `id` | `urn:ngsi-ld:Subscription:concord:<source>:<n>` | a restart finds its subscriptions again: POST, and on 409 (it exists) PATCH it to what this run asks for |
| `notificationTrigger` | `entityCreated`, `entityUpdated`, `entityDeleted` | every change: `entityUpdated` stands for attributeCreated, attributeUpdated and attributeDeleted; without the trigger a broker notifies only creations and updates of attributes |
| `notification.format` | `normalized` | the attribute types, sub-attributes and datasetIds |
| `notification.sysAttrs` | `true` | `modifiedAt` tells a changed attribute from an unchanged one |
| `notification.endpoint` | `uri` `<notifyUrl>/notify/<source>`, `accept` `application/json`, `cooldown` `--cooldown` | |
| `expiresAt` | now + `--subscriptionTtl` | renewed while concord runs, so a concord that is gone for good leaves no subscription behind for long |
| `jsonldContext` | `--jsonldContext` | when given |

There is no `throttling` and no `timeInterval`: either would drop changes.

## Keeping them

Every `--checkInterval` concord reads each subscription back (`GET /ngsi-ld/v1/subscriptions/<id>`):

- **Gone** (404 - deleted, or lost in a restart of a broker without persistence): created again, and a
  [gap](guarantees.md#gaps) opens.
- **Expiring** (less than three intervals left): renewed.
- **`status: failed`**: logged.
- **The broker does not answer**: logged, nothing else. It says nothing about its subscriptions.

## A broker that does not take `type "*"`

If the broker answers the `"*"` subscription with 400, concord subscribes to the types the broker has
(`GET /ngsi-ld/v1/types`) instead, and follows that list: a type that appears is added at the next check. The
changes of a type before it is in the list are not notified.

## Tenants

`--tenants` names the tenants (`-` for the default tenant): each gets its own subscriptions, with the same ids, and
its notifications carry its name (`NGSILD-Tenant`; NGSIv2's `Fiware-Service`), which goes into every record's
`tenant`.

## NGSIv2

A selection's API is NGSI-LD or NGSIv2: `--ngsi ld` (the default) or `--ngsi v2` for `--entityTypes`, and a
selection's own `"ngsi"` member in a selection file. concord makes the subscriptions, so a broker that speaks both
(coraine with its `ngsiv2` API plugin, Orion-LD) can be followed through either; NGSI-LD gives the more complete
history ([Brokers](brokers.md#ngsiv2)).

| | the selection |
|---|---|
| `--ngsi v2 --entityTypes "*"` | `entities: [{"idPattern": ".*"}]` - every entity |
| `--ngsi v2 --entityTypes Machine,Line` | `entities: [{"idPattern": ".*", "type": "Machine"}, {"idPattern": ".*", "type": "Line"}]` |
| a selection file element with `"ngsi": "v2"` | its `entities` and `condition` (`attrs`, `expression`, ...) are the subscription's `subject` |

```json
[
  { "ngsi": "v2", "entities": [{ "idPattern": ".*", "type": "Machine" }], "condition": { "expression": { "q": "status==running" } } },
  { "entities": [{ "type": "Vehicle" }] }
]
```

Each NGSIv2 selection becomes **two** subscriptions per tenant, for every service path (`Fiware-ServicePath: /#`):

| | `description` | `condition.alterationTypes` | `notification` |
|---|---|---|---|
| changes | `concord:<source>:<n>:changes` | `entityCreate`, `entityChange` | every attribute, `onlyChangedAttrs`, the metadata `dateCreated`, `dateModified`, `dateDeleted`, `actionType`, `*` |
| deletions | `concord:<source>:<n>:deletions` | `entityDelete` | the builtin attributes `alterationType`, `dateCreated`, `dateModified`, `dateDeleted` |

A broker notifies an entity's deletion only to a subscription that names `alterationType`, and a subscription that
names attributes carries no others: hence two. Both notify `<notifyUrl>/notify/<source>/v2`, with `expires` and
`status` `active`.

The broker gives NGSIv2 subscriptions their ids: concord finds its own again by their `description`
(`GET /v2/subscriptions`), and brings them up to date with a PATCH. The checks are those of NGSI-LD, and a
subscription that is not `active` (`inactive` - a `maxFailsLimit` reached -, `expired`) is made active again,
with a [gap](guarantees.md#gaps): the broker notified nothing while it was not.
