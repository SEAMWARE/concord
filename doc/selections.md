# What is kept - subscriptions and selections

cornus keeps the history of what it subscribes to. What that is, is a list of **selections**: each becomes one
NGSI-LD subscription per tenant, created and kept on the broker by cornus.

| option | the selections |
|---|---|
| `--entityTypes "*"` (the default) | one: `entities: [{"type": "*"}]` - every entity of the broker |
| `--entityTypes Machine,Line` | one: `entities: [{"type": "Machine"}, {"type": "Line"}]` |
| `--selectionFile selections.json` | the file's: a JSON array, one subscription per element |

`type "*"` is the EntitySelector's "all entities" (TS 104-175); it implies local scope - the broker's own entities,
not those of the sources registered with it.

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

Names (types, attributes, the terms of `q`) are short names under `--jsonldContext`: cornus sends the context with
the subscription, as a `Link` header, and the broker expands them. Without `--jsonldContext` they are under the core
context.

A selection decides which **changes** notify - the broker's matching - not which attributes a notification
carries: cornus always asks for the whole entity, and keeps the attributes that changed. A selection with
`watchedAttributes` notifies when one of those attributes changes; the record is the changed attribute's.

## What cornus adds

To each selection, the members that make a history right:

| member | value | why |
|---|---|---|
| `id` | `urn:ngsi-ld:Subscription:cornus:<source>:<n>` | a restart finds its subscriptions again: POST, and on 409 (it exists) PATCH it to what this run asks for |
| `notificationTrigger` | `entityCreated`, `entityUpdated`, `entityDeleted` | every change: `entityUpdated` stands for attributeCreated, attributeUpdated and attributeDeleted; without the trigger a broker notifies only creations and updates of attributes |
| `notification.format` | `normalized` | the attribute types, sub-attributes and datasetIds |
| `notification.sysAttrs` | `true` | `modifiedAt` tells a changed attribute from an unchanged one |
| `notification.endpoint` | `uri` `<notifyUrl>/notify/<source>`, `accept` `application/json`, `cooldown` `--cooldown` | |
| `expiresAt` | now + `--subscriptionTtl` | renewed while cornus runs, so a cornus that is gone for good leaves no subscription behind for long |
| `jsonldContext` | `--jsonldContext` | when given |

There is no `throttling` and no `timeInterval`: either would drop changes.

## Keeping them

Every `--checkInterval` cornus reads each subscription back (`GET /ngsi-ld/v1/subscriptions/<id>`):

- **Gone** (404 - deleted, or lost in a restart of a broker without persistence): created again, and a
  [gap](guarantees.md#gaps) opens.
- **Expiring** (less than three intervals left): renewed.
- **`status: failed`**: logged.
- **The broker does not answer**: logged, nothing else. It says nothing about its subscriptions.

## A broker that does not take `type "*"`

If the broker answers the `"*"` subscription with 400, cornus subscribes to the types the broker has
(`GET /ngsi-ld/v1/types`) instead, and follows that list: a type that appears is added at the next check. The
changes of a type before it is in the list are not notified.

## Tenants

`--tenants` names the tenants (`-` for the default tenant): each gets its own subscriptions, with the same ids, and
its notifications carry its name (`NGSILD-Tenant`), which goes into every record's `tenant`.
