--
-- FILE            feldera.sql - concord's Kafka topic in Feldera: the history, and views kept up to date incrementally
--
-- Copyright 2026 Seamware
-- SPDX-License-Identifier: Apache-2.0
--
-- A Feldera pipeline's program: the topic and the bootstrap servers are in concord_records' connector below
-- (concord.records, localhost:9092 - change them there). With --kafkaTopicPerType, a connector per topic in the
-- same table. doc/ivm.md says how to make the pipeline and why each view is as it is.
--
-- concord_records - the topic as concord writes it: a record per change of an attribute instance, and the
-- deletions and gaps. `value`, `object`, `geometry` and `subAttrs` are VARIANT: an attribute's value may be a number,
-- a string, a boolean or JSON. The times are TIMESTAMP, in UTC (concord writes them in UTC, with a Z).
--
CREATE TABLE concord_records (
  "key"             VARCHAR,
  "op"              VARCHAR,
  "source"          VARCHAR,
  "tenant"          VARCHAR,
  "servicePath"     VARCHAR,
  "scope"           VARCHAR,
  "entityId"        VARCHAR,
  "entityType"      VARCHAR,
  "attr"            VARCHAR,
  "attrType"        VARCHAR,
  "datasetId"       VARCHAR,
  "value"           VARIANT,
  "object"          VARIANT,
  "geometry"        VARIANT,
  "unitCode"        VARCHAR,
  "subAttrs"        VARIANT,
  "observedAt"      TIMESTAMP,
  "createdAt"       TIMESTAMP,
  "modifiedAt"      TIMESTAMP,
  "deletedAt"       TIMESTAMP,
  "expiresAt"       TIMESTAMP,
  "entityExpiresAt" TIMESTAMP,
  "gapFrom"         TIMESTAMP,
  "receivedAt"      TIMESTAMP
) WITH (
  'materialized' = 'true',
  'connectors'   = '[{
    "name": "concord",
    "transport": {
      "name":   "kafka_input",
      "config": { "bootstrap.servers": "localhost:9092", "topic": "concord.records", "start_from": "earliest" }
    },
    "format": { "name": "json", "config": { "update_format": "raw", "array": false } }
  }]'
);

--
-- concord_changes - each change once: a record that came twice (at least once delivery, a fill's margin) has the
-- same key; the first one is kept. changedAt: the change's time - a deletion's deletedAt (its modifiedAt is that of
-- the value it deleted), an update's modifiedAt. v2Type: the entity type where it is part of the entity's name
-- (NGSIv2), NULL otherwise
--
CREATE MATERIALIZED VIEW concord_changes AS
SELECT "key", "op", "source", "tenant", "servicePath", "scope", "entityId", "entityType", "attr", "attrType", "datasetId",
       "value", "object", "geometry", "unitCode", "subAttrs",
       "observedAt", "createdAt", "modifiedAt", "deletedAt", "expiresAt", "entityExpiresAt", "receivedAt",
       COALESCE("deletedAt", "modifiedAt") AS "changedAt",
       CASE WHEN "servicePath" IS NULL THEN NULL ELSE "entityType" END AS "v2Type"
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY "key" ORDER BY "receivedAt") AS rn
  FROM concord_records
  WHERE "op" IN ('updated', 'deleted')
) t
WHERE rn = 1;

--
-- concord_entity_deletions - each entity's last deletion. An entity is named by its source, tenant and id - NGSIv2's
-- by its service path and type as well (NGSI-LD's servicePath is NULL, and its type is not part of the name: a type
-- may be added to an entity)
--
CREATE MATERIALIZED VIEW concord_entity_deletions AS
SELECT "source", "tenant", "servicePath", "entityId", "v2Type", max("deletedAt") AS "deletedAt"
FROM concord_changes
WHERE "op" = 'deleted' AND "attr" IS NULL
GROUP BY "source", "tenant", "servicePath", "entityId", "v2Type";

--
-- concord_now - each attribute instance's value now: its newest change by the change's own time (changedAt), not by
-- arrival - a gap's fill, and a change from another broker instance, arrive after newer ones. An instance whose
-- newest change is its deletion is gone; so is one whose entity was deleted after it (an entity created again has
-- newer changes).
--
CREATE MATERIALIZED VIEW concord_now AS
SELECT n."source", n."tenant", n."servicePath", n."scope", n."entityId", n."entityType", n."attr", n."attrType", n."datasetId",
       n."value", n."object", n."geometry", n."unitCode", n."subAttrs", n."observedAt", n."createdAt", n."modifiedAt",
       n."expiresAt", n."entityExpiresAt"
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY "source", "tenant", "servicePath", "v2Type", "entityId", "attr", "datasetId"
                               ORDER BY "changedAt" DESC) AS rn
  FROM concord_changes
  WHERE "attr" IS NOT NULL
) n
LEFT JOIN concord_entity_deletions d
  ON  d."source" = n."source"
  AND d."entityId" = n."entityId"
  AND COALESCE(d."tenant", '')      = COALESCE(n."tenant", '')
  AND COALESCE(d."servicePath", '') = COALESCE(n."servicePath", '')
  AND COALESCE(d."v2Type", '')      = COALESCE(n."v2Type", '')
WHERE n.rn = 1
  AND n."op" = 'updated'
  AND (d."deletedAt" IS NULL OR n."modifiedAt" > d."deletedAt");

--
-- concord_gaps - each gap and whether it was filled: while a gap is open, the views lack the changes it holds
--
CREATE MATERIALIZED VIEW concord_gaps AS
SELECT g."source", g."tenant", g."gapFrom", g."receivedAt" AS "gapTo", f."receivedAt" IS NOT NULL AS "filled",
       CAST(f."value" AS BIGINT) AS "filledInstances"
FROM (SELECT DISTINCT "source", "tenant", "gapFrom", "receivedAt" FROM concord_records WHERE "op" = 'gap') g
LEFT JOIN (SELECT "source", "tenant", "gapFrom", "receivedAt", "value"
           FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY "source", "tenant", "gapFrom" ORDER BY "receivedAt") AS rn
                 FROM concord_records WHERE "op" = 'gapFilled') ff
           WHERE rn = 1) f
  ON  f."source" = g."source"
  AND COALESCE(f."tenant", '') = COALESCE(g."tenant", '')
  AND f."gapFrom" = g."gapFrom";

--
-- Two examples of views over those. A view's SQL is the user's: these show the two kinds.
--
-- concord_numbers_now - over the values now: per entity type and attribute, how many instances have a number, and
-- their average, minimum and maximum
--
CREATE MATERIALIZED VIEW concord_numbers_now AS
SELECT "entityType", "attr", count(*) AS "instances", avg("number") AS "avg", min("number") AS "min", max("number") AS "max"
FROM (SELECT "entityType", "attr", CAST("value" AS DOUBLE) AS "number"
      FROM concord_now
      WHERE TYPEOF("value") IN ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'BIGINT UNSIGNED', 'DECIMAL', 'REAL', 'DOUBLE')) t
GROUP BY "entityType", "attr";

--
-- concord_changes_hourly - over the history: the changes of each hour (by the change's own time) per entity type and
-- attribute. A change that arrives late counts in its own hour: no LATENESS is declared, nothing is dropped for being
-- late.
--
CREATE MATERIALIZED VIEW concord_changes_hourly AS
SELECT FLOOR("changedAt" TO HOUR) AS "hour", "entityType", "attr", count(*) AS "changes"
FROM concord_changes
WHERE "attr" IS NOT NULL
GROUP BY FLOOR("changedAt" TO HOUR), "entityType", "attr";
