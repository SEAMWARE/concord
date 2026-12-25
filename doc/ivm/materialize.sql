--
-- FILE            materialize.sql - concord's Kafka topic in Materialize: the history, and views kept up to date incrementally
--
-- Copyright 2026 Seamware
-- SPDX-License-Identifier: Apache-2.0
--
--   psql -h <materialize> -p 6875 -d materialize -U materialize -v topic=concord.records -v kafka=<bootstrap servers> -f materialize.sql
--
-- One topic (--kafkaTopic); with --kafkaTopicPerType, a source per topic. The topic must exist: Kafka makes it at concord's
-- first record (auto.create.topics.enable), or make it first. doc/ivm.md says why each view is as it is.
--
-- concord_kafka, concord_source - the connection to Kafka, and the topic as it comes: a JSONB column (data) a record
--
CREATE CONNECTION IF NOT EXISTS concord_kafka TO KAFKA (BROKER :'kafka', SECURITY PROTOCOL = 'PLAINTEXT');

CREATE SOURCE IF NOT EXISTS concord_source
  FROM KAFKA CONNECTION concord_kafka (TOPIC :'topic')
  FORMAT JSON;

--
-- concord_records - the topic as concord writes it: a record per change of an attribute instance, and the deletions
-- and gaps. `value`, `object`, `geometry` and `subAttrs` stay JSONB: an attribute's value may be a number, a string,
-- a boolean or JSON. A view, not kept: what reads it reads the source.
--
CREATE VIEW concord_records AS
SELECT data->>'key'                          AS "key",
       data->>'op'                           AS "op",
       data->>'source'                       AS "source",
       data->>'tenant'                       AS "tenant",
       data->>'servicePath'                  AS "servicePath",
       data->>'scope'                        AS "scope",
       data->>'entityId'                     AS "entityId",
       data->>'entityType'                   AS "entityType",
       data->>'attr'                         AS "attr",
       data->>'attrType'                     AS "attrType",
       data->>'datasetId'                    AS "datasetId",
       data->'value'                         AS "value",
       data->'object'                        AS "object",
       data->'geometry'                      AS "geometry",
       data->>'unitCode'                     AS "unitCode",
       data->'subAttrs'                      AS "subAttrs",
       (data->>'observedAt')::TIMESTAMPTZ      AS "observedAt",
       (data->>'createdAt')::TIMESTAMPTZ       AS "createdAt",
       (data->>'modifiedAt')::TIMESTAMPTZ      AS "modifiedAt",
       (data->>'deletedAt')::TIMESTAMPTZ       AS "deletedAt",
       (data->>'expiresAt')::TIMESTAMPTZ       AS "expiresAt",
       (data->>'entityExpiresAt')::TIMESTAMPTZ AS "entityExpiresAt",
       (data->>'gapFrom')::TIMESTAMPTZ         AS "gapFrom",
       (data->>'receivedAt')::TIMESTAMPTZ      AS "receivedAt"
FROM concord_source;

--
-- concord_changes - each change once: a record that came twice (at least once delivery, a fill's margin) has the
-- same key; the first one is kept. changedAt: the change's time - a deletion's deletedAt (its modifiedAt is that of
-- the value it deleted), an update's modifiedAt
--
CREATE MATERIALIZED VIEW IF NOT EXISTS concord_changes AS
SELECT DISTINCT ON ("key")
       "key", "op", "source", "tenant", "servicePath", "scope", "entityId", "entityType", "attr", "attrType", "datasetId",
       "value", "object", "geometry", "unitCode", "subAttrs",
       "observedAt", "createdAt", "modifiedAt", "deletedAt", "expiresAt", "entityExpiresAt", "receivedAt",
       COALESCE("deletedAt", "modifiedAt") AS "changedAt"
FROM concord_records
WHERE "op" IN ('updated', 'deleted')
ORDER BY "key", "receivedAt";

--
-- concord_entity_deletions - each entity's last deletion. An entity is named by its source, tenant and id - NGSIv2's
-- by its service path and type as well (NGSI-LD's servicePath is NULL, and its type is not part of the name: a type
-- may be added to an entity)
--
CREATE MATERIALIZED VIEW IF NOT EXISTS concord_entity_deletions AS
SELECT "source", "tenant", "servicePath", "entityId",
       CASE WHEN "servicePath" IS NULL THEN NULL ELSE "entityType" END AS "v2Type",
       max("deletedAt") AS "deletedAt"
FROM concord_changes
WHERE "op" = 'deleted' AND "attr" IS NULL
GROUP BY 1, 2, 3, 4, 5;

--
-- concord_now - each attribute instance's value now: its newest change by the change's own time (changedAt), not by
-- arrival - a gap's fill, and a change from another broker instance, arrive after newer ones. An instance whose
-- newest change is its deletion is gone; so is one whose entity was deleted after it (an entity created again has
-- newer changes).
--
CREATE MATERIALIZED VIEW IF NOT EXISTS concord_now AS
SELECT n."source", n."tenant", n."servicePath", n."scope", n."entityId", n."entityType", n."attr", n."attrType", n."datasetId",
       n."value", n."object", n."geometry", n."unitCode", n."subAttrs", n."observedAt", n."createdAt", n."modifiedAt",
       n."expiresAt", n."entityExpiresAt"
FROM (
  SELECT DISTINCT ON ("source", "tenant", "servicePath", CASE WHEN "servicePath" IS NULL THEN NULL ELSE "entityType" END,
                      "entityId", "attr", "datasetId")
         *
  FROM concord_changes
  WHERE "attr" IS NOT NULL
  ORDER BY "source", "tenant", "servicePath", CASE WHEN "servicePath" IS NULL THEN NULL ELSE "entityType" END,
           "entityId", "attr", "datasetId", "changedAt" DESC
) n
LEFT JOIN concord_entity_deletions d
  ON  d."source" = n."source"
  AND d."entityId" = n."entityId"
  AND COALESCE(d."tenant", '')      = COALESCE(n."tenant", '')
  AND COALESCE(d."servicePath", '') = COALESCE(n."servicePath", '')
  AND COALESCE(d."v2Type", '')      = CASE WHEN n."servicePath" IS NULL THEN '' ELSE n."entityType" END
WHERE n."op" = 'updated'
  AND (d."deletedAt" IS NULL OR n."modifiedAt" > d."deletedAt");

--
-- concord_gaps - each gap and whether it was filled: while a gap is open, the views lack the changes it holds
--
CREATE MATERIALIZED VIEW IF NOT EXISTS concord_gaps AS
SELECT g."source", g."tenant", g."gapFrom", g."receivedAt" AS "gapTo", f."receivedAt" IS NOT NULL AS "filled",
       (f."value"::NUMERIC)::BIGINT AS "filledInstances"
FROM (SELECT DISTINCT "source", "tenant", "gapFrom", "receivedAt" FROM concord_records WHERE "op" = 'gap') g
LEFT JOIN (SELECT DISTINCT ON ("source", "tenant", "gapFrom") "source", "tenant", "gapFrom", "receivedAt", "value"
           FROM concord_records WHERE "op" = 'gapFilled'
           ORDER BY "source", "tenant", "gapFrom", "receivedAt") f
  ON  f."source" = g."source"
  AND COALESCE(f."tenant", '') = COALESCE(g."tenant", '')
  AND f."gapFrom" = g."gapFrom";

--
-- Two examples of views over those. A view's SQL is the user's: these show the two kinds.
--
-- concord_numbers_now - over the values now: per entity type and attribute, how many instances have a number, and
-- their average, minimum and maximum
--
CREATE MATERIALIZED VIEW IF NOT EXISTS concord_numbers_now AS
SELECT "entityType", "attr", count(*) AS "instances", avg("value"::FLOAT8) AS "avg", min("value"::FLOAT8) AS "min",
       max("value"::FLOAT8) AS "max"
FROM concord_now
WHERE jsonb_typeof("value") = 'number'
GROUP BY "entityType", "attr";

--
-- concord_changes_hourly - over the history: the changes of each hour (by the change's own time) per entity type and
-- attribute. A change that arrives late counts in its own hour: nothing is dropped for being late.
--
CREATE MATERIALIZED VIEW IF NOT EXISTS concord_changes_hourly AS
SELECT date_trunc('hour', "changedAt") AS "hour", "entityType", "attr", count(*) AS "changes"
FROM concord_changes
WHERE "attr" IS NOT NULL
GROUP BY 1, "entityType", "attr";
