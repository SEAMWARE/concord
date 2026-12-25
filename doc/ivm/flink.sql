--
-- FILE            flink.sql - concord's Kafka topic in Flink SQL: views kept up to date incrementally, in PostgreSQL tables
--
-- Copyright 2026 Seamware
-- SPDX-License-Identifier: Apache-2.0
--
--   sql-client.sh -f flink.sql        (the tables of flink-postgres.sql made first, in PostgreSQL)
--
-- The topic and the bootstrap servers are in concord_topic below (concord.records, localhost:9092), the PostgreSQL
-- database in the pg_ tables (jdbc:postgresql://localhost:5432/concord, postgres/postgres): change them there. With
-- --kafkaTopicPerType, a topic list ('topic' = 'a;b'). doc/ivm.md says why each view is as it is.
--
-- One job, the five INSERTs at the end: Flink keeps each view's state, PostgreSQL the views' rows.
--
SET 'execution.checkpointing.interval' = '10s';

--
-- concord_topic - the topic as it comes, a record a line. Flink's json format gives a member that is a number in one
-- record and a string in another without its JSON type (a string without its quotes): the records are taken apart
-- with Flink's JSON functions instead
--
CREATE TABLE concord_topic (
  msg STRING
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'concord.records',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id'          = 'concord-flink',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'raw'
);

--
-- concord_records - the topic as concord writes it: a record per change of an attribute instance, and the
-- deletions and gaps. `value`, `object`, `geometry` and `subAttrs` are JSON text (JSON_QUERY wraps a member in an
-- array, taken off here: "running" keeps its quotes, 20 is 20). The times are TIMESTAMP(6), in UTC, as concord writes
-- them.
--
CREATE TEMPORARY VIEW concord_records AS
SELECT JSON_VALUE(msg, '$.key')         AS `key`,
       JSON_VALUE(msg, '$.op')          AS `op`,
       JSON_VALUE(msg, '$.source')      AS `source`,
       JSON_VALUE(msg, '$.tenant')      AS `tenant`,
       JSON_VALUE(msg, '$.servicePath') AS `servicePath`,
       JSON_VALUE(msg, '$.scope')       AS `scope`,
       JSON_VALUE(msg, '$.entityId')    AS `entityId`,
       JSON_VALUE(msg, '$.entityType')  AS `entityType`,
       JSON_VALUE(msg, '$.attr')        AS `attr`,
       JSON_VALUE(msg, '$.attrType')    AS `attrType`,
       JSON_VALUE(msg, '$.datasetId')   AS `datasetId`,
       NULLIF(SUBSTRING(JSON_QUERY(msg, '$.value'    WITH UNCONDITIONAL ARRAY WRAPPER) FROM 2 FOR CHAR_LENGTH(JSON_QUERY(msg, '$.value'    WITH UNCONDITIONAL ARRAY WRAPPER)) - 2), '') AS `value`,
       NULLIF(SUBSTRING(JSON_QUERY(msg, '$.object'   WITH UNCONDITIONAL ARRAY WRAPPER) FROM 2 FOR CHAR_LENGTH(JSON_QUERY(msg, '$.object'   WITH UNCONDITIONAL ARRAY WRAPPER)) - 2), '') AS `object`,
       NULLIF(SUBSTRING(JSON_QUERY(msg, '$.geometry' WITH UNCONDITIONAL ARRAY WRAPPER) FROM 2 FOR CHAR_LENGTH(JSON_QUERY(msg, '$.geometry' WITH UNCONDITIONAL ARRAY WRAPPER)) - 2), '') AS `geometry`,
       JSON_VALUE(msg, '$.unitCode')    AS `unitCode`,
       NULLIF(SUBSTRING(JSON_QUERY(msg, '$.subAttrs' WITH UNCONDITIONAL ARRAY WRAPPER) FROM 2 FOR CHAR_LENGTH(JSON_QUERY(msg, '$.subAttrs' WITH UNCONDITIONAL ARRAY WRAPPER)) - 2), '') AS `subAttrs`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.observedAt'),      'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `observedAt`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.createdAt'),       'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `createdAt`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.modifiedAt'),      'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `modifiedAt`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.deletedAt'),       'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `deletedAt`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.expiresAt'),       'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `expiresAt`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.entityExpiresAt'), 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `entityExpiresAt`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.gapFrom'),         'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `gapFrom`,
       CAST(REPLACE(REPLACE(JSON_VALUE(msg, '$.receivedAt'),      'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS `receivedAt`
FROM concord_topic;

--
-- concord_changes - each change once: a record that came twice (at least once delivery, a fill's margin) has the
-- same key; the first one is kept. changedAt: the change's time - a deletion's deletedAt (its modifiedAt is that of
-- the value it deleted), an update's modifiedAt. v2Type: the entity type where it is part of the entity's name
-- (NGSIv2), NULL otherwise
--
CREATE TEMPORARY VIEW concord_changes AS
SELECT `key`, `op`, `source`, `tenant`, `servicePath`, `scope`, `entityId`, `entityType`, `attr`, `attrType`, `datasetId`,
       `value`, `object`, `geometry`, `unitCode`, `subAttrs`,
       `observedAt`, `createdAt`, `modifiedAt`, `deletedAt`, `expiresAt`, `entityExpiresAt`, `receivedAt`,
       COALESCE(`deletedAt`, `modifiedAt`) AS `changedAt`,
       CASE WHEN `servicePath` IS NULL THEN CAST(NULL AS STRING) ELSE `entityType` END AS `v2Type`
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY `key` ORDER BY `receivedAt`) AS rn
  FROM concord_records
  WHERE `op` IN ('updated', 'deleted')
)
WHERE rn = 1;

--
-- concord_entity_deletions - each entity's last deletion. An entity is named by its source, tenant and id - NGSIv2's
-- by its service path and type as well (NGSI-LD's servicePath is NULL, and its type is not part of the name: a type
-- may be added to an entity)
--
CREATE TEMPORARY VIEW concord_entity_deletions AS
SELECT `source`, `tenant`, `servicePath`, `entityId`, `v2Type`, MAX(`deletedAt`) AS `deletedAt`
FROM concord_changes
WHERE `op` = 'deleted' AND `attr` IS NULL
GROUP BY `source`, `tenant`, `servicePath`, `entityId`, `v2Type`;

--
-- concord_now - each attribute instance's value now: its newest change by the change's own time (changedAt), not by
-- arrival - a gap's fill, and a change from another broker instance, arrive after newer ones. An instance whose
-- newest change is its deletion is gone; so is one whose entity was deleted after it (an entity created again has
-- newer changes).
--
CREATE TEMPORARY VIEW concord_now AS
SELECT n.`source`, n.`tenant`, n.`servicePath`, n.`v2Type`, n.`scope`, n.`entityId`, n.`entityType`, n.`attr`, n.`attrType`,
       n.`datasetId`, n.`value`, n.`object`, n.`geometry`, n.`unitCode`, n.`subAttrs`, n.`observedAt`, n.`createdAt`,
       n.`modifiedAt`, n.`expiresAt`, n.`entityExpiresAt`
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY `source`, `tenant`, `servicePath`, `v2Type`, `entityId`, `attr`, `datasetId`
                               ORDER BY `changedAt` DESC) AS rn
  FROM concord_changes
  WHERE `attr` IS NOT NULL
) n
LEFT JOIN concord_entity_deletions d
  ON  d.`source` = n.`source`
  AND d.`entityId` = n.`entityId`
  AND COALESCE(d.`tenant`, '')      = COALESCE(n.`tenant`, '')
  AND COALESCE(d.`servicePath`, '') = COALESCE(n.`servicePath`, '')
  AND COALESCE(d.`v2Type`, '')      = COALESCE(n.`v2Type`, '')
WHERE n.rn = 1
  AND n.`op` = 'updated'
  AND (d.`deletedAt` IS NULL OR n.`modifiedAt` > d.`deletedAt`);

--
-- concord_gaps - each gap and whether it was filled: while a gap is open, the views lack the changes it holds
--
CREATE TEMPORARY VIEW concord_gaps AS
SELECT g.`source`, g.`tenant`, g.`gapFrom`, g.`receivedAt` AS `gapTo`, f.`receivedAt` IS NOT NULL AS `filled`,
       CAST(f.`value` AS BIGINT) AS `filledInstances`
FROM (SELECT DISTINCT `source`, `tenant`, `gapFrom`, `receivedAt` FROM concord_records WHERE `op` = 'gap') g
LEFT JOIN (SELECT `source`, `tenant`, `gapFrom`, `receivedAt`, `value`
           FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY `source`, `tenant`, `gapFrom` ORDER BY `receivedAt`) AS rn
                 FROM concord_records WHERE `op` = 'gapFilled')
           WHERE rn = 1) f
  ON  f.`source` = g.`source`
  AND COALESCE(f.`tenant`, '') = COALESCE(g.`tenant`, '')
  AND f.`gapFrom` = g.`gapFrom`;

--
-- Two examples of views over those. A view's SQL is the user's: these show the two kinds.
--
-- concord_numbers_now - over the values now: per entity type and attribute, how many instances have a number, and
-- their average, minimum and maximum (a JSON string keeps its quotes: only a JSON number is a DOUBLE)
--
CREATE TEMPORARY VIEW concord_numbers_now AS
SELECT `entityType`, `attr`, COUNT(*) AS `instances`, AVG(`number`) AS `avg`, MIN(`number`) AS `min`, MAX(`number`) AS `max`
FROM (SELECT `entityType`, `attr`, TRY_CAST(`value` AS DOUBLE) AS `number` FROM concord_now)
WHERE `number` IS NOT NULL
GROUP BY `entityType`, `attr`;

--
-- concord_changes_hourly - over the history: the changes of each hour (by the change's own time) per entity type and
-- attribute. A change that arrives late counts in its own hour: no watermark, nothing is dropped for being late.
--
CREATE TEMPORARY VIEW concord_changes_hourly AS
SELECT FLOOR(`changedAt` TO HOUR) AS `hour`, `entityType`, `attr`, COUNT(*) AS `changes`
FROM concord_changes
WHERE `attr` IS NOT NULL
GROUP BY FLOOR(`changedAt` TO HOUR), `entityType`, `attr`;

--
-- The PostgreSQL tables (flink-postgres.sql), written by primary key: an upsert, and a delete for a row that leaves
-- its view. stringtype=unspecified: PostgreSQL takes the JSON text into its JSONB columns
--
CREATE TEMPORARY TABLE pg_concord_changes (
  `key` STRING, `op` STRING, `source` STRING, `tenant` STRING, `servicePath` STRING, `scope` STRING, `entityId` STRING,
  `entityType` STRING, `attr` STRING, `attrType` STRING, `datasetId` STRING, `value` STRING, `object` STRING,
  `geometry` STRING, `unitCode` STRING, `subAttrs` STRING, `observedAt` TIMESTAMP(6), `createdAt` TIMESTAMP(6),
  `modifiedAt` TIMESTAMP(6), `deletedAt` TIMESTAMP(6), `expiresAt` TIMESTAMP(6), `entityExpiresAt` TIMESTAMP(6),
  `receivedAt` TIMESTAMP(6), `changedAt` TIMESTAMP(6),
  PRIMARY KEY (`key`) NOT ENFORCED
) WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://localhost:5432/concord?stringtype=unspecified',
        'username' = 'postgres', 'password' = 'postgres', 'table-name' = 'concord_changes_rows');

CREATE TEMPORARY TABLE pg_concord_now (
  `source` STRING, `tenant` STRING, `servicePath` STRING, `v2Type` STRING, `entityId` STRING, `attr` STRING,
  `datasetId` STRING, `scope` STRING, `entityType` STRING, `attrType` STRING, `value` STRING, `object` STRING,
  `geometry` STRING, `unitCode` STRING, `subAttrs` STRING, `observedAt` TIMESTAMP(6), `createdAt` TIMESTAMP(6),
  `modifiedAt` TIMESTAMP(6), `expiresAt` TIMESTAMP(6), `entityExpiresAt` TIMESTAMP(6),
  PRIMARY KEY (`source`, `tenant`, `servicePath`, `v2Type`, `entityId`, `attr`, `datasetId`) NOT ENFORCED
) WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://localhost:5432/concord?stringtype=unspecified',
        'username' = 'postgres', 'password' = 'postgres', 'table-name' = 'concord_now_rows');

CREATE TEMPORARY TABLE pg_concord_gaps (
  `source` STRING, `tenant` STRING, `gapFrom` TIMESTAMP(6), `gapTo` TIMESTAMP(6), `filled` BOOLEAN, `filledInstances` BIGINT,
  PRIMARY KEY (`source`, `tenant`, `gapFrom`, `gapTo`) NOT ENFORCED
) WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://localhost:5432/concord?stringtype=unspecified',
        'username' = 'postgres', 'password' = 'postgres', 'table-name' = 'concord_gaps_rows');

CREATE TEMPORARY TABLE pg_concord_numbers_now (
  `entityType` STRING, `attr` STRING, `instances` BIGINT, `avg` DOUBLE, `min` DOUBLE, `max` DOUBLE,
  PRIMARY KEY (`entityType`, `attr`) NOT ENFORCED
) WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://localhost:5432/concord?stringtype=unspecified',
        'username' = 'postgres', 'password' = 'postgres', 'table-name' = 'concord_numbers_now_rows');

CREATE TEMPORARY TABLE pg_concord_changes_hourly (
  `hour` TIMESTAMP(6), `entityType` STRING, `attr` STRING, `changes` BIGINT,
  PRIMARY KEY (`hour`, `entityType`, `attr`) NOT ENFORCED
) WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://localhost:5432/concord?stringtype=unspecified',
        'username' = 'postgres', 'password' = 'postgres', 'table-name' = 'concord_changes_hourly_rows');

--
-- The job: each view into its table. A NULL part of a primary key is '' in PostgreSQL
--
EXECUTE STATEMENT SET
BEGIN
INSERT INTO pg_concord_changes
  SELECT `key`, `op`, `source`, `tenant`, `servicePath`, `scope`, `entityId`, `entityType`, `attr`, `attrType`, `datasetId`,
         `value`, `object`, `geometry`, `unitCode`, `subAttrs`, `observedAt`, `createdAt`, `modifiedAt`, `deletedAt`,
         `expiresAt`, `entityExpiresAt`, `receivedAt`, `changedAt`
  FROM concord_changes;
INSERT INTO pg_concord_now
  SELECT `source`, COALESCE(`tenant`, ''), COALESCE(`servicePath`, ''), COALESCE(`v2Type`, ''), `entityId`, `attr`,
         COALESCE(`datasetId`, ''), `scope`, `entityType`, `attrType`, `value`, `object`, `geometry`, `unitCode`, `subAttrs`,
         `observedAt`, `createdAt`, `modifiedAt`, `expiresAt`, `entityExpiresAt`
  FROM concord_now;
INSERT INTO pg_concord_gaps
  SELECT `source`, COALESCE(`tenant`, ''), `gapFrom`, `gapTo`, `filled`, `filledInstances` FROM concord_gaps;
INSERT INTO pg_concord_numbers_now
  SELECT COALESCE(`entityType`, ''), `attr`, `instances`, `avg`, `min`, `max` FROM concord_numbers_now;
INSERT INTO pg_concord_changes_hourly
  SELECT `hour`, COALESCE(`entityType`, ''), `attr`, `changes` FROM concord_changes_hourly;
END;
