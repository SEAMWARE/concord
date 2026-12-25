--
-- FILE            flink-postgres.sql - the PostgreSQL tables Flink keeps concord's views in (doc/ivm/flink.sql)
--
-- Copyright 2026 Seamware
-- SPDX-License-Identifier: Apache-2.0
--
--   psql -h <postgres> -d concord -f flink-postgres.sql
--
-- Flink writes each view into its table by the table's primary key: a row that changes is updated, a row that leaves
-- the view (an attribute instance deleted) is deleted. A primary key's columns cannot be NULL: where a name's part
-- is NULL in concord's records (tenant, servicePath, datasetId, the NGSI-LD v2Type), its column here is '' instead.
-- The times are in UTC, as concord writes them, without a zone. doc/ivm.md says why each view is as it is.
--
-- Flink's JDBC connector does not quote the column names it writes: a table's columns are named here without quotes
-- (PostgreSQL makes them lowercase, as Flink's are), in a table <view>_rows; the view <view> over it gives them the
-- names of concord's records, as the other engines' views have them ("entityId").
--
-- concord_changes - each change once (one record per key), with changedAt, the change's time
--
CREATE TABLE IF NOT EXISTS concord_changes_rows (
  key             TEXT PRIMARY KEY,
  op              TEXT,
  source          TEXT,
  tenant          TEXT,
  servicePath     TEXT,
  scope           TEXT,
  entityId        TEXT,
  entityType      TEXT,
  attr            TEXT,
  attrType        TEXT,
  datasetId       TEXT,
  value           JSONB,
  object          JSONB,
  geometry        JSONB,
  unitCode        TEXT,
  subAttrs        JSONB,
  observedAt      TIMESTAMP(6),
  createdAt       TIMESTAMP(6),
  modifiedAt      TIMESTAMP(6),
  deletedAt       TIMESTAMP(6),
  expiresAt       TIMESTAMP(6),
  entityExpiresAt TIMESTAMP(6),
  receivedAt      TIMESTAMP(6),
  changedAt       TIMESTAMP(6)
);

--
-- concord_now - each attribute instance's value now
--
CREATE TABLE IF NOT EXISTS concord_now_rows (
  source          TEXT NOT NULL,
  tenant          TEXT NOT NULL,
  servicePath     TEXT NOT NULL,
  v2Type          TEXT NOT NULL,
  entityId        TEXT NOT NULL,
  attr            TEXT NOT NULL,
  datasetId       TEXT NOT NULL,
  scope           TEXT,
  entityType      TEXT,
  attrType        TEXT,
  value           JSONB,
  object          JSONB,
  geometry        JSONB,
  unitCode        TEXT,
  subAttrs        JSONB,
  observedAt      TIMESTAMP(6),
  createdAt       TIMESTAMP(6),
  modifiedAt      TIMESTAMP(6),
  expiresAt       TIMESTAMP(6),
  entityExpiresAt TIMESTAMP(6),
  PRIMARY KEY (source, tenant, servicePath, v2Type, entityId, attr, datasetId)
);

--
-- concord_gaps - each gap, and whether it was filled
--
CREATE TABLE IF NOT EXISTS concord_gaps_rows (
  source          TEXT NOT NULL,
  tenant          TEXT NOT NULL,
  gapFrom         TIMESTAMP(6) NOT NULL,
  gapTo           TIMESTAMP(6) NOT NULL,
  filled          BOOLEAN,
  filledInstances BIGINT,
  PRIMARY KEY (source, tenant, gapFrom, gapTo)
);

--
-- The two examples: over the values now, over the history
--
CREATE TABLE IF NOT EXISTS concord_numbers_now_rows (
  entityType      TEXT NOT NULL,
  attr            TEXT NOT NULL,
  instances       BIGINT,
  avg             DOUBLE PRECISION,
  min             DOUBLE PRECISION,
  max             DOUBLE PRECISION,
  PRIMARY KEY (entityType, attr)
);

CREATE TABLE IF NOT EXISTS concord_changes_hourly_rows (
  hour            TIMESTAMP(6) NOT NULL,
  entityType      TEXT NOT NULL,
  attr            TEXT NOT NULL,
  changes         BIGINT,
  PRIMARY KEY (hour, entityType, attr)
);

--
-- The views: the tables' rows, the columns as concord names them
--
CREATE OR REPLACE VIEW concord_changes AS
SELECT key AS "key",
       op AS "op",
       source AS "source",
       tenant AS "tenant",
       servicepath AS "servicePath",
       scope AS "scope",
       entityid AS "entityId",
       entitytype AS "entityType",
       attr AS "attr",
       attrtype AS "attrType",
       datasetid AS "datasetId",
       value AS "value",
       object AS "object",
       geometry AS "geometry",
       unitcode AS "unitCode",
       subattrs AS "subAttrs",
       observedat AS "observedAt",
       createdat AS "createdAt",
       modifiedat AS "modifiedAt",
       deletedat AS "deletedAt",
       expiresat AS "expiresAt",
       entityexpiresat AS "entityExpiresAt",
       receivedat AS "receivedAt",
       changedat AS "changedAt"
FROM concord_changes_rows;

CREATE OR REPLACE VIEW concord_now AS
SELECT source AS "source",
       tenant AS "tenant",
       servicepath AS "servicePath",
       v2type AS "v2Type",
       entityid AS "entityId",
       attr AS "attr",
       datasetid AS "datasetId",
       scope AS "scope",
       entitytype AS "entityType",
       attrtype AS "attrType",
       value AS "value",
       object AS "object",
       geometry AS "geometry",
       unitcode AS "unitCode",
       subattrs AS "subAttrs",
       observedat AS "observedAt",
       createdat AS "createdAt",
       modifiedat AS "modifiedAt",
       expiresat AS "expiresAt",
       entityexpiresat AS "entityExpiresAt"
FROM concord_now_rows;

CREATE OR REPLACE VIEW concord_gaps AS
SELECT source AS "source",
       tenant AS "tenant",
       gapfrom AS "gapFrom",
       gapto AS "gapTo",
       filled AS "filled",
       filledinstances AS "filledInstances"
FROM concord_gaps_rows;

CREATE OR REPLACE VIEW concord_numbers_now AS
SELECT entitytype AS "entityType",
       attr AS "attr",
       instances AS "instances",
       avg AS "avg",
       min AS "min",
       max AS "max"
FROM concord_numbers_now_rows;

CREATE OR REPLACE VIEW concord_changes_hourly AS
SELECT hour AS "hour",
       entitytype AS "entityType",
       attr AS "attr",
       changes AS "changes"
FROM concord_changes_hourly_rows;
