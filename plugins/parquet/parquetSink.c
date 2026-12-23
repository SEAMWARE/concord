//
// FILE            parquetSink.c - the parquet sink: Parquet files, partitioned by day, through DuckDB
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// A batch is appended to an in-memory DuckDB table and written as one Parquet file (zstd) per day it covers:
//
//   <parquetDir>/date=YYYY-MM-DD/part-<key>.parquet       (Hive partitioning; the day of receivedAt, UTC)
//
// <key> is the first record's key, in hex. Written under a temporary name, fsync'd, renamed, the directory
// fsync'd: then the batch is durable and write returns 0. A batch that failed comes again from the same first
// record - the same file names - so a file of the failed attempt is replaced, not added to: no duplicate rows.
//
// The columns: the record's members, the value in typed columns (valueNumber DOUBLE, valueInteger BIGINT,
// valueBool BOOLEAN, valueText VARCHAR, valueJson VARCHAR - JSON text, object VARCHAR - a Relationship's
// target), the times TIMESTAMP WITH TIME ZONE (UTC, microseconds: Parquet isAdjustedToUTC). Spark:
// spark.read.parquet("<parquetDir>"); DuckDB: read_parquet('<parquetDir>/*/*.parquet', hive_partitioning = true).
//
#include <stdio.h>                       // snprintf, rename
#include <stdlib.h>                      // calloc, free
#include <string.h>                      // strerror, strchr
#include <errno.h>                       // errno
#include <fcntl.h>                       // open
#include <time.h>                        // gmtime_r
#include <sys/stat.h>                    // mkdir
#include <unistd.h>                      // fsync, close, access

#include <duckdb.h>                      // duckdb_*

#include "corArgs/CorArg.h"              // CorArg, CORARGS_END

#include "ConcordSink.h"                  // ConcordSinkDriver, ConcordRecord
#include "concordRecordJson.h"            // concordOpName



typedef struct ParquetSink
{
  char                   name[64];
  const ConcordSinkHost*  hostP;
  duckdb_database        db;
  duckdb_connection      conn;
} ParquetSink;



static char* parquetDir       = NULL;
static char* parquetFailWhile = NULL;

static CorArg parquetArgV[] =
{
  CORARGS_SEPARATOR("The parquet sink"),
  { "--parquetDir",       NULL, CorArgString, (void*) &parquetDir,       CorArgOpt, (void*) "/var/lib/concord/parquet", NULL, NULL, "the directory the Parquet files go to, a sub-directory date=YYYY-MM-DD per day" },
  { "--parquetFailWhile", NULL, CorArgString, (void*) &parquetFailWhile, CorArgHid, NULL,                              NULL, NULL, "tests: while this file exists every write fails (a sink that is down)" },
  CORARGS_END
};



// -----------------------------------------------------------------------------
//
// sinkLog -
//
static void sinkLog(ParquetSink* sP, int severity, const char* funcName, int lineNo, const char* msg)
{
  sP->hostP->log(severity, sP->name, __FILE__, lineNo, funcName, msg);
}



// -----------------------------------------------------------------------------
//
// sql - a statement without a result; false and logged on error
//
static bool sql(ParquetSink* sP, const char* stmt, const char* funcName, int lineNo)
{
  duckdb_result result;
  char          msg[1024];

  if (duckdb_query(sP->conn, stmt, &result) == DuckDBError)
  {
    snprintf(msg, sizeof(msg), "DuckDB: %s", duckdb_result_error(&result));
    sinkLog(sP, 'E', funcName, lineNo, msg);
    duckdb_destroy_result(&result);
    return false;
  }

  duckdb_destroy_result(&result);
  return true;
}



// -----------------------------------------------------------------------------
//
// fileSync - fsync a file or a directory
//
static bool fileSync(const char* path)
{
  int fd = open(path, O_RDONLY);

  if (fd < 0)
    return false;

  bool ok = (fsync(fd) == 0);
  close(fd);

  return ok;
}



// -----------------------------------------------------------------------------
//
// parquetInit -
//
static void* parquetInit(const char* name, const ConcordSinkHost* hostP)
{
  ParquetSink* sP = calloc(1, sizeof(ParquetSink));
  char         msg[1200];

  snprintf(sP->name, sizeof(sP->name), "%s", name);
  sP->hostP = hostP;

  if (strchr(parquetDir, '\'') != NULL)      // it goes into SQL, quoted
  {
    snprintf(msg, sizeof(msg), "--parquetDir: a quote in the path is not supported: %s", parquetDir);
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
    free(sP);
    return NULL;
  }

  if ((mkdir(parquetDir, 0750) != 0) && (errno != EEXIST))
  {
    snprintf(msg, sizeof(msg), "cannot create %s: %s", parquetDir, strerror(errno));
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
    free(sP);
    return NULL;
  }

  if ((duckdb_open(NULL, &sP->db) == DuckDBError) || (duckdb_connect(sP->db, &sP->conn) == DuckDBError))
  {
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, "DuckDB could not be started");
    free(sP);
    return NULL;
  }

  //
  // The times are kept as TIMESTAMP (UTC by concord's word) and cast at the COPY: with the session in UTC the cast
  // keeps the instant, and the files get TIMESTAMP WITH TIME ZONE
  //
  if ((sql(sP, "SET TimeZone = 'UTC'", __FUNCTION__, __LINE__) == false) ||
      (sql(sP, "CREATE TABLE batch ("
               "day VARCHAR, key VARCHAR, op VARCHAR, source VARCHAR, tenant VARCHAR, servicePath VARCHAR, scope VARCHAR,"
               "entityId VARCHAR, entityType VARCHAR,"
               "attr VARCHAR, attrType VARCHAR, datasetId VARCHAR,"
               "valueNumber DOUBLE, valueInteger BIGINT, valueBool BOOLEAN, valueText VARCHAR, valueJson VARCHAR, object VARCHAR,"
               "geometry VARCHAR, unitCode VARCHAR, subAttrs VARCHAR,"
               "observedAt TIMESTAMP, createdAt TIMESTAMP, modifiedAt TIMESTAMP, deletedAt TIMESTAMP, expiresAt TIMESTAMP, entityExpiresAt TIMESTAMP,"
               "receivedAt TIMESTAMP, gapFrom TIMESTAMP)",
           __FUNCTION__, __LINE__) == false))
  {
    duckdb_disconnect(&sP->conn);
    duckdb_close(&sP->db);
    free(sP);
    return NULL;
  }

  snprintf(msg, sizeof(msg), "records go to %s/date=YYYY-MM-DD/ (DuckDB %s)", parquetDir, duckdb_library_version());
  sinkLog(sP, 'I', __FUNCTION__, __LINE__, msg);

  return sP;
}



// -----------------------------------------------------------------------------
//
// appendText - a string, or NULL
//
static inline void appendText(duckdb_appender appender, const char* s)
{
  if (s != NULL)
    duckdb_append_varchar(appender, s);
  else
    duckdb_append_null(appender);
}



// -----------------------------------------------------------------------------
//
// appendTime - ns since the epoch to a TIMESTAMP (µs); 0: NULL
//
static inline void appendTime(duckdb_appender appender, int64_t ns)
{
  if (ns != 0)
  {
    duckdb_timestamp ts = { .micros = ns / 1000 };
    duckdb_append_timestamp(appender, ts);
  }
  else
    duckdb_append_null(appender);
}



// -----------------------------------------------------------------------------
//
// dayOf - YYYY-MM-DD, UTC
//
static void dayOf(int64_t ns, char* day)
{
  time_t    secs = (time_t) (ns / 1000000000);
  struct tm tm;

  gmtime_r(&secs, &tm);
  snprintf(day, 11, "%04d-%02d-%02d", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
}



// -----------------------------------------------------------------------------
//
// parquetWrite -
//
static int parquetWrite(void* sinkP, const ConcordRecord* recordV, int records)
{
  ParquetSink*    sP = (ParquetSink*) sinkP;
  char            msg[1200];
  duckdb_appender appender;
  int             days = 0;

  if ((parquetFailWhile != NULL) && (access(parquetFailWhile, F_OK) == 0))
  {
    snprintf(msg, sizeof(msg), "%d record(s) not written: %s exists (--parquetFailWhile)", records, parquetFailWhile);
    sinkLog(sP, 'W', __FUNCTION__, __LINE__, msg);
    return -1;
  }

  if (duckdb_appender_create(sP->conn, NULL, "batch", &appender) == DuckDBError)
  {
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, "DuckDB: the appender could not be created");
    return -1;
  }

  char (*dayV)[11] = malloc(records * sizeof(*dayV));      // the days the batch covers (usually one)

  for (int ix = 0; ix < records; ix++)
  {
    const ConcordRecord* rP = &recordV[ix];
    char                day[11];
    char                key[17];

    dayOf(rP->receivedAt, day);
    snprintf(key, sizeof(key), "%016llx", (unsigned long long) rP->key);

    int dIx;
    for (dIx = 0; dIx < days; dIx++)
    {
      if (strcmp(dayV[dIx], day) == 0)
        break;
    }

    if (dIx == days)
      memcpy(dayV[days++], day, sizeof(day));

    duckdb_append_varchar(appender, day);
    duckdb_append_varchar(appender, key);
    duckdb_append_varchar(appender, concordOpName(rP->op));
    appendText(appender, rP->source);
    appendText(appender, rP->tenant);
    appendText(appender, rP->servicePath);
    appendText(appender, rP->scope);
    appendText(appender, rP->entityId);
    appendText(appender, rP->entityType);
    appendText(appender, rP->attr);
    appendText(appender, rP->attrType);
    appendText(appender, rP->datasetId);

    if (rP->valueKind == ConcordValueNumber)   duckdb_append_double(appender, rP->valueNumber);   else duckdb_append_null(appender);
    if (rP->valueKind == ConcordValueInteger)  duckdb_append_int64(appender, rP->valueInteger);   else duckdb_append_null(appender);
    if (rP->valueKind == ConcordValueBool)     duckdb_append_bool(appender, rP->valueBool);       else duckdb_append_null(appender);
    appendText(appender, (rP->valueKind == ConcordValueText) ? rP->valueText : NULL);
    appendText(appender, ((rP->valueKind == ConcordValueJson) || (rP->valueKind == ConcordValueObject)) ? rP->valueJson : NULL);
    appendText(appender, (rP->valueKind == ConcordValueObject) ? rP->valueText : NULL);

    appendText(appender, rP->geometry);
    appendText(appender, rP->unitCode);
    appendText(appender, rP->subAttrs);

    appendTime(appender, rP->observedAt);
    appendTime(appender, rP->createdAt);
    appendTime(appender, rP->modifiedAt);
    appendTime(appender, rP->deletedAt);
    appendTime(appender, rP->expiresAt);
    appendTime(appender, rP->entityExpiresAt);
    appendTime(appender, rP->receivedAt);
    appendTime(appender, rP->gapFrom);

    if (duckdb_appender_end_row(appender) == DuckDBError)
    {
      snprintf(msg, sizeof(msg), "DuckDB: a row could not be appended: %s", duckdb_appender_error(appender));
      sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
      duckdb_appender_destroy(&appender);
      sql(sP, "DELETE FROM batch", __FUNCTION__, __LINE__);
      free(dayV);
      return -1;
    }
  }

  bool ok = (duckdb_appender_destroy(&appender) == DuckDBSuccess);      // flushes into the table

  //
  // One file per day, named after the batch's first record
  //
  char firstKey[17];
  snprintf(firstKey, sizeof(firstKey), "%016llx", (unsigned long long) recordV[0].key);

  for (int dIx = 0; (dIx < days) && (ok == true); dIx++)
  {
    char dir[1100];
    char tmpPath[1200];
    char path[1200];
    char stmt[2600];

    snprintf(dir,     sizeof(dir),     "%s/date=%s", parquetDir, dayV[dIx]);
    snprintf(tmpPath, sizeof(tmpPath), "%s/.part-%s.parquet.tmp", dir, firstKey);
    snprintf(path,    sizeof(path),    "%s/part-%s.parquet", dir, firstKey);

    if ((mkdir(dir, 0750) != 0) && (errno != EEXIST))
    {
      snprintf(msg, sizeof(msg), "cannot create %s: %s", dir, strerror(errno));
      sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
      ok = false;
      break;
    }

    snprintf(stmt, sizeof(stmt),
             "COPY (SELECT key, op, source, tenant, servicePath, scope, entityId, entityType, attr, attrType, datasetId,"
             " valueNumber, valueInteger, valueBool, valueText, valueJson, object, geometry, unitCode, subAttrs,"
             " observedAt::TIMESTAMPTZ AS observedAt, createdAt::TIMESTAMPTZ AS createdAt, modifiedAt::TIMESTAMPTZ AS modifiedAt,"
             " deletedAt::TIMESTAMPTZ AS deletedAt, expiresAt::TIMESTAMPTZ AS expiresAt, entityExpiresAt::TIMESTAMPTZ AS entityExpiresAt,"
             " receivedAt::TIMESTAMPTZ AS receivedAt, gapFrom::TIMESTAMPTZ AS gapFrom"
             " FROM batch WHERE day = '%s' ORDER BY rowid) TO '%s' (FORMAT parquet, COMPRESSION zstd)",
             dayV[dIx], tmpPath);

    if ((sql(sP, stmt, __FUNCTION__, __LINE__) == false) || (fileSync(tmpPath) == false) ||
        (rename(tmpPath, path) != 0) || (fileSync(dir) == false))
    {
      snprintf(msg, sizeof(msg), "%s not written: %s", path, strerror(errno));
      sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
      unlink(tmpPath);
      ok = false;
    }
  }

  sql(sP, "DELETE FROM batch", __FUNCTION__, __LINE__);
  free(dayV);

  return (ok == true) ? 0 : -1;
}



// -----------------------------------------------------------------------------
//
// parquetClose -
//
static void parquetClose(void* sinkP)
{
  ParquetSink* sP = (ParquetSink*) sinkP;

  duckdb_disconnect(&sP->conn);
  duckdb_close(&sP->db);
  free(sP);
}



// -----------------------------------------------------------------------------
//
// sinkRegister - the one symbol concord looks for
//
__attribute__((visibility("default"))) int sinkRegister(ConcordSinkDriver* driverP)
{
  driverP->alias      = "parquet";
  driverP->version    = "0.1.0";
  driverP->abiVersion = CONCORD_SINK_ABI_VERSION;
  driverP->args       = parquetArgV;
  driverP->init       = parquetInit;
  driverP->write      = parquetWrite;
  driverP->close      = parquetClose;

  return 0;
}
