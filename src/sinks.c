//
// FILE            sinks.c - the sink plugins: loaded, fed from the journal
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
// Each sink has a thread and a cursor (the journal offset up to which it has written everything, durably). The
// thread reads from its cursor, makes records from the entries (flatten.c) until it has --batchRecords of them
// or the journal has nothing more for 100 ms, and hands the batch to the sink's `write`:
//
//   0      durable: the cursor moves past the batch's entries, is saved, and the journal is trimmed to the
//          slowest sink's cursor
//   other  not written: the reader goes back to the cursor and the same entries come again, after a wait that
//          doubles from 1 s to 30 s. The change cache is rolled back to before the batch, so the entries read
//          again make the same records.
//
// A plugin is <pluginDir>/<name>.so, exporting `sinkRegister`. It links no cor-lib: it logs through the host
// (ConcordSinkHost.log) and its options are plain CorArg data, added here with corArgsAdd.
//
#include <stdio.h>                       // snprintf
#include <stdlib.h>                      // malloc, free
#include <string.h>                      // strdup, strtok_r
#include <stdarg.h>                      // va_list
#include <unistd.h>                      // usleep
#include <dlfcn.h>                       // dlopen, dlsym
#include <pthread.h>                     // pthread_t

#include "corLog/corLog.h"               // COR_E, COR_W, COR_I, COR_T
#include "corLog/corLogOut.h"            // corLogOut
#include "corArgs/corArgsAdd.h"          // corArgsAdd
#include "corAlloc/CorAlloc.h"           // CorAlloc
#include "corAlloc/corAllocBufferInit.h" // corAllocBufferInit
#include "corAlloc/corAllocBufferReset.h"// corAllocBufferReset

#include "ConcordSink.h"                  // ConcordSinkDriver, ConcordRecord
#include "concord.h"                      // concord
#include "journal.h"                     // JournalReader, journalRead, journalCursor*, journalTrim
#include "flatten.h"                     // flattenEntry, ChangeCache
#include "isoTime.h"                     // isoTimeRender
#include "receiver.h"                    // nowNs
#include "sinks.h"                       // Own interface



#define SINKS_MAX  8



typedef struct Sink
{
  char              name[64];
  ConcordSinkDriver  driver;
  void*             state;            // what init returned
  pthread_t         tid;
  bool              started;

  uint64_t          cursor;           // confirmed: everything before it is durable in the sink
  int               failures;         // writes failed in a row (0: the last write went through) - for /health
  int64_t           lastWriteAt;      // ns, the last write that went through - for /health
  ChangeCache       cache;
  CorAlloc          alloc;
  char              allocBuf[64 * 1024];

  ConcordRecord*     recordV;          // the batch
  int               records;
  int               recordSize;
} Sink;



static Sink            sinkV[SINKS_MAX];
static int             sinks = 0;
static pthread_mutex_t trimMutex = PTHREAD_MUTEX_INITIALIZER;



// -----------------------------------------------------------------------------
//
// hostLog - ConcordSinkHost.log
//
static void hostLog(int severity, const char* sinkName, const char* fileName, int lineNo, const char* funcName, const char* msg)
{
  if ((severity == 'T') && (corLogTraceOn(20) == false))
    return;

  corLogOut(fileName, lineNo, funcName, (severity == 'T') ? 'T' : severity, (severity == 'T') ? 20 : -1, "sink %s: %s", sinkName, msg);
}

static ConcordSinkHost host = { CONCORD_SINK_ABI_VERSION, hostLog };



// -----------------------------------------------------------------------------
//
// sinksLoad -
//
bool sinksLoad(const char* sinkList, const char* pluginDir)
{
  if ((sinkList == NULL) || (sinkList[0] == 0))
    return true;

  char* list = strdup(sinkList);
  char* save = NULL;

  for (char* name = strtok_r(list, ",", &save); name != NULL; name = strtok_r(NULL, ",", &save))
  {
    if (sinks == SINKS_MAX)
    {
      COR_E("more than %d sinks", SINKS_MAX);
      free(list);
      return false;
    }

    char path[1024];
    snprintf(path, sizeof(path), "%s/%s.so", pluginDir, name);

    void* handle = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (handle == NULL)
    {
      COR_E("the sink %s: %s", name, dlerror());
      free(list);
      return false;
    }

    ConcordSinkRegisterFunc registerF = (ConcordSinkRegisterFunc) dlsym(handle, "sinkRegister");
    if (registerF == NULL)
    {
      COR_E("the sink %s (%s) has no sinkRegister", name, path);
      free(list);
      return false;
    }

    Sink* sinkP = &sinkV[sinks];
    memset(sinkP, 0, sizeof(Sink));
    snprintf(sinkP->name, sizeof(sinkP->name), "%s", name);

    if ((registerF(&sinkP->driver) != 0) || (sinkP->driver.abiVersion != CONCORD_SINK_ABI_VERSION))
    {
      COR_E("the sink %s: registration failed, or built for sink ABI %d (this concord: %d)", name, sinkP->driver.abiVersion, CONCORD_SINK_ABI_VERSION);
      free(list);
      return false;
    }

    if (sinkP->driver.args != NULL)
      corArgsAdd(sinkP->driver.args);

    ++sinks;
  }

  free(list);
  return true;
}



// -----------------------------------------------------------------------------
//
// recordAdd - FlattenRecordCb: a record into the sink's batch
//
static int recordAdd(const ConcordRecord* recordP, void* ctx)
{
  Sink* sinkP = (Sink*) ctx;

  if (sinkP->records == sinkP->recordSize)
  {
    sinkP->recordSize = (sinkP->recordSize == 0) ? 1024 : sinkP->recordSize * 2;
    sinkP->recordV    = realloc(sinkP->recordV, sinkP->recordSize * sizeof(ConcordRecord));
  }

  sinkP->recordV[sinkP->records++] = *recordP;
  return 0;
}



// -----------------------------------------------------------------------------
//
// trim - the journal up to the slowest sink's cursor
//
static void trim(void)
{
  pthread_mutex_lock(&trimMutex);

  uint64_t slowest = UINT64_MAX;
  for (int ix = 0; ix < sinks; ix++)
  {
    if (sinkV[ix].cursor < slowest)
      slowest = sinkV[ix].cursor;
  }

  if (slowest != UINT64_MAX)
    journalTrim(slowest);

  pthread_mutex_unlock(&trimMutex);
}



// -----------------------------------------------------------------------------
//
// deliver - the delivery thread of one sink
//
static void* deliver(void* argP)
{
  Sink*         sinkP   = (Sink*) argP;
  JournalReader reader;
  int           backoff = 1000;     // ms

  journalReaderInit(&reader, sinkP->cursor);

  while (concord.stopping == false)
  {
    corAllocBufferReset(&sinkP->alloc, true);
    sinkP->records = 0;

    //
    // Fill a batch
    //
    uint64_t end     = reader.offset;
    int      entries = 0;

    while ((sinkP->records < concord.batchRecords) && (concord.stopping == false))
    {
      char*    data;
      int      dataLen;
      uint64_t next;
      int      rc = journalRead(&reader, (entries == 0) ? 1000 : 100, &data, &dataLen, &next);

      if (rc == 0)
      {
        if (entries == 0)
          continue;     // nothing yet: wait on
        break;          // nothing more for now: write what there is
      }

      if (rc < 0)
      {
        COR_E("sink %s: the journal cannot be read at offset %llu - stopped", sinkP->name, (unsigned long long) reader.offset);
        journalReaderRelease(&reader);
        return NULL;
      }

      flattenEntry(data, dataLen, &sinkP->cache, &sinkP->alloc, recordAdd, sinkP);   // -1: not a notification, logged, passed

      reader.offset = next;
      end           = next;
      ++entries;
    }

    if (entries == 0)
      continue;

    //
    // Write it
    //
    int rc = (sinkP->records == 0) ? 0 : sinkP->driver.write(sinkP->state, sinkP->recordV, sinkP->records);

    if (rc == 0)
    {
      COR_T(20, "sink %s: %d record(s) from %d entries written, cursor %llu", sinkP->name, sinkP->records, entries, (unsigned long long) end);

      changeCacheCommit(&sinkP->cache);

      __atomic_store_n(&sinkP->cursor, end, __ATOMIC_RELAXED);
      __atomic_store_n(&sinkP->failures, 0, __ATOMIC_RELAXED);
      __atomic_store_n(&sinkP->lastWriteAt, nowNs(), __ATOMIC_RELAXED);

      //
      // Saved before the next batch is written: after a crash, only the batch the saved cursor starts is written again.
      // It starts with the same record, so the parquet sink's file of it has the same name and is replaced. Two batches
      // written again would be one batch now, cut elsewhere: rows twice.
      //
      for (int wait = 1000; (journalCursorSave(sinkP->name, end) != 0) && (concord.stopping == false); wait = (wait * 2 > 30000) ? 30000 : wait * 2)
      {
        COR_W("sink %s: the cursor could not be saved - no batch is written until it is; again in %d ms", sinkP->name, wait);
        for (int waited = 0; (waited < wait) && (concord.stopping == false); waited += 100)
          usleep(100 * 1000);
      }

      trim();
      backoff = 1000;
    }
    else
    {
      COR_W("sink %s: a batch of %d record(s) was not written (%d) - again in %d ms", sinkP->name, sinkP->records, rc, backoff);

      changeCacheRollback(&sinkP->cache);
      reader.offset = sinkP->cursor;
      __atomic_add_fetch(&sinkP->failures, 1, __ATOMIC_RELAXED);

      for (int waited = 0; (waited < backoff) && (concord.stopping == false); waited += 100)
        usleep(100 * 1000);

      backoff = (backoff * 2 > 30000) ? 30000 : backoff * 2;
    }
  }

  journalReaderRelease(&reader);
  return NULL;
}



// -----------------------------------------------------------------------------
//
// sinksStart -
//
bool sinksStart(void)
{
  if (sinks == 0)
    COR_W("no sinks (--sinks): the journal is kept, and grows to --journalMaxMb");

  for (int ix = 0; ix < sinks; ix++)
  {
    Sink* sinkP = &sinkV[ix];

    sinkP->state = sinkP->driver.init(sinkP->name, &host);
    if (sinkP->state == NULL)
    {
      COR_E("the sink %s could not be initialised", sinkP->name);
      return false;
    }

    if (journalCursorLoad(sinkP->name, &sinkP->cursor) < 0)
      return false;

    changeCacheInit(&sinkP->cache);
    corAllocBufferInit(&sinkP->alloc, sinkP->allocBuf, sizeof(sinkP->allocBuf), 256 * 1024, NULL, sinkP->name);

    if (pthread_create(&sinkP->tid, NULL, deliver, sinkP) != 0)
    {
      COR_E("the sink %s: no thread", sinkP->name);
      return false;
    }
    sinkP->started = true;

    COR_I("sink %s (%s %s) from journal offset %llu", sinkP->name, sinkP->driver.alias, sinkP->driver.version, (unsigned long long) sinkP->cursor);
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// sinksHealth - the sinks as a JSON array, into buf: name, cursor, how far behind the journal's end (bytes), the
// writes failed in a row, the time of the last write that went through. Returns the length (snprintf's).
//
int sinksHealth(char* buf, int bufSize)
{
  uint64_t end = journalEnd();
  int      len = snprintf(buf, bufSize, "[");

  for (int ix = 0; (ix < sinks) && (len < bufSize); ix++)
  {
    Sink*    sinkP    = &sinkV[ix];
    uint64_t cursor   = __atomic_load_n(&sinkP->cursor, __ATOMIC_RELAXED);
    int      failures = __atomic_load_n(&sinkP->failures, __ATOMIC_RELAXED);
    int64_t  lastAt   = __atomic_load_n(&sinkP->lastWriteAt, __ATOMIC_RELAXED);
    char     lastIso[40];

    if (lastAt != 0)
      isoTimeRender(lastAt, lastIso, sizeof(lastIso));

    len += snprintf(&buf[len], bufSize - len, "%s{\"name\":\"%s\",\"cursor\":%llu,\"behind\":%llu,\"failures\":%d,\"lastWriteAt\":%s%s%s}",
                    (ix == 0) ? "" : ",", sinkP->name, (unsigned long long) cursor, (unsigned long long) ((end > cursor) ? end - cursor : 0),
                    failures, (lastAt != 0) ? "\"" : "", (lastAt != 0) ? lastIso : "null", (lastAt != 0) ? "\"" : "");
  }

  if (len < bufSize)
    len += snprintf(&buf[len], bufSize - len, "]");

  return len;
}



// -----------------------------------------------------------------------------
//
// sinksStop - concord.stopping is already set
//
void sinksStop(void)
{
  for (int ix = 0; ix < sinks; ix++)
  {
    Sink* sinkP = &sinkV[ix];

    if (sinkP->started == true)
      pthread_join(sinkP->tid, NULL);

    if (sinkP->state != NULL)
      sinkP->driver.close(sinkP->state);

    changeCacheRelease(&sinkP->cache);
    if (sinkP->recordV != NULL) free(sinkP->recordV);
  }
}
