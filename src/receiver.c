//
// FILE            receiver.c - the notification listener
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
// POST /notify/<source>: the body goes into the journal, and the broker gets its 200 only once the journal is on
// disk. The callback runs on corHttp's event loop, which must not wait for a disk, so it copies the request
// into an envelope, queues it and suspends the connection. The journal thread takes everything queued, writes
// it, syncs once for all of it, and resumes each connection with its answer:
//
//   200  in the journal, on disk
//   503  the journal is full (the sinks are behind by --journalMaxMb) - the broker counts a failed notification
//   500  the journal could not be written
//
// A broker that gets no 2xx may stop notifying for the endpoint's cooldown, so 5xx is for a journal that truly
// cannot take the notification.
//
// GET /health: 200 and the journal's offsets.
//
#include <stdio.h>                       // snprintf
#include <stdlib.h>                      // malloc, free
#include <string.h>                      // strncmp, memcpy
#include <pthread.h>                     // pthread_t
#include <time.h>                        // clock_gettime

#include "corLog/corLog.h"               // COR_E, COR_W, COR_I, COR_T
#include "corHttp/CorHttp.h"             // CorHttpServer, CorHttpConn, corHttp*

#include "cornus.h"                      // cornus
#include "envelope.h"                    // envelopeSize, envelopeEncode
#include "journal.h"                     // journalAppendBatch, journalStart, journalEnd
#include "subs.h"                        // subsGapTake
#include "receiver.h"                    // Own interface



typedef struct Pending
{
  CorHttpConn*  connP;            // NULL: a gap record, no connection to answer
  char*         entry;
  int           entryLen;
} Pending;



static CorHttpServer    server;
static pthread_t        serveTid;
static pthread_t        journalTid;

static pthread_mutex_t  queueMutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   queueCond  = PTHREAD_COND_INITIALIZER;
static Pending*         queueV     = NULL;
static int              queued     = 0;
static int              queueSize  = 0;
static bool             queueStop  = false;



// -----------------------------------------------------------------------------
//
// nowNs -
//
int64_t nowNs(void)
{
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);

  return (int64_t) ts.tv_sec * 1000000000LL + ts.tv_nsec;
}



// -----------------------------------------------------------------------------
//
// enqueue -
//
static void enqueue(CorHttpConn* connP, char* entry, int entryLen)
{
  pthread_mutex_lock(&queueMutex);

  if (queued == queueSize)
  {
    queueSize = (queueSize == 0) ? 256 : queueSize * 2;
    queueV    = realloc(queueV, queueSize * sizeof(Pending));
  }

  queueV[queued].connP    = connP;
  queueV[queued].entry    = entry;
  queueV[queued].entryLen = entryLen;
  ++queued;

  pthread_cond_signal(&queueCond);
  pthread_mutex_unlock(&queueMutex);
}



// -----------------------------------------------------------------------------
//
// healthRespond -
//
static void healthRespond(CorHttpConn* connP)
{
  char* body = corAlloc(&connP->alloc, 128);
  int   len  = snprintf(body, 128, "{\"status\":\"ok\",\"journalStart\":%llu,\"journalEnd\":%llu}",
                        (unsigned long long) journalStart(), (unsigned long long) journalEnd());

  corHttpResponseStatus(connP, 200);
  corHttpResponseHeader(connP, "Content-Type", "application/json");
  corHttpResponseBody(connP, body, len);
}



// -----------------------------------------------------------------------------
//
// requestCb - on the event loop
//
static void requestCb(CorHttpConn* connP)
{
  if ((connP->method.len == sizeof("GET") - 1) && (strncmp(connP->method.s, "GET", sizeof("GET") - 1) == 0) &&
      (connP->path.len == sizeof("/health") - 1) && (strncmp(connP->path.s, "/health", sizeof("/health") - 1) == 0))
  {
    healthRespond(connP);
    return;
  }

  int prefixLen = sizeof("/notify/") - 1;
  int sourceLen = strlen(cornus.source);

  if ((connP->method.len != sizeof("POST") - 1) || (strncmp(connP->method.s, "POST", sizeof("POST") - 1) != 0) ||
      (connP->path.len != prefixLen + sourceLen) || (strncmp(connP->path.s, "/notify/", prefixLen) != 0) ||
      (strncmp(connP->path.s + prefixLen, cornus.source, sourceLen) != 0))
  {
    corHttpResponseStatus(connP, 404);
    return;
  }

  if (connP->bodyRefused == true)
  {
    COR_W("a notification over the size limit was refused (413) - it is lost to the history");
    corHttpResponseStatus(connP, 413);
    return;
  }

  const char* tenant = corHttpHeader(connP, "NGSILD-Tenant");
  if (tenant == NULL)
    tenant = "";

  int   entryLen = envelopeSize(tenant, cornus.source, connP->body.len);
  char* entry    = malloc(entryLen);

  if (entry == NULL)
  {
    corHttpResponseStatus(connP, 500);
    return;
  }

  int64_t now = nowNs();
  envelopeEncode(entry, now, 'N', 0, tenant, cornus.source, connP->body.s, connP->body.len);

  //
  // The tenant's open gap ends here: its record goes into the journal just before this notification
  //
  int64_t gapFrom = subsGapTake(tenant);
  if (gapFrom != 0)
  {
    int   gapLen = envelopeSize(tenant, cornus.source, 0);
    char* gap    = malloc(gapLen);

    envelopeEncode(gap, now, 'G', gapFrom, tenant, cornus.source, NULL, 0);
    enqueue(NULL, gap, gapLen);
  }

  corHttpSuspend(connP);
  enqueue(connP, entry, entryLen);
}



// -----------------------------------------------------------------------------
//
// journalThread - take everything queued, journal it with one sync, answer each
//
static void* journalThread(void* argP)
{
  (void) argP;

  Pending* batchV    = NULL;
  int      batchSize = 0;
  char**   dataV     = NULL;
  int*     lenV      = NULL;

  while (1)
  {
    pthread_mutex_lock(&queueMutex);

    while ((queued == 0) && (queueStop == false))
      pthread_cond_wait(&queueCond, &queueMutex);

    if ((queued == 0) && (queueStop == true))
    {
      pthread_mutex_unlock(&queueMutex);
      break;
    }

    //
    // Swap the queue for the (empty) batch array: the callback goes on queueing while this batch is written
    //
    Pending* takenV   = queueV;
    int      taken    = queued;
    int      takenCap = queueSize;

    queueV    = batchV;
    queueSize = batchSize;
    queued    = 0;

    pthread_mutex_unlock(&queueMutex);

    batchV    = takenV;
    batchSize = takenCap;

    dataV = realloc(dataV, takenCap * sizeof(char*));
    lenV  = realloc(lenV,  takenCap * sizeof(int));

    for (int ix = 0; ix < taken; ix++)
    {
      dataV[ix] = batchV[ix].entry;
      lenV[ix]  = batchV[ix].entryLen;
    }

    int rc     = journalAppendBatch((const char**) dataV, lenV, taken, NULL);
    int status = (rc == 0) ? 200 : (rc == -2) ? 503 : 500;

    if (rc == -2)
      COR_W("the journal is full: %d notification(s) refused with 503 - the sinks are behind", taken);
    else if (rc != 0)
      COR_E("the journal could not be written: %d notification(s) refused with 500", taken);
    else
      COR_T(10, "%d notification(s) journaled", taken);

    for (int ix = 0; ix < taken; ix++)
    {
      free(batchV[ix].entry);

      if (batchV[ix].connP != NULL)
      {
        corHttpResponseStatus(batchV[ix].connP, status);
        corHttpResume(batchV[ix].connP);
      }
    }
  }

  if (batchV != NULL) free(batchV);
  if (dataV  != NULL) free(dataV);
  if (lenV   != NULL) free(lenV);

  return NULL;
}



// -----------------------------------------------------------------------------
//
// receiverGap -
//
int receiverGap(const char* tenant, int64_t gapFrom)
{
  int   entryLen = envelopeSize(tenant, cornus.source, 0);
  char  entry[512];

  if (entryLen > (int) sizeof(entry))
    return -1;

  envelopeEncode(entry, nowNs(), 'G', gapFrom, tenant, cornus.source, NULL, 0);

  return journalAppend(entry, entryLen, NULL);
}



// -----------------------------------------------------------------------------
//
// serve -
//
static void* serve(void* argP)
{
  (void) argP;

  corHttpServe(&server);
  COR_I("the notification listener stopped");

  return NULL;
}



// -----------------------------------------------------------------------------
//
// receiverStart -
//
bool receiverStart(void)
{
  if (corHttpInit(&server, cornus.port, 64, requestCb) != CorHttpOk)
  {
    COR_E("the notification listener: port %d could not be opened", cornus.port);
    return false;
  }

  server.maxRequestSize = 16 * 1024 * 1024;

  if (pthread_create(&journalTid, NULL, journalThread, NULL) != 0)
  {
    COR_E("the notification listener: no journal thread");
    return false;
  }

  if (pthread_create(&serveTid, NULL, serve, NULL) != 0)
  {
    COR_E("the notification listener: no thread");
    return false;
  }

  COR_I("notifications are taken on port %d, POST /notify/%s", cornus.port, cornus.source);
  return true;
}



// -----------------------------------------------------------------------------
//
// receiverStop - stop taking notifications, answer the ones queued, stop the journal thread
//
void receiverStop(void)
{
  corHttpStop(&server);
  pthread_join(serveTid, NULL);

  pthread_mutex_lock(&queueMutex);
  queueStop = true;
  pthread_cond_signal(&queueCond);
  pthread_mutex_unlock(&queueMutex);

  pthread_join(journalTid, NULL);

  corHttpRelease(&server);
}
