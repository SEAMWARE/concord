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
// cannot take the notification. A refused notification (5xx, and 413: over the size limit) is not sent again: a
// gap opens for its tenant (subsGapOpen), and its record goes in before the next notification taken in.
//
// GET /health: 200, the version and the journal's offsets.
//
#include <stdio.h>                       // snprintf
#include <stdlib.h>                      // malloc, free
#include <string.h>                      // strncmp, memcpy
#include <pthread.h>                     // pthread_t
#include <time.h>                        // clock_gettime
#include <unistd.h>                      // usleep

#include "corLog/corLog.h"               // COR_E, COR_W, COR_I, COR_T
#include "corHttp/CorHttp.h"             // CorHttpServer, CorHttpConn, corHttp*

#include "concord.h"                      // concord
#include "envelope.h"                    // envelopeSize, envelopeEncode
#include "journal.h"                     // journalAppendBatch, journalStart, journalEnd
#include "sinks.h"                       // sinksHealth
#include "subs.h"                        // subsGapTake, subsGapOpen
#include "filler.h"                      // fillerAdd
#include "version.h"                     // CONCORD_VERSION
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
static volatile bool    refusing   = false;      // stopping: new notifications get 503 (the restart's gap covers them)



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
// enqueue - false: the receiver is stopping, the entry is not taken (the caller answers 503 and frees it). A
// connection is suspended here, under the queue's lock: never suspended without a journal thread to resume it.
//
static bool enqueue(CorHttpConn* connP, char* entry, int entryLen)
{
  pthread_mutex_lock(&queueMutex);

  if (queueStop == true)
  {
    pthread_mutex_unlock(&queueMutex);
    return false;
  }

  if (connP != NULL)
    corHttpSuspend(connP);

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

  return true;
}



// -----------------------------------------------------------------------------
//
// healthRespond -
//
static void healthRespond(CorHttpConn* connP)
{
  int   size = 512 + 256 * 8;      // 8 sinks at most (sinks.c)
  char* body = corAlloc(&connP->alloc, size);
  int   len  = snprintf(body, size, "{\"status\":\"ok\",\"version\":\"" CONCORD_VERSION "\",\"journalStart\":%llu,\"journalEnd\":%llu,\"sinks\":",
                        (unsigned long long) journalStart(), (unsigned long long) journalEnd());

  len += sinksHealth(&body[len], size - len - 1);
  body[len++] = '}';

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

  //
  // /notify/<source>: NGSI-LD; /notify/<source>/v2: NGSIv2 - concord wrote the URL into each subscription it made
  //
  int  prefixLen = sizeof("/notify/") - 1;
  int  sourceLen = strlen(concord.source);
  int  ldLen     = prefixLen + sourceLen;
  bool v2        = false;

  if ((connP->method.len != sizeof("POST") - 1) || (strncmp(connP->method.s, "POST", sizeof("POST") - 1) != 0) ||
      (connP->path.len < ldLen) || (strncmp(connP->path.s, "/notify/", prefixLen) != 0) ||
      (strncmp(connP->path.s + prefixLen, concord.source, sourceLen) != 0))
  {
    corHttpResponseStatus(connP, 404);
    return;
  }

  if (connP->path.len == ldLen + (int) sizeof("/v2") - 1 && strncmp(connP->path.s + ldLen, "/v2", sizeof("/v2") - 1) == 0)
    v2 = true;
  else if (connP->path.len != ldLen)
  {
    corHttpResponseStatus(connP, 404);
    return;
  }

  //
  // The tenant: NGSILD-Tenant, or NGSIv2's service; an NGSIv2 entity is also in a service path ("/" when not given)
  //
  const char* tenant      = corHttpHeader(connP, (v2 == true) ? "Fiware-Service" : "NGSILD-Tenant");
  const char* servicePath = (v2 == true) ? corHttpHeader(connP, "Fiware-ServicePath") : "";

  if (tenant == NULL)
    tenant = "";
  if ((servicePath == NULL) || (servicePath[0] == 0))
    servicePath = (v2 == true) ? "/" : "";

  if (refusing == true)
  {
    corHttpResponseStatus(connP, 503);
    return;
  }

  if (connP->bodyRefused == true)
  {
    COR_W("a notification over the size limit was refused (413) - a gap in the history");
    subsGapOpen(tenant, nowNs());
    corHttpResponseStatus(connP, 413);
    return;
  }

  int   entryLen = envelopeSize(tenant, concord.source, servicePath, connP->body.len);
  char* entry    = malloc(entryLen);

  if (entry == NULL)
  {
    subsGapOpen(tenant, nowNs());
    corHttpResponseStatus(connP, 500);
    return;
  }

  int64_t now = nowNs();
  envelopeEncode(entry, now, (v2 == true) ? 'V' : 'N', 0, tenant, concord.source, servicePath, connP->body.s, connP->body.len);

  //
  // The tenant's open gap ends here: its record goes into the journal just before this notification
  //
  int64_t gapFrom = subsGapTake(tenant);
  if (gapFrom != 0)
  {
    int   gapLen = envelopeSize(tenant, concord.source, "", 0);
    char* gap    = malloc(gapLen);

    envelopeEncode(gap, now, 'G', gapFrom, tenant, concord.source, "", NULL, 0);
    if (enqueue(NULL, gap, gapLen) == false)
    {
      free(gap);
      subsGapOpen(tenant, gapFrom);      // still open: the next start's gap covers it
    }
  }

  if (enqueue(connP, entry, entryLen) == false)
  {
    free(entry);
    corHttpResponseStatus(connP, 503);
  }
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

    //
    // A gap that closes is a gap to fill: kept on disk before its record goes into the journal. The kind is the
    // envelope's byte 9: only a gap's entry is decoded.
    //
    for (int ix = 0; ix < taken; ix++)
    {
      Envelope env;

      if ((batchV[ix].entryLen > 9) && (batchV[ix].entry[9] == 'G') && (envelopeDecode(batchV[ix].entry, batchV[ix].entryLen, &env) == 0))
      {
        if (fillerAdd(env.tenant, env.gapFrom, env.receivedAt) != 0)
          COR_W("the gap of tenant '%s' could not be kept to fill - it is filled unless concord stops first", env.tenant);
      }
    }

    if (concord.testJournalDelayMs > 0)
      usleep(concord.testJournalDelayMs * 1000);

    int rc     = journalAppendBatch((const char**) dataV, lenV, taken, NULL);
    int status = (rc == 0) ? 200 : (rc == -2) ? 503 : 500;

    if (rc == -2)
      COR_W("the journal is full: %d notification(s) refused with 503 - the sinks are behind; a gap in the history", taken);
    else if (rc != 0)
      COR_E("the journal could not be written: %d notification(s) refused with 500; a gap in the history", taken);
    else
      COR_T(10, "%d notification(s) journaled", taken);

    //
    // Refused: the broker does not send them again - a gap opens for each tenant, from the first refused. A gap
    // entry of the batch (taken from subs when its notification came) is open again from its start.
    //
    if (rc != 0)
    {
      for (int ix = 0; ix < taken; ix++)
      {
        Envelope env;

        if (envelopeDecode(batchV[ix].entry, batchV[ix].entryLen, &env) == 0)
          subsGapOpen(env.tenant, (env.kind == 'G') ? env.gapFrom : env.receivedAt);
      }
    }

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
  if (corHttpInit(&server, concord.port, 64, requestCb) != CorHttpOk)
  {
    COR_E("the notification listener: port %d could not be opened", concord.port);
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

  COR_I("notifications are taken on port %d, POST /notify/%s", concord.port, concord.source);
  return true;
}



// -----------------------------------------------------------------------------
//
// receiverStop - stop taking notifications, answer the ones queued, stop the journal thread
//
void receiverStop(void)
{
  //
  // In this order: no new notification is taken; the journal thread writes the ones queued and resumes their
  // connections; the loop, still running, sends those answers; then it stops. Stopped first, the loop would leave
  // the answers of notifications that are in the journal unsent - the broker would count them as failed.
  //
  refusing = true;

  pthread_mutex_lock(&queueMutex);
  queueStop = true;
  pthread_cond_signal(&queueCond);
  pthread_mutex_unlock(&queueMutex);

  pthread_join(journalTid, NULL);

  for (int waited = 0; waited < 2000; waited += 10)       // the answers resumed, sent by the loop (2 s at most)
  {
    pthread_mutex_lock(&server.resumeMutex);
    bool pending = (server.resumeHead != NULL);
    pthread_mutex_unlock(&server.resumeMutex);

    if (pending == false)
      break;

    usleep(10 * 1000);
  }

  corHttpStop(&server);
  pthread_join(serveTid, NULL);

  corHttpRelease(&server);
}
