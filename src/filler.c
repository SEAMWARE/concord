//
// FILE            filler.c - a gap filled from the broker's history (the temporal API)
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
//
// A gap (guarantees.md) is a time when concord may have missed changes. A broker with the temporal API holds them:
// when a gap closes, concord asks it for the changes of the gap's time - GET /temporal/entities, by modifiedAt, local
// - for each NGSI-LD selection, and journals the answer's pages (envelope kind 'T'), then 'F': the gap filled. The
// sinks make records of the pages as of notifications, with the same keys: a change that concord had in fact taken
// in comes again as a duplicate.
//
// The gaps to fill are kept in the file "fills" in the journal directory (a line each: from, to, tenant), written
// before the gap's record goes into the journal; one is taken out when its 'F' is in the journal. A concord stopped
// in the middle of a fill fills the gap again at its start.
//
// The query, for each entity selector of the selection (one query a selector: the temporal API takes one id pattern
// and one list of types):
//
//   /temporal/entities?local=true&options=sysAttrs&timerel=between&timeproperty=modifiedAt
//                      &timeAt=<from - margin>&endTimeAt=<to + margin>
//                      &type=..&id=..&idPattern=..   (the selector's; type "*" is every entity: no type)
//                      &q=..&scopeQ=..&lang=..&datasetId=..&geometry=..&coordinates=..&georel=..&geoproperty=..
//                      &limit=<entities>&offset=..&firstN=<instances>&offsetN=..
//
// watchedAttributes is left out: it decides which change notifies, and every changed attribute of a notified entity
// is a record - so every change of a selected entity is in the history.
//
// Pages: limit/offset over the entities, and in each entity page firstN/offsetN over the instances (TS 104-176 6.4.7.3).
// The instance pages of an entity page go on while a page brings an instance newer than the newest the fill has seen
// of its attribute instance: a broker may answer an offsetN past the end with the last instance again (TS 104-176), or
// cap firstN with a smaller maximum of its own. The next offsetN is the largest count of one attribute instance
// (attribute, datasetId) in the page: never past an instance the broker has not given; at worst an instance comes twice.
//
// A broker that does not answer, or answers 5xx (but 501), is asked again later (1 s, doubling to 60 s); any other
// answer - no temporal API (404, 501), a query it refuses (400) - leaves the gap unfilled, and logged.
//
#include <stdio.h>                       // snprintf, fopen, fgets
#include <stdlib.h>                      // realloc, free, strtoll
#include <string.h>                      // strcmp, strlen, memcpy
#include <errno.h>                       // errno, ENOENT
#include <unistd.h>                      // usleep
#include <time.h>                        // clock_gettime, struct timespec
#include <pthread.h>                     // pthread_t, pthread_mutex_t, pthread_cond_t

#include "corLog/corLog.h"               // COR_E, COR_W, COR_I, COR_T
#include "corAlloc/CorAlloc.h"           // CorAlloc
#include "corAlloc/corAllocLib.h"        // corAlloc
#include "corAlloc/corAllocBufferInit.h" // corAllocBufferInit
#include "corAlloc/corAllocBufferReset.h"// corAllocBufferReset
#include "corJson/CorJson.h"             // CorJson
#include "corJson/corJsonCreate.h"       // corJsonCreate
#include "corJson/corJsonParse.h"        // corJsonParse
#include "corJson/corJsonRender.h"       // corJsonFastRender
#include "corJson/corJsonRenderSize.h"   // corJsonFastRenderSize
#include "corTree/CorNode.h"             // CorNode
#include "corTree/corTreeLookup.h"       // corTreeLookup
#include "corRest/CorRestVerb.h"         // CorVerbGet
#include "corRest/corRestUrlValueEncode.h" // corRestUrlValueEncode

#include "concord.h"                      // concord
#include "broker.h"                      // BrokerAnswer, brokerRequest
#include "envelope.h"                    // envelopeSize, envelopeEncode
#include "flatten.h"                     // ChangeCache, changeCacheChanged, flattenInstanceKey
#include "isoTime.h"                     // isoTimeRender, isoTimeParse
#include "journal.h"                     // journalAppend, journalFileSave, journalFilePath
#include "receiver.h"                    // nowNs
#include "subs.h"                        // subsSelectionsLd
#include "filler.h"                      // Own interface



#define PAGE_ENTITIES   20               // limit: the entities of a page
#define PAGE_INSTANCES  100              // firstN: the instances of an attribute in a page



typedef struct Fill
{
  int64_t  from;
  int64_t  to;
  char     tenant[256];
} Fill;



static Fill*            fillV     = NULL;
static int              fills     = 0;
static int              fillSize  = 0;
static pthread_mutex_t  fillMutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   fillCond  = PTHREAD_COND_INITIALIZER;
static pthread_t        fillTid;
static bool             fillStarted = false;
static bool             fillStop    = false;
static bool             fillsLoaded = false;     // the file read: before anything is added, so that nothing in it is overwritten



// -----------------------------------------------------------------------------
//
// fillsSave - the list to the file "fills" (fillMutex held)
//
static int fillsSave(void)
{
  int   size = 1 + fills * (2 * 21 + 2 + sizeof(fillV[0].tenant));
  char* text = malloc(size);
  int   len  = 0;

  text[0] = 0;
  for (int ix = 0; ix < fills; ix++)
    len += snprintf(&text[len], size - len, "%lld %lld %s\n", (long long) fillV[ix].from, (long long) fillV[ix].to, fillV[ix].tenant);

  int rc = journalFileSave("fills", text, len);
  free(text);

  return rc;
}



// -----------------------------------------------------------------------------
//
// fillPut - a gap into the list (fillMutex held): the same gap (tenant, from) again is the one fill, to its later end
//
static void fillPut(const char* tenant, int64_t from, int64_t to)
{
  for (int ix = 0; ix < fills; ix++)
  {
    if ((fillV[ix].from == from) && (strcmp(fillV[ix].tenant, tenant) == 0))
    {
      if (to > fillV[ix].to)
        fillV[ix].to = to;
      return;
    }
  }

  if (fills == fillSize)
  {
    fillSize = (fillSize == 0) ? 16 : fillSize * 2;
    fillV    = realloc(fillV, fillSize * sizeof(Fill));
  }

  fillV[fills].from = from;
  fillV[fills].to   = to;
  snprintf(fillV[fills].tenant, sizeof(fillV[fills].tenant), "%s", tenant);
  ++fills;
}



// -----------------------------------------------------------------------------
//
// fillsLoad - the gaps a stopped concord had not filled (fillMutex held); once, by the first of fillerStart and fillerAdd
//
static void fillsLoad(void)
{
  if (fillsLoaded == true)
    return;
  fillsLoaded = true;

  char  path[1400];
  FILE* fP = fopen(journalFilePath("fills", path, sizeof(path)), "r");

  if (fP == NULL)
  {
    if (errno != ENOENT)
      COR_W("the gaps to fill (%s) could not be read - none filled", path);
    return;
  }

  char line[400];
  int  loaded = 0;

  while (fgets(line, sizeof(line), fP) != NULL)
  {
    char*     endP;
    long long from = strtoll(line, &endP, 10);
    long long to   = strtoll(endP, &endP, 10);

    if ((from <= 0) || (to <= 0) || (*endP != ' '))
      continue;

    char* tenant = endP + 1;
    int   len    = strlen(tenant);

    while ((len > 0) && (tenant[len - 1] == '\n'))
      tenant[--len] = 0;

    fillPut(tenant, from, to);
    ++loaded;
  }

  fclose(fP);

  if (loaded > 0)
    COR_I("%d gap(s) to fill, left by the last run", loaded);
}



// -----------------------------------------------------------------------------
//
// fillerAdd -
//
int fillerAdd(const char* tenant, int64_t from, int64_t to)
{
  if (concord.noGapFill == true)
    return 0;

  pthread_mutex_lock(&fillMutex);

  fillsLoad();
  fillPut(tenant, from, to);

  int rc = fillsSave();

  pthread_cond_signal(&fillCond);
  pthread_mutex_unlock(&fillMutex);

  return rc;
}



// -----------------------------------------------------------------------------
//
// journalPut - an entry of the fill into the journal. 0: in it; 1: not now (full, or an I/O error)
//
static int journalPut(char kind, const Fill* fP, int64_t receivedAt, const char* body, int bodyLen)
{
  int   entryLen = envelopeSize(fP->tenant, concord.source, "", bodyLen);
  char* entry    = malloc(entryLen);

  envelopeEncode(entry, receivedAt, kind, fP->from, fP->tenant, concord.source, "", body, bodyLen);

  int rc = journalAppend(entry, entryLen, NULL);
  free(entry);

  if (rc == -2)
    COR_W("the journal is full: a gap's fill waits for room");

  return (rc == 0) ? 0 : 1;
}



// -----------------------------------------------------------------------------
//
// queryAdd - "&name=<value, encoded>" at the end of the query
//
static char* queryAdd(CorAlloc* allocP, char* query, const char* name, const char* value)
{
  if ((value == NULL) || (value[0] == 0))
    return query;

  const char* encoded = corRestUrlValueEncode(value, allocP);
  int         len     = strlen(query) + strlen(name) + strlen(encoded) + 3;
  char*       out     = corAlloc(allocP, len);

  snprintf(out, len, "%s&%s=%s", query, name, encoded);
  return out;
}



// -----------------------------------------------------------------------------
//
// memberText - a member as query text: a string as it is, an array of strings comma-separated, anything else as JSON
//
static const char* memberText(CorAlloc* allocP, CorNode* containerP, const char* name)
{
  CorNode* nodeP = (containerP != NULL) ? corTreeLookup(containerP, name) : NULL;

  if (nodeP == NULL)
    return NULL;

  if (nodeP->type == CorString)
    return nodeP->value.s;

  bool strings = (nodeP->type == CorArray);
  int  len     = 0;

  for (CorNode* itemP = (strings == true) ? nodeP->value.head : NULL; itemP != NULL; itemP = itemP->next)
  {
    if (itemP->type != CorString)
      strings = false;
    else
      len += strlen(itemP->value.s) + 1;
  }

  if (strings == true)
  {
    char* out = corAlloc(allocP, len + 1);
    int   pos = 0;

    for (CorNode* itemP = nodeP->value.head; itemP != NULL; itemP = itemP->next)
    {
      int itemLen = strlen(itemP->value.s);

      if (pos > 0)
        out[pos++] = ',';
      memcpy(&out[pos], itemP->value.s, itemLen);
      pos += itemLen;
    }
    out[pos] = 0;

    return out;
  }

  char* out = corAlloc(allocP, corJsonFastRenderSize(nodeP) + 1);
  corJsonFastRender(nodeP, out);
  return out;
}



// -----------------------------------------------------------------------------
//
// pageNewer - how many instances of the page are newer than the newest the fill has seen of their attribute instance
// (each remembered), and the largest count of one attribute instance in the page (*stepP)
//
static int pageNewer(const char* tenant, CorNode* entitiesP, ChangeCache* seenP, int* stepP)
{
  int newer = 0;

  *stepP = 0;

  for (CorNode* entityP = entitiesP->value.head; entityP != NULL; entityP = entityP->next)
  {
    CorNode* idP = (entityP->type == CorObject) ? corTreeLookup(entityP, "id") : NULL;

    if ((idP == NULL) || (idP->type != CorString))
      continue;

    for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
    {
      const char* name = attrP->name;

      if ((strcmp(name, "id") == 0) || (strcmp(name, "type") == 0) || (strcmp(name, "@context") == 0) ||
          (strcmp(name, "createdAt") == 0) || (strcmp(name, "modifiedAt") == 0) || (strcmp(name, "deletedAt") == 0))
        continue;

      CorNode* firstP = (attrP->type == CorArray) ? attrP->value.head : attrP;

      for (CorNode* instP = firstP; instP != NULL; instP = (attrP->type == CorArray) ? instP->next : NULL)
      {
        if (instP->type != CorObject)
          continue;

        CorNode*    dsP       = corTreeLookup(instP, "datasetId");
        const char* datasetId = ((dsP != NULL) && (dsP->type == CorString)) ? dsP->value.s : NULL;

        //
        // This attribute instance's count in the page
        //
        int count = 0;
        for (CorNode* otherP = firstP; otherP != NULL; otherP = (attrP->type == CorArray) ? otherP->next : NULL)
        {
          CorNode*    oDsP = (otherP->type == CorObject) ? corTreeLookup(otherP, "datasetId") : NULL;
          const char* oDs  = ((oDsP != NULL) && (oDsP->type == CorString)) ? oDsP->value.s : NULL;

          if (((oDs == NULL) && (datasetId == NULL)) || ((oDs != NULL) && (datasetId != NULL) && (strcmp(oDs, datasetId) == 0)))
            ++count;
        }

        if (count > *stepP)
          *stepP = count;

        CorNode* tsP = corTreeLookup(instP, "modifiedAt");
        if ((tsP == NULL) || (tsP->type != CorString))
          tsP = corTreeLookup(instP, "deletedAt");

        int64_t ts = ((tsP != NULL) && (tsP->type == CorString)) ? isoTimeParse(tsP->value.s) : 0;
        if (ts == 0)
          continue;

        if (changeCacheChanged(seenP, flattenInstanceKey(tenant, idP->value.s, name, datasetId), ts) == true)
          ++newer;
      }
    }
  }

  changeCacheCommit(seenP);       // no rollback here: the log only grows
  return newer;
}



// -----------------------------------------------------------------------------
//
// fillQuery - the pages of one query into the journal. 0: done; 1: again later; -1: the broker refused it
//
static int fillQuery(CorAlloc* allocP, const Fill* fP, const char* base, ChangeCache* seenP, long long* instancesP)
{
  for (int offset = 0; concord.stopping == false; offset += PAGE_ENTITIES)
  {
    int entities = -1;
    int offsetN  = 0;

    while (concord.stopping == false)
    {
      char  tail[128];
      snprintf(tail, sizeof(tail), "&limit=%d&offset=%d&firstN=%d&offsetN=%d", PAGE_ENTITIES, offset, PAGE_INSTANCES, offsetN);

      int   pathLen = strlen(base) + strlen(tail) + 1;
      char* path    = corAlloc(allocP, pathLen);
      snprintf(path, pathLen, "%s%s", base, tail);

      BrokerAnswer answer;
      if (brokerRequest(allocP, false, CorVerbGet, path, fP->tenant, NULL, &answer) == false)
        return 1;

      if (answer.status != 200)
      {
        if ((answer.status >= 500) && (answer.status != 501))
        {
          COR_W("a gap's fill: the broker answered %d to %s - asked again later", answer.status, path);
          return 1;
        }

        COR_W("a gap's fill: the broker answered %d to %s: %s", answer.status, path, (answer.text != NULL) ? answer.text : "");
        return -1;
      }

      if ((answer.body == NULL) || (answer.body->type != CorArray))
      {
        COR_W("a gap's fill: the broker's answer to %s is not an array of entities", path);
        return -1;
      }

      if (entities < 0)
      {
        entities = 0;
        for (CorNode* eP = answer.body->value.head; eP != NULL; eP = eP->next)
          ++entities;
      }

      int step;
      int newer = pageNewer(fP->tenant, answer.body, seenP, &step);

      if (newer == 0)
        break;

      if (journalPut('T', fP, nowNs(), answer.text, strlen(answer.text)) != 0)
        return 1;

      *instancesP += newer;
      offsetN     += step;
    }

    if (entities < PAGE_ENTITIES)
      return (concord.stopping == true) ? 1 : 0;
  }

  return 1;
}



// -----------------------------------------------------------------------------
//
// fillOne - one gap. 0: filled; 1: again later; -1: not to be filled
//
static int fillOne(CorAlloc* allocP, const Fill* fP)
{
  for (int waited = 0; (waited < concord.testFillDelayMs) && (concord.stopping == false); waited += 100)
    usleep(100 * 1000);

  if (concord.stopping == true)
    return 1;

  char* selectionV[64];
  int   selections = subsSelectionsLd(allocP, selectionV, 64);

  if (selections == 0)
  {
    COR_W("a gap of tenant '%s' is not filled: no NGSI-LD selection (NGSIv2 has no temporal API)", fP->tenant);
    return -1;
  }

  char timeAt[64];
  char endTimeAt[64];

  isoTimeRender(fP->from - (int64_t) concord.gapMarginMs * 1000000, timeAt,    sizeof(timeAt));
  isoTimeRender(fP->to   + (int64_t) concord.gapMarginMs * 1000000, endTimeAt, sizeof(endTimeAt));

  ChangeCache seen;
  long long   instances = 0;
  int         rc        = 0;

  changeCacheInit(&seen);

  for (int sIx = 0; (sIx < selections) && (rc == 0); sIx++)
  {
    CorJson  json;
    CorNode* selP = corJsonParse(corJsonCreate(&json, allocP), selectionV[sIx]);

    if ((selP == NULL) || (selP->type != CorObject))
      continue;

    char* query = corAlloc(allocP, 256);
    snprintf(query, 256, "/temporal/entities?local=true&options=sysAttrs&timerel=between&timeproperty=modifiedAt");
    query = queryAdd(allocP, query, "timeAt",    timeAt);
    query = queryAdd(allocP, query, "endTimeAt", endTimeAt);
    query = queryAdd(allocP, query, "q",         memberText(allocP, selP, "q"));
    query = queryAdd(allocP, query, "scopeQ",    memberText(allocP, selP, "scopeQ"));
    query = queryAdd(allocP, query, "lang",      memberText(allocP, selP, "lang"));
    query = queryAdd(allocP, query, "datasetId", memberText(allocP, selP, "datasetId"));

    CorNode* geoQP = corTreeLookup(selP, "geoQ");
    if ((geoQP != NULL) && (geoQP->type == CorObject))
    {
      query = queryAdd(allocP, query, "geometry",    memberText(allocP, geoQP, "geometry"));
      query = queryAdd(allocP, query, "coordinates", memberText(allocP, geoQP, "coordinates"));
      query = queryAdd(allocP, query, "georel",      memberText(allocP, geoQP, "georel"));
      query = queryAdd(allocP, query, "geoproperty", memberText(allocP, geoQP, "geoproperty"));
    }

    CorNode* entitiesP = corTreeLookup(selP, "entities");

    if ((entitiesP == NULL) || (entitiesP->type != CorArray) || (entitiesP->value.head == NULL))
    {
      rc = fillQuery(allocP, fP, query, &seen, &instances);
      continue;
    }

    for (CorNode* selectorP = entitiesP->value.head; (selectorP != NULL) && (rc == 0); selectorP = selectorP->next)
    {
      const char* type   = memberText(allocP, selectorP, "type");
      char*       sQuery = query;

      if ((type != NULL) && (strcmp(type, "*") != 0))
        sQuery = queryAdd(allocP, sQuery, "type", type);

      sQuery = queryAdd(allocP, sQuery, "id",        memberText(allocP, selectorP, "id"));
      sQuery = queryAdd(allocP, sQuery, "idPattern", memberText(allocP, selectorP, "idPattern"));

      rc = fillQuery(allocP, fP, sQuery, &seen, &instances);
    }
  }

  changeCacheRelease(&seen);

  if (rc != 0)
    return rc;

  char count[32];
  int  countLen = snprintf(count, sizeof(count), "%lld", instances);

  if (journalPut('F', fP, fP->to, count, countLen) != 0)
    return 1;

  char fromText[64];
  char toText[64];

  COR_I("the gap of tenant '%s' from %s to %s filled from the broker's history: %lld attribute instance(s)", fP->tenant,
        isoTimeRender(fP->from, fromText, sizeof(fromText)), isoTimeRender(fP->to, toText, sizeof(toText)), instances);

  return 0;
}



// -----------------------------------------------------------------------------
//
// fillThread -
//
static void* fillThread(void* argP)
{
  (void) argP;

  static char allocBuf[64 * 1024];
  CorAlloc    alloc;
  int         backoff = 1000;     // ms

  corAllocBufferInit(&alloc, allocBuf, sizeof(allocBuf), 1024 * 1024, NULL, "filler");

  pthread_mutex_lock(&fillMutex);

  while (fillStop == false)
  {
    if (fills == 0)
    {
      pthread_cond_wait(&fillCond, &fillMutex);
      continue;
    }

    Fill fill = fillV[0];

    pthread_mutex_unlock(&fillMutex);
    int rc = fillOne(&alloc, &fill);
    corAllocBufferReset(&alloc, true);
    pthread_mutex_lock(&fillMutex);

    if (rc == 1)
    {
      //
      // Again later: the broker, or the journal, not now
      //
      struct timespec until;
      clock_gettime(CLOCK_REALTIME, &until);
      until.tv_sec  += backoff / 1000;
      until.tv_nsec += (backoff % 1000) * 1000000;
      if (until.tv_nsec >= 1000000000) { until.tv_sec += 1; until.tv_nsec -= 1000000000; }

      if (fillStop == false)
        pthread_cond_timedwait(&fillCond, &fillMutex, &until);

      backoff = (backoff * 2 > 60000) ? 60000 : backoff * 2;
      continue;
    }

    backoff = 1000;

    //
    // Done with (filled, or not to be filled) - unless it was made longer meanwhile: then it is filled again
    //
    for (int ix = 0; ix < fills; ix++)
    {
      if ((fillV[ix].from == fill.from) && (fillV[ix].to == fill.to) && (strcmp(fillV[ix].tenant, fill.tenant) == 0))
      {
        memmove(&fillV[ix], &fillV[ix + 1], (fills - ix - 1) * sizeof(Fill));
        --fills;
        fillsSave();
        break;
      }
    }
  }

  pthread_mutex_unlock(&fillMutex);
  corAllocBufferReset(&alloc, false);

  return NULL;
}



// -----------------------------------------------------------------------------
//
// fillerStart -
//
bool fillerStart(void)
{
  if (concord.noGapFill == true)
    return true;

  pthread_mutex_lock(&fillMutex);
  fillsLoad();
  fillsSave();                     // with any gap closed before the start
  pthread_mutex_unlock(&fillMutex);

  if (pthread_create(&fillTid, NULL, fillThread, NULL) != 0)
  {
    COR_E("no thread to fill the gaps");
    return false;
  }

  fillStarted = true;
  return true;
}



// -----------------------------------------------------------------------------
//
// fillerStop -
//
void fillerStop(void)
{
  if (fillStarted == false)
    return;

  pthread_mutex_lock(&fillMutex);
  fillStop = true;
  pthread_cond_signal(&fillCond);
  pthread_mutex_unlock(&fillMutex);

  pthread_join(fillTid, NULL);
  fillStarted = false;
}
