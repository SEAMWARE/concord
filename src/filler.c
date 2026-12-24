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
// - for each selection, and journals the answer's pages made the notification's entities (envelope kind 'T'; an
// NGSIv2 selection's kind 'W', below), then 'F': the gap filled. The sinks make records of the pages as of
// notifications, with the same keys: a change that concord had in fact taken in comes again as a duplicate.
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
#include <regex.h>                       // regex_t, regcomp, regexec, regfree

#include "corBase/corFloatTrim.h"        // corFloatTrim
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
#include "corTree/corTreeBuilder.h"      // corTreeObject, corTreeArray, corTreeString, corTreeChildAdd, corTreeChildRemove
#include "corTree/corTreeClone.h"        // corTreeClone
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
#include "subs.h"                        // subsSelections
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
static int journalPut(char kind, const Fill* fP, int64_t receivedAt, const char* servicePath, const char* body, int bodyLen)
{
  int   entryLen = envelopeSize(fP->tenant, concord.source, servicePath, bodyLen);
  char* entry    = malloc(entryLen);

  envelopeEncode(entry, receivedAt, kind, fP->from, fP->tenant, concord.source, servicePath, body, bodyLen);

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
// (each remembered), and the largest count of one attribute instance in the page (*stepP); an entity deletion new to
// the fill counts as one, and in *deletionsP
//
static int pageNewer(const char* tenant, CorNode* entitiesP, ChangeCache* seenP, int* stepP, int* deletionsP)
{
  int newer = 0;

  *stepP      = 0;
  *deletionsP = 0;

  for (CorNode* entityP = entitiesP->value.head; entityP != NULL; entityP = entityP->next)
  {
    CorNode* idP = (entityP->type == CorObject) ? corTreeLookup(entityP, "id") : NULL;

    if ((idP == NULL) || (idP->type != CorString))
      continue;

    //
    // The entity deleted - a page with nothing else is not the end. A deletion the fill has seen (another selector,
    // an earlier instance page) is taken out of the page: it is written once
    //
    CorNode* deletedP  = corTreeLookup(entityP, "deletedAt");
    int64_t  deletedAt = ((deletedP != NULL) && (deletedP->type == CorString)) ? isoTimeParse(deletedP->value.s) : 0;

    if (deletedAt != 0)
    {
      if (changeCacheChanged(seenP, flattenInstanceKey(tenant, idP->value.s, "", NULL), deletedAt) == true)
      {
        ++newer;
        ++*deletionsP;
      }
      else
        corTreeChildRemove(entityP, deletedP);
    }

    for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
    {
      const char* name = attrP->name;

      if ((strcmp(name, "id") == 0) || (strcmp(name, "type") == 0) || (strcmp(name, "@context") == 0) ||
          (strcmp(name, "createdAt") == 0) || (strcmp(name, "modifiedAt") == 0) || (strcmp(name, "deletedAt") == 0) ||
          (strcmp(name, "expiresAt") == 0))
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
// A page of the answer is made the notification's entities, one an attribute instance, and journaled - so that the
// records are made by the same code, with the same keys and the same content, as those of the notifications:
//
// NGSI-LD (kind 'T'): the instance as the history gives it (but its instanceId), with the entity's id and type, and its
// Scope and expiresAt at the instance's time. A deletion has the createdAt and modifiedAt of the attribute instance's instance before
// it, as the notification has. An entity deleted: id, type, deletedAt, createdAt and modifiedAt - its last change
// before the deletion - after its instances.
//
// NGSIv2 (kind 'W', one entry a service path) - coraine keeps the history of the entities it serves through NGSIv2 too:
// they are its NGSI-LD entities, and the temporal API gives them. An attribute is shown as coraine's NGSIv2 plugin shows
// an NGSI-LD attribute (corNgsiV2: "How NGSI-LD is shown as NGSIv2"):
//
//   type         the attribute's valueType; else by its form: Number, Text, Boolean, StructuredValue, None (a Property or
//                JsonProperty, by its value), DateTime/Date/Time, geo:json, Relationship; another keeps its name
//   value        whatever member held it; a GeoProperty of valueType geo:point/line/polygon/box as "lat, lon" strings
//   metadata     the sub-attributes (made metadata the same way), unitCode (Text), observedAt (DateTime), in the
//                instance's order; dateCreated and dateModified - the times cut to milliseconds, as NGSIv2 shows them
//   a deletion   value null, type None; dateDeleted, and dateCreated/dateModified of the attribute's instance before it
//   service path the entity's Scope at the instance's time, "/" with none
//   an entity    the builtin attributes alterationType (entityDelete), dateDeleted, dateCreated, dateModified (its last
//   deleted      change before the deletion), as concord's deletions subscription asks for them
//
// An instance with a datasetId is not NGSIv2's: left out.
//
// The Scope, expiresAt and the instance before the gap's time come from one more query a page of entities: the last instance of
// each attribute instance before the gap (timerel=before, lastN=1).
//
// The selection: its entities' id, idPattern and type as the query's; typePattern on the answer (the temporal API has
// none); condition.attrs: only those attributes. A condition with an expression (q, mq, a geo-query) is not filled:
// NGSIv2's expression has no counterpart in the temporal API.
//
typedef struct PageFill
{
  bool        v2;               // an NGSIv2 selection's
  const char* windowStart;      // timeAt of the query: the instance before it is the "before" query's
  bool        typeReOn;
  regex_t     typeRe;           // typePattern (NGSIv2)
  CorNode*    attrsP;           // condition.attrs (NGSIv2), NULL: every attribute
  CorNode*    stateP;           // the page's entities: id -> { "scopes": [...], "expiries": [...], "last": { key: instance }, "emitted": { key: ns },
                                // "newest": { "at": time } } - key: the attribute, and its datasetId after a space
  long long   emitted;
} PageFill;



// -----------------------------------------------------------------------------
//
// v2Ms - a time as NGSIv2 shows the broker's times: three decimals, cut or padded ("...27.935Z"); not an ISO time: as it is
//
static char* v2Ms(CorAlloc* allocP, const char* s)
{
  int len = strlen(s);

  if ((len < 20) || (s[len - 1] != 'Z') || (s[10] != 'T'))
    return (char*) s;

  const char* dotP  = strchr(s, '.');
  int         whole = (dotP != NULL) ? (int) (dotP - s) : len - 1;
  char*       out   = corAlloc(allocP, whole + sizeof(".000Z"));
  int         ix    = whole;

  memcpy(out, s, whole);
  out[ix++] = '.';
  for (int dIx = 0; dIx < 3; dIx++)
    out[ix++] = ((dotP != NULL) && (dotP + 1 + dIx < &s[len - 1])) ? dotP[1 + dIx] : '0';
  out[ix++] = 'Z';
  out[ix]   = 0;

  return out;
}



// -----------------------------------------------------------------------------
//
// v2Item - an NGSIv2 attribute or metadata item: { "type": T, "value": V }
//
static CorNode* v2Item(CorAlloc* allocP, const char* name, const char* type, CorNode* valueP)
{
  CorNode* itemP = corTreeObject(allocP, name);

  valueP->name = (char*) "value";
  corTreeChildAdd(itemP, corTreeString(allocP, "type", type));
  corTreeChildAdd(itemP, valueP);

  return itemP;
}



// -----------------------------------------------------------------------------
//
// v2ValueKey - the member that holds an NGSI-LD attribute's value
//
static bool v2ValueKey(const char* name)
{
  static const char* keyV[] = { "value", "object", "languageMap", "valueList", "objectList", "json", "vocab",
                                "dateTimeValue", "dateValue", "timeValue", NULL };

  for (int ix = 0; keyV[ix] != NULL; ix++)
  {
    if (strcmp(name, keyV[ix]) == 0)
      return true;
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// v2TypeOf - the NGSIv2 type of an attribute without valueType
//
static const char* v2TypeOf(const char* ldType, CorNode* valueP)
{
  if (strcmp(ldType, "GeoProperty") == 0)
    return "geo:json";

  if (strcmp(ldType, "TemporalProperty") == 0)
  {
    if (valueP == NULL)                               return ldType;
    if (strcmp(valueP->name, "dateTimeValue") == 0)  return "DateTime";
    if (strcmp(valueP->name, "dateValue") == 0)      return "Date";
    if (strcmp(valueP->name, "timeValue") == 0)      return "Time";
    return ldType;
  }

  if (strcmp(ldType, "ListRelationship") == 0)
    return "Relationship";

  if ((strcmp(ldType, "Property") != 0) && (strcmp(ldType, "JsonProperty") != 0))
    return ldType;

  if (valueP == NULL)
    return "None";

  switch (valueP->type)
  {
  case CorInt:
  case CorFloat:    return "Number";
  case CorString:   return "Text";
  case CorBoolean:  return "Boolean";
  case CorNull:     return "None";
  default:          return "StructuredValue";
  }
}



// -----------------------------------------------------------------------------
//
// v2LatLon - GeoJSON's [lon, lat] as NGSIv2's "lat, lon"; NULL: not a position
//
static int v2NumberOut(char* out, CorNode* numberP)
{
  if (numberP->type == CorInt)
    return snprintf(out, 32, "%lld", (long long) numberP->value.i);

  corFloatTrim(out, numberP->value.f);
  return strlen(out);
}

static CorNode* v2LatLon(CorAlloc* allocP, CorNode* pairP)
{
  if ((pairP == NULL) || (pairP->type != CorArray) || (pairP->value.head == NULL) || (pairP->value.head->next == NULL))
    return NULL;

  CorNode* lonP = pairP->value.head;
  CorNode* latP = lonP->next;

  if (((lonP->type != CorInt) && (lonP->type != CorFloat)) || ((latP->type != CorInt) && (latP->type != CorFloat)))
    return NULL;

  char* out = corAlloc(allocP, 136);
  int   ix  = v2NumberOut(out, latP);

  out[ix++] = ',';
  out[ix++] = ' ';
  v2NumberOut(&out[ix], lonP);

  return corTreeString(allocP, NULL, out);
}



// -----------------------------------------------------------------------------
//
// v2Geo - a GeoProperty's GeoJSON as the NGSIv2 geo:point, geo:line, geo:polygon or geo:box it was written as; NULL: not
// one (shown as GeoJSON)
//
static CorNode* v2Geo(CorAlloc* allocP, const char* v2Type, CorNode* valueP)
{
  CorNode* typeP        = (valueP->type == CorObject) ? corTreeLookup(valueP, "type") : NULL;
  CorNode* coordinatesP = (valueP->type == CorObject) ? corTreeLookup(valueP, "coordinates") : NULL;

  if ((typeP == NULL) || (typeP->type != CorString) || (coordinatesP == NULL) || (coordinatesP->type != CorArray))
    return NULL;

  if (strcmp(v2Type, "geo:point") == 0)
    return (strcmp(typeP->value.s, "Point") == 0) ? v2LatLon(allocP, coordinatesP) : NULL;

  CorNode* pointsP;

  if ((strcmp(v2Type, "geo:line") == 0) && (strcmp(typeP->value.s, "LineString") == 0))
    pointsP = coordinatesP;
  else if (((strcmp(v2Type, "geo:polygon") == 0) || (strcmp(v2Type, "geo:box") == 0)) && (strcmp(typeP->value.s, "Polygon") == 0))
    pointsP = coordinatesP->value.head;
  else
    return NULL;

  if ((pointsP == NULL) || (pointsP->type != CorArray))
    return NULL;

  CorNode* outP = corTreeArray(allocP, NULL);
  int      ix   = 0;

  for (CorNode* pairP = pointsP->value.head; pairP != NULL; pairP = pairP->next, ++ix)
  {
    if ((v2Type[4] == 'b') && (ix != 0) && (ix != 2))   // a box: its south-west and north-east corners
      continue;

    CorNode* pointP = v2LatLon(allocP, pairP);
    if (pointP == NULL)
      return NULL;

    corTreeChildAdd(outP, pointP);
  }

  return outP;
}



// -----------------------------------------------------------------------------
//
// v2Attr - an NGSI-LD attribute instance (or sub-attribute: isMetadata) as an NGSIv2 attribute (metadata item) named
// 'name'; the instance is not changed
//
static CorNode* v2Attr(CorAlloc* allocP, const char* name, CorNode* instP, bool isMetadata)
{
  CorNode*    valueP     = NULL;
  const char* ldType     = "Property";
  const char* valueType  = NULL;

  for (CorNode* memberP = instP->value.head; memberP != NULL; memberP = memberP->next)
  {
    if ((strcmp(memberP->name, "type") == 0) && (memberP->type == CorString))
      ldType = memberP->value.s;
    else if ((strcmp(memberP->name, "valueType") == 0) && (memberP->type == CorString))
      valueType = memberP->value.s;
    else if ((valueP == NULL) && (v2ValueKey(memberP->name) == true))
      valueP = memberP;
  }

  const char* v2Type = NULL;
  CorNode*    outP   = (valueP != NULL) ? corTreeClone(allocP, valueP) : corTreeNull(allocP, NULL);

  //
  // An NGSI-LD typed value - {"@type": "DateTime", "@value": ...} - is the NGSIv2 type of that name
  //
  if ((strcmp(ldType, "Property") == 0) && (outP->type == CorObject))
  {
    CorNode* atTypeP  = corTreeLookup(outP, "@type");
    CorNode* atValueP = corTreeLookup(outP, "@value");

    if ((atTypeP != NULL) && (atValueP != NULL) && (atTypeP->type == CorString) &&
        ((strcmp(atTypeP->value.s, "DateTime") == 0) || (strcmp(atTypeP->value.s, "Date") == 0) || (strcmp(atTypeP->value.s, "Time") == 0)))
    {
      v2Type = atTypeP->value.s;
      outP   = corTreeClone(allocP, atValueP);
    }
  }

  if (v2Type == NULL)
    v2Type = v2TypeOf(ldType, valueP);

  if (valueType != NULL)
  {
    v2Type = valueType;

    if ((strcmp(ldType, "GeoProperty") == 0) && (strncmp(valueType, "geo:", 4) == 0))
    {
      CorNode* geoP = v2Geo(allocP, valueType, outP);
      if (geoP != NULL)
        outP = geoP;
    }
  }

  CorNode* attrP = v2Item(allocP, name, v2Type, outP);

  if (isMetadata == true)
    return attrP;

  CorNode* metadataP = corTreeObject(allocP, "metadata");

  for (CorNode* memberP = instP->value.head; memberP != NULL; memberP = memberP->next)
  {
    const char* mName = memberP->name;

    if ((memberP == valueP) || (strcmp(mName, "type") == 0) || (strcmp(mName, "valueType") == 0))
      continue;

    if ((strcmp(mName, "createdAt") == 0) && (memberP->type == CorString))
      corTreeChildAdd(metadataP, v2Item(allocP, "dateCreated", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, memberP->value.s))));
    else if ((strcmp(mName, "modifiedAt") == 0) && (memberP->type == CorString))
      corTreeChildAdd(metadataP, v2Item(allocP, "dateModified", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, memberP->value.s))));
    else if ((strcmp(mName, "observedAt") == 0) && (memberP->type == CorString))
      corTreeChildAdd(metadataP, v2Item(allocP, mName, "DateTime", corTreeClone(allocP, memberP)));
    else if ((strcmp(mName, "unitCode") == 0) && (memberP->type == CorString))
      corTreeChildAdd(metadataP, v2Item(allocP, mName, "Text", corTreeClone(allocP, memberP)));
    else if (strcmp(mName, "https://uri.fiware.org/ns/v2#unitCode") == 0)
    {
      if (memberP->type == CorObject)
        corTreeChildAdd(metadataP, v2Attr(allocP, "unitCode", memberP, true));
    }
    else if (memberP->type == CorObject)
      corTreeChildAdd(metadataP, v2Attr(allocP, mName, memberP, true));
  }

  corTreeChildAdd(attrP, metadataP);
  return attrP;
}



// -----------------------------------------------------------------------------
//
// v2Deleted - an attribute deleted, as NGSIv2's notification has it: the times of the instance before it (prevP, NULL:
// not known), and the deletion's
//
static CorNode* v2Deleted(CorAlloc* allocP, const char* name, CorNode* instP, CorNode* prevP)
{
  CorNode* attrP     = v2Item(allocP, name, "None", corTreeNull(allocP, NULL));
  CorNode* metadataP = corTreeObject(allocP, "metadata");
  CorNode* atP       = corTreeLookup(instP, "deletedAt");

  if ((atP == NULL) || (atP->type != CorString))
    atP = corTreeLookup(instP, "modifiedAt");
  if ((atP != NULL) && (atP->type == CorString))
    corTreeChildAdd(metadataP, v2Item(allocP, "dateDeleted", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, atP->value.s))));

  CorNode* createdP  = (prevP != NULL) ? corTreeLookup(prevP, "createdAt") : NULL;
  CorNode* modifiedP = (prevP != NULL) ? corTreeLookup(prevP, "modifiedAt") : NULL;

  if ((createdP != NULL) && (createdP->type == CorString))
    corTreeChildAdd(metadataP, v2Item(allocP, "dateCreated", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, createdP->value.s))));
  if ((modifiedP != NULL) && (modifiedP->type == CorString))
    corTreeChildAdd(metadataP, v2Item(allocP, "dateModified", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, modifiedP->value.s))));

  corTreeChildAdd(metadataP, v2Item(allocP, "actionType", "Text", corTreeString(allocP, NULL, "delete")));
  corTreeChildAdd(attrP, metadataP);

  return attrP;
}



// -----------------------------------------------------------------------------
//
// v2Tombstone - an instance that is a deletion: deletedAt, or the value urn:ngsi-ld:null ({"@none": ...} for a
// LanguageProperty)
//
static bool v2Tombstone(CorNode* instP)
{
  if (corTreeLookup(instP, "deletedAt") != NULL)
    return true;

  for (CorNode* memberP = instP->value.head; memberP != NULL; memberP = memberP->next)
  {
    if (v2ValueKey(memberP->name) == false)
      continue;

    CorNode* valueP = memberP;
    if ((valueP->type == CorObject) && (valueP->value.head != NULL) && (valueP->value.head->next == NULL) && (strcmp(valueP->value.head->name, "@none") == 0))
      valueP = valueP->value.head;

    return (valueP->type == CorString) && (strcmp(valueP->value.s, "urn:ngsi-ld:null") == 0);
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// instanceTime - an instance's modifiedAt, else its deletedAt; 0: none
//
static int64_t instanceTime(CorNode* instP)
{
  CorNode* tsP = corTreeLookup(instP, "modifiedAt");

  if ((tsP == NULL) || (tsP->type != CorString))
    tsP = corTreeLookup(instP, "deletedAt");

  return ((tsP != NULL) && (tsP->type == CorString)) ? isoTimeParse(tsP->value.s) : 0;
}



// -----------------------------------------------------------------------------
//
// instanceKey - an attribute instance's name in an entity's state: the attribute, and its datasetId after a space
//
static const char* instanceKey(CorAlloc* allocP, const char* attrName, CorNode* instP)
{
  CorNode* dsP = corTreeLookup(instP, "datasetId");

  if ((dsP == NULL) || (dsP->type != CorString))
    return attrName;

  int   nameLen = strlen(attrName);
  int   dsLen   = strlen(dsP->value.s);
  char* key     = corAlloc(allocP, nameLen + dsLen + 2);

  memcpy(key, attrName, nameLen);
  key[nameLen] = ' ';
  memcpy(&key[nameLen + 1], dsP->value.s, dsLen + 1);

  return key;
}



// -----------------------------------------------------------------------------
//
// entityState - an entity's state in the page (created the first time)
//
static CorNode* entityState(CorAlloc* allocP, PageFill* pfP, const char* id)
{
  CorNode* stP = corTreeLookup(pfP->stateP, id);

  if (stP == NULL)
  {
    stP = corTreeObject(allocP, id);
    corTreeChildAdd(stP, corTreeArray(allocP, "scopes"));
    corTreeChildAdd(stP, corTreeArray(allocP, "expiries"));
    corTreeChildAdd(stP, corTreeObject(allocP, "last"));
    corTreeChildAdd(stP, corTreeObject(allocP, "emitted"));
    corTreeChildAdd(stP, corTreeObject(allocP, "newest"));
    corTreeChildAdd(pfP->stateP, stP);
  }

  return stP;
}



// -----------------------------------------------------------------------------
//
// newestSet - the entity's last change before its deletion (deletedAt: 0, not deleted): the newest instance time,
// as the broker gave it
//
static void newestSet(CorAlloc* allocP, CorNode* stP, CorNode* instP, int64_t deletedAt)
{
  CorNode* tsP = corTreeLookup(instP, "modifiedAt");

  if ((tsP == NULL) || (tsP->type != CorString))
    tsP = corTreeLookup(instP, "deletedAt");

  int64_t ts = ((tsP != NULL) && (tsP->type == CorString)) ? isoTimeParse(tsP->value.s) : 0;

  if ((ts == 0) || ((deletedAt != 0) && (ts >= deletedAt)))
    return;

  CorNode* newestP = corTreeLookup(stP, "newest");
  CorNode* atP     = corTreeLookup(newestP, "at");

  if ((atP != NULL) && (isoTimeParse(atP->value.s) >= ts))
    return;

  if (atP != NULL)
    corTreeChildRemove(newestP, atP);

  corTreeChildAdd(newestP, corTreeString(allocP, "at", tsP->value.s));
}



// -----------------------------------------------------------------------------
//
// typeWanted - is the entity's type one the selection's typePattern takes (NGSIv2), and the attribute one of condition.attrs
//
static bool typeWanted(PageFill* pfP, CorNode* entityP)
{
  if (pfP->typeReOn == false)
    return true;

  CorNode* typeP = corTreeLookup(entityP, "type");
  if ((typeP != NULL) && (typeP->type == CorArray))
    typeP = typeP->value.head;

  return (typeP != NULL) && (typeP->type == CorString) && (regexec(&pfP->typeRe, typeP->value.s, 0, NULL, 0) == 0);
}

static bool attrWanted(PageFill* pfP, const char* name)
{
  if (pfP->attrsP == NULL)
    return true;

  for (CorNode* itemP = pfP->attrsP->value.head; itemP != NULL; itemP = itemP->next)
  {
    if ((itemP->type == CorString) && (strcmp(itemP->value.s, name) == 0))
      return true;
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// builtin - a member of a temporal entity that is no attribute
//
static bool builtin(const char* name)
{
  return (strcmp(name, "id") == 0) || (strcmp(name, "type") == 0) || (strcmp(name, "@context") == 0) || (strcmp(name, "scope") == 0) ||
         (strcmp(name, "createdAt") == 0) || (strcmp(name, "modifiedAt") == 0) || (strcmp(name, "deletedAt") == 0) || (strcmp(name, "expiresAt") == 0) ||
         (strcmp(name, "expiresAtHistory") == 0);
}



// -----------------------------------------------------------------------------
//
// FOR_INSTANCE - for each instance (an attribute's member: an array of them, or one object)
//
#define FOR_INSTANCE(instP, attrP) \
  for (CorNode* instP = ((attrP)->type == CorArray) ? (attrP)->value.head : (attrP); instP != NULL; instP = ((attrP)->type == CorArray) ? instP->next : NULL)



// -----------------------------------------------------------------------------
//
// entityDeletedAt - a temporal entity's deletedAt; 0: not deleted
//
static int64_t entityDeletedAt(CorNode* entityP)
{
  CorNode* atP = corTreeLookup(entityP, "deletedAt");

  return ((atP != NULL) && (atP->type == CorString)) ? isoTimeParse(atP->value.s) : 0;
}



// -----------------------------------------------------------------------------
//
// remember - the Scope and expiresAt instances (coraine's expiresAtHistory; the temporal entity's expiresAt is only its current
// DateTime), the last instance of each attribute instance (withLast: the "before" query) and the newest change of a temporal entity,
// into its state
//
static void remember(CorAlloc* allocP, PageFill* pfP, CorNode* entityP, bool withLast)
{
  CorNode* idP = corTreeLookup(entityP, "id");

  if ((idP == NULL) || (idP->type != CorString))
    return;

  CorNode*    stP       = entityState(allocP, pfP, idP->value.s);
  CorNode*    lastP     = corTreeLookup(stP, "last");
  int64_t     deletedAt = entityDeletedAt(entityP);
  const char* memberV[2] = { "scope", "expiresAtHistory" };
  const char* listV[2]   = { "scopes", "expiries" };

  for (int ix = 0; ix < 2; ix++)
  {
    CorNode* memberP = corTreeLookup(entityP, memberV[ix]);
    CorNode* listP   = corTreeLookup(stP, listV[ix]);

    if ((memberP == NULL) || ((memberP->type != CorArray) && (memberP->type != CorObject)))
      continue;

    FOR_INSTANCE(instP, memberP)
    {
      if (instP->type != CorObject)
        continue;

      corTreeChildAdd(listP, corTreeClone(allocP, instP));
      newestSet(allocP, stP, instP, deletedAt);
    }
  }

  if (withLast == false)
    return;

  for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if (builtin(attrP->name) == true)
      continue;

    FOR_INSTANCE(instP, attrP)
    {
      if (instP->type != CorObject)
        continue;

      const char* key  = instanceKey(allocP, attrP->name, instP);
      CorNode*    oldP = corTreeLookup(lastP, key);

      newestSet(allocP, stP, instP, deletedAt);

      if (oldP != NULL)
        corTreeChildRemove(lastP, oldP);

      if (v2Tombstone(instP) == false)
      {
        CorNode* copyP = corTreeClone(allocP, instP);
        copyP->name = (char*) key;
        corTreeChildAdd(lastP, copyP);
      }
    }
  }
}



// -----------------------------------------------------------------------------
//
// memberAt - the value of an entity's own member at a time (list: "scopes", the Scope; "expiries", expiresAt): the
// value of its instance of that time; NULL: none (or deleted)
//
static CorNode* memberAt(CorNode* stP, const char* list, int64_t at)
{
  CorNode* scopeP = NULL;
  int64_t  newest = -1;

  for (CorNode* instP = corTreeLookup(stP, list)->value.head; instP != NULL; instP = instP->next)
  {
    CorNode* deletedP = corTreeLookup(instP, "deletedAt");                         // a removal: its own time, whatever its modifiedAt
    int64_t  ts       = ((deletedP != NULL) && (deletedP->type == CorString)) ? isoTimeParse(deletedP->value.s) : instanceTime(instP);

    if ((ts > at) || (ts < newest))
      continue;

    CorNode* valueP = corTreeLookup(instP, "value");

    newest = ts;
    scopeP = NULL;

    if ((valueP != NULL) && (deletedP == NULL) &&
        ((valueP->type == CorArray) || ((valueP->type == CorString) && (strcmp(valueP->value.s, "urn:ngsi-ld:null") != 0))))
      scopeP = valueP;
  }

  return scopeP;
}



// -----------------------------------------------------------------------------
//
// v2ServicePath - the entity's service path at a time: its Scope (the first of several), "/" with none
//
static const char* v2ServicePath(CorNode* stP, int64_t at)
{
  CorNode* scopeP = memberAt(stP, "scopes", at);

  if ((scopeP != NULL) && (scopeP->type == CorArray))
    scopeP = scopeP->value.head;

  return ((scopeP != NULL) && (scopeP->type == CorString)) ? scopeP->value.s : "/";
}



// -----------------------------------------------------------------------------
//
// beforeQuery - the "before" query for a page's entities: their Scope and each attribute instance's last instance before
// the gap. 0: done; 1: again later; -1: refused
//
static int beforeQuery(CorAlloc* allocP, const Fill* fP, CorNode* pageP, PageFill* pfP)
{
  int idsLen = 0;

  for (CorNode* entityP = pageP->value.head; entityP != NULL; entityP = entityP->next)
  {
    CorNode* idP = (entityP->type == CorObject) ? corTreeLookup(entityP, "id") : NULL;
    if ((idP != NULL) && (idP->type == CorString) && (typeWanted(pfP, entityP) == true))
      idsLen += strlen(idP->value.s) + 1;
  }

  if (idsLen == 0)
    return 0;

  char* ids = corAlloc(allocP, idsLen + 1);
  int   pos = 0;

  for (CorNode* entityP = pageP->value.head; entityP != NULL; entityP = entityP->next)
  {
    CorNode* idP = (entityP->type == CorObject) ? corTreeLookup(entityP, "id") : NULL;
    if ((idP == NULL) || (idP->type != CorString) || (typeWanted(pfP, entityP) == false))
      continue;

    int len = strlen(idP->value.s);
    if (pos > 0)
      ids[pos++] = ',';
    memcpy(&ids[pos], idP->value.s, len);
    pos += len;
  }
  ids[pos] = 0;

  char* path = corAlloc(allocP, 256);
  snprintf(path, 256, "/temporal/entities?local=true&options=sysAttrs&timerel=before&timeproperty=modifiedAt&lastN=1&limit=%d", PAGE_ENTITIES);
  path = queryAdd(allocP, path, "timeAt", pfP->windowStart);
  path = queryAdd(allocP, path, "id",     ids);

  BrokerAnswer answer;
  if (brokerRequest(allocP, false, CorVerbGet, path, fP->tenant, NULL, &answer) == false)
    return 1;

  if (answer.status != 200)
  {
    COR_W("a gap's fill: the broker answered %d to %s%s", answer.status, path, ((answer.status >= 500) && (answer.status != 501)) ? " - asked again later" : "");
    return ((answer.status >= 500) && (answer.status != 501)) ? 1 : -1;
  }

  if ((answer.body == NULL) || (answer.body->type != CorArray))
  {
    COR_W("a gap's fill: the broker's answer to %s is not an array of entities", path);
    return -1;
  }

  for (CorNode* entityP = answer.body->value.head; entityP != NULL; entityP = entityP->next)
  {
    if (entityP->type == CorObject)
      remember(allocP, pfP, entityP, true);
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// ldInstance - an attribute instance as NGSI-LD's notification has it: as the history gives it but the instanceId; a
// deletion with the times of the instance before it (prevP, NULL: not known) and its deletedAt
//
static CorNode* ldInstance(CorAlloc* allocP, const char* name, CorNode* instP, CorNode* prevP, bool deletion)
{
  CorNode* outP = corTreeClone(allocP, instP);
  CorNode* idP  = corTreeLookup(outP, "instanceId");

  outP->name = (char*) name;

  if (idP != NULL)
    corTreeChildRemove(outP, idP);

  if (deletion == false)
    return outP;

  const char* timeV[2] = { "createdAt", "modifiedAt" };
  for (int ix = 0; ix < 2; ix++)
  {
    CorNode* oldP  = corTreeLookup(outP, timeV[ix]);
    CorNode* prevTimeP = (prevP != NULL) ? corTreeLookup(prevP, timeV[ix]) : NULL;

    if (oldP != NULL)
      corTreeChildRemove(outP, oldP);

    if ((prevTimeP != NULL) && (prevTimeP->type == CorString))
      corTreeChildAdd(outP, corTreeString(allocP, timeV[ix], prevTimeP->value.s));
  }

  return outP;
}



// -----------------------------------------------------------------------------
//
// entityDeletion - an entity deleted, as the notification has it: NGSI-LD's deletedAt, createdAt and modifiedAt (its
// last change before the deletion); NGSIv2's builtin attributes alterationType, dateDeleted, dateCreated, dateModified
//
static CorNode* entityDeletion(CorAlloc* allocP, PageFill* pfP, CorNode* entityP, CorNode* stP, CorNode* idP, CorNode* typeP)
{
  CorNode* outP      = corTreeObject(allocP, NULL);
  CorNode* deletedP  = corTreeLookup(entityP, "deletedAt");
  CorNode* createdP  = corTreeLookup(entityP, "createdAt");
  CorNode* modifiedP = corTreeLookup(corTreeLookup(stP, "newest"), "at");

  corTreeChildAdd(outP, corTreeString(allocP, "id", idP->value.s));
  corTreeChildAdd(outP, corTreeClone(allocP, typeP));

  if (pfP->v2 == false)
  {
    corTreeChildAdd(outP, corTreeString(allocP, "deletedAt", deletedP->value.s));
    if ((createdP != NULL) && (createdP->type == CorString))
      corTreeChildAdd(outP, corTreeString(allocP, "createdAt", createdP->value.s));
    if (modifiedP != NULL)
      corTreeChildAdd(outP, corTreeString(allocP, "modifiedAt", modifiedP->value.s));

    return outP;
  }

  CorNode* emptyP = corTreeObject(allocP, "metadata");
  CorNode* itemP;

  if ((createdP != NULL) && (createdP->type == CorString))
  {
    corTreeChildAdd(outP, itemP = v2Item(allocP, "dateCreated", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, createdP->value.s))));
    corTreeChildAdd(itemP, corTreeClone(allocP, emptyP));
  }
  if (modifiedP != NULL)
  {
    corTreeChildAdd(outP, itemP = v2Item(allocP, "dateModified", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, modifiedP->value.s))));
    corTreeChildAdd(itemP, corTreeClone(allocP, emptyP));
  }
  corTreeChildAdd(outP, itemP = v2Item(allocP, "alterationType", "Text", corTreeString(allocP, NULL, "entityDelete")));
  corTreeChildAdd(itemP, corTreeClone(allocP, emptyP));
  corTreeChildAdd(outP, itemP = v2Item(allocP, "dateDeleted", "DateTime", corTreeString(allocP, NULL, v2Ms(allocP, deletedP->value.s))));
  corTreeChildAdd(itemP, emptyP);

  return outP;
}



// -----------------------------------------------------------------------------
//
// groupAdd - a notification's entity into the array of its service path (NGSI-LD: the one array, "")
//
static void groupAdd(CorAlloc* allocP, CorNode* groupsP, const char* servicePath, CorNode* entityP)
{
  CorNode* groupP = corTreeLookup(groupsP, servicePath);

  if (groupP == NULL)
  {
    groupP = corTreeArray(allocP, servicePath);
    corTreeChildAdd(groupsP, groupP);
  }

  corTreeChildAdd(groupP, entityP);
}



// -----------------------------------------------------------------------------
//
// pagePut - a page of the temporal answer made the notification's entities - one an attribute instance - into the
// journal: NGSI-LD's one entry 'T', NGSIv2's one entry 'W' a service path. An entity deleted: its deletion after its
// instances of the page. 0: done; 1: not now (the journal)
//
static int pagePut(CorAlloc* allocP, const Fill* fP, CorNode* pageP, PageFill* pfP)
{
  CorNode* groupsP = corTreeObject(allocP, NULL);     // service path -> array of entities

  for (CorNode* entityP = pageP->value.head; entityP != NULL; entityP = entityP->next)
  {
    CorNode* idP       = (entityP->type == CorObject) ? corTreeLookup(entityP, "id") : NULL;
    CorNode* typeP     = (idP != NULL) ? corTreeLookup(entityP, "type") : NULL;
    CorNode* v2TypeP   = ((typeP != NULL) && (typeP->type == CorArray)) ? typeP->value.head : typeP;
    int64_t  deletedAt = (idP != NULL) ? entityDeletedAt(entityP) : 0;

    if ((idP == NULL) || (idP->type != CorString) || (v2TypeP == NULL) || (v2TypeP->type != CorString) || (typeWanted(pfP, entityP) == false))
      continue;

    remember(allocP, pfP, entityP, false);      // the Scope instances of the page

    CorNode* stP      = entityState(allocP, pfP, idP->value.s);
    CorNode* lastP    = corTreeLookup(stP, "last");
    CorNode* emittedP = corTreeLookup(stP, "emitted");

    for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
    {
      if ((builtin(attrP->name) == true) || (attrWanted(pfP, attrP->name) == false))
        continue;

      FOR_INSTANCE(instP, attrP)
      {
        int64_t ts = (instP->type == CorObject) ? instanceTime(instP) : 0;

        if ((ts == 0) || ((pfP->v2 == true) && (corTreeLookup(instP, "datasetId") != NULL)))   // a dataset is not NGSIv2's
          continue;

        const char* key   = instanceKey(allocP, attrP->name, instP);
        CorNode*    doneP = corTreeLookup(emittedP, key);

        if ((doneP != NULL) && (ts <= doneP->value.i))
          continue;

        newestSet(allocP, stP, instP, deletedAt);

        CorNode* prevP    = corTreeLookup(lastP, key);
        bool     deletion = v2Tombstone(instP);
        CorNode* outAttrP;

        if (pfP->v2 == true)
          outAttrP = (deletion == true) ? v2Deleted(allocP, attrP->name, instP, prevP) : v2Attr(allocP, attrP->name, instP, false);
        else
          outAttrP = ldInstance(allocP, attrP->name, instP, prevP, deletion);

        if (prevP != NULL)
          corTreeChildRemove(lastP, prevP);

        if (deletion == false)
        {
          CorNode* copyP = corTreeClone(allocP, instP);
          copyP->name = (char*) key;
          corTreeChildAdd(lastP, copyP);
        }

        if (doneP == NULL)
          corTreeChildAdd(emittedP, corTreeInteger(allocP, key, ts));
        else
          doneP->value.i = ts;

        //
        // The notification's entity: id, type (NGSI-LD: its Scope then) and the attribute
        //
        CorNode* outP = corTreeObject(allocP, NULL);
        corTreeChildAdd(outP, corTreeString(allocP, "id", idP->value.s));

        if (pfP->v2 == true)
        {
          corTreeChildAdd(outP, corTreeString(allocP, "type", v2TypeP->value.s));
          corTreeChildAdd(outP, outAttrP);
          groupAdd(allocP, groupsP, v2ServicePath(stP, ts), outP);
        }
        else
        {
          CorNode* scopeP   = memberAt(stP, "scopes", ts);
          CorNode* expiresP = memberAt(stP, "expiries", ts);

          corTreeChildAdd(outP, corTreeClone(allocP, typeP));
          if (scopeP != NULL)
          {
            scopeP = corTreeClone(allocP, scopeP);
            scopeP->name = (char*) "scope";
            corTreeChildAdd(outP, scopeP);
          }
          if ((expiresP != NULL) && (expiresP->type == CorString))
            corTreeChildAdd(outP, corTreeString(allocP, "expiresAt", expiresP->value.s));
          corTreeChildAdd(outP, outAttrP);
          groupAdd(allocP, groupsP, "", outP);
        }

        ++pfP->emitted;
      }
    }

    //
    // The entity deleted (pageNewer left it in the page only the first time the fill saw it)
    //
    if (deletedAt != 0)
    {
      groupAdd(allocP, groupsP, (pfP->v2 == true) ? v2ServicePath(stP, deletedAt) : "",
               entityDeletion(allocP, pfP, entityP, stP, idP, (pfP->v2 == true) ? v2TypeP : typeP));
    }
  }

  for (CorNode* groupP = groupsP->value.head; groupP != NULL; groupP = groupP->next)
  {
    const char* servicePath = groupP->name;

    groupP->name = NULL;                           // rendered as the array alone
    char* body = corAlloc(allocP, corJsonFastRenderSize(groupP) + 1);
    int   len  = corJsonFastRender(groupP, body);

    if (journalPut((pfP->v2 == true) ? 'W' : 'T', fP, nowNs(), servicePath, body, len) != 0)
      return 1;
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// fillQuery - the pages of one query into the journal. 0: done; 1: again later; -1: the
// broker refused it
//
static int fillQuery(CorAlloc* allocP, const Fill* fP, const char* base, ChangeCache* seenP, long long* instancesP, PageFill* pfP)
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
      int deletions;
      int newer = pageNewer(fP->tenant, answer.body, seenP, &step, &deletions);

      if (newer == 0)
        break;

      //
      // Made the notification's entities - after the "before" query of a new page of entities. NGSI-LD counts the
      // instances new to the fill; NGSIv2 those it made (its selection has a fill of its own)
      //
      if (offsetN == 0)
      {
        pfP->stateP = corTreeObject(allocP, NULL);

        int rc = beforeQuery(allocP, fP, answer.body, pfP);
        if (rc != 0)
          return rc;
      }

      long long emittedBefore = pfP->emitted;
      if (pagePut(allocP, fP, answer.body, pfP) != 0)
        return 1;
      *instancesP += (pfP->v2 == true) ? pfP->emitted - emittedBefore : newer - deletions;

      offsetN     += step;
    }

    if (entities < PAGE_ENTITIES)
      return (concord.stopping == true) ? 1 : 0;
  }

  return 1;
}



// -----------------------------------------------------------------------------
//
// fillSelectionV2 - one NGSIv2 selection's part of a gap: each of its entity selectors, one query each
//
// What the fill has seen is the selection's own: an entity an NGSI-LD selection brought too is still made NGSIv2's.
//
static int fillSelectionV2(CorAlloc* allocP, const Fill* fP, CorNode* selP, int selectionIx, const char* timeAt, const char* endTimeAt,
                           long long* instancesP)
{
  CorNode* conditionP  = corTreeLookup(selP, "condition");
  CorNode* expressionP = ((conditionP != NULL) && (conditionP->type == CorObject)) ? corTreeLookup(conditionP, "expression") : NULL;

  if ((expressionP != NULL) && (expressionP->type == CorObject) && (expressionP->value.head != NULL))
  {
    COR_W("a gap of tenant '%s': NGSIv2 selection %d not filled - the temporal API has nothing for its condition's expression (q, mq, a geo-query)",
          fP->tenant, selectionIx);
    return 0;
  }

  PageFill v2;
  memset(&v2, 0, sizeof(v2));
  v2.v2          = true;
  v2.windowStart = timeAt;
  v2.attrsP      = ((conditionP != NULL) && (conditionP->type == CorObject)) ? corTreeLookup(conditionP, "attrs") : NULL;

  if ((v2.attrsP != NULL) && ((v2.attrsP->type != CorArray) || (v2.attrsP->value.head == NULL)))
    v2.attrsP = NULL;

  char* query = corAlloc(allocP, 256);
  snprintf(query, 256, "/temporal/entities?local=true&options=sysAttrs&timerel=between&timeproperty=modifiedAt");
  query = queryAdd(allocP, query, "timeAt",    timeAt);
  query = queryAdd(allocP, query, "endTimeAt", endTimeAt);

  CorNode*    entitiesP = corTreeLookup(selP, "entities");
  int         rc        = 0;
  ChangeCache seen;

  changeCacheInit(&seen);

  for (CorNode* selectorP = ((entitiesP != NULL) && (entitiesP->type == CorArray)) ? entitiesP->value.head : NULL; (selectorP != NULL) && (rc == 0); selectorP = selectorP->next)
  {
    const char* typePattern = memberText(allocP, selectorP, "typePattern");
    char*       sQuery      = query;

    sQuery = queryAdd(allocP, sQuery, "type",      memberText(allocP, selectorP, "type"));
    sQuery = queryAdd(allocP, sQuery, "id",        memberText(allocP, selectorP, "id"));
    sQuery = queryAdd(allocP, sQuery, "idPattern", memberText(allocP, selectorP, "idPattern"));

    v2.typeReOn = false;
    if ((typePattern != NULL) && (typePattern[0] != 0))
    {
      if (regcomp(&v2.typeRe, typePattern, REG_EXTENDED | REG_NOSUB) != 0)
      {
        COR_W("a gap of tenant '%s': NGSIv2 selection %d, typePattern '%s' is no regular expression - not filled", fP->tenant, selectionIx, typePattern);
        continue;
      }
      v2.typeReOn = true;
    }

    rc = fillQuery(allocP, fP, sQuery, &seen, instancesP, &v2);

    if (v2.typeReOn == true)
      regfree(&v2.typeRe);
  }

  changeCacheRelease(&seen);
  return rc;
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
  bool  v2V[64];
  int   selections = subsSelections(allocP, selectionV, v2V, 64);

  char timeAt[64];
  char endTimeAt[64];

  isoTimeRender(fP->from - (int64_t) concord.gapMarginMs * 1000000, timeAt,    sizeof(timeAt));
  isoTimeRender(fP->to   + (int64_t) concord.gapMarginMs * 1000000, endTimeAt, sizeof(endTimeAt));

  ChangeCache seen;
  long long   instances = 0;
  int         rc        = 0;
  PageFill    ld;

  changeCacheInit(&seen);
  memset(&ld, 0, sizeof(ld));
  ld.windowStart = timeAt;

  for (int sIx = 0; (sIx < selections) && (rc == 0); sIx++)
  {
    CorJson  json;
    CorNode* selP = corJsonParse(corJsonCreate(&json, allocP), selectionV[sIx]);

    if ((selP == NULL) || (selP->type != CorObject))
      continue;

    if (v2V[sIx] == true)
    {
      rc = fillSelectionV2(allocP, fP, selP, sIx, timeAt, endTimeAt, &instances);
      continue;
    }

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
      rc = fillQuery(allocP, fP, query, &seen, &instances, &ld);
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

      rc = fillQuery(allocP, fP, sQuery, &seen, &instances, &ld);
    }
  }

  changeCacheRelease(&seen);

  if (rc != 0)
    return rc;

  char count[32];
  int  countLen = snprintf(count, sizeof(count), "%lld", instances);

  if (journalPut('F', fP, fP->to, "", count, countLen) != 0)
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
