//
// FILE            flatten.c - a journal entry (a notification) to ConcordRecords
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
// A notification (TS 104-175 5.2.6.9.1) holds `data`, an array of entities in the normalized format (concord's
// subscriptions ask for it, with sysAttrs). Each attribute instance - an attribute, or one of its datasetId
// instances - becomes one record:
//
//   an entity with deletedAt            the entity was deleted: one record, attr NULL, op Deleted
//   an attribute whose value is         the attribute instance was deleted (clause 10, the notification of a
//   urn:ngsi-ld:null, or deletedAt      deletion): op Deleted
//   any other attribute                 op Updated - if its modifiedAt is not the newest one this reader has seen
//                                       (an older one is a change that arrived late, as from another broker
//                                       instance: written, and the newest stays the cache's)
//
// The value is taken from the member the attribute's type puts it in: value, object, languageMap, vocab, json,
// valueList, objectList - and coraine's TemporalProperty (dateTimeValue, dateValue, timeValue). Every other member
// that is not one of the attribute's own (type, datasetId, observedAt, createdAt, modifiedAt, deletedAt, unitCode,
// instanceId, the previous* of showChanges) is a sub-attribute, and they go to subAttrs as one JSON object. A name
// given twice in one object there keeps its first occurrence.
//
#include <stdint.h>                      // INT64_MIN
#include <stdlib.h>                      // calloc, realloc, free
#include <string.h>                      // strcmp, memcpy, memset

#include "corLog/corLog.h"               // COR_W, COR_T
#include "corAlloc/corAllocLib.h"        // corAlloc
#include "corJson/CorJson.h"             // CorJson
#include "corJson/corJsonCreate.h"       // corJsonCreate
#include "corJson/corJsonParse.h"        // corJsonParse
#include "corJson/corJsonRender.h"       // corJsonFastRender
#include "corJson/corJsonRenderSize.h"   // corJsonFastRenderSize
#include "corTree/CorNode.h"             // CorNode
#include "corTree/corTreeBuilder.h"      // corTreeObject, corTreeChildAdd, corTreeChildRemove
#include "corTree/corTreeDuplicateMembersRemove.h"  // corTreeDuplicateMembersRemove
#include "corTree/corTreeLookup.h"       // corTreeLookup

#include "ConcordSink.h"                  // ConcordRecord
#include "envelope.h"                    // Envelope, envelopeDecode
#include "isoTime.h"                     // isoTimeParse
#include "flatten.h"                     // Own interface



// -----------------------------------------------------------------------------
//
// fnv1a - FNV-1a, 64 bits, over a string and its terminating NUL (so "ab"+"c" and "a"+"bc" differ)
//
static uint64_t fnv1a(uint64_t h, const char* s)
{
  if (s != NULL)
  {
    for (const unsigned char* p = (const unsigned char*) s; *p != 0; ++p)
    {
      h ^= *p;
      h *= 0x100000001b3ULL;
    }
  }

  h ^= 0;
  h *= 0x100000001b3ULL;

  return h;
}



// -----------------------------------------------------------------------------
//
// fnv1aInt -
//
static uint64_t fnv1aInt(uint64_t h, int64_t v)
{
  for (int ix = 0; ix < 8; ix++)
  {
    h ^= (uint64_t) ((v >> (8 * ix)) & 0xFF);
    h *= 0x100000001b3ULL;
  }

  return h;
}



// -----------------------------------------------------------------------------
//
// changeCacheInit -
//
void changeCacheInit(ChangeCache* cacheP)
{
  cacheP->slots = 1024;
  cacheP->used  = 0;
  cacheP->keyV  = calloc(cacheP->slots, sizeof(uint64_t));
  cacheP->tsV   = calloc(cacheP->slots, sizeof(int64_t));

  cacheP->undoKeyV = NULL;
  cacheP->undoTsV  = NULL;
  cacheP->undos    = 0;
  cacheP->undoSize = 0;
}



// -----------------------------------------------------------------------------
//
// changeCacheRelease -
//
void changeCacheRelease(ChangeCache* cacheP)
{
  if (cacheP->keyV     != NULL) free(cacheP->keyV);
  if (cacheP->tsV      != NULL) free(cacheP->tsV);
  if (cacheP->undoKeyV != NULL) free(cacheP->undoKeyV);
  if (cacheP->undoTsV  != NULL) free(cacheP->undoTsV);

  cacheP->keyV     = NULL;
  cacheP->tsV      = NULL;
  cacheP->undoKeyV = NULL;
  cacheP->undoTsV  = NULL;
}



// -----------------------------------------------------------------------------
//
// changeCacheReset -
//
void changeCacheReset(ChangeCache* cacheP)
{
  memset(cacheP->keyV, 0, cacheP->slots * sizeof(uint64_t));
  cacheP->used  = 0;
  cacheP->undos = 0;      // nothing to roll back to: a rollback after this leaves the cache empty
}



// -----------------------------------------------------------------------------
//
// undoPush -
//
static void undoPush(ChangeCache* cacheP, uint64_t key, int64_t prevTs)
{
  if (cacheP->undos == cacheP->undoSize)
  {
    cacheP->undoSize = (cacheP->undoSize == 0) ? 1024 : cacheP->undoSize * 2;
    cacheP->undoKeyV = realloc(cacheP->undoKeyV, cacheP->undoSize * sizeof(uint64_t));
    cacheP->undoTsV  = realloc(cacheP->undoTsV,  cacheP->undoSize * sizeof(int64_t));
  }

  cacheP->undoKeyV[cacheP->undos] = key;
  cacheP->undoTsV[cacheP->undos]  = prevTs;
  ++cacheP->undos;
}



// -----------------------------------------------------------------------------
//
// changeCacheCommit -
//
void changeCacheCommit(ChangeCache* cacheP)
{
  cacheP->undos = 0;
}



// -----------------------------------------------------------------------------
//
// changeCacheSlot is below; the rollback needs it
//
static uint64_t changeCacheSlot(ChangeCache* cacheP, uint64_t key);



// -----------------------------------------------------------------------------
//
// changeCacheRollback - newest first, each key back to the time it had. A key that was not there gets INT64_MIN:
// it stays in its slot (an open-addressing table cannot just empty a slot), and any time is newer than that.
//
void changeCacheRollback(ChangeCache* cacheP)
{
  for (int ix = cacheP->undos - 1; ix >= 0; --ix)
  {
    uint64_t slot = changeCacheSlot(cacheP, cacheP->undoKeyV[ix]);

    if (cacheP->keyV[slot] == cacheP->undoKeyV[ix])
      cacheP->tsV[slot] = cacheP->undoTsV[ix];
  }

  cacheP->undos = 0;
}



// -----------------------------------------------------------------------------
//
// changeCacheSlot - the slot of `key`, or the empty slot it goes in
//
static uint64_t changeCacheSlot(ChangeCache* cacheP, uint64_t key)
{
  uint64_t mask = cacheP->slots - 1;
  uint64_t ix   = key & mask;

  while ((cacheP->keyV[ix] != 0) && (cacheP->keyV[ix] != key))
    ix = (ix + 1) & mask;

  return ix;
}



// -----------------------------------------------------------------------------
//
// changeCacheGrow - twice the slots, everything put back
//
static void changeCacheGrow(ChangeCache* cacheP)
{
  uint64_t* oldKeyV = cacheP->keyV;
  int64_t*  oldTsV  = cacheP->tsV;
  uint64_t  oldSlots = cacheP->slots;

  cacheP->slots *= 2;
  cacheP->keyV   = calloc(cacheP->slots, sizeof(uint64_t));
  cacheP->tsV    = calloc(cacheP->slots, sizeof(int64_t));

  for (uint64_t ix = 0; ix < oldSlots; ix++)
  {
    if (oldKeyV[ix] != 0)
    {
      uint64_t slot = changeCacheSlot(cacheP, oldKeyV[ix]);
      cacheP->keyV[slot] = oldKeyV[ix];
      cacheP->tsV[slot]  = oldTsV[ix];
    }
  }

  free(oldKeyV);
  free(oldTsV);
}



// -----------------------------------------------------------------------------
//
// changeCacheChanged - true unless `ts` is the newest one seen for `key`; the newest is remembered
//
// Notifications need not arrive in order: with several broker instances, a later change can overtake an earlier one.
// An older `ts` is a change that came late - written, while the cache keeps the newest. If that older change was
// written before, it comes again with the same key: a duplicate, never a loss.
//
bool changeCacheChanged(ChangeCache* cacheP, uint64_t key, int64_t ts)
{
  if (key == 0)
    key = 1;     // 0 marks an empty slot

  if ((cacheP->used + 1) * 10 > cacheP->slots * 7)
    changeCacheGrow(cacheP);

  uint64_t slot = changeCacheSlot(cacheP, key);

  if (cacheP->keyV[slot] == 0)
  {
    undoPush(cacheP, key, INT64_MIN);
    cacheP->keyV[slot] = key;
    cacheP->tsV[slot]  = ts;
    ++cacheP->used;
    return true;
  }

  if (ts > cacheP->tsV[slot])
  {
    undoPush(cacheP, key, cacheP->tsV[slot]);
    cacheP->tsV[slot] = ts;
    return true;
  }

  return (ts != cacheP->tsV[slot]);
}



// -----------------------------------------------------------------------------
//
// flattenInstanceKey -
//
uint64_t flattenInstanceKey(const char* tenant, const char* entityId, const char* attr, const char* datasetId)
{
  return fnv1a(fnv1a(fnv1a(fnv1a(0xcbf29ce484222325ULL, tenant), entityId), attr), datasetId);
}



// -----------------------------------------------------------------------------
//
// render - a node's JSON, in allocP
//
static char* render(CorAlloc* allocP, CorNode* nodeP)
{
  int   size = corJsonFastRenderSize(nodeP);
  char* buf  = corAlloc(allocP, size + 1);

  corJsonFastRender(nodeP, buf);
  return buf;
}



// -----------------------------------------------------------------------------
//
// stringMember - a member's string value, NULL if absent or not a string
//
static const char* stringMember(CorNode* containerP, const char* name)
{
  CorNode* nodeP = corTreeLookup(containerP, name);

  return ((nodeP != NULL) && (nodeP->type == CorString)) ? nodeP->value.s : NULL;
}



// -----------------------------------------------------------------------------
//
// isNullUri - urn:ngsi-ld:null, as a string, or as a languageMap {"@none": "urn:ngsi-ld:null"}
//
static bool isNullUri(CorNode* valueP)
{
  if (valueP == NULL)
    return false;

  if (valueP->type == CorString)
    return strcmp(valueP->value.s, "urn:ngsi-ld:null") == 0;

  if ((valueP->type == CorObject) && (valueP->value.head != NULL) && (valueP->value.head->next == NULL))
    return isNullUri(valueP->value.head);

  return false;
}



// -----------------------------------------------------------------------------
//
// The attribute's own members - neither the value nor a sub-attribute
//
static const char* ownMemberV[] =
{
  "type", "datasetId", "observedAt", "createdAt", "modifiedAt", "deletedAt", "expiresAt", "unitCode", "instanceId", "lang",
  "previousValue", "previousObject", "previousObjectList", "previousValueList", "previousLanguageMap", "previousVocab", "previousJson",
  "previousDateTimeValue", "previousDateValue", "previousTimeValue",
  NULL
};

static const char* valueMemberV[] =
{
  "value", "object", "languageMap", "vocab", "json", "valueList", "objectList", "dateTimeValue", "dateValue", "timeValue",
  NULL
};

static bool inList(const char* name, const char** listV)
{
  for (int ix = 0; listV[ix] != NULL; ix++)
  {
    if (strcmp(name, listV[ix]) == 0)
      return true;
  }

  return false;
}



// -----------------------------------------------------------------------------
//
// Flatten - the state of one entry's flattening
//
typedef struct Flatten
{
  ChangeCache*      cacheP;
  CorAlloc*         allocP;
  FlattenRecordCb   recordCb;
  void*             ctx;
  Envelope*         envP;          // in allocP: the records point at its tenant and source
  const char*       scope;         // NGSI-LD: the Scope of the entity being flattened; NULL: none
  int64_t           expiresAt;     // NGSI-LD: its expiresAt; 0: none
  int               records;
} Flatten;



// -----------------------------------------------------------------------------
//
// joinedStrings - a string as it is; an array of strings joined with commas (several types, a Scope of several);
// NULL: neither, or an empty array
//
static const char* joinedStrings(CorAlloc* allocP, CorNode* nodeP)
{
  if (nodeP == NULL)
    return NULL;

  if (nodeP->type == CorString)
    return nodeP->value.s;

  if (nodeP->type != CorArray)
    return NULL;

  int len = 0;
  for (CorNode* itemP = nodeP->value.head; itemP != NULL; itemP = itemP->next)
  {
    if (itemP->type == CorString)
      len += strlen(itemP->value.s) + 1;
  }

  if (len == 0)
    return NULL;

  char* joined = corAlloc(allocP, len + 1);
  int   pos    = 0;

  for (CorNode* itemP = nodeP->value.head; itemP != NULL; itemP = itemP->next)
  {
    if (itemP->type != CorString)
      continue;

    if (pos > 0)
      joined[pos++] = ',';

    int itemLen = strlen(itemP->value.s);
    memcpy(&joined[pos], itemP->value.s, itemLen);
    pos += itemLen;
  }
  joined[pos] = 0;

  return joined;
}



// -----------------------------------------------------------------------------
//
// recordInit - the members every record of an entity has
//
static void recordInit(Flatten* fP, ConcordRecord* recP, const char* entityId, const char* entityType)
{
  memset(recP, 0, sizeof(ConcordRecord));

  recP->source     = fP->envP->source;
  recP->tenant     = (fP->envP->tenant[0] != 0) ? fP->envP->tenant : NULL;
  recP->servicePath = (fP->envP->servicePath[0] != 0) ? fP->envP->servicePath : NULL;
  recP->scope      = fP->scope;
  recP->entityExpiresAt = fP->expiresAt;
  recP->entityId   = entityId;
  recP->entityType = entityType;
  recP->receivedAt = fP->envP->receivedAt;
}



// -----------------------------------------------------------------------------
//
// emit -
//
static int emit(Flatten* fP, ConcordRecord* recP)
{
  ++fP->records;
  return fP->recordCb(recP, fP->ctx);
}



// -----------------------------------------------------------------------------
//
// keyBase - where every record key of the entry starts: the source and the tenant. Two tenants, or two brokers,
// may hold the same entity with the same times (data copied with its system times): their records are different.
//
static uint64_t keyBase(Flatten* fP)
{
  return fnv1a(fnv1a(0xcbf29ce484222325ULL, fP->envP->source), fP->envP->tenant);
}



// -----------------------------------------------------------------------------
//
// valueSet - the record's value from the attribute's value member
//
static void valueSet(Flatten* fP, ConcordRecord* recP, CorNode* valueP)
{
  bool isObject = (strcmp(valueP->name, "object") == 0) || (strcmp(valueP->name, "objectList") == 0);   // targets

  switch (valueP->type)
  {
  case CorString:
    recP->valueKind = isObject ? ConcordValueObject : ConcordValueText;
    recP->valueText = valueP->value.s;
    break;

  case CorInt:
    recP->valueKind    = ConcordValueInteger;
    recP->valueInteger = valueP->value.i;
    break;

  case CorFloat:
    recP->valueKind   = ConcordValueNumber;
    recP->valueNumber = valueP->value.f;
    break;

  case CorBoolean:
    recP->valueKind = ConcordValueBool;
    recP->valueBool = valueP->value.b;
    break;

  case CorObject:
  case CorArray:
    recP->valueKind = isObject ? ConcordValueObject : ConcordValueJson;     // several targets: valueJson, valueText NULL
    recP->valueJson = render(fP->allocP, valueP);
    break;

  default:
    recP->valueKind = ConcordValueNone;
    break;
  }

  if ((recP->attrType != NULL) && (strcmp(recP->attrType, "GeoProperty") == 0) && (valueP->type == CorObject))
    recP->geometry = recP->valueJson;
}



// -----------------------------------------------------------------------------
//
// instanceFlatten - one attribute instance
//
static int instanceFlatten(Flatten* fP, const char* entityId, const char* entityType, const char* attrName, CorNode* instP)
{
  ConcordRecord rec;
  recordInit(fP, &rec, entityId, entityType);
  rec.attr = attrName;

  //
  // Not an object: a simplified (keyValues) attribute - its value is the node itself
  //
  if (instP->type != CorObject)
  {
    rec.attrType = "Property";
    rec.op       = ConcordOpUpdated;
    valueSet(fP, &rec, instP);
    rec.key      = fnv1aInt(fnv1a(fnv1a(fnv1a(keyBase(fP), entityId), attrName), NULL), rec.receivedAt);
    return emit(fP, &rec);
  }

  const char* attrType = stringMember(instP, "type");
  rec.attrType   = (attrType != NULL) ? attrType : "Property";
  rec.datasetId  = stringMember(instP, "datasetId");
  rec.unitCode   = stringMember(instP, "unitCode");
  rec.observedAt = isoTimeParse(stringMember(instP, "observedAt"));
  rec.createdAt  = isoTimeParse(stringMember(instP, "createdAt"));
  rec.modifiedAt = isoTimeParse(stringMember(instP, "modifiedAt"));
  rec.deletedAt  = isoTimeParse(stringMember(instP, "deletedAt"));
  rec.expiresAt  = isoTimeParse(stringMember(instP, "expiresAt"));

  CorNode* valueP = NULL;
  for (int ix = 0; (valueMemberV[ix] != NULL) && (valueP == NULL); ix++)
    valueP = corTreeLookup(instP, valueMemberV[ix]);

  uint64_t instKey = flattenInstanceKey(fP->envP->tenant, entityId, attrName, rec.datasetId);

  if ((rec.deletedAt != 0) || isNullUri(valueP))
  {
    rec.op  = ConcordOpDeleted;
    rec.key = fnv1aInt(fnv1a(fnv1a(fnv1a(keyBase(fP), entityId), attrName), rec.datasetId), (rec.deletedAt != 0) ? rec.deletedAt : rec.receivedAt);

    changeCacheChanged(fP->cacheP, instKey, (rec.deletedAt != 0) ? rec.deletedAt : rec.receivedAt);   // a value given after the deletion is new
    return emit(fP, &rec);
  }

  //
  // Unchanged since the last notification this reader saw? Only known when the broker gives modifiedAt
  //
  if ((rec.modifiedAt != 0) && (changeCacheChanged(fP->cacheP, instKey, rec.modifiedAt) == false))
    return 0;

  rec.op = ConcordOpUpdated;
  if (valueP != NULL)
    valueSet(fP, &rec, valueP);

  //
  // The sub-attributes: moved out of the instance into an object of their own, rendered. The instance is not
  // used after this.
  //
  CorNode* subAttrsP = NULL;
  CorNode* nodeP     = instP->value.head;

  while (nodeP != NULL)
  {
    CorNode* nextP = nodeP->next;

    if ((nodeP != valueP) && (inList(nodeP->name, ownMemberV) == false) && (inList(nodeP->name, valueMemberV) == false))
    {
      if (subAttrsP == NULL)
        subAttrsP = corTreeObject(fP->allocP, NULL);

      corTreeChildRemove(instP, nodeP);
      corTreeChildAdd(subAttrsP, nodeP);
    }

    nodeP = nextP;
  }

  //
  // A name twice in one sub-attribute (coraine before corNgsild#206 stored a second createdAt/modifiedAt pair, and its
  // history keeps them): the first one stays - the original time
  //
  if (subAttrsP != NULL)
  {
    corTreeDuplicateMembersRemove(subAttrsP);
    rec.subAttrs = render(fP->allocP, subAttrsP);
  }

  int64_t ts = (rec.modifiedAt != 0) ? rec.modifiedAt : (rec.observedAt != 0) ? rec.observedAt : rec.receivedAt;
  rec.key = fnv1aInt(fnv1a(fnv1a(fnv1a(keyBase(fP), entityId), attrName), rec.datasetId), ts);

  return emit(fP, &rec);
}



// -----------------------------------------------------------------------------
//
// entityFlatten -
//
static int entityFlatten(Flatten* fP, CorNode* entityP)
{
  if (entityP->type != CorObject)
    return 0;

  const char* entityId = stringMember(entityP, "id");
  if (entityId == NULL)
  {
    COR_W("a notified entity without id - skipped");
    return 0;
  }

  //
  // The type, the Scope and expiresAt: an entity's own members, on each of its records, as the id is
  //
  const char* entityType = joinedStrings(fP->allocP, corTreeLookup(entityP, "type"));

  fP->scope     = joinedStrings(fP->allocP, corTreeLookup(entityP, "scope"));
  fP->expiresAt = isoTimeParse(stringMember(entityP, "expiresAt"));

  //
  // The entity deleted
  //
  int64_t deletedAt = isoTimeParse(stringMember(entityP, "deletedAt"));
  if (deletedAt != 0)
  {
    ConcordRecord rec;

    recordInit(fP, &rec, entityId, entityType);
    rec.op         = ConcordOpDeleted;
    rec.deletedAt  = deletedAt;
    rec.createdAt  = isoTimeParse(stringMember(entityP, "createdAt"));
    rec.modifiedAt = isoTimeParse(stringMember(entityP, "modifiedAt"));
    rec.key        = fnv1aInt(fnv1a(fnv1a(keyBase(fP), entityId), NULL), deletedAt);

    return emit(fP, &rec);
  }

  //
  // The attributes - each member that is not one of the entity's own; an array is several instances (datasetId)
  //
  for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    const char* name = attrP->name;

    if ((strcmp(name, "id") == 0) || (strcmp(name, "type") == 0) || (strcmp(name, "@context") == 0) || (strcmp(name, "scope") == 0) ||
        (strcmp(name, "createdAt") == 0) || (strcmp(name, "modifiedAt") == 0) || (strcmp(name, "deletedAt") == 0) || (strcmp(name, "expiresAt") == 0))
      continue;

    if (attrP->type == CorArray)
    {
      for (CorNode* instP = attrP->value.head; instP != NULL; instP = instP->next)
      {
        if (instanceFlatten(fP, entityId, entityType, name, instP) != 0)
          return -1;
      }
    }
    else if (instanceFlatten(fP, entityId, entityType, name, attrP) != 0)
      return -1;
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// NGSIv2 - an entity is named by its service path, type and id (the same id in two types is two entities), so
// all three are in its keys. The times are the builtin metadata dateCreated and dateModified, and dateDeleted where
// the broker gives it (coraine); a deletion without one is timed at its arrival.
//
// An attribute deleted is notified with the metadata actionType "delete" (coraine); Orion does not name the
// attribute, and the history from Orion has no attribute deletions. An entity deleted comes with the builtin
// attribute alterationType "entityDelete", to the subscription concord makes for deletions.
//
static const char* builtinAttrV2V[] = { "alterationType", "dateCreated", "dateModified", "dateDeleted", "dateExpires", "servicePath", NULL };
static const char* builtinMdV2V[]   = { "dateCreated", "dateModified", "dateDeleted", "actionType", "previousValue", "unitCode", NULL };



// -----------------------------------------------------------------------------
//
// v2Value / v2String - an NGSIv2 attribute's or metadata's value: {"type": ..., "value": X} -> X; NULL if absent
//
static CorNode* v2Value(CorNode* containerP, const char* name)
{
  CorNode* nodeP = corTreeLookup(containerP, name);

  if ((nodeP == NULL) || (nodeP->type != CorObject))
    return NULL;

  return corTreeLookup(nodeP, "value");
}

static const char* v2String(CorNode* containerP, const char* name)
{
  CorNode* valueP = v2Value(containerP, name);

  return ((valueP != NULL) && (valueP->type == CorString)) ? valueP->value.s : NULL;
}



// -----------------------------------------------------------------------------
//
// attrFlattenV2 - one NGSIv2 attribute
//
static int attrFlattenV2(Flatten* fP, const char* entityId, const char* entityType, uint64_t entityKey, uint64_t cacheKey, const char* attrName, CorNode* attrP)
{
  ConcordRecord rec;
  recordInit(fP, &rec, entityId, entityType);
  rec.attr = attrName;

  if (attrP->type != CorObject)          // keyValues: the value itself
  {
    rec.op  = ConcordOpUpdated;
    valueSet(fP, &rec, attrP);
    rec.key = fnv1aInt(fnv1a(entityKey, attrName), rec.receivedAt);
    return emit(fP, &rec);
  }

  CorNode* mdP    = corTreeLookup(attrP, "metadata");
  CorNode* valueP = corTreeLookup(attrP, "value");

  rec.attrType   = stringMember(attrP, "type");
  rec.createdAt  = isoTimeParse(v2String(mdP, "dateCreated"));
  rec.modifiedAt = isoTimeParse(v2String(mdP, "dateModified"));
  rec.deletedAt  = isoTimeParse(v2String(mdP, "dateDeleted"));
  rec.unitCode   = v2String(mdP, "unitCode");

  const char* actionType = v2String(mdP, "actionType");
  uint64_t    instKey    = fnv1a(cacheKey, attrName);

  if ((rec.deletedAt != 0) || ((actionType != NULL) && (strcmp(actionType, "delete") == 0)))
  {
    int64_t at = (rec.deletedAt != 0) ? rec.deletedAt : rec.receivedAt;

    rec.op        = ConcordOpDeleted;
    rec.deletedAt = at;
    rec.key       = fnv1aInt(fnv1a(entityKey, attrName), at);

    changeCacheChanged(fP->cacheP, instKey, at);    // a value given after the deletion is new
    return emit(fP, &rec);
  }

  if ((rec.modifiedAt != 0) && (changeCacheChanged(fP->cacheP, instKey, rec.modifiedAt) == false))
    return 0;

  rec.op = ConcordOpUpdated;
  if (valueP != NULL)
    valueSet(fP, &rec, valueP);

  //
  // A Relationship's target(s) are an object, as NGSI-LD's are; geo:json is the geometry
  //
  if ((rec.attrType != NULL) && (strcmp(rec.attrType, "Relationship") == 0) && ((rec.valueKind == ConcordValueText) || (rec.valueKind == ConcordValueJson)))
    rec.valueKind = ConcordValueObject;
  else if ((rec.attrType != NULL) && (strcmp(rec.attrType, "geo:json") == 0) && (rec.valueKind == ConcordValueJson))
    rec.geometry = rec.valueJson;

  //
  // The metadata that are not builtin: the record's sub-attributes
  //
  if ((mdP != NULL) && (mdP->type == CorObject))
  {
    CorNode* subAttrsP = NULL;
    CorNode* nodeP     = mdP->value.head;

    while (nodeP != NULL)
    {
      CorNode* nextP = nodeP->next;

      if (inList(nodeP->name, builtinMdV2V) == false)
      {
        if (subAttrsP == NULL)
          subAttrsP = corTreeObject(fP->allocP, NULL);

        corTreeChildRemove(mdP, nodeP);
        corTreeChildAdd(subAttrsP, nodeP);
      }

      nodeP = nextP;
    }

    if (subAttrsP != NULL)
    {
      corTreeDuplicateMembersRemove(subAttrsP);   // a name twice: the first stays, as for NGSI-LD
      rec.subAttrs = render(fP->allocP, subAttrsP);
    }
  }

  rec.key = fnv1aInt(fnv1a(entityKey, attrName), (rec.modifiedAt != 0) ? rec.modifiedAt : rec.receivedAt);
  return emit(fP, &rec);
}



// -----------------------------------------------------------------------------
//
// entityFlattenV2 -
//
static int entityFlattenV2(Flatten* fP, CorNode* entityP)
{
  if (entityP->type != CorObject)
    return 0;

  const char* entityId   = stringMember(entityP, "id");
  const char* entityType = stringMember(entityP, "type");

  if (entityId == NULL)
  {
    COR_W("a notified entity without id - skipped");
    return 0;
  }

  uint64_t entityKey = fnv1a(fnv1a(fnv1a(keyBase(fP), fP->envP->servicePath), entityType), entityId);
  uint64_t cacheKey  = fnv1a(fnv1a(fnv1a(fnv1a(0xcbf29ce484222325ULL, fP->envP->tenant), fP->envP->servicePath), entityType), entityId);

  const char* alterationType = v2String(entityP, "alterationType");
  if ((alterationType != NULL) && (strcmp(alterationType, "entityDelete") == 0))
  {
    ConcordRecord rec;
    int64_t      deletedAt = isoTimeParse(v2String(entityP, "dateDeleted"));

    recordInit(fP, &rec, entityId, entityType);
    rec.op         = ConcordOpDeleted;
    rec.deletedAt  = (deletedAt != 0) ? deletedAt : rec.receivedAt;
    rec.createdAt  = isoTimeParse(v2String(entityP, "dateCreated"));
    rec.modifiedAt = isoTimeParse(v2String(entityP, "dateModified"));
    rec.key        = fnv1aInt(fnv1a(entityKey, NULL), rec.deletedAt);

    return emit(fP, &rec);
  }

  for (CorNode* attrP = entityP->value.head; attrP != NULL; attrP = attrP->next)
  {
    if ((strcmp(attrP->name, "id") == 0) || (strcmp(attrP->name, "type") == 0) || (inList(attrP->name, builtinAttrV2V) == true))
      continue;

    if (attrFlattenV2(fP, entityId, entityType, entityKey, cacheKey, attrP->name, attrP) != 0)
      return -1;
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// flattenEntry -
//
int flattenEntry(const char* data, int dataLen, ChangeCache* cacheP, CorAlloc* allocP, FlattenRecordCb recordCb, void* ctx)
{
  Flatten f;

  f.cacheP   = cacheP;
  f.allocP   = allocP;
  f.recordCb = recordCb;
  f.ctx      = ctx;
  f.scope    = NULL;
  f.expiresAt = 0;
  f.records  = 0;

  //
  // The envelope in allocP: the records point at its tenant and source
  //
  Envelope* envP = (Envelope*) corAlloc(allocP, sizeof(Envelope));
  if (envelopeDecode(data, dataLen, envP) != 0)
  {
    COR_W("a journal entry that is no envelope this build knows - skipped");
    return -1;
  }
  f.envP = envP;

  if (envP->kind == 'G')
  {
    ConcordRecord rec;

    recordInit(&f, &rec, NULL, NULL);
    rec.source  = envP->source;
    rec.tenant  = (envP->tenant[0] != 0) ? envP->tenant : NULL;
    rec.op      = ConcordOpGap;
    rec.gapFrom = envP->gapFrom;
    rec.key     = fnv1aInt(fnv1aInt(fnv1a(fnv1a(0xcbf29ce484222325ULL, envP->source), envP->tenant), envP->gapFrom), envP->receivedAt);

    changeCacheReset(cacheP);        // after a hole, nothing is known to be unchanged
    return (recordCb(&rec, ctx) == 0) ? 1 : -1;
  }

  //
  // The gap filled: the same source, tenant, gapFrom and receivedAt as the gap's record, and the attribute instances
  // the broker gave. The fill's records came before it.
  //
  if (envP->kind == 'F')
  {
    ConcordRecord rec;

    recordInit(&f, &rec, NULL, NULL);
    rec.op           = ConcordOpGapFilled;
    rec.gapFrom      = envP->gapFrom;
    rec.valueKind    = ConcordValueInteger;
    rec.valueInteger = 0;
    for (int ix = 0; (ix < envP->bodyLen) && (envP->body[ix] >= '0') && (envP->body[ix] <= '9'); ix++)
      rec.valueInteger = rec.valueInteger * 10 + (envP->body[ix] - '0');
    rec.key          = fnv1a(fnv1aInt(fnv1aInt(fnv1a(fnv1a(0xcbf29ce484222325ULL, envP->source), envP->tenant), envP->gapFrom), envP->receivedAt), "filled");

    return (recordCb(&rec, ctx) == 0) ? 1 : -1;
  }

  //
  // The body is parsed in place: a copy of it, in allocP, so the journal reader's buffer stays as it is
  //
  char* body = corAlloc(allocP, envP->bodyLen + 1);
  memcpy(body, envP->body, envP->bodyLen);
  body[envP->bodyLen] = 0;

  CorJson  json;
  CorJson* jsonP = corJsonCreate(&json, allocP);
  CorNode* rootP = corJsonParse(jsonP, body);

  //
  // A page of a gap's fill ('T' NGSI-LD, 'W' NGSIv2) is the broker's answer to a temporal query made the notification's
  // entities (filler.c): an array of them. Its instances are older than what the notifications after the gap brought -
  // written as changes that came late - and an instance a notification already brought is its newest, and makes no
  // record again.
  //
  CorNode* dataP = NULL;

  if ((envP->kind == 'T') || (envP->kind == 'W'))
  {
    if ((rootP == NULL) || (rootP->type != CorArray))
    {
      COR_W("a page of a gap's fill that is not a JSON array - skipped");
      return -1;
    }

    dataP = rootP;
  }
  else
  {
    if ((rootP == NULL) || (rootP->type != CorObject))
    {
      COR_W("a notification that is not a JSON object - skipped");
      return -1;
    }

    dataP = corTreeLookup(rootP, "data");
    if ((dataP == NULL) || (dataP->type != CorArray))
    {
      COR_W("a notification without a data array - skipped");
      return -1;
    }
  }

  for (CorNode* entityP = dataP->value.head; entityP != NULL; entityP = entityP->next)
  {
    int rc = ((envP->kind == 'V') || (envP->kind == 'W')) ? entityFlattenV2(&f, entityP) : entityFlatten(&f, entityP);
    if (rc != 0)
      return -1;
  }

  return f.records;
}
