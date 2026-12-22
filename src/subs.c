//
// FILE            subs.c - the subscription manager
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
// What is kept is a list of SELECTIONS, each one subscription per tenant:
//
//   --entityTypes "*"          (default) everything: entities [{"type": "*"}] - TS 104-175's EntitySelector allows
//                              "*" for all entities, with local scope implied
//   --entityTypes A,B          those types: entities [{"type": "A"}, {"type": "B"}]
//   --selectionFile f.json     an array of objects, each the selecting part of a subscription (entities,
//                              watchedAttributes, q, geoQ, scopeQ, ...) - one subscription each
//
// concord adds what makes the history right: notificationTrigger entityCreated, entityUpdated (= attributeCreated,
// attributeUpdated, attributeDeleted) and entityDeleted; notification.format normalized, sysAttrs true (the
// modifiedAt that tells a changed attribute from an unchanged one); endpoint.cooldown --cooldown (after a failed
// notification the broker sends none for that long - TS 104-175 5.2.6.6.1 - set, as a broker's own default
// may be long); no throttling, no timeInterval; expiresAt, renewed.
//
// Subscription ids are concord's own - urn:ngsi-ld:Subscription:concord:<source>:<n> - so a restart finds its
// subscriptions again: POST, and on 409 (it exists) PATCH it to what this run wants.
//
// A broker that refuses type "*" (400) gets the types it has (GET /types) instead, and the list is followed:
// a new type is added at the next check. Changes to a type before it is in the list are not notified.
//
// Every --checkInterval seconds each subscription is read back. Gone (404: deleted, or a broker that lost it in a
// restart): created again, and a gap opens from the last check that found them all - the changes since then may not
// have been notified. It closes, as below, with the next notification. A broker that does not answer says nothing
// about its subscriptions: no gap, and the last good check stays where it was. Near its expiresAt: renewed. Its
// status failed: logged.
//
// The file "alive" in the journal directory holds the time of the last check. At start, an earlier one means
// concord was not taking notifications since then: a gap opens for each tenant. It closes when the first notification
// of the tenant comes through - not at the start: a broker that saw a notification fail may drop the next ones for
// the endpoint's cooldown - and the gap record goes into the journal just before that notification.
// While a gap is open, "alive" keeps its start, so a second restart does not shorten it.
//
#include <stdio.h>                       // snprintf, fopen
#include <stdlib.h>                      // malloc, free
#include <string.h>                      // strcmp, strdup, strtok_r
#include <strings.h>                     // strcasecmp
#include <unistd.h>                      // usleep, gethostname
#include <pthread.h>                     // pthread_t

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
#include "corTree/corTreeBuilder.h"      // corTreeObject, corTreeString, corTreeChildAdd
#include "corTree/corTreeClone.h"        // corTreeClone
#include "corTree/corTreeLookup.h"       // corTreeLookup
#include "corRest/CorRestVerb.h"         // CorRestVerb
#include "corRest/CorRestKeyValue.h"     // CorRestKeyValue
#include "corRest/corRestClient.h"       // corRestClientMulti*

#include "concord.h"                      // concord
#include "isoTime.h"                     // isoTimeRender, isoTimeParse
#include "receiver.h"                    // receiverGap, nowNs
#include "subs.h"                        // Own interface



#define SELECTIONS_MAX  64
#define TENANTS_MAX     64



typedef struct Selection
{
  char*     json;                 // the selecting members, as a JSON object (malloc'd)
  bool      allTypes;             // the default: entities [{"type": "*"}]
  bool      typeFallback;         // the broker refused "*": the entities are the broker's types
  char*     typesSeen;            // the rendered types list the subscription was last given (typeFallback)
  bool      v2;                   // an NGSIv2 subscription: json is its subject (entities, condition)
} Selection;



static Selection   selectionV[SELECTIONS_MAX];
static int         selections = 0;
static char*       tenantV[TENANTS_MAX];
static int         tenants    = 0;
static int64_t     lastGoodV[TENANTS_MAX];      // per tenant: the last check that found every subscription in place
static int64_t     gapOpenV[TENANTS_MAX];       // per tenant: the start of the open gap; 0: none
static pthread_mutex_t gapMutex = PTHREAD_MUTEX_INITIALIZER;
static char        notifyUri[1024];
static char        notifyUriV2[1100];
static char*       v2IdV[TENANTS_MAX][SELECTIONS_MAX][2];   // NGSIv2: the broker's ids of each selection's two subscriptions
static char        lastFailureV[TENANTS_MAX][SELECTIONS_MAX][2][48];   // each subscription's lastFailure at the last check
static int64_t     startedAt;
static pthread_t   checkTid;
static bool        checkStarted = false;



// -----------------------------------------------------------------------------
//
// BrokerAnswer -
//
typedef struct BrokerAnswer
{
  int       status;               // 0: no answer
  CorNode*  body;                 // parsed, in allocP; NULL if none or not JSON
  char*     text;
  char*     location;             // the Location header, in allocP; NULL if none
} BrokerAnswer;



// -----------------------------------------------------------------------------
//
// brokerRequest - one request to the broker's NGSI-LD API
//
static bool brokerRequest(CorAlloc* allocP, bool v2, CorRestVerb verb, const char* path, const char* tenant, const char* body, BrokerAnswer* answerP)
{
  CorRestKeyValue headers[5];
  int             headerCount = 0;
  char*           link        = NULL;

  answerP->status = 0;
  answerP->body   = NULL;
  answerP->text     = NULL;
  answerP->location = NULL;

  int   urlLen = strlen(concord.brokerUrl) + strlen(path) + 32;
  char* url    = corAlloc(allocP, urlLen);
  snprintf(url, urlLen, "%s%s%s", concord.brokerUrl, (v2 == true) ? "/v2" : "/ngsi-ld/v1", path);

  headers[headerCount].key   = (char*) "Accept";
  headers[headerCount].value = (char*) "application/json";
  ++headerCount;

  if (body != NULL)
  {
    headers[headerCount].key   = (char*) "Content-Type";
    headers[headerCount].value = (char*) "application/json";
    ++headerCount;
  }

  if ((tenant != NULL) && (tenant[0] != 0))
  {
    headers[headerCount].key   = (char*) ((v2 == true) ? "Fiware-Service" : "NGSILD-Tenant");
    headers[headerCount].value = (char*) tenant;
    ++headerCount;
  }

  //
  // NGSIv2: the subscriptions are made for every service path ("/#"), and found again with it (a list is narrowed to
  // the subscriptions of exactly the service path asked for). Not on a PATCH, which refuses the wildcard (Orion), nor
  // on a request by id, where the id alone names the subscription.
  //
  if ((v2 == true) && ((verb == CorVerbPost) || (strncmp(path, "/subscriptions?", sizeof("/subscriptions?") - 1) == 0)))
  {
    headers[headerCount].key   = (char*) "Fiware-ServicePath";
    headers[headerCount].value = (char*) "/#";
    ++headerCount;
  }

  //
  // The types and attributes of the selections are short names under --jsonldContext: the broker expands them with it
  //
  if ((v2 == false) && (concord.jsonldContext != NULL) && (concord.jsonldContext[0] != 0))
  {
    int linkLen = strlen(concord.jsonldContext) + 100;
    link        = corAlloc(allocP, linkLen);
    snprintf(link, linkLen, "<%s>; rel=\"http://www.w3.org/ns/json-ld#context\"; type=\"application/ld+json\"", concord.jsonldContext);

    headers[headerCount].key   = (char*) "Link";
    headers[headerCount].value = link;
    ++headerCount;
  }

  CorRestClientMulti* multiP = corRestClientMultiCreate(1);
  if (multiP == NULL)
    return false;

  corRestClientMultiMaxResponse(multiP, 16 * 1024 * 1024);

  if (corRestClientMultiAdd(multiP, verb, url, headers, headerCount, body, (body != NULL) ? strlen(body) : 0, NULL, NULL) < 0)
  {
    COR_E("the broker URL %s could not be used", url);
    corRestClientMultiDestroy(multiP);
    return false;
  }

  corRestClientMultiPerform(multiP, 10000);

  CorRestClientResponse* rP = corRestClientMultiResponse(multiP, 0);
  if ((rP == NULL) || (rP->error != CORR_OK) || (rP->statusCode == 0))
  {
    COR_W("the broker (%s) did not answer: %s", url, ((rP != NULL) && (rP->errorDetail[0] != 0)) ? rP->errorDetail : "no answer");
    corRestClientMultiDestroy(multiP);
    return false;
  }

  answerP->status = rP->statusCode;

  for (int ix = 0; ix < rP->headerCount; ix++)
  {
    if ((rP->headerV[ix].key != NULL) && (strcasecmp(rP->headerV[ix].key, "Location") == 0) && (rP->headerV[ix].value != NULL))
    {
      int len = strlen(rP->headerV[ix].value);
      answerP->location = corAlloc(allocP, len + 1);
      memcpy(answerP->location, rP->headerV[ix].value, len + 1);
    }
  }

  if ((rP->body != NULL) && (rP->bodyLen > 0))
  {
    answerP->text = corAlloc(allocP, rP->bodyLen + 1);
    memcpy(answerP->text, rP->body, rP->bodyLen);
    answerP->text[rP->bodyLen] = 0;

    char*   copy = corAlloc(allocP, rP->bodyLen + 1);       // parsed in place: the text stays readable
    CorJson json;

    memcpy(copy, answerP->text, rP->bodyLen + 1);
    corJsonCreate(&json, allocP);
    answerP->body = corJsonParse(&json, copy);
  }

  corRestClientMultiDestroy(multiP);
  return true;
}



// -----------------------------------------------------------------------------
//
// render -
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
// parse - JSON text into a tree in allocP (the text is copied: the parse works in place)
//
static CorNode* parse(CorAlloc* allocP, const char* text)
{
  int   len  = strlen(text);
  char* copy = corAlloc(allocP, len + 1);
  CorJson json;

  memcpy(copy, text, len + 1);
  corJsonCreate(&json, allocP);

  return corJsonParse(&json, copy);
}



// -----------------------------------------------------------------------------
//
// subscriptionId -
//
static void subscriptionId(int selectionIx, char* buf, int bufLen)
{
  snprintf(buf, bufLen, "urn:ngsi-ld:Subscription:concord:%s:%d", concord.source, selectionIx);
}



// -----------------------------------------------------------------------------
//
// subscriptionBody - the whole subscription: the selection's members and concord's own
//
static char* subscriptionBody(CorAlloc* allocP, int selectionIx, bool withId)
{
  Selection* selP   = &selectionV[selectionIx];
  CorNode*   subP   = corTreeObject(allocP, NULL);
  CorNode*   selTree = parse(allocP, selP->json);
  char       id[512];
  char       expiresAt[64];

  subscriptionId(selectionIx, id, sizeof(id));

  if (withId)
  {
    corTreeChildAdd(subP, corTreeString(allocP, "id", id));
    corTreeChildAdd(subP, corTreeString(allocP, "type", "Subscription"));
  }

  for (CorNode* nodeP = selTree->value.head; nodeP != NULL; )
  {
    CorNode* nextP = nodeP->next;
    corTreeChildAdd(subP, nodeP);
    nodeP = nextP;
  }

  CorNode* triggersP = corTreeArray(allocP, "notificationTrigger");
  corTreeChildAdd(triggersP, corTreeString(allocP, NULL, "entityCreated"));
  corTreeChildAdd(triggersP, corTreeString(allocP, NULL, "entityUpdated"));
  corTreeChildAdd(triggersP, corTreeString(allocP, NULL, "entityDeleted"));
  corTreeChildAdd(subP, triggersP);

  CorNode* notificationP = corTreeObject(allocP, "notification");
  CorNode* endpointP     = corTreeObject(allocP, "endpoint");

  corTreeChildAdd(notificationP, corTreeString(allocP, "format", "normalized"));
  corTreeChildAdd(notificationP, corTreeBoolean(allocP, "sysAttrs", true));
  corTreeChildAdd(endpointP, corTreeString(allocP, "uri", notifyUri));
  corTreeChildAdd(endpointP, corTreeString(allocP, "accept", "application/json"));
  corTreeChildAdd(endpointP, corTreeInteger(allocP, "cooldown", concord.cooldownMs));
  corTreeChildAdd(notificationP, endpointP);
  corTreeChildAdd(subP, notificationP);

  isoTimeRender(nowNs() + (int64_t) concord.subscriptionTtl * 1000000000LL, expiresAt, sizeof(expiresAt));
  corTreeChildAdd(subP, corTreeString(allocP, "expiresAt", expiresAt));

  if ((concord.jsonldContext != NULL) && (concord.jsonldContext[0] != 0))
    corTreeChildAdd(subP, corTreeString(allocP, "jsonldContext", concord.jsonldContext));

  return render(allocP, subP);
}



// -----------------------------------------------------------------------------
//
// typesFallback - the broker's entity types as the selection's entities; true if the list changed
//
static bool typesFallback(CorAlloc* allocP, int selectionIx, const char* tenant)
{
  Selection*   selP = &selectionV[selectionIx];
  BrokerAnswer answer;

  if ((brokerRequest(allocP, false, CorVerbGet, "/types", tenant, NULL, &answer) == false) || (answer.status != 200) || (answer.body == NULL))
  {
    COR_W("the broker's entity types could not be read (%d)", answer.status);
    return false;
  }

  CorNode* typeListP = corTreeLookup(answer.body, "typeList");
  CorNode* entitiesP = corTreeArray(allocP, "entities");
  CorNode* selTree   = corTreeObject(allocP, NULL);

  if ((typeListP != NULL) && (typeListP->type == CorArray))
  {
    for (CorNode* tP = typeListP->value.head; tP != NULL; tP = tP->next)
    {
      if (tP->type != CorString)
        continue;

      CorNode* selectorP = corTreeObject(allocP, NULL);
      corTreeChildAdd(selectorP, corTreeString(allocP, "type", tP->value.s));
      corTreeChildAdd(entitiesP, selectorP);
    }
  }

  if (entitiesP->value.head == NULL)
  {
    //
    // No types yet - and a subscription needs entities or watchedAttributes. A type that cannot exist keeps the
    // subscription in place until the first type appears.
    //
    CorNode* selectorP = corTreeObject(allocP, NULL);
    corTreeChildAdd(selectorP, corTreeString(allocP, "type", "urn:concord:no-type-yet"));
    corTreeChildAdd(entitiesP, selectorP);
  }

  corTreeChildAdd(selTree, entitiesP);

  char* json = render(allocP, selTree);
  if ((selP->typesSeen != NULL) && (strcmp(selP->typesSeen, json) == 0))
    return false;

  if (selP->typesSeen != NULL) free(selP->typesSeen);
  if (selP->json      != NULL) free(selP->json);
  selP->typesSeen = strdup(json);
  selP->json      = strdup(json);

  return true;
}



// -----------------------------------------------------------------------------
//
// subscriptionEnsureLd - create the subscription, or bring the existing one up to what this run wants
//
// 1: done; 0: the broker refused it (the selection, the URL: a configuration to correct); -1: the broker did not answer
//
static int subscriptionEnsureLd(CorAlloc* allocP, int selectionIx, const char* tenant)
{
  Selection*   selP = &selectionV[selectionIx];
  BrokerAnswer answer;
  char         id[512];

  subscriptionId(selectionIx, id, sizeof(id));

  for (int attempt = 0; attempt < 2; attempt++)
  {
    char* body = subscriptionBody(allocP, selectionIx, true);

    if (brokerRequest(allocP, false, CorVerbPost, "/subscriptions", tenant, body, &answer) == false)
      return -1;

    if (answer.status == 201)
    {
      COR_I("subscription %s created (tenant '%s')", id, tenant);
      return 1;
    }

    if (answer.status == 409)
    {
      char path[600];
      snprintf(path, sizeof(path), "/subscriptions/%s", id);

      body = subscriptionBody(allocP, selectionIx, false);
      if (brokerRequest(allocP, false, CorVerbPatch, path, tenant, body, &answer) == false)
        return -1;

      if ((answer.status == 204) || (answer.status == 200))
      {
        COR_I("subscription %s brought up to date (tenant '%s')", id, tenant);
        return 1;
      }

      COR_E("subscription %s could not be updated: %d %s", id, answer.status, (answer.text != NULL) ? answer.text : "");
      return 0;
    }

    //
    // 400 for the "*" selection: the broker does not take type "*" - its types instead
    //
    if ((answer.status == 400) && (selP->allTypes == true) && (selP->typeFallback == false))
    {
      COR_W("the broker refused entities [{\"type\": \"*\"}] (%s) - subscribing to its entity types instead",
            (answer.text != NULL) ? answer.text : "400");
      selP->typeFallback = true;
      typesFallback(allocP, selectionIx, tenant);
      continue;
    }

    COR_E("subscription %s could not be created: %d %s", id, answer.status, (answer.text != NULL) ? answer.text : "");
    return 0;
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// subscriptionCheckLd - read it back: gone, expiring, failing? 1: there, 0: gone, -1: the broker did not answer
//
// -----------------------------------------------------------------------------
//
// failureCheck - a notification the broker could not deliver is a gap: it is not sent again
//
// The broker says so in the subscription's notification.lastFailure (NGSI-LD and NGSIv2 alike). A value that differs
// from the last check's - or, at the first check, one from after concord started - is a failure since the last check:
// the gap opens at that check. Failures before the start are covered by the start's own gap.
//
static void failureCheck(CorNode* notificationP, int tenantIx, int selectionIx, int role, const char* id)
{
  CorNode* lastP = (notificationP != NULL) ? corTreeLookup(notificationP, "lastFailure") : NULL;

  if ((lastP == NULL) || (lastP->type != CorString))
    return;

  char* knownP = lastFailureV[tenantIx][selectionIx][role];
  bool  isNew  = (knownP[0] == 0) ? (isoTimeParse(lastP->value.s) >= startedAt) : (strcmp(knownP, lastP->value.s) != 0);

  snprintf(knownP, sizeof(lastFailureV[0][0][0]), "%s", lastP->value.s);

  if (isNew == false)
    return;

  COR_W("subscription %s (tenant '%s'): a notification failed (lastFailure %s) - not sent again: a gap from the last check",
        id, tenantV[tenantIx], lastP->value.s);

  pthread_mutex_lock(&gapMutex);
  if ((gapOpenV[tenantIx] == 0) || (lastGoodV[tenantIx] < gapOpenV[tenantIx]))
    gapOpenV[tenantIx] = lastGoodV[tenantIx];
  pthread_mutex_unlock(&gapMutex);
}



static int subscriptionCheckLd(CorAlloc* allocP, int selectionIx, int tenantIx)
{
  Selection*   selP   = &selectionV[selectionIx];
  const char*  tenant = tenantV[tenantIx];
  BrokerAnswer answer;
  char         id[512];
  char         path[600];

  subscriptionId(selectionIx, id, sizeof(id));
  snprintf(path, sizeof(path), "/subscriptions/%s", id);

  if (brokerRequest(allocP, false, CorVerbGet, path, tenant, NULL, &answer) == false)
    return -1;

  if (answer.status == 404)
  {
    COR_W("subscription %s (tenant '%s') is not on the broker - created; the changes since the last check may be missing", id, tenant);
    return 0;
  }

  if ((answer.status != 200) || (answer.body == NULL))
  {
    COR_W("subscription %s (tenant '%s') could not be read: %d", id, tenant, answer.status);
    return 1;      // the broker is there and the subscription may well be: not a reason to create it again
  }

  //
  // The broker's types followed
  //
  if ((selP->typeFallback == true) && (typesFallback(allocP, selectionIx, tenant) == true))
  {
    COR_I("the broker's entity types changed - subscription %s follows", id);
    subscriptionEnsureLd(allocP, selectionIx, tenant);
    return 1;
  }

  CorNode* notificationP = corTreeLookup(answer.body, "notification");
  if (notificationP != NULL)
  {
    CorNode* statusP = corTreeLookup(notificationP, "status");
    if ((statusP != NULL) && (statusP->type == CorString) && (strcmp(statusP->value.s, "failed") == 0))
    {
      CorNode* timesP = corTreeLookup(notificationP, "timesFailed");
      COR_W("subscription %s (tenant '%s'): the broker's last notification failed (timesFailed %lld)",
            id, tenant, ((timesP != NULL) && (timesP->type == CorInt)) ? timesP->value.i : 0LL);
    }
  }
  failureCheck(notificationP, tenantIx, selectionIx, 0, id);

  //
  // Renewed when less than three checks are left before it expires
  //
  CorNode* expiresP = corTreeLookup(answer.body, "expiresAt");
  int64_t  expires  = ((expiresP != NULL) && (expiresP->type == CorString)) ? isoTimeParse(expiresP->value.s) : 0;

  if ((expires != 0) && (expires - nowNs() < (int64_t) concord.checkInterval * 3 * 1000000000LL))
  {
    char expiresAt[64];
    char body[128];

    isoTimeRender(nowNs() + (int64_t) concord.subscriptionTtl * 1000000000LL, expiresAt, sizeof(expiresAt));
    snprintf(body, sizeof(body), "{\"expiresAt\":\"%s\"}", expiresAt);

    if ((brokerRequest(allocP, false, CorVerbPatch, path, tenant, body, &answer) == false) || ((answer.status != 204) && (answer.status != 200)))
      COR_W("subscription %s could not be renewed (%d)", id, answer.status);
    else
      COR_T(30, "subscription %s renewed to %s", id, expiresAt);
  }

  return 1;
}



// -----------------------------------------------------------------------------
//
// NGSIv2 - two subscriptions per selection: the changes (entityCreate, entityChange: every attribute, with the
// builtin metadata that time them and actionType "delete" for an attribute deleted), and the deletions (entityDelete,
// with the builtin attribute alterationType: a broker notifies an entity deleted only to a subscription that names
// it). The broker gives the ids; concord finds its subscriptions again by their description,
// concord:<source>:<n>:changes and concord:<source>:<n>:deletions.
//
static const char* v2RoleV[2] = { "changes", "deletions" };

static void v2Description(int selectionIx, int role, char* buf, int bufLen)
{
  snprintf(buf, bufLen, "concord:%s:%d:%s", concord.source, selectionIx, v2RoleV[role]);
}



// -----------------------------------------------------------------------------
//
// v2Body - the whole NGSIv2 subscription
//
static char* v2Body(CorAlloc* allocP, int selectionIx, int role)
{
  CorNode* subP      = corTreeObject(allocP, NULL);
  CorNode* subjectP  = corTreeObject(allocP, "subject");
  CorNode* selTree   = parse(allocP, selectionV[selectionIx].json);
  CorNode* conditionP = NULL;
  char     description[512];
  char     expires[64];

  v2Description(selectionIx, role, description, sizeof(description));
  corTreeChildAdd(subP, corTreeString(allocP, "description", description));

  //
  // The selection's entities and condition (attrs, expression, ...) - concord sets the alteration types
  //
  for (CorNode* nodeP = selTree->value.head; nodeP != NULL; )
  {
    CorNode* nextP = nodeP->next;

    if ((strcmp(nodeP->name, "condition") == 0) && (nodeP->type == CorObject))
      conditionP = nodeP;
    else
      corTreeChildAdd(subjectP, nodeP);

    nodeP = nextP;
  }

  if (conditionP == NULL)
    conditionP = corTreeObject(allocP, "condition");
  else
  {
    CorNode* oldP = corTreeLookup(conditionP, "alterationTypes");
    if (oldP != NULL)
      corTreeChildRemove(conditionP, oldP);
  }

  CorNode* typesP = corTreeArray(allocP, "alterationTypes");
  if (role == 0)
  {
    corTreeChildAdd(typesP, corTreeString(allocP, NULL, "entityCreate"));
    corTreeChildAdd(typesP, corTreeString(allocP, NULL, "entityChange"));
  }
  else
    corTreeChildAdd(typesP, corTreeString(allocP, NULL, "entityDelete"));

  corTreeChildAdd(conditionP, typesP);
  corTreeChildAdd(subjectP, conditionP);
  corTreeChildAdd(subP, subjectP);

  CorNode* notificationP = corTreeObject(allocP, "notification");
  CorNode* httpP         = corTreeObject(allocP, "http");
  CorNode* metadataP     = corTreeArray(allocP, "metadata");

  corTreeChildAdd(httpP, corTreeString(allocP, "url", notifyUriV2));
  corTreeChildAdd(notificationP, httpP);
  corTreeChildAdd(notificationP, corTreeString(allocP, "attrsFormat", "normalized"));

  corTreeChildAdd(metadataP, corTreeString(allocP, NULL, "dateCreated"));
  corTreeChildAdd(metadataP, corTreeString(allocP, NULL, "dateModified"));
  corTreeChildAdd(metadataP, corTreeString(allocP, NULL, "dateDeleted"));
  corTreeChildAdd(metadataP, corTreeString(allocP, NULL, "actionType"));
  corTreeChildAdd(metadataP, corTreeString(allocP, NULL, "*"));
  corTreeChildAdd(notificationP, metadataP);

  if (role == 0)
    corTreeChildAdd(notificationP, corTreeBoolean(allocP, "onlyChangedAttrs", true));
  else
  {
    CorNode* attrsP = corTreeArray(allocP, "attrs");
    corTreeChildAdd(attrsP, corTreeString(allocP, NULL, "alterationType"));
    corTreeChildAdd(attrsP, corTreeString(allocP, NULL, "dateCreated"));
    corTreeChildAdd(attrsP, corTreeString(allocP, NULL, "dateModified"));
    corTreeChildAdd(attrsP, corTreeString(allocP, NULL, "dateDeleted"));
    corTreeChildAdd(notificationP, attrsP);
  }
  corTreeChildAdd(subP, notificationP);

  isoTimeRender(nowNs() + (int64_t) concord.subscriptionTtl * 1000000000LL, expires, sizeof(expires));
  corTreeChildAdd(subP, corTreeString(allocP, "expires", expires));
  corTreeChildAdd(subP, corTreeString(allocP, "status", "active"));

  return render(allocP, subP);
}



// -----------------------------------------------------------------------------
//
// v2IdSet -
//
static void v2IdSet(int tenantIx, int selectionIx, int role, const char* id)
{
  if (v2IdV[tenantIx][selectionIx][role] != NULL)
    free(v2IdV[tenantIx][selectionIx][role]);

  v2IdV[tenantIx][selectionIx][role] = (id != NULL) ? strdup(id) : NULL;
}



// -----------------------------------------------------------------------------
//
// v2Find - the broker's id of the subscription, by its description; 1: found, 0: not there, -1: no answer
//
static int v2Find(CorAlloc* allocP, int selectionIx, int tenantIx, int role)
{
  char description[512];

  v2Description(selectionIx, role, description, sizeof(description));

  for (int offset = 0; ; offset += 1000)
  {
    BrokerAnswer answer;
    char         path[64];

    snprintf(path, sizeof(path), "/subscriptions?limit=1000&offset=%d", offset);
    if (brokerRequest(allocP, true, CorVerbGet, path, tenantV[tenantIx], NULL, &answer) == false)
      return -1;

    if ((answer.status != 200) || (answer.body == NULL) || (answer.body->type != CorArray))
    {
      COR_W("the broker's subscriptions could not be listed (tenant '%s'): %d", tenantV[tenantIx], answer.status);
      return -1;
    }

    int n = 0;
    for (CorNode* subP = answer.body->value.head; subP != NULL; subP = subP->next, n++)
    {
      CorNode* descP = corTreeLookup(subP, "description");
      CorNode* idP   = corTreeLookup(subP, "id");

      if ((descP != NULL) && (descP->type == CorString) && (strcmp(descP->value.s, description) == 0) && (idP != NULL) && (idP->type == CorString))
      {
        v2IdSet(tenantIx, selectionIx, role, idP->value.s);
        return 1;
      }
    }

    if (n < 1000)
      return 0;
  }
}



// -----------------------------------------------------------------------------
//
// v2Ensure - create one of the two subscriptions, or bring it up to what this run wants (and active)
//
// 1: done; 0: refused; -1: no answer
//
static int v2Ensure(CorAlloc* allocP, int selectionIx, int tenantIx, int role)
{
  const char*  tenant = tenantV[tenantIx];
  BrokerAnswer answer;
  char         description[512];

  v2Description(selectionIx, role, description, sizeof(description));

  if (v2IdV[tenantIx][selectionIx][role] == NULL)
  {
    if (v2Find(allocP, selectionIx, tenantIx, role) == -1)
      return -1;
  }

  char* body = v2Body(allocP, selectionIx, role);

  if (v2IdV[tenantIx][selectionIx][role] != NULL)
  {
    char path[600];
    snprintf(path, sizeof(path), "/subscriptions/%s", v2IdV[tenantIx][selectionIx][role]);

    if (brokerRequest(allocP, true, CorVerbPatch, path, tenant, body, &answer) == false)
      return -1;

    if ((answer.status == 204) || (answer.status == 200))
    {
      COR_I("subscription %s (%s, tenant '%s') brought up to date", v2IdV[tenantIx][selectionIx][role], description, tenant);
      return 1;
    }

    if (answer.status != 404)
    {
      COR_E("subscription %s (%s) could not be updated: %d %s", v2IdV[tenantIx][selectionIx][role], description, answer.status,
            (answer.text != NULL) ? answer.text : "");
      return 0;
    }

    v2IdSet(tenantIx, selectionIx, role, NULL);      // gone since it was found: made anew
  }

  if (brokerRequest(allocP, true, CorVerbPost, "/subscriptions", tenant, body, &answer) == false)
    return -1;

  if (answer.status != 201)
  {
    COR_E("subscription %s could not be created: %d %s", description, answer.status, (answer.text != NULL) ? answer.text : "");
    return 0;
  }

  //
  // The id: the last segment of the Location (/v2/subscriptions/<id>); without one, the list says it
  //
  const char* slash = (answer.location != NULL) ? strrchr(answer.location, '/') : NULL;
  if ((slash != NULL) && (slash[1] != 0))
    v2IdSet(tenantIx, selectionIx, role, &slash[1]);
  else if (v2Find(allocP, selectionIx, tenantIx, role) != 1)
    COR_W("subscription %s was created, but its id is not known yet", description);

  COR_I("subscription %s (%s, tenant '%s') created", (v2IdV[tenantIx][selectionIx][role] != NULL) ? v2IdV[tenantIx][selectionIx][role] : "?",
        description, tenant);
  return 1;
}



// -----------------------------------------------------------------------------
//
// v2Check - read one of the two back: 1: there and active, 0: gone or not active (no notifications), -1: no answer
//
static int v2Check(CorAlloc* allocP, int selectionIx, int tenantIx, int role)
{
  const char*  tenant = tenantV[tenantIx];
  BrokerAnswer answer;
  char         description[512];
  char         path[600];

  v2Description(selectionIx, role, description, sizeof(description));

  if (v2IdV[tenantIx][selectionIx][role] == NULL)
  {
    int found = v2Find(allocP, selectionIx, tenantIx, role);
    if (found != 1)
    {
      if (found == 0)
        COR_W("subscription %s (tenant '%s') is not on the broker - created; the changes since the last check may be missing", description, tenant);
      return found;
    }
  }

  snprintf(path, sizeof(path), "/subscriptions/%s", v2IdV[tenantIx][selectionIx][role]);
  if (brokerRequest(allocP, true, CorVerbGet, path, tenant, NULL, &answer) == false)
    return -1;

  if (answer.status == 404)
  {
    COR_W("subscription %s (%s, tenant '%s') is not on the broker - created; the changes since the last check may be missing",
          v2IdV[tenantIx][selectionIx][role], description, tenant);
    v2IdSet(tenantIx, selectionIx, role, NULL);
    return 0;
  }

  if ((answer.status != 200) || (answer.body == NULL))
  {
    COR_W("subscription %s (%s, tenant '%s') could not be read: %d", v2IdV[tenantIx][selectionIx][role], description, tenant, answer.status);
    return 1;
  }

  //
  // Not active (a maxFailsLimit someone set, expired, or set inactive): the broker notifies nothing - made active
  // again by v2Ensure, with a gap
  //
  CorNode* statusP = corTreeLookup(answer.body, "status");
  if ((statusP != NULL) && (statusP->type == CorString) && (strcmp(statusP->value.s, "active") != 0))
  {
    COR_W("subscription %s (%s, tenant '%s') is %s - made active again; the changes since the last check may be missing",
          v2IdV[tenantIx][selectionIx][role], description, tenant, statusP->value.s);
    return 0;
  }

  CorNode* notificationP = corTreeLookup(answer.body, "notification");
  CorNode* failsP        = (notificationP != NULL) ? corTreeLookup(notificationP, "failsCounter") : NULL;
  if ((failsP != NULL) && (failsP->type == CorInt) && (failsP->value.i > 0))
    COR_W("subscription %s (%s, tenant '%s'): the broker's last %lld notification(s) failed", v2IdV[tenantIx][selectionIx][role], description, tenant,
          failsP->value.i);
  failureCheck(notificationP, tenantIx, selectionIx, role, v2IdV[tenantIx][selectionIx][role]);

  //
  // Renewed when less than three checks are left before it expires
  //
  CorNode* expiresP = corTreeLookup(answer.body, "expires");
  int64_t  expires  = ((expiresP != NULL) && (expiresP->type == CorString)) ? isoTimeParse(expiresP->value.s) : 0;

  if ((expires != 0) && (expires - nowNs() < (int64_t) concord.checkInterval * 3 * 1000000000LL))
  {
    char expiresAt[64];
    char body[128];

    isoTimeRender(nowNs() + (int64_t) concord.subscriptionTtl * 1000000000LL, expiresAt, sizeof(expiresAt));
    snprintf(body, sizeof(body), "{\"expires\":\"%s\"}", expiresAt);

    if ((brokerRequest(allocP, true, CorVerbPatch, path, tenant, body, &answer) == false) || ((answer.status != 204) && (answer.status != 200)))
      COR_W("subscription %s could not be renewed (%d)", v2IdV[tenantIx][selectionIx][role], answer.status);
  }

  return 1;
}



// -----------------------------------------------------------------------------
//
// subscriptionEnsure - a selection's subscription(s) for a tenant: 1 done, 0 refused, -1 no answer
//
static int subscriptionEnsure(CorAlloc* allocP, int selectionIx, int tenantIx)
{
  if (selectionV[selectionIx].v2 == false)
    return subscriptionEnsureLd(allocP, selectionIx, tenantV[tenantIx]);

  int rc = 1;
  for (int role = 0; role < 2; role++)
  {
    int r = v2Ensure(allocP, selectionIx, tenantIx, role);
    if (r == 0)
      rc = 0;
    else if ((r == -1) && (rc == 1))
      rc = -1;
  }

  return rc;
}



// -----------------------------------------------------------------------------
//
// subscriptionCheck - a selection's subscription(s) for a tenant: 1 all there, 0 one gone, -1 no answer
//
static int subscriptionCheck(CorAlloc* allocP, int selectionIx, int tenantIx)
{
  if (selectionV[selectionIx].v2 == false)
    return subscriptionCheckLd(allocP, selectionIx, tenantIx);

  int rc = 1;
  for (int role = 0; role < 2; role++)
  {
    int r = v2Check(allocP, selectionIx, tenantIx, role);
    if (r == -1)
      return -1;
    if (r == 0)
      rc = 0;
  }

  return rc;
}



// -----------------------------------------------------------------------------
//
// aliveWrite / aliveRead - the time of the last check, in the journal directory
//
static void aliveWrite(int64_t ns)
{
  //
  // An open gap: its start is kept, so that a restart before it closes finds it
  //
  pthread_mutex_lock(&gapMutex);
  for (int tIx = 0; tIx < tenants; tIx++)
  {
    if ((gapOpenV[tIx] != 0) && (gapOpenV[tIx] < ns))
      ns = gapOpenV[tIx];
  }
  pthread_mutex_unlock(&gapMutex);

  char path[1100];
  char tmpPath[1100];

  snprintf(path,    sizeof(path),    "%s/alive",     concord.journalDir);
  snprintf(tmpPath, sizeof(tmpPath), "%s/alive.tmp", concord.journalDir);

  FILE* fP = fopen(tmpPath, "w");
  if (fP == NULL)
    return;

  fprintf(fP, "%lld\n", (long long) ns);
  fclose(fP);
  rename(tmpPath, path);
}

static int64_t aliveRead(void)
{
  char path[1100];
  snprintf(path, sizeof(path), "%s/alive", concord.journalDir);

  FILE* fP = fopen(path, "r");
  if (fP == NULL)
    return 0;

  long long ns = 0;
  if (fscanf(fP, "%lld", &ns) != 1)
    ns = 0;
  fclose(fP);

  return ns;
}



// -----------------------------------------------------------------------------
//
// checkThread -
//
static void* checkThread(void* argP)
{
  (void) argP;

  CorAlloc alloc;
  char     allocBuf[32 * 1024];

  corAllocBufferInit(&alloc, allocBuf, sizeof(allocBuf), 64 * 1024, NULL, "subs");

  while (concord.stopping == false)
  {
    for (int waited = 0; (waited < concord.checkInterval * 10) && (concord.stopping == false); waited++)
      usleep(100 * 1000);

    if (concord.stopping == true)
      break;

    int64_t now = nowNs();

    for (int tIx = 0; tIx < tenants; tIx++)
    {
      bool allThere = true;
      bool answered = true;

      for (int sIx = 0; sIx < selections; sIx++)
      {
        corAllocBufferReset(&alloc, true);

        int there = subscriptionCheck(&alloc, sIx, tIx);

        if (there == -1)
          answered = false;
        else if (there == 0)
        {
          allThere = false;
          corAllocBufferReset(&alloc, true);
          subscriptionEnsure(&alloc, sIx, tIx);
        }
      }

      if (allThere == false)
      {
        pthread_mutex_lock(&gapMutex);
        if ((gapOpenV[tIx] == 0) || (lastGoodV[tIx] < gapOpenV[tIx]))
          gapOpenV[tIx] = lastGoodV[tIx];
        pthread_mutex_unlock(&gapMutex);
      }

      if (answered == true)
        lastGoodV[tIx] = now;
    }

    aliveWrite(now);
  }

  corAllocBufferReset(&alloc, false);
  return NULL;
}



// -----------------------------------------------------------------------------
//
// fileRead - a whole file, NUL-terminated, malloc'd; NULL on error
//
static char* fileRead(const char* path)
{
  FILE* fP = fopen(path, "r");
  if (fP == NULL)
    return NULL;

  fseek(fP, 0, SEEK_END);
  long size = ftell(fP);
  fseek(fP, 0, SEEK_SET);

  char* buf = (size >= 0) ? malloc(size + 1) : NULL;
  if ((buf == NULL) || (fread(buf, 1, size, fP) != (size_t) size))
  {
    if (buf != NULL) free(buf);
    fclose(fP);
    return NULL;
  }

  fclose(fP);
  buf[size] = 0;
  return buf;
}



// -----------------------------------------------------------------------------
//
// selectionsSet - from --selectionFile, else from --entityTypes
//
static bool selectionsSet(CorAlloc* allocP)
{
  if ((concord.selectionFile != NULL) && (concord.selectionFile[0] != 0))
  {
    char* text = fileRead(concord.selectionFile);
    if (text == NULL)
    {
      COR_E("the selection file %s could not be read", concord.selectionFile);
      return false;
    }

    CorNode* rootP = parse(allocP, text);
    free(text);

    if ((rootP == NULL) || (rootP->type != CorArray) || (rootP->value.head == NULL))
    {
      COR_E("the selection file %s is not a JSON array of selections", concord.selectionFile);
      return false;
    }

    for (CorNode* selP = rootP->value.head; selP != NULL; selP = selP->next)
    {
      if ((selP->type != CorObject) || (selections == SELECTIONS_MAX))
      {
        COR_E("the selection file %s: each selection is an object, %d at most", concord.selectionFile, SELECTIONS_MAX);
        return false;
      }

      //
      // "ngsi": "ld" or "v2" - the selection's API (default --ngsi); not a member of the subscription
      //
      const char* ngsi  = concord.ngsi;
      CorNode*    ngsiP = corTreeLookup(selP, "ngsi");
      if (ngsiP != NULL)
      {
        if (ngsiP->type == CorString)
          ngsi = ngsiP->value.s;
        corTreeChildRemove(selP, ngsiP);
      }

      if ((strcmp(ngsi, "ld") != 0) && (strcmp(ngsi, "v2") != 0))
      {
        COR_E("the selection file %s: \"ngsi\" is \"ld\" or \"v2\", not '%s'", concord.selectionFile, ngsi);
        return false;
      }

      selectionV[selections].v2   = (strcmp(ngsi, "v2") == 0);
      selectionV[selections].json = strdup(render(allocP, selP));
      ++selections;
    }

    return true;
  }

  if ((strcmp(concord.ngsi, "ld") != 0) && (strcmp(concord.ngsi, "v2") != 0))
  {
    COR_E("--ngsi is ld or v2, not '%s'", concord.ngsi);
    return false;
  }

  //
  // NGSI-LD: {"type": T}, "*" every entity. NGSIv2: {"idPattern": ".*", "type": T}, no type for every entity.
  //
  bool     v2        = (strcmp(concord.ngsi, "v2") == 0);
  CorNode* selTree   = corTreeObject(allocP, NULL);
  CorNode* entitiesP = corTreeArray(allocP, "entities");
  char*    types     = strdup(((concord.entityTypes != NULL) && (concord.entityTypes[0] != 0)) ? concord.entityTypes : "*");
  char*    save      = NULL;

  for (char* type = strtok_r(types, ",", &save); type != NULL; type = strtok_r(NULL, ",", &save))
  {
    CorNode* selectorP = corTreeObject(allocP, NULL);

    if (v2 == true)
      corTreeChildAdd(selectorP, corTreeString(allocP, "idPattern", ".*"));
    if ((v2 == false) || (strcmp(type, "*") != 0))
      corTreeChildAdd(selectorP, corTreeString(allocP, "type", type));

    corTreeChildAdd(entitiesP, selectorP);
  }

  corTreeChildAdd(selTree, entitiesP);

  selectionV[0].json     = strdup(render(allocP, selTree));
  selectionV[0].allTypes = (strcmp(types, "*") == 0);
  selectionV[0].v2       = v2;
  selections             = 1;

  free(types);
  return true;
}



// -----------------------------------------------------------------------------
//
// subsStart -
//
bool subsStart(void)
{
  CorAlloc alloc;
  char     allocBuf[32 * 1024];

  corAllocBufferInit(&alloc, allocBuf, sizeof(allocBuf), 64 * 1024, NULL, "subsStart");

  //
  // Where the broker sends the notifications
  //
  if ((concord.notifyUrl != NULL) && (concord.notifyUrl[0] != 0))
    snprintf(notifyUri, sizeof(notifyUri), "%s/notify/%s", concord.notifyUrl, concord.source);
  else
  {
    char host[256];
    if (gethostname(host, sizeof(host)) != 0)
      snprintf(host, sizeof(host), "localhost");
    snprintf(notifyUri, sizeof(notifyUri), "http://%s:%d/notify/%s", host, concord.port, concord.source);
  }
  snprintf(notifyUriV2, sizeof(notifyUriV2), "%s/v2", notifyUri);

  //
  // The tenants, and their open gaps. Under gapMutex: a subscription of an earlier run may notify the receiver
  // (subsGapTake) already. Down since the last check of an earlier run: a gap opens.
  //
  char*   list    = strdup((concord.tenants != NULL) ? concord.tenants : "");
  char*   save    = NULL;
  int64_t alive   = aliveRead();
  int64_t now     = nowNs();
  int     tenantN = 0;

  pthread_mutex_lock(&gapMutex);

  for (char* tenant = strtok_r(list, ",", &save); (tenant != NULL) && (tenantN < TENANTS_MAX); tenant = strtok_r(NULL, ",", &save))
    tenantV[tenantN++] = strdup((strcmp(tenant, "-") == 0) ? "" : tenant);     // "-": the default tenant, beside named ones

  if (tenantN == 0)
    tenantV[tenantN++] = strdup("");

  for (int tIx = 0; tIx < tenantN; tIx++)
  {
    gapOpenV[tIx]  = alive;      // 0: a first start, no gap
    lastGoodV[tIx] = now;
  }
  startedAt = now;

  tenants = tenantN;
  pthread_mutex_unlock(&gapMutex);
  free(list);

  if (selectionsSet(&alloc) == false)
  {
    corAllocBufferReset(&alloc, false);
    return false;
  }

  //
  // A broker that refuses a subscription is a configuration to correct: concord does not start. A broker that does
  // not answer may be starting too: concord starts, and the checks create the subscriptions when it answers (a gap
  // from now to then - concord was not subscribed).
  //
  bool refused     = false;
  int  unanswered  = 0;
  for (int tIx = 0; tIx < tenants; tIx++)
  {
    for (int sIx = 0; sIx < selections; sIx++)
    {
      corAllocBufferReset(&alloc, true);
      int rc = subscriptionEnsure(&alloc, sIx, tIx);
      if (rc == 0)
        refused = true;
      else if (rc == -1)
        ++unanswered;
    }
  }

  corAllocBufferReset(&alloc, false);

  if (refused == true)
    return false;

  aliveWrite(now);

  int subscriptions = 0;                 // an NGSIv2 selection has two: changes, deletions
  for (int sIx = 0; sIx < selections; sIx++)
    subscriptions += (selectionV[sIx].v2 == true) ? 2 : 1;
  subscriptions *= tenants;

  if (unanswered == 0)
    COR_I("%d subscription(s) on %s, notifying %s", subscriptions, concord.brokerUrl, notifyUri);
  else
    COR_W("the broker (%s) does not answer: %d selection(s) of %d are subscribed when it does, every %d s", concord.brokerUrl,
          unanswered, tenants * selections, concord.checkInterval);

  if (pthread_create(&checkTid, NULL, checkThread, NULL) != 0)
  {
    COR_E("no subscription check thread");
    return false;
  }
  checkStarted = true;

  return true;
}



// -----------------------------------------------------------------------------
//
// subsGapTake -
//
int64_t subsGapTake(const char* tenant)
{
  int64_t from = 0;

  pthread_mutex_lock(&gapMutex);
  for (int tIx = 0; tIx < tenants; tIx++)
  {
    if (strcmp(tenantV[tIx], tenant) == 0)
    {
      from          = gapOpenV[tIx];
      gapOpenV[tIx] = 0;
      break;
    }
  }
  pthread_mutex_unlock(&gapMutex);

  return from;
}



// -----------------------------------------------------------------------------
//
// subsGapOpen -
//
void subsGapOpen(const char* tenant, int64_t from)
{
  pthread_mutex_lock(&gapMutex);
  for (int tIx = 0; tIx < tenants; tIx++)
  {
    if (strcmp(tenantV[tIx], tenant) == 0)
    {
      if ((gapOpenV[tIx] == 0) || (from < gapOpenV[tIx]))
        gapOpenV[tIx] = from;
      break;
    }
  }
  pthread_mutex_unlock(&gapMutex);
}



// -----------------------------------------------------------------------------
//
// subsStop - the subscriptions stay on the broker: they expire (expiresAt), and the next run takes them up again
//
void subsStop(void)
{
  if (checkStarted == true)
    pthread_join(checkTid, NULL);
}
