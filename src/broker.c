//
// FILE            broker.c - requests to the broker's API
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
#include <stdio.h>                       // snprintf
#include <string.h>                      // strlen, memcpy, strncmp
#include <strings.h>                     // strcasecmp

#include "corLog/corLog.h"               // COR_E, COR_W
#include "corAlloc/CorAlloc.h"           // CorAlloc
#include "corAlloc/corAllocLib.h"        // corAlloc
#include "corJson/CorJson.h"             // CorJson
#include "corJson/corJsonCreate.h"       // corJsonCreate
#include "corJson/corJsonParse.h"        // corJsonParse
#include "corRest/CorRestVerb.h"         // CorRestVerb
#include "corRest/CorRestKeyValue.h"     // CorRestKeyValue
#include "corRest/corRestClient.h"       // corRestClientMulti*

#include "concord.h"                      // concord
#include "broker.h"                      // Own interface



// -----------------------------------------------------------------------------
//
// brokerRequest - one request to the broker's NGSI-LD API
//
bool brokerRequest(CorAlloc* allocP, bool v2, CorRestVerb verb, const char* path, const char* tenant, const char* body, BrokerAnswer* answerP)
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
