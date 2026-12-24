//
// FILE            concordRecordJson.c - a ConcordRecord as one line of JSON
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
#include <stdlib.h>                      // realloc, free
#include <string.h>                      // strlen, memcpy
#include <time.h>                        // gmtime_r

#include "concordRecordJson.h"            // Own interface



// -----------------------------------------------------------------------------
//
// concordJsonBufInit / concordJsonBufRelease -
//
void concordJsonBufInit(ConcordJsonBuf* bP)
{
  bP->buf  = NULL;
  bP->len  = 0;
  bP->size = 0;
}

void concordJsonBufRelease(ConcordJsonBuf* bP)
{
  if (bP->buf != NULL) free(bP->buf);

  bP->buf  = NULL;
  bP->len  = 0;
  bP->size = 0;
}



// -----------------------------------------------------------------------------
//
// room - at least n more bytes (and the NUL)
//
static void room(ConcordJsonBuf* bP, int n)
{
  if (bP->len + n + 1 <= bP->size)
    return;

  int size = (bP->size == 0) ? 4096 : bP->size;
  while (size < bP->len + n + 1)
    size *= 2;

  bP->buf  = realloc(bP->buf, size);
  bP->size = size;
}



// -----------------------------------------------------------------------------
//
// raw - bytes as they are
//
static void raw(ConcordJsonBuf* bP, const char* s, int n)
{
  room(bP, n);
  memcpy(&bP->buf[bP->len], s, n);
  bP->len += n;
  bP->buf[bP->len] = 0;
}



// -----------------------------------------------------------------------------
//
// concordJsonNewline -
//
void concordJsonNewline(ConcordJsonBuf* bP)
{
  raw(bP, "\n", 1);
}



// -----------------------------------------------------------------------------
//
// string - a JSON string, escaped
//
static void string(ConcordJsonBuf* bP, const char* s)
{
  static const char hex[] = "0123456789abcdef";
  int               n     = strlen(s);

  room(bP, n * 6 + 2);
  bP->buf[bP->len++] = '"';

  for (const unsigned char* p = (const unsigned char*) s; *p != 0; ++p)
  {
    switch (*p)
    {
    case '"':   bP->buf[bP->len++] = '\\'; bP->buf[bP->len++] = '"';  break;
    case '\\':  bP->buf[bP->len++] = '\\'; bP->buf[bP->len++] = '\\'; break;
    case '\n':  bP->buf[bP->len++] = '\\'; bP->buf[bP->len++] = 'n';  break;
    case '\r':  bP->buf[bP->len++] = '\\'; bP->buf[bP->len++] = 'r';  break;
    case '\t':  bP->buf[bP->len++] = '\\'; bP->buf[bP->len++] = 't';  break;
    default:
      if (*p < 0x20)
      {
        bP->buf[bP->len++] = '\\';
        bP->buf[bP->len++] = 'u';
        bP->buf[bP->len++] = '0';
        bP->buf[bP->len++] = '0';
        bP->buf[bP->len++] = hex[*p >> 4];
        bP->buf[bP->len++] = hex[*p & 0xF];
      }
      else
        bP->buf[bP->len++] = *p;
    }
  }

  bP->buf[bP->len++] = '"';
  bP->buf[bP->len]   = 0;
}



// -----------------------------------------------------------------------------
//
// member - ,"name": then the caller's value (the first member gets no comma)
//
static void member(ConcordJsonBuf* bP, const char* name, int* firstP)
{
  if (*firstP == 0)
    raw(bP, ",", 1);
  *firstP = 0;

  string(bP, name);
  raw(bP, ":", 1);
}

static void memberString(ConcordJsonBuf* bP, const char* name, const char* value, int* firstP)
{
  if (value == NULL)
    return;

  member(bP, name, firstP);
  string(bP, value);
}

static void memberJson(ConcordJsonBuf* bP, const char* name, const char* json, int* firstP)
{
  if (json == NULL)
    return;

  member(bP, name, firstP);
  raw(bP, json, strlen(json));
}

static void memberTime(ConcordJsonBuf* bP, const char* name, int64_t ns, int* firstP)
{
  if (ns == 0)
    return;

  time_t    t  = (time_t) (ns / 1000000000LL);
  long long us = (ns % 1000000000LL) / 1000;
  struct tm tm;
  char      text[40];

  if (us < 0)
  {
    us += 1000000;
    t  -= 1;
  }

  gmtime_r(&t, &tm);
  snprintf(text, sizeof(text), "%04d-%02d-%02dT%02d:%02d:%02d.%06lldZ",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, us);

  memberString(bP, name, text, firstP);
}



// -----------------------------------------------------------------------------
//
// concordOpName -
//
const char* concordOpName(ConcordOp op)
{
  switch (op)
  {
  case ConcordOpUpdated:   return "updated";
  case ConcordOpDeleted:   return "deleted";
  case ConcordOpGap:       return "gap";
  case ConcordOpGapFilled: return "gapFilled";
  }

  return "unknown";
}



// -----------------------------------------------------------------------------
//
// concordRecordJson -
//
void concordRecordJson(ConcordJsonBuf* bP, const ConcordRecord* recP)
{
  int  first = 1;
  char text[64];

  raw(bP, "{", 1);

  snprintf(text, sizeof(text), "%016llx", (unsigned long long) recP->key);
  memberString(bP, "key",        text,                   &first);
  memberString(bP, "op",         concordOpName(recP->op), &first);
  memberString(bP, "source",     recP->source,           &first);
  memberString(bP, "tenant",     recP->tenant,           &first);
  memberString(bP, "servicePath", recP->servicePath,     &first);
  memberString(bP, "scope",      recP->scope,            &first);
  memberString(bP, "entityId",   recP->entityId,         &first);
  memberString(bP, "entityType", recP->entityType,       &first);
  memberString(bP, "attr",       recP->attr,             &first);
  memberString(bP, "attrType",   recP->attrType,         &first);
  memberString(bP, "datasetId",  recP->datasetId,        &first);

  switch (recP->valueKind)
  {
  case ConcordValueNumber:
    snprintf(text, sizeof(text), "%.17g", recP->valueNumber);
    memberJson(bP, "value", text, &first);
    break;

  case ConcordValueInteger:
    snprintf(text, sizeof(text), "%lld", (long long) recP->valueInteger);
    memberJson(bP, "value", text, &first);
    break;

  case ConcordValueBool:
    memberJson(bP, "value", recP->valueBool ? "true" : "false", &first);
    break;

  case ConcordValueText:
    memberString(bP, "value", recP->valueText, &first);
    break;

  case ConcordValueObject:
    if (recP->valueText != NULL)
      memberString(bP, "object", recP->valueText, &first);
    else
      memberJson(bP, "object", recP->valueJson, &first);     // several targets
    break;

  case ConcordValueJson:
    memberJson(bP, "value", recP->valueJson, &first);
    break;

  case ConcordValueNone:
    break;
  }

  memberJson(bP,   "geometry",   recP->geometry,   &first);
  memberString(bP, "unitCode",   recP->unitCode,   &first);
  memberJson(bP,   "subAttrs",   recP->subAttrs,   &first);
  memberTime(bP,   "observedAt", recP->observedAt, &first);
  memberTime(bP,   "createdAt",  recP->createdAt,  &first);
  memberTime(bP,   "modifiedAt", recP->modifiedAt, &first);
  memberTime(bP,   "deletedAt",  recP->deletedAt,  &first);
  memberTime(bP,   "expiresAt",  recP->expiresAt,  &first);
  memberTime(bP,   "entityExpiresAt", recP->entityExpiresAt, &first);
  memberTime(bP,   "gapFrom",    recP->gapFrom,    &first);
  memberTime(bP,   "receivedAt", recP->receivedAt, &first);

  raw(bP, "}", 1);
}
