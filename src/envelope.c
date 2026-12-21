//
// FILE            envelope.c - what the journal keeps of a notification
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
#include <string.h>                      // memcpy, strlen

#include "envelope.h"                    // Own interface



#define ENVELOPE_FIXED  18               // version, receivedAt, kind, gapFrom



// -----------------------------------------------------------------------------
//
// int64Put / int64Get - little-endian, whatever the host
//
static void int64Put(char* p, int64_t v)
{
  uint64_t u = (uint64_t) v;

  for (int ix = 0; ix < 8; ix++)
    p[ix] = (char) ((u >> (8 * ix)) & 0xFF);
}

static int64_t int64Get(const char* p)
{
  uint64_t u = 0;

  for (int ix = 0; ix < 8; ix++)
    u |= ((uint64_t) (unsigned char) p[ix]) << (8 * ix);

  return (int64_t) u;
}



// -----------------------------------------------------------------------------
//
// envelopeSize -
//
int envelopeSize(const char* tenant, const char* source, int bodyLen)
{
  return ENVELOPE_FIXED + 2 + strlen(tenant) + 2 + strlen(source) + bodyLen;
}



// -----------------------------------------------------------------------------
//
// envelopeEncode -
//
int envelopeEncode(char* buf, int64_t receivedAt, char kind, int64_t gapFrom, const char* tenant, const char* source, const char* body, int bodyLen)
{
  int tenantLen = strlen(tenant);
  int sourceLen = strlen(source);
  int pos       = 0;

  buf[pos++] = ENVELOPE_VERSION;
  int64Put(&buf[pos], receivedAt);  pos += 8;
  buf[pos++] = kind;
  int64Put(&buf[pos], gapFrom);     pos += 8;

  buf[pos++] = tenantLen & 0xFF;
  buf[pos++] = (tenantLen >> 8) & 0xFF;
  memcpy(&buf[pos], tenant, tenantLen);
  pos += tenantLen;

  buf[pos++] = sourceLen & 0xFF;
  buf[pos++] = (sourceLen >> 8) & 0xFF;
  memcpy(&buf[pos], source, sourceLen);
  pos += sourceLen;

  if (bodyLen > 0)
    memcpy(&buf[pos], body, bodyLen);
  pos += bodyLen;

  return pos;
}



// -----------------------------------------------------------------------------
//
// envelopeDecode -
//
int envelopeDecode(const char* data, int dataLen, Envelope* envP)
{
  if ((dataLen < ENVELOPE_FIXED + 4) || (data[0] != ENVELOPE_VERSION))
    return -1;

  int pos = 1;
  envP->receivedAt = int64Get(&data[pos]);  pos += 8;
  envP->kind       = data[pos++];
  envP->gapFrom    = int64Get(&data[pos]);  pos += 8;

  int tenantLen = (unsigned char) data[pos] | ((unsigned char) data[pos + 1] << 8);
  pos += 2;
  if ((tenantLen >= (int) sizeof(envP->tenant)) || (pos + tenantLen + 2 > dataLen))
    return -1;
  memcpy(envP->tenant, &data[pos], tenantLen);
  envP->tenant[tenantLen] = 0;
  pos += tenantLen;

  int sourceLen = (unsigned char) data[pos] | ((unsigned char) data[pos + 1] << 8);
  pos += 2;
  if ((sourceLen >= (int) sizeof(envP->source)) || (pos + sourceLen > dataLen))
    return -1;
  memcpy(envP->source, &data[pos], sourceLen);
  envP->source[sourceLen] = 0;
  pos += sourceLen;

  envP->body    = &data[pos];
  envP->bodyLen = dataLen - pos;

  return 0;
}
