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
int envelopeSize(const char* tenant, const char* source, const char* servicePath, int bodyLen)
{
  return ENVELOPE_FIXED + 2 + strlen(tenant) + 2 + strlen(source) + 2 + strlen(servicePath) + bodyLen;
}



// -----------------------------------------------------------------------------
//
// stringPut / stringGet - a 16-bit little-endian length, then the bytes; stringGet: -1 if it does not fit
//
static int stringPut(char* p, const char* s)
{
  int len = strlen(s);

  p[0] = len & 0xFF;
  p[1] = (len >> 8) & 0xFF;
  memcpy(&p[2], s, len);

  return 2 + len;
}

static int stringGet(const char* data, int dataLen, int pos, char* buf, int bufSize)
{
  if (pos + 2 > dataLen)
    return -1;

  int len = (unsigned char) data[pos] | ((unsigned char) data[pos + 1] << 8);
  if ((len >= bufSize) || (pos + 2 + len > dataLen))
    return -1;

  memcpy(buf, &data[pos + 2], len);
  buf[len] = 0;

  return 2 + len;
}



// -----------------------------------------------------------------------------
//
// envelopeEncode -
//
int envelopeEncode(char* buf, int64_t receivedAt, char kind, int64_t gapFrom, const char* tenant, const char* source, const char* servicePath,
                   const char* body, int bodyLen)
{
  int pos = 0;

  buf[pos++] = ENVELOPE_VERSION;
  int64Put(&buf[pos], receivedAt);  pos += 8;
  buf[pos++] = kind;
  int64Put(&buf[pos], gapFrom);     pos += 8;

  pos += stringPut(&buf[pos], tenant);
  pos += stringPut(&buf[pos], source);
  pos += stringPut(&buf[pos], servicePath);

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
  int version = (dataLen > 0) ? data[0] : 0;

  if ((dataLen < ENVELOPE_FIXED + 4) || (version < 1) || (version > ENVELOPE_VERSION))
    return -1;

  int pos = 1;
  int n;

  envP->receivedAt = int64Get(&data[pos]);  pos += 8;
  envP->kind       = data[pos++];
  envP->gapFrom    = int64Get(&data[pos]);  pos += 8;

  if ((n = stringGet(data, dataLen, pos, envP->tenant, sizeof(envP->tenant))) < 0) return -1;
  pos += n;
  if ((n = stringGet(data, dataLen, pos, envP->source, sizeof(envP->source))) < 0) return -1;
  pos += n;

  envP->servicePath[0] = 0;
  if (version >= 2)                      // version 1 had no service path
  {
    if ((n = stringGet(data, dataLen, pos, envP->servicePath, sizeof(envP->servicePath))) < 0) return -1;
    pos += n;
  }

  envP->body    = &data[pos];
  envP->bodyLen = dataLen - pos;

  return 0;
}
