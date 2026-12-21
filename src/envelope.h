#ifndef CORNUS_ENVELOPE_H_
#define CORNUS_ENVELOPE_H_

//
// FILE            envelope.h - what the journal keeps of a notification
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
// The notification body exactly as it came, behind a small binary header: the time cornus took it in, the
// tenant and the source (the broker). Keeping the body as it came, and making the records from it when a sink
// reads it, means a mapping that changes (a fix, a new column) can be run again over the journal.
//
//   byte 0       ENVELOPE_VERSION
//   bytes 1-8    receivedAt, int64 nanoseconds, little-endian
//   byte 9       kind: 'N' a notification, 'G' a gap (no body: the history has a hole from gapFrom to receivedAt)
//   bytes 10-17  gapFrom (kind 'G'), else 0
//   2 + n        tenant (length, then the bytes; length 0: the default tenant)
//   2 + n        source
//   the rest     the body
//
#include <stdint.h>                      // int64_t



#define ENVELOPE_VERSION  1



typedef struct Envelope
{
  int64_t      receivedAt;
  char         kind;           // 'N' or 'G'
  int64_t      gapFrom;
  char         tenant[256];    // "" = default
  char         source[128];
  const char*  body;           // into the journal entry (NUL-terminated there)
  int          bodyLen;
} Envelope;



//
// envelopeEncode - the entry into buf (bufSize at least envelopeSize(...)); returns its length
//
extern int  envelopeSize(const char* tenant, const char* source, int bodyLen);
extern int  envelopeEncode(char* buf, int64_t receivedAt, char kind, int64_t gapFrom, const char* tenant, const char* source, const char* body, int bodyLen);

//
// envelopeDecode - 0: ok, -1: not an envelope this build understands
//
extern int  envelopeDecode(const char* data, int dataLen, Envelope* envP);

#endif  // CORNUS_ENVELOPE_H_
