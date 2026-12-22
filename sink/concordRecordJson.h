#ifndef CONCORD_SINK_CONCORDRECORDJSON_H_
#define CONCORD_SINK_CONCORDRECORDJSON_H_

//
// FILE            concordRecordJson.h - a ConcordRecord as one line of JSON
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
// For the sinks that carry text: the jsonl file, the Kafka message value. Compiled into each such plugin (a
// plugin links no library of concord's). Members that are absent are left out; times are ISO 8601, UTC, to the
// microsecond; the key is 16 hex digits.
//
#include "ConcordSink.h"                  // ConcordRecord



//
// ConcordJsonBuf - a growing buffer (malloc'd)
//
typedef struct ConcordJsonBuf
{
  char*  buf;
  int    len;
  int    size;
} ConcordJsonBuf;

extern void  concordJsonBufInit(ConcordJsonBuf* bP);
extern void  concordJsonBufRelease(ConcordJsonBuf* bP);

//
// concordRecordJson - the record appended to bP, without a newline
//
extern void  concordRecordJson(ConcordJsonBuf* bP, const ConcordRecord* recP);
extern void  concordJsonNewline(ConcordJsonBuf* bP);

extern const char* concordOpName(ConcordOp op);

#endif  // CONCORD_SINK_CONCORDRECORDJSON_H_
