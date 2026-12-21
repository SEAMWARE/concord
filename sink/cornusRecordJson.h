#ifndef CORNUS_SINK_CORNUSRECORDJSON_H_
#define CORNUS_SINK_CORNUSRECORDJSON_H_

//
// FILE            cornusRecordJson.h - a CornusRecord as one line of JSON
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
// plugin links no library of cornus's). Members that are absent are left out; times are ISO 8601, UTC, to the
// microsecond; the key is 16 hex digits.
//
#include "CornusSink.h"                  // CornusRecord



//
// CornusJsonBuf - a growing buffer (malloc'd)
//
typedef struct CornusJsonBuf
{
  char*  buf;
  int    len;
  int    size;
} CornusJsonBuf;

extern void  cornusJsonBufInit(CornusJsonBuf* bP);
extern void  cornusJsonBufRelease(CornusJsonBuf* bP);

//
// cornusRecordJson - the record appended to bP, without a newline
//
extern void  cornusRecordJson(CornusJsonBuf* bP, const CornusRecord* recP);
extern void  cornusJsonNewline(CornusJsonBuf* bP);

extern const char* cornusOpName(CornusOp op);

#endif  // CORNUS_SINK_CORNUSRECORDJSON_H_
