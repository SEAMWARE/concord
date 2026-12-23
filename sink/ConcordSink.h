#ifndef CONCORD_SINK_CONCORDSINK_H_
#define CONCORD_SINK_CONCORDSINK_H_

//
// FILE            ConcordSink.h - the contract a sink plugin satisfies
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
// A sink is a .so that exports `sinkRegister`. The host (concord, and later coraine) hands it batches of
// ConcordRecord, one record per attribute instance per change, and moves its read position past a batch
// only when `write` has returned 0: 0 means the batch is DURABLE in the sink (Kafka: acknowledged by all
// in-sync replicas; a database: committed; a file: fsync'd). A batch can come again after a crash or a
// failed write, so a sink that can drop duplicates does it by ConcordRecord.key.
//
// Plain data only - no CorNode, no allocator: the same .so is to be loaded by hosts built differently.
//
#include <stdbool.h>                     // bool
#include <stdint.h>                      // int64_t, uint64_t

#include "corArgs/CorArg.h"              // CorArg



#define CONCORD_SINK_ABI_VERSION  6       // 2: servicePath; 3: the names (concord); 4: ConcordOpGapFilled; 5: scope; 6: expiresAt, entityExpiresAt



// -----------------------------------------------------------------------------
//
// ConcordOp - what happened to the attribute instance
//
typedef enum ConcordOp
{
  ConcordOpUpdated = 0,      // created or given a value (a notification cannot tell the two apart for an attribute)
  ConcordOpDeleted,          // the attribute instance, or the whole entity (attr == NULL), was deleted
  ConcordOpGap,              // the history has a hole here: concord could not take notifications from `gapFrom` on
  ConcordOpGapFilled         // the gap [gapFrom, receivedAt) was filled from the broker's temporal API: its attribute changes
                             // are in the records before this one; valueInteger: the attribute instances the broker gave
} ConcordOp;



// -----------------------------------------------------------------------------
//
// ConcordValueKind - which value member is set
//
typedef enum ConcordValueKind
{
  ConcordValueNone = 0,      // no value: a deletion, a gap, an entity-level record
  ConcordValueNumber,        // valueNumber
  ConcordValueInteger,       // valueInteger (a JSON number without fraction or exponent)
  ConcordValueText,          // valueText
  ConcordValueBool,          // valueBool
  ConcordValueJson,          // valueJson - objects, arrays, a LanguageProperty's map, a JsonProperty, the List types
  ConcordValueObject         // a Relationship's target in valueText; several targets (an array, a ListRelationship) in valueJson
} ConcordValueKind;



// -----------------------------------------------------------------------------
//
// ConcordRecord - one attribute instance, one change
//
// Every string is NUL-terminated and valid for the duration of the `write` call only.
// Times are nanoseconds since 1970-01-01T00:00:00Z; 0 = absent.
//
typedef struct ConcordRecord
{
  uint64_t         key;            // the duplicate key: a hash of source, tenant, (NGSIv2: service path, entity type,) entity id, attr,
                                   // datasetId, modifiedAt (or deletedAt)
  ConcordOp         op;

  const char*      source;         // which broker (concord's name for it)
  const char*      tenant;         // NULL: the default tenant (NGSIv2: the service, Fiware-Service)
  const char*      servicePath;    // NGSIv2 only (Fiware-ServicePath): with the type and the id, it names the entity; NULL for NGSI-LD
  const char*      scope;          // NGSI-LD only: the entity's Scope when the change was notified, comma-separated when it has several; NULL: none
  const char*      entityId;
  const char*      entityType;     // short name(s), comma-separated when the entity has several
  const char*      attr;           // short name; NULL for an entity-level record (entity deleted, gap)
  const char*      attrType;       // Property, Relationship, GeoProperty, LanguageProperty, VocabProperty, JsonProperty, ListProperty, ListRelationship;
                                   // NGSIv2: the attribute's type as given (Number, Text, Relationship, geo:json, ...)
  const char*      datasetId;      // NULL: the default instance

  ConcordValueKind  valueKind;
  double           valueNumber;
  int64_t          valueInteger;
  bool             valueBool;
  const char*      valueText;      // a string value, or a Relationship's object
  const char*      valueJson;      // compact JSON text
  const char*      geometry;       // a GeoProperty's value as GeoJSON text (also in valueJson)

  const char*      unitCode;
  const char*      subAttrs;       // the sub-attributes (NGSIv2: the metadata) as a compact JSON object; NULL: none

  int64_t          observedAt;
  int64_t          createdAt;
  int64_t          modifiedAt;
  int64_t          deletedAt;
  int64_t          expiresAt;      // NGSI-LD: the attribute instance's expiresAt
  int64_t          entityExpiresAt;  // NGSI-LD: the entity's expiresAt when the change was notified
  int64_t          receivedAt;     // when concord took the notification in
  int64_t          gapFrom;        // ConcordOpGap, ConcordOpGapFilled: the hole is [gapFrom, receivedAt)
} ConcordRecord;



// -----------------------------------------------------------------------------
//
// ConcordSinkHost - what a sink may call (host -> plugin, given to init)
//
typedef struct ConcordSinkHost
{
  int    abiVersion;
  void (*log)(int severity, const char* sinkName, const char* fileName, int lineNo, const char* funcName, const char* msg);  // severity: 'E', 'W', 'I', 'T'
} ConcordSinkHost;



// -----------------------------------------------------------------------------
//
// ConcordSinkDriver - what the .so fills in
//
// init     called once, after the options (args) are parsed. `name` is the sink's instance name (as --sinks gave it).
//          Returns the sink's state, NULL on failure (the host does not start).
// write    a batch, in journal order. 0: durable. Not 0: not written (or not known to be) - the host waits and
//          calls it again with the same records, possibly more.
// close    flush and release; the host calls it once, after the last write.
//
typedef struct ConcordSinkDriver
{
  const char*  alias;              // short plugin name, e.g. "kafka"
  const char*  version;
  int          abiVersion;         // CONCORD_SINK_ABI_VERSION the plugin was built with
  CorArg*      args;               // plugin options (corArgs), NULL for none

  void*      (*init)(const char* name, const ConcordSinkHost* hostP);
  int        (*write)(void* sinkP, const ConcordRecord* recordV, int records);
  void       (*close)(void* sinkP);
} ConcordSinkDriver;

typedef int (*ConcordSinkRegisterFunc)(ConcordSinkDriver* driverP);

#endif  // CONCORD_SINK_CONCORDSINK_H_
