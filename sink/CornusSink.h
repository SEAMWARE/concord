#ifndef CORNUS_SINK_CORNUSSINK_H_
#define CORNUS_SINK_CORNUSSINK_H_

//
// FILE            CornusSink.h - the contract a sink plugin satisfies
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
// A sink is a .so that exports `sinkRegister`. The host (cornus, and later coraine) hands it batches of
// CornusRecord, one record per attribute instance per change, and moves its read position past a batch
// only when `write` has returned 0: 0 means the batch is DURABLE in the sink (Kafka: acknowledged by all
// in-sync replicas; a database: committed; a file: fsync'd). A batch can come again after a crash or a
// failed write, so a sink that can drop duplicates does it by CornusRecord.key.
//
// Plain data only - no CorNode, no allocator: the same .so is to be loaded by hosts built differently.
//
#include <stdbool.h>                     // bool
#include <stdint.h>                      // int64_t, uint64_t

#include "corArgs/CorArg.h"              // CorArg



#define CORNUS_SINK_ABI_VERSION  2       // 2: servicePath



// -----------------------------------------------------------------------------
//
// CornusOp - what happened to the attribute instance
//
typedef enum CornusOp
{
  CornusOpUpdated = 0,      // created or given a value (a notification cannot tell the two apart for an attribute)
  CornusOpDeleted,          // the attribute instance, or the whole entity (attr == NULL), was deleted
  CornusOpGap               // the history has a hole here: cornus could not take notifications from `gapFrom` on
} CornusOp;



// -----------------------------------------------------------------------------
//
// CornusValueKind - which value member is set
//
typedef enum CornusValueKind
{
  CornusValueNone = 0,      // no value: a deletion, a gap, an entity-level record
  CornusValueNumber,        // valueNumber
  CornusValueInteger,       // valueInteger (a JSON number without fraction or exponent)
  CornusValueText,          // valueText
  CornusValueBool,          // valueBool
  CornusValueJson,          // valueJson - objects, arrays, a LanguageProperty's map, a JsonProperty, the List types
  CornusValueObject         // a Relationship's target in valueText; several targets (an array, a ListRelationship) in valueJson
} CornusValueKind;



// -----------------------------------------------------------------------------
//
// CornusRecord - one attribute instance, one change
//
// Every string is NUL-terminated and valid for the duration of the `write` call only.
// Times are nanoseconds since 1970-01-01T00:00:00Z; 0 = absent.
//
typedef struct CornusRecord
{
  uint64_t         key;            // the duplicate key: a hash of source, tenant, (NGSIv2: service path, entity type,) entity id, attr,
                                   // datasetId, modifiedAt (or deletedAt)
  CornusOp         op;

  const char*      source;         // which broker (cornus's name for it)
  const char*      tenant;         // NULL: the default tenant (NGSIv2: the service, Fiware-Service)
  const char*      servicePath;    // NGSIv2 only (Fiware-ServicePath): with the type and the id, it names the entity; NULL for NGSI-LD
  const char*      entityId;
  const char*      entityType;     // short name(s), comma-separated when the entity has several
  const char*      attr;           // short name; NULL for an entity-level record (entity deleted, gap)
  const char*      attrType;       // Property, Relationship, GeoProperty, LanguageProperty, VocabProperty, JsonProperty, ListProperty, ListRelationship;
                                   // NGSIv2: the attribute's type as given (Number, Text, Relationship, geo:json, ...)
  const char*      datasetId;      // NULL: the default instance

  CornusValueKind  valueKind;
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
  int64_t          receivedAt;     // when cornus took the notification in
  int64_t          gapFrom;        // CornusOpGap: the hole is [gapFrom, receivedAt)
} CornusRecord;



// -----------------------------------------------------------------------------
//
// CornusSinkHost - what a sink may call (host -> plugin, given to init)
//
typedef struct CornusSinkHost
{
  int    abiVersion;
  void (*log)(int severity, const char* sinkName, const char* fileName, int lineNo, const char* funcName, const char* msg);  // severity: 'E', 'W', 'I', 'T'
} CornusSinkHost;



// -----------------------------------------------------------------------------
//
// CornusSinkDriver - what the .so fills in
//
// init     called once, after the options (args) are parsed. `name` is the sink's instance name (as --sinks gave it).
//          Returns the sink's state, NULL on failure (the host does not start).
// write    a batch, in journal order. 0: durable. Not 0: not written (or not known to be) - the host waits and
//          calls it again with the same records, possibly more.
// close    flush and release; the host calls it once, after the last write.
//
typedef struct CornusSinkDriver
{
  const char*  alias;              // short plugin name, e.g. "kafka"
  const char*  version;
  int          abiVersion;         // CORNUS_SINK_ABI_VERSION the plugin was built with
  CorArg*      args;               // plugin options (corArgs), NULL for none

  void*      (*init)(const char* name, const CornusSinkHost* hostP);
  int        (*write)(void* sinkP, const CornusRecord* recordV, int records);
  void       (*close)(void* sinkP);
} CornusSinkDriver;

typedef int (*CornusSinkRegisterFunc)(CornusSinkDriver* driverP);

#endif  // CORNUS_SINK_CORNUSSINK_H_
