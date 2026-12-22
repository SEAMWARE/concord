#ifndef CONCORD_FLATTEN_H_
#define CONCORD_FLATTEN_H_

//
// FILE            flatten.h - a journal entry (a notification) to ConcordRecords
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
#include <stdint.h>                      // uint64_t, int64_t

#include "corAlloc/CorAlloc.h"           // CorAlloc

#include "ConcordSink.h"                  // ConcordRecord



// -----------------------------------------------------------------------------
//
// ChangeCache - the last modifiedAt seen of each attribute instance
//
// A notification carries every attribute of the entity, not only those the update changed (TS 104-175 clause
// 10, the notification's attributes: all of them unless the subscription names some). An attribute whose
// modifiedAt is not newer than the last one seen did not change, and makes no record. One cache per reader
// (sink): the readers are at different places in the journal.
//
// What a batch changes in the cache is logged (key, previous time) until the batch is written: committed then,
// rolled back if the write failed - so the batch, read again, makes the same records, no more and no fewer.
//
typedef struct ChangeCache
{
  uint64_t*  keyV;               // 0: empty slot
  int64_t*   tsV;
  uint64_t   slots;              // a power of two
  uint64_t   used;

  uint64_t*  undoKeyV;           // the batch's changes, oldest first
  int64_t*   undoTsV;            // the time each key had before (INT64_MIN: it was not in the cache)
  int        undos;
  int        undoSize;
} ChangeCache;

extern void      changeCacheInit(ChangeCache* cacheP);
extern void      changeCacheReset(ChangeCache* cacheP);      // forget everything: after a gap, nothing is known to be unchanged
extern void      changeCacheCommit(ChangeCache* cacheP);     // the batch was written
extern void      changeCacheRollback(ChangeCache* cacheP);   // the batch was not written: back to before it
extern void      changeCacheRelease(ChangeCache* cacheP);



// -----------------------------------------------------------------------------
//
// flattenEntry - the records of one journal entry, handed one at a time to recordCb
//
// The entry is copied into allocP and parsed there; the records' strings point into allocP and stay valid until
// it is reset. Returns the number of records, -1 for an entry that is not a notification (logged, skipped).
//
typedef int (*FlattenRecordCb)(const ConcordRecord* recordP, void* ctx);

extern int       flattenEntry(const char* data, int dataLen, ChangeCache* cacheP, CorAlloc* allocP, FlattenRecordCb recordCb, void* ctx);

#endif  // CONCORD_FLATTEN_H_
