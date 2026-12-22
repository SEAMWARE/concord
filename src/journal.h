#ifndef CONCORD_JOURNAL_H_
#define CONCORD_JOURNAL_H_

//
// FILE            journal.h - the on-disk journal: what the broker was told is safe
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
#include <stdbool.h>                     // bool
#include <stdint.h>                      // uint64_t, int64_t



// -----------------------------------------------------------------------------
//
// JournalReader - one reader's place in the journal (each sink has one)
//
typedef struct JournalReader
{
  uint64_t  offset;            // the next entry to read: a logical byte offset, continuous across segments
  uint64_t  segBase;           // the segment fd is open on
  int       fd;                // -1: none open
  char*     buf;               // the last entry read (grows)
  int       bufSize;
} JournalReader;



extern int       journalInit(const char* dir, int64_t maxBytes, int64_t segmentBytes);
extern void      journalClose(void);

//
// journalAppend - returns when the entry is on disk (fdatasync'd), with its offset
//   0: ok   -1: I/O error   -2: the journal is full (maxBytes between the slowest reader and the end)
//
extern int       journalAppend(const char* data, int dataLen, uint64_t* offsetP);
extern int       journalAppendBatch(const char** dataV, const int* dataLenV, int entries, uint64_t* offsetV);

extern uint64_t  journalStart(void);                     // the oldest offset still on disk
extern uint64_t  journalEnd(void);                       // the end of what is on disk (synced)

//
// journalRead - the entry at readerP->offset; waits up to waitMs for one to be written.
//   1: an entry (*dataP, *dataLenP; valid until the next read) and *nextP; readerP->offset is NOT moved: the caller
//      sets it to *nextP once it is done with the entry
//   0: none in time   -1: I/O error or a corrupt entry
//
extern int       journalRead(JournalReader* readerP, int waitMs, char** dataP, int* dataLenP, uint64_t* nextP);

extern void      journalReaderInit(JournalReader* readerP, uint64_t offset);
extern void      journalReaderRelease(JournalReader* readerP);

//
// Cursors - each reader's confirmed position, kept in the journal directory ("cursor.<name>")
//
extern int       journalCursorLoad(const char* name, uint64_t* offsetP);   // 0: found, 1: none yet (start of journal), -1: error
extern int       journalCursorSave(const char* name, uint64_t offset);

//
// journalFileSave - a small file of the journal directory (a cursor, the gaps to fill), whole or not at all
// journalFilePath - its path
//
extern int       journalFileSave(const char* fileName, const char* text, int textLen);
extern char*     journalFilePath(const char* fileName, char* buf, int bufLen);

//
// journalTrim - delete the segments wholly before `offset` (the slowest reader's cursor)
//
extern void      journalTrim(uint64_t offset);

#endif  // CONCORD_JOURNAL_H_
