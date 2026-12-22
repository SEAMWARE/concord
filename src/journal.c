//
// FILE            journal.c - the on-disk journal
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
// Segments "<base>.jnl" in one directory, <base> the logical offset of the segment's first byte (20 digits, so
// that the names sort as the offsets do). An entry is a 16-byte header - magic, length, CRC-32 of the data,
// zero - and the data. The logical offset runs on across segments: a segment starts where the one before it
// ended.
//
// Group commit: an appender writes under the lock and then waits until a sync covers its end. The first
// appender to find no sync running runs one (outside the lock) for everything written so far; the others
// wait for it. Under load one fdatasync covers many notifications.
//
// At start the newest segment is read through and cut at the first entry that is short or fails its CRC:
// such an entry was being written when the process died, and its notification was never answered.
//
#include <stdio.h>                       // snprintf, rename
#include <stdlib.h>                      // malloc, realloc, free, qsort, strtoull
#include <string.h>                      // strlen, memcpy
#include <errno.h>                       // errno
#include <fcntl.h>                       // open
#include <unistd.h>                      // write, pread, fdatasync, close, ftruncate, unlink
#include <dirent.h>                      // opendir
#include <pthread.h>                     // pthread_mutex_t
#include <time.h>                        // clock_gettime
#include <sys/stat.h>                    // mkdir, fstat
#include <sys/file.h>                    // flock
#include <sys/uio.h>                     // writev
#include <zlib.h>                        // crc32

#include "corLog/corLog.h"               // COR_E, COR_W, COR_I, COR_T

#include "journal.h"                     // Own interface



#define JOURNAL_MAGIC        0x53554e43  // "CNUS", little-endian
#define JOURNAL_HDR_SIZE     16
#define JOURNAL_MAX_ENTRY    (64 * 1024 * 1024)



typedef struct JournalSegment
{
  uint64_t  base;
  uint64_t  size;
} JournalSegment;



static char             journalDir[1024];
static int64_t          journalMaxBytes;
static int64_t          journalSegmentBytes;

static pthread_mutex_t  journalMutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   journalCond  = PTHREAD_COND_INITIALIZER;   // a sync finished (appenders and readers wait on it)

static JournalSegment*  segV         = NULL;     // oldest first; the last is the one written to
static int              segs         = 0;
static int              segSize      = 0;
static int              writeFd      = -1;

static uint64_t         written      = 0;        // the logical end of what was written
static uint64_t         synced       = 0;        // the logical end of what is on disk
static bool             syncing      = false;
static uint64_t         minCursor    = 0;        // the slowest reader, as last trimmed - for the full check



// -----------------------------------------------------------------------------
//
// segPath -
//
static void segPath(uint64_t base, char* buf, int bufLen)
{
  snprintf(buf, bufLen, "%s/%020llu.jnl", journalDir, (unsigned long long) base);
}



// -----------------------------------------------------------------------------
//
// segAdd -
//
static void segAdd(uint64_t base, uint64_t size)
{
  if (segs == segSize)
  {
    segSize = (segSize == 0) ? 16 : segSize * 2;
    segV    = realloc(segV, segSize * sizeof(JournalSegment));
  }

  segV[segs].base = base;
  segV[segs].size = size;
  ++segs;
}



// -----------------------------------------------------------------------------
//
// segCompare -
//
static int segCompare(const void* a, const void* b)
{
  uint64_t aBase = ((const JournalSegment*) a)->base;
  uint64_t bBase = ((const JournalSegment*) b)->base;

  return (aBase < bBase) ? -1 : (aBase > bBase) ? 1 : 0;
}



// -----------------------------------------------------------------------------
//
// dirSync - make a created, renamed or deleted file name durable
//
static void dirSync(void)
{
  int fd = open(journalDir, O_RDONLY | O_DIRECTORY);

  if (fd >= 0)
  {
    fsync(fd);
    close(fd);
  }
}



// -----------------------------------------------------------------------------
//
// segRecover - read the newest segment through; cut it after its last whole entry. Returns its valid size.
//
static int64_t segRecover(uint64_t base)
{
  char path[1100];
  segPath(base, path, sizeof(path));

  int fd = open(path, O_RDWR);
  if (fd < 0)
  {
    COR_E("cannot open journal segment %s: %s", path, strerror(errno));
    return -1;
  }

  struct stat st;
  fstat(fd, &st);

  uint64_t pos     = 0;
  char*    buf     = NULL;
  int      bufSize = 0;

  while (pos + JOURNAL_HDR_SIZE <= (uint64_t) st.st_size)
  {
    uint32_t hdr[4];

    if (pread(fd, hdr, JOURNAL_HDR_SIZE, pos) != JOURNAL_HDR_SIZE)                       break;
    if ((hdr[0] != JOURNAL_MAGIC) || (hdr[1] > JOURNAL_MAX_ENTRY))                        break;
    if (pos + JOURNAL_HDR_SIZE + hdr[1] > (uint64_t) st.st_size)                         break;

    if ((int) hdr[1] > bufSize)
    {
      bufSize = hdr[1];
      buf     = realloc(buf, bufSize);
    }

    if (pread(fd, buf, hdr[1], pos + JOURNAL_HDR_SIZE) != (ssize_t) hdr[1])              break;
    if ((uint32_t) crc32(0, (const Bytef*) buf, hdr[1]) != hdr[2])                       break;

    pos += JOURNAL_HDR_SIZE + hdr[1];
  }

  if (buf != NULL) free(buf);

  if (pos < (uint64_t) st.st_size)
  {
    COR_W("journal segment %s: %llu bytes after the last whole entry cut off (a write the crash interrupted - it was never acknowledged)",
          path, (unsigned long long) (st.st_size - pos));

    if (ftruncate(fd, pos) != 0)
    {
      COR_E("cannot truncate %s: %s", path, strerror(errno));
      close(fd);
      return -1;
    }

    fdatasync(fd);
  }

  close(fd);
  return pos;
}



// -----------------------------------------------------------------------------
//
// segOpenForWrite - open (or create) the segment at `base` for appending
//
static int segOpenForWrite(uint64_t base, bool create)
{
  char path[1100];
  segPath(base, path, sizeof(path));

  int fd = open(path, O_WRONLY | O_APPEND | (create ? (O_CREAT | O_EXCL) : 0), 0640);
  if (fd < 0)
  {
    COR_E("cannot open journal segment %s for writing: %s", path, strerror(errno));
    return -1;
  }

  if (create)
    dirSync();

  return fd;
}



// -----------------------------------------------------------------------------
//
// journalInit -
//
int journalInit(const char* dir, int64_t maxBytes, int64_t segmentBytes)
{
  snprintf(journalDir, sizeof(journalDir), "%s", dir);
  journalMaxBytes     = maxBytes;
  journalSegmentBytes = segmentBytes;

  if ((mkdir(dir, 0750) != 0) && (errno != EEXIST))
  {
    COR_E("cannot create the journal directory %s: %s", dir, strerror(errno));
    return -1;
  }

  //
  // One concord per journal directory: two would write the same segments, cursors and alive file. The lock is held
  // until the process ends (the descriptor is never closed), so a concord that dies releases it.
  //
  char lockPath[1400];
  snprintf(lockPath, sizeof(lockPath), "%s/lock", dir);

  int lockFd = open(lockPath, O_RDWR | O_CREAT | O_CLOEXEC, 0640);
  if (lockFd < 0)
  {
    COR_E("cannot open the journal's lock file %s: %s", lockPath, strerror(errno));
    return -1;
  }

  if (flock(lockFd, LOCK_EX | LOCK_NB) != 0)
  {
    if (errno == EWOULDBLOCK)
      COR_E("the journal directory %s is in use by another concord (it holds %s): one journal, one concord", dir, lockPath);
    else
      COR_E("cannot lock the journal's lock file %s: %s", lockPath, strerror(errno));
    close(lockFd);
    return -1;
  }

  DIR* dirP = opendir(dir);
  if (dirP == NULL)
  {
    COR_E("cannot open the journal directory %s: %s", dir, strerror(errno));
    return -1;
  }

  struct dirent* entryP;
  while ((entryP = readdir(dirP)) != NULL)
  {
    int len = strlen(entryP->d_name);

    if ((len != 24) || (strcmp(&entryP->d_name[20], ".jnl") != 0))
      continue;

    char path[1400];
    snprintf(path, sizeof(path), "%s/%s", dir, entryP->d_name);

    struct stat st;
    if (stat(path, &st) != 0)
      continue;

    segAdd(strtoull(entryP->d_name, NULL, 10), st.st_size);
  }
  closedir(dirP);

  qsort(segV, segs, sizeof(JournalSegment), segCompare);

  if (segs == 0)
  {
    segAdd(0, 0);
    writeFd = segOpenForWrite(0, true);
  }
  else
  {
    JournalSegment* lastP = &segV[segs - 1];
    int64_t         size  = segRecover(lastP->base);

    if (size < 0)
      return -1;

    lastP->size = size;
    writeFd     = segOpenForWrite(lastP->base, false);
  }

  if (writeFd < 0)
    return -1;

  written   = segV[segs - 1].base + segV[segs - 1].size;
  synced    = written;
  minCursor = segV[0].base;

  COR_I("journal %s: %d segment(s), offsets %llu to %llu", dir, segs, (unsigned long long) segV[0].base, (unsigned long long) written);
  return 0;
}



// -----------------------------------------------------------------------------
//
// journalClose -
//
void journalClose(void)
{
  pthread_mutex_lock(&journalMutex);

  if (writeFd >= 0)
  {
    fdatasync(writeFd);
    close(writeFd);
    writeFd = -1;
  }

  pthread_mutex_unlock(&journalMutex);
}



// -----------------------------------------------------------------------------
//
// segRoll - start a new segment at `written` (journalMutex held, no sync running)
//
static int segRoll(void)
{
  if (fdatasync(writeFd) != 0)
  {
    COR_E("fdatasync of the journal failed: %s", strerror(errno));
    return -1;
  }

  close(writeFd);
  synced = written;

  writeFd = segOpenForWrite(written, true);
  if (writeFd < 0)
    return -1;

  segAdd(written, 0);
  return 0;
}



// -----------------------------------------------------------------------------
//
// journalAppendBatch - write `entries` entries, then one sync for all of them
//
// The receiver's journal thread hands over everything that arrived while the previous sync ran, so one
// fdatasync covers them all. offsetV (may be NULL) gets each entry's offset. Returns as journalAppend; on -2
// (full) nothing was written, on -1 the entries before the failing one may be in the journal, unacknowledged:
// a broker that sends them again makes duplicates, never a loss.
//
int journalAppendBatch(const char** dataV, const int* dataLenV, int entries, uint64_t* offsetV)
{
  int64_t total = 0;

  for (int ix = 0; ix < entries; ix++)
  {
    if (dataLenV[ix] > JOURNAL_MAX_ENTRY)
      return -1;
    total += JOURNAL_HDR_SIZE + dataLenV[ix];
  }

  pthread_mutex_lock(&journalMutex);

  if ((int64_t) (written + total - minCursor) > journalMaxBytes)
  {
    pthread_mutex_unlock(&journalMutex);
    return -2;
  }

  //
  // Writes go to the fd a sync may be running on - fine, the sync covers what it covers. A segment roll is
  // not: it closes that fd. So no roll while a sync runs.
  //
  while (syncing)
    pthread_cond_wait(&journalCond, &journalMutex);

  for (int ix = 0; ix < entries; ix++)
  {
    int64_t      entrySize = JOURNAL_HDR_SIZE + dataLenV[ix];
    uint32_t     hdr[4]    = { JOURNAL_MAGIC, (uint32_t) dataLenV[ix], (uint32_t) crc32(0, (const Bytef*) dataV[ix], dataLenV[ix]), 0 };
    struct iovec iov[2]    = { { hdr, JOURNAL_HDR_SIZE }, { (void*) dataV[ix], dataLenV[ix] } };

    if ((segV[segs - 1].size > 0) && ((int64_t) (segV[segs - 1].size + entrySize) > journalSegmentBytes))
    {
      if (segRoll() != 0)
      {
        pthread_mutex_unlock(&journalMutex);
        return -1;
      }
    }

    ssize_t n = writev(writeFd, iov, 2);
    if (n != entrySize)
    {
      //
      // A partial write leaves bytes that recovery would cut - but this process goes on appending after
      // them. Cut them now, so the next entry starts where the segment's valid part ends.
      //
      COR_E("journal write failed (%zd of %lld bytes): %s", n, (long long) entrySize, strerror(errno));
      if ((n > 0) && (ftruncate(writeFd, segV[segs - 1].size) != 0))
        COR_E("cannot cut the partial entry off the journal: %s", strerror(errno));

      pthread_mutex_unlock(&journalMutex);
      return -1;
    }

    if (offsetV != NULL)
      offsetV[ix] = written;

    written             += entrySize;
    segV[segs - 1].size += entrySize;
  }

  uint64_t myEnd = written;

  //
  // Group commit - with one journal thread there is no one to share the sync with, but other appenders
  // (journalAppend) may exist
  //
  int rc = 0;
  while (synced < myEnd)
  {
    if (syncing == false)
    {
      syncing         = true;
      uint64_t target = written;
      int      fd     = writeFd;

      pthread_mutex_unlock(&journalMutex);
      int syncRc = fdatasync(fd);
      pthread_mutex_lock(&journalMutex);

      syncing = false;
      if (syncRc == 0)
        synced = target;
      else
      {
        COR_E("fdatasync of the journal failed: %s", strerror(errno));
        rc = -1;
      }

      pthread_cond_broadcast(&journalCond);

      if (rc != 0)
        break;
    }
    else
      pthread_cond_wait(&journalCond, &journalMutex);
  }

  pthread_mutex_unlock(&journalMutex);
  return rc;
}



// -----------------------------------------------------------------------------
//
// journalAppend - one entry
//
int journalAppend(const char* data, int dataLen, uint64_t* offsetP)
{
  return journalAppendBatch(&data, &dataLen, 1, offsetP);
}



// -----------------------------------------------------------------------------
//
// journalStart -
//
uint64_t journalStart(void)
{
  pthread_mutex_lock(&journalMutex);
  uint64_t start = segV[0].base;
  pthread_mutex_unlock(&journalMutex);

  return start;
}



// -----------------------------------------------------------------------------
//
// journalEnd -
//
uint64_t journalEnd(void)
{
  pthread_mutex_lock(&journalMutex);
  uint64_t end = synced;
  pthread_mutex_unlock(&journalMutex);

  return end;
}



// -----------------------------------------------------------------------------
//
// journalReaderInit -
//
void journalReaderInit(JournalReader* readerP, uint64_t offset)
{
  readerP->offset  = offset;
  readerP->segBase = 0;
  readerP->fd      = -1;
  readerP->buf     = NULL;
  readerP->bufSize = 0;
}



// -----------------------------------------------------------------------------
//
// journalReaderRelease -
//
void journalReaderRelease(JournalReader* readerP)
{
  if (readerP->fd >= 0)      close(readerP->fd);
  if (readerP->buf != NULL)  free(readerP->buf);

  readerP->fd  = -1;
  readerP->buf = NULL;
}



// -----------------------------------------------------------------------------
//
// journalRead -
//
int journalRead(JournalReader* readerP, int waitMs, char** dataP, int* dataLenP, uint64_t* nextP)
{
  pthread_mutex_lock(&journalMutex);

  if (synced <= readerP->offset)
  {
    struct timespec until;
    clock_gettime(CLOCK_REALTIME, &until);
    until.tv_sec  += waitMs / 1000;
    until.tv_nsec += (waitMs % 1000) * 1000000L;
    if (until.tv_nsec >= 1000000000L)
    {
      until.tv_sec  += 1;
      until.tv_nsec -= 1000000000L;
    }

    while (synced <= readerP->offset)
    {
      if (pthread_cond_timedwait(&journalCond, &journalMutex, &until) != 0)
      {
        pthread_mutex_unlock(&journalMutex);
        return 0;
      }
    }
  }

  //
  // The segment holding the offset: the last one whose base is not after it
  //
  uint64_t segBase = 0;
  bool     found   = false;
  for (int ix = segs - 1; ix >= 0; --ix)
  {
    if (segV[ix].base <= readerP->offset)
    {
      if (readerP->offset < segV[ix].base + segV[ix].size)
      {
        segBase = segV[ix].base;
        found   = true;
      }
      break;
    }
  }

  pthread_mutex_unlock(&journalMutex);

  if (found == false)
  {
    COR_E("journal offset %llu is in no segment (trimmed, or not an entry boundary)", (unsigned long long) readerP->offset);
    return -1;
  }

  if ((readerP->fd < 0) || (readerP->segBase != segBase))
  {
    if (readerP->fd >= 0)
      close(readerP->fd);

    char path[1100];
    segPath(segBase, path, sizeof(path));

    readerP->fd      = open(path, O_RDONLY);
    readerP->segBase = segBase;

    if (readerP->fd < 0)
    {
      COR_E("cannot open journal segment %s: %s", path, strerror(errno));
      return -1;
    }
  }

  uint64_t pos = readerP->offset - segBase;
  uint32_t hdr[4];

  if ((pread(readerP->fd, hdr, JOURNAL_HDR_SIZE, pos) != JOURNAL_HDR_SIZE) || (hdr[0] != JOURNAL_MAGIC) || (hdr[1] > JOURNAL_MAX_ENTRY))
  {
    COR_E("corrupt journal entry header at offset %llu", (unsigned long long) readerP->offset);
    return -1;
  }

  if ((int) hdr[1] + 1 > readerP->bufSize)
  {
    readerP->bufSize = hdr[1] + 1;
    readerP->buf     = realloc(readerP->buf, readerP->bufSize);
  }

  if (pread(readerP->fd, readerP->buf, hdr[1], pos + JOURNAL_HDR_SIZE) != (ssize_t) hdr[1])
  {
    COR_E("short read of the journal entry at offset %llu", (unsigned long long) readerP->offset);
    return -1;
  }

  if ((uint32_t) crc32(0, (const Bytef*) readerP->buf, hdr[1]) != hdr[2])
  {
    COR_E("journal entry at offset %llu fails its CRC", (unsigned long long) readerP->offset);
    return -1;
  }

  readerP->buf[hdr[1]] = 0;    // the data can be parsed as text in place

  *dataP    = readerP->buf;
  *dataLenP = hdr[1];
  *nextP    = readerP->offset + JOURNAL_HDR_SIZE + hdr[1];

  return 1;
}



// -----------------------------------------------------------------------------
//
// journalCursorLoad -
//
int journalCursorLoad(const char* name, uint64_t* offsetP)
{
  char path[1400];
  snprintf(path, sizeof(path), "%s/cursor.%s", journalDir, name);

  FILE* fP = fopen(path, "r");
  if (fP == NULL)
  {
    if (errno == ENOENT)
    {
      *offsetP = journalStart();
      return 1;
    }

    COR_E("cannot read the cursor %s: %s", path, strerror(errno));
    return -1;
  }

  unsigned long long offset;
  int                n = fscanf(fP, "%llu", &offset);
  fclose(fP);

  if (n != 1)
  {
    COR_E("the cursor %s holds no offset", path);
    return -1;
  }

  *offsetP = offset;
  return 0;
}



// -----------------------------------------------------------------------------
//
// journalCursorSave - write to a temporary file, sync it, rename it over the cursor: never a half-written cursor
//
int journalCursorSave(const char* name, uint64_t offset)
{
  char fileName[300];
  char text[32];

  snprintf(fileName, sizeof(fileName), "cursor.%s", name);

  int len = snprintf(text, sizeof(text), "%llu\n", (unsigned long long) offset);
  return journalFileSave(fileName, text, len);
}



// -----------------------------------------------------------------------------
//
// journalFileSave - a small file of the journal directory, whole or not at all: a temporary file, synced, renamed
//
int journalFileSave(const char* fileName, const char* text, int textLen)
{
  char path[1400];
  char tmpPath[1400];

  snprintf(path,    sizeof(path),    "%s/%s",     journalDir, fileName);
  snprintf(tmpPath, sizeof(tmpPath), "%s/%s.tmp", journalDir, fileName);

  int fd = open(tmpPath, O_WRONLY | O_CREAT | O_TRUNC, 0640);
  if (fd < 0)
  {
    COR_E("cannot write %s: %s", tmpPath, strerror(errno));
    return -1;
  }

  if ((write(fd, text, textLen) != textLen) || (fdatasync(fd) != 0))
  {
    COR_E("cannot write %s: %s", tmpPath, strerror(errno));
    close(fd);
    return -1;
  }
  close(fd);

  if (rename(tmpPath, path) != 0)
  {
    COR_E("cannot rename %s: %s", tmpPath, strerror(errno));
    return -1;
  }

  dirSync();
  return 0;
}



// -----------------------------------------------------------------------------
//
// journalFilePath - a file of the journal directory, its path
//
char* journalFilePath(const char* fileName, char* buf, int bufLen)
{
  snprintf(buf, bufLen, "%s/%s", journalDir, fileName);
  return buf;
}



// -----------------------------------------------------------------------------
//
// journalTrim -
//
void journalTrim(uint64_t offset)
{
  pthread_mutex_lock(&journalMutex);

  minCursor = offset;

  int gone = 0;
  while ((gone < segs - 1) && (segV[gone].base + segV[gone].size <= offset))
  {
    char path[1100];
    segPath(segV[gone].base, path, sizeof(path));

    if (unlink(path) != 0)
      COR_W("cannot delete the journal segment %s: %s", path, strerror(errno));

    ++gone;
  }

  if (gone > 0)
  {
    memmove(segV, &segV[gone], (segs - gone) * sizeof(JournalSegment));
    segs -= gone;
  }

  pthread_mutex_unlock(&journalMutex);

  if (gone > 0)
    dirSync();
}
