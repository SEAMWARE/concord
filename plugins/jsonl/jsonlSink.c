//
// FILE            jsonlSink.c - the jsonl sink: one JSON record per line, in a file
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
// For looking at what concord makes of a broker's notifications, for tests, and for any tool that reads JSON
// lines (Spark reads them too: spark.read.json). A batch is written and fdatasync'd before write returns 0.
//
#include <stdio.h>                       // snprintf
#include <stdlib.h>                      // calloc, free
#include <string.h>                      // strerror
#include <errno.h>                       // errno
#include <fcntl.h>                       // open
#include <unistd.h>                      // write, fdatasync, close

#include "corArgs/CorArg.h"              // CorArg, CORARGS_END

#include "ConcordSink.h"                  // ConcordSinkDriver, ConcordRecord
#include "concordRecordJson.h"            // concordRecordJson



typedef struct JsonlSink
{
  char                   name[64];
  const ConcordSinkHost*  hostP;
  int                    fd;
  ConcordJsonBuf          buf;
} JsonlSink;



static char* jsonlFile      = NULL;
static char* jsonlFailWhile = NULL;

static CorArg jsonlArgV[] =
{
  CORARGS_SEPARATOR("The jsonl sink"),
  { "--jsonlFile",      NULL, CorArgString, (void*) &jsonlFile,      CorArgOpt, (void*) "/var/lib/concord/records.jsonl", NULL, NULL, "the file the records are appended to, one JSON object per line" },
  { "--jsonlFailWhile", NULL, CorArgString, (void*) &jsonlFailWhile, CorArgHid, NULL,                                    NULL, NULL, "tests: while this file exists every write fails (a sink that is down)" },
  CORARGS_END
};



// -----------------------------------------------------------------------------
//
// sinkLog -
//
static void sinkLog(JsonlSink* sP, int severity, const char* funcName, int lineNo, const char* msg)
{
  sP->hostP->log(severity, sP->name, __FILE__, lineNo, funcName, msg);
}



// -----------------------------------------------------------------------------
//
// jsonlInit -
//
static void* jsonlInit(const char* name, const ConcordSinkHost* hostP)
{
  JsonlSink* sP = calloc(1, sizeof(JsonlSink));
  char       msg[1200];

  snprintf(sP->name, sizeof(sP->name), "%s", name);
  sP->hostP = hostP;
  concordJsonBufInit(&sP->buf);

  sP->fd = open(jsonlFile, O_WRONLY | O_CREAT | O_APPEND, 0640);
  if (sP->fd < 0)
  {
    snprintf(msg, sizeof(msg), "cannot open %s: %s", jsonlFile, strerror(errno));
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
    free(sP);
    return NULL;
  }

  snprintf(msg, sizeof(msg), "records go to %s", jsonlFile);
  sinkLog(sP, 'I', __FUNCTION__, __LINE__, msg);

  return sP;
}



// -----------------------------------------------------------------------------
//
// jsonlWrite -
//
static int jsonlWrite(void* sinkP, const ConcordRecord* recordV, int records)
{
  JsonlSink* sP = (JsonlSink*) sinkP;
  char       msg[512];

  if ((jsonlFailWhile != NULL) && (access(jsonlFailWhile, F_OK) == 0))
  {
    snprintf(msg, sizeof(msg), "%d record(s) not written: %s exists (--jsonlFailWhile)", records, jsonlFailWhile);
    sinkLog(sP, 'W', __FUNCTION__, __LINE__, msg);
    return -1;
  }

  sP->buf.len = 0;
  for (int ix = 0; ix < records; ix++)
  {
    concordRecordJson(&sP->buf, &recordV[ix]);
    concordJsonNewline(&sP->buf);
  }

  //
  // All of it, then the sync. A short write leaves a partial batch in the file; it comes again whole (the host
  // retries), so the file has those lines twice - a duplicate, which the key shows.
  //
  int done = 0;
  while (done < sP->buf.len)
  {
    ssize_t n = write(sP->fd, &sP->buf.buf[done], sP->buf.len - done);

    if (n <= 0)
    {
      snprintf(msg, sizeof(msg), "write failed after %d of %d bytes: %s", done, sP->buf.len, strerror(errno));
      sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
      return -1;
    }

    done += n;
  }

  if (fdatasync(sP->fd) != 0)
  {
    snprintf(msg, sizeof(msg), "fdatasync failed: %s", strerror(errno));
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
    return -1;
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// jsonlClose -
//
static void jsonlClose(void* sinkP)
{
  JsonlSink* sP = (JsonlSink*) sinkP;

  if (sP->fd >= 0)
  {
    fdatasync(sP->fd);
    close(sP->fd);
  }

  concordJsonBufRelease(&sP->buf);
  free(sP);
}



// -----------------------------------------------------------------------------
//
// sinkRegister - the one symbol concord looks for
//
__attribute__((visibility("default"))) int sinkRegister(ConcordSinkDriver* driverP)
{
  driverP->alias      = "jsonl";
  driverP->version    = "0.1.0";
  driverP->abiVersion = CONCORD_SINK_ABI_VERSION;
  driverP->args       = jsonlArgV;
  driverP->init       = jsonlInit;
  driverP->write      = jsonlWrite;
  driverP->close      = jsonlClose;

  return 0;
}
