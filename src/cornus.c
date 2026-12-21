//
// FILE            cornus.c - main: NGSI-LD history into data sinks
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
// The order of the start matters:
//   the journal       first - everything after it writes to it or reads from it
//   the sinks         init'd and their delivery threads started (they wait for entries)
//   the receiver      listening BEFORE any subscription exists, so the first notification has somewhere to go
//   the subscriptions created or brought up to date, then checked every --checkInterval
//
// SIGINT / SIGTERM: the subscriptions are left on the broker (they expire; the next run takes them up), the
// receiver stops taking notifications and answers the queued ones, the sinks finish the batch they are in.
//
#include <stdio.h>                       // fprintf
#include <stdlib.h>                      // getenv, exit
#include <string.h>                      // strrchr
#include <signal.h>                      // sigset_t, sigwait

#include "corArgs/corArgs.h"             // CorArg, corArgsInit, corArgsParse
#include "corArgs/corArgsAdd.h"          // corArgsAdd
#include "corArgs/corArgsPeek.h"         // corArgsPeek
#include "corArgs/corArgsBuiltins.h"     // corArgsBuiltinVerbose
#include "corLog/corLog.h"               // COR_E, COR_I
#include "corLog/corLogInit.h"           // corLogInit
#include "corRest/corRestClient.h"       // corRestClientInit

#include "CornusSink.h"                  // CORNUS_SINK_ABI_VERSION
#include "version.h"                     // CORNUS_VERSION
#include "cornus.h"                      // Cornus
#include "journal.h"                     // journalInit, journalClose
#include "receiver.h"                    // receiverStart, receiverStop, nowNs
#include "sinks.h"                       // sinksLoad, sinksStart, sinksStop
#include "subs.h"                        // subsStart, subsStop



Cornus cornus;



static bool versionOnly = false;

static CorArg optionV[] =
{
  CORARGS_SEPARATOR("The broker"),
  { "--version",         "-V",    CorArgBool,     _vp &versionOnly,            CorArgOpt, _vp false,            _vp false, _vp true,  "print the version and exit" },
  { "--brokerUrl",       "-b",    CorArgString,   _vp &cornus.brokerUrl,       CorArgReq, NULL,                 NULL,     NULL,          "the NGSI-LD broker's base URL, without /ngsi-ld/v1 (http://broker:1026)" },
  { "--source",          NULL,    CorArgString,   _vp &cornus.source,          CorArgOpt, _vp "broker",         NULL,     NULL,          "cornus's name for that broker: in every record, and in the notification path /notify/<source>" },
  { "--tenants",         NULL,    CorArgString,   _vp &cornus.tenants,         CorArgOpt, _vp "",               NULL,     NULL,          "comma-separated tenants; '-' is the default tenant (empty: the default tenant only)" },
  { "--entityTypes",     "-t",    CorArgString,   _vp &cornus.entityTypes,     CorArgOpt, _vp "*",              NULL,     NULL,          "the entity types whose history is kept, comma-separated; '*' every entity" },
  { "--ngsi",            NULL,    CorArgString,   _vp &cornus.ngsi,            CorArgOpt, _vp "ld",             NULL,     NULL,          "the subscriptions' API: ld (NGSI-LD) or v2 (NGSIv2) - for --entityTypes, and the selections that have no \"ngsi\" member" },
  { "--selectionFile",   NULL,    CorArgString,   _vp &cornus.selectionFile,   CorArgOpt, NULL,                 NULL,     NULL,          "a JSON array of selections (entities, watchedAttributes, q, geoQ, ...), one subscription each - instead of --entityTypes" },
  { "--jsonldContext",   NULL,    CorArgString,   _vp &cornus.jsonldContext,   CorArgOpt, NULL,                 NULL,     NULL,          "the @context (URL) of the selections' names, and of the records' short names" },
  { "--checkInterval",   NULL,    CorArgDuration, _vp &cornus.checkInterval,   CorArgOpt, _vp 30,               _vp 1,    _vp 86400,     "how often the subscriptions are read back (seconds, or ISO 8601: PT1M)" },
  { "--cooldown",        NULL,    CorArgInt,      _vp &cornus.cooldownMs,      CorArgOpt, _vp 1000,             _vp 1,    _vp 3600000,   "the subscriptions' endpoint.cooldown (ms): after a failed notification the broker sends none for this long - the changes of that time are lost to the history (a gap)" },
  { "--subscriptionTtl", NULL,    CorArgDuration, _vp &cornus.subscriptionTtl, CorArgOpt, _vp 86400,            _vp 60,   _vp 31536000,  "the subscriptions' lifetime (expiresAt), renewed while cornus runs" },

  CORARGS_SEPARATOR("Notifications"),
  { "--port",            "-p",    CorArgInt,      _vp &cornus.port,            CorArgOpt, _vp 8668,             _vp 1,    _vp 65535,     "the port the notifications come in on" },
  { "--notifyUrl",       NULL,    CorArgString,   _vp &cornus.notifyUrl,       CorArgOpt, NULL,                 NULL,     NULL,          "how the broker reaches cornus (default http://<hostname>:<port>)" },

  CORARGS_SEPARATOR("The journal"),
  { "--journalDir",      "-j",    CorArgString,   _vp &cornus.journalDir,      CorArgOpt, _vp "/var/lib/cornus", NULL,    NULL,          "the journal's directory" },
  { "--journalMaxMb",    NULL,    CorArgLong,     _vp &cornus.journalMaxMb,    CorArgOpt, _vp 10240,            _vp 1,    _vp 16777216,  "the most the journal holds (MiB) before notifications are refused (503): the slowest sink's backlog" },
  { "--segmentMb",       NULL,    CorArgLong,     _vp &cornus.segmentMb,       CorArgOpt, _vp 64,               _vp 1,    _vp 4096,      "the size of a journal segment file (MiB)" },

  CORARGS_SEPARATOR("The sinks"),
  { "--sinks",           "-s",    CorArgString,   _vp &cornus.sinks,           CorArgOpt, NULL,                 NULL,     NULL,          "the sink plugins, comma-separated (kafka, parquet, jsonl, ...)" },
  { "--pluginDir",       NULL,    CorArgString,   _vp &cornus.pluginDir,       CorArgOpt, _vp CORNUS_PLUGIN_DIR,      NULL, NULL,     "where the sink plugins (<name>.so) are" },
  { "--batchRecords",    NULL,    CorArgInt,      _vp &cornus.batchRecords,    CorArgOpt, _vp 5000,             _vp 1,    _vp 1000000,   "the most records a sink is given at a time" },

  CORARGS_SEPARATOR("Logging"),
  { "--testJournalDelay", NULL,   CorArgInt,      _vp &cornus.testJournalDelayMs, CorArgHid, _vp 0,           _vp 0,    _vp 10000,     "tests: each journal write waits this long first (ms)" },
  { "--logDir",          NULL,    CorArgString,   _vp &cornus.logDir,          CorArgOpt, _vp "/tmp",           NULL,     NULL,          "the log file's directory" },
  { "--logToScreen",     "-fg",   CorArgBool,     _vp &cornus.logToScreen,     CorArgOpt, _vp false,            _vp false, _vp true,     "log to stdout as well" },
  { "--traceLevels",     NULL,    CorArgString,   _vp &cornus.traceLevels,     CorArgOpt, _vp "",               NULL,     NULL,          "trace levels (debug build): 10 the receiver, 20 the sinks, 30 the subscriptions" },
  CORARGS_END
};



// -----------------------------------------------------------------------------
//
// peek - an option's value before the parse: the command line, else its environment variable
//
static char* peek(int argC, char* argV[], const char* longName, const char* envName, char* def)
{
  char* value = corArgsPeek(argC, argV, optionV, (char*) longName);

  if (value == NULL)
    value = getenv(envName);

  return (value != NULL) ? value : def;
}



// -----------------------------------------------------------------------------
//
// main -
//
int main(int argC, char* argV[])
{
  char* progName = strrchr(argV[0], '/');
  progName = (progName != NULL) ? progName + 1 : argV[0];

  if (corArgsInit(progName, optionV, "CORNUS") != CorArgsOk)
  {
    fprintf(stderr, "%s: corArgsInit failed\n", progName);
    return 1;
  }

  //
  // --version: before anything else, as --brokerUrl is required
  //
  if ((corArgsPeek(argC, argV, optionV, "--version") != NULL) || (corArgsPeek(argC, argV, optionV, "-V") != NULL))
  {
    printf("cornus %s\ncommit: %s\nsink ABI: %d\n", CORNUS_VERSION, CORNUS_GIT_COMMIT, CORNUS_SINK_ABI_VERSION);
    return 0;
  }

  //
  // The sinks bring options of their own: loaded before the parse
  //
  char* sinkList  = peek(argC, argV, "--sinks",     "CORNUS_SINKS",     NULL);
  char* pluginDir = peek(argC, argV, "--pluginDir", "CORNUS_PLUGINDIR", CORNUS_PLUGIN_DIR);

  if (sinksLoad(sinkList, pluginDir) == false)
    return 1;

  CorArgsStatus ks = corArgsParse(argC, argV);
  if (ks != CorArgsOk)
  {
    fprintf(stderr, "%s: %s\n", progName, corArgsStatus(ks));
    return 1;
  }

  if (corLogInit(progName, cornus.logDir, cornus.logToScreen, NULL, cornus.traceLevels, corArgsBuiltinVerbose, false) != 0)
  {
    fprintf(stderr, "%s: corLogInit failed\n", progName);
    return 1;
  }

  COR_I("cornus %s starting: broker %s, source '%s'", CORNUS_VERSION, cornus.brokerUrl, cornus.source);
  cornus.startedAt = nowNs();

  //
  // SIGINT and SIGTERM are taken by sigwait below, in this thread: blocked before any thread starts, so none
  // of them gets them
  //
  sigset_t sigs;
  sigemptyset(&sigs);
  sigaddset(&sigs, SIGINT);
  sigaddset(&sigs, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &sigs, NULL);
  signal(SIGPIPE, SIG_IGN);

  if (journalInit(cornus.journalDir, cornus.journalMaxMb * 1024 * 1024, cornus.segmentMb * 1024 * 1024) != 0)
    return 1;

  corRestClientInit(8, 30, "cornus/" CORNUS_VERSION);

  if (sinksStart() == false)
    return 1;

  if (receiverStart() == false)
    return 1;

  if (subsStart() == false)
  {
    COR_E("the broker %s refused the subscriptions - see above", cornus.brokerUrl);
    cornus.stopping = true;
    receiverStop();
    sinksStop();
    journalClose();
    return 1;
  }

  int sig;
  sigwait(&sigs, &sig);

  COR_I("signal %d: stopping", sig);
  cornus.stopping = true;

  subsStop();
  receiverStop();
  sinksStop();
  journalClose();

  COR_I("cornus stopped");
  return 0;
}
