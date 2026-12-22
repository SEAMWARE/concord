#ifndef CONCORD_CONCORD_H_
#define CONCORD_CONCORD_H_

//
// FILE            concord.h - the options and the state every part of concord reads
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
#include <stdint.h>                      // int64_t



typedef struct Concord
{
  //
  // Options
  //
  int          port;              // where the notifications come in
  char*        brokerUrl;         // e.g. http://broker:1026 - the NGSI-LD API's base, without /ngsi-ld/v1
  char*        source;            // concord's name for that broker - in every record and in the notification path
  char*        notifyUrl;         // how the broker reaches concord (default http://<hostname>:<port>)
  char*        tenants;           // comma-separated; "" = the default tenant only
  char*        entityTypes;       // comma-separated; "*" (default) = every entity
  char*        ngsi;              // "ld" (default) or "v2": the subscriptions' API, for the selections that do not say
  char*        selectionFile;     // a JSON array of selections (entities, watchedAttributes, q, geoQ) - instead of entityTypes
  char*        jsonldContext;     // the @context the broker compacts the notifications with (the record's short names)
  char*        journalDir;
  int64_t      journalMaxMb;
  int64_t      segmentMb;
  char*        sinks;             // comma-separated sink plugins
  char*        pluginDir;
  int          batchRecords;      // the most records handed to a sink's write at a time
  int          checkInterval;     // seconds between subscription checks
  int          subscriptionTtl;   // seconds; the subscriptions' expiresAt is renewed before it is reached
  int          testJournalDelayMs;  // tests: each journal write waits this long first (a stop's race made wide)
  int          testFillDelayMs;     // tests: each gap's fill waits this long first (a stop in the middle of a fill)
  int          cooldownMs;        // the subscriptions' notification.endpoint.cooldown (TS 104-175 5.2.6.6.1)
  bool         noGapFill;         // fill no gap from the broker's temporal API
  int          gapMarginMs;       // a gap's fill asks for this much more on each side (concord's clock times a gap, the broker's the changes)
  char*        traceLevels;
  char*        logDir;
  bool         logToScreen;

  //
  // State
  //
  volatile bool  stopping;
  int64_t        startedAt;       // ns
} Concord;

extern Concord concord;

#endif  // CONCORD_CONCORD_H_
