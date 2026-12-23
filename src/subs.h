#ifndef CONCORD_SUBS_H_
#define CONCORD_SUBS_H_

//
// FILE            subs.h - the subscription manager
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

#include "corAlloc/CorAlloc.h"           // CorAlloc



//
// subsStart - the subscriptions created (or brought up to date) on the broker, then a thread that checks them;
// called after the receiver is listening, so the first notification has somewhere to go
//
extern bool     subsStart(void);
extern void     subsStop(void);

//
// subsGapTake - the start of the tenant's open gap, and the gap closed; 0 if it has none. The receiver calls it for
// each notification: the gap it returns ends with that notification (a broker that saw its notifications fail may
// drop the next ones for the endpoint's cooldown - so a gap does not end when concord starts, but when a
// notification comes through).
//
extern int64_t  subsGapTake(const char* tenant);

//
// subsGapOpen - a gap opens for the tenant at `from` (kept if one is open from earlier): a notification was refused
// (503, 413, 500) - the broker does not send it again. It closes, as every gap, with the next notification taken in.
//
extern void     subsGapOpen(const char* tenant, int64_t from);

//
// subsSelections - a copy, in allocP, of each selection's selecting members (NGSI-LD: entities, q, geoQ, ...; NGSIv2: its
// subject, entities and condition - a JSON object as text), and whether it is an NGSIv2 one (v2V); returns how many
//
extern int      subsSelections(CorAlloc* allocP, char** jsonV, bool* v2V, int max);

#endif  // CONCORD_SUBS_H_
