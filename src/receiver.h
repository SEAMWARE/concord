#ifndef CONCORD_RECEIVER_H_
#define CONCORD_RECEIVER_H_

//
// FILE            receiver.h - the notification listener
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



extern bool     receiverStart(void);
extern void     receiverStop(void);

//
// receiverGap - put a gap record in the journal: the history of (source, tenant) has a hole from gapFrom to now
//
extern int      receiverGap(const char* tenant, int64_t gapFrom);

extern int64_t  nowNs(void);

#endif  // CONCORD_RECEIVER_H_
