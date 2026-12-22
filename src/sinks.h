#ifndef CONCORD_SINKS_H_
#define CONCORD_SINKS_H_

//
// FILE            sinks.h - the sink plugins: loaded, fed from the journal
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



//
// sinksLoad - dlopen each plugin of the comma-separated list, register it, add its options (before corArgsParse)
//
extern bool  sinksLoad(const char* sinkList, const char* pluginDir);

//
// sinksStart - init each sink (after corArgsParse) and start its delivery thread
//
extern bool  sinksStart(void);

//
// sinksStop - stop the delivery threads (each finishes the write it is in), close the sinks
//
extern void  sinksStop(void);

//
// sinksHealth - the sinks' state as a JSON array, for GET /health; returns the length written
//
extern int   sinksHealth(char* buf, int bufSize);

#endif  // CONCORD_SINKS_H_
