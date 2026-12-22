#ifndef CONCORD_ISOTIME_H_
#define CONCORD_ISOTIME_H_

//
// FILE            isoTime.h - ISO 8601 DateTime text to nanoseconds and back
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
#include <stdint.h>                      // int64_t



extern int64_t  isoTimeParse(const char* s);
extern char*    isoTimeRender(int64_t ns, char* buf, int bufLen);

#endif  // CONCORD_ISOTIME_H_
