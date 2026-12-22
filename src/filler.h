#ifndef CONCORD_FILLER_H_
#define CONCORD_FILLER_H_

//
// FILE            filler.h - a gap filled from the broker's history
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



//
// fillerStart - the gaps still to fill (the file "fills" in the journal directory), and the thread that fills them;
// nothing with --noGapFill
//
extern bool     fillerStart(void);
extern void     fillerStop(void);

//
// fillerAdd - a gap to fill: the tenant's history has a hole from `from` to `to`. Kept on disk before the gap's record
// goes into the journal, so that no gap is left unfilled by a crash between the two; the same gap again (its record
// refused with the batch it was in, and closed later) is the one fill, to its later end.
//
extern int      fillerAdd(const char* tenant, int64_t from, int64_t to);

#endif  // CONCORD_FILLER_H_
