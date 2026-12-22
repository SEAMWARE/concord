#ifndef CONCORD_BROKER_H_
#define CONCORD_BROKER_H_

//
// FILE            broker.h - requests to the broker's API (NGSI-LD, NGSIv2)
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

#include "corAlloc/CorAlloc.h"           // CorAlloc
#include "corRest/CorRestVerb.h"         // CorRestVerb
#include "corTree/CorNode.h"             // CorNode



// -----------------------------------------------------------------------------
//
// BrokerAnswer -
//
typedef struct BrokerAnswer
{
  int       status;               // 0: no answer
  CorNode*  body;                 // parsed, in allocP; NULL if none or not JSON
  char*     text;
  char*     location;             // the Location header, in allocP; NULL if none
} BrokerAnswer;



//
// brokerRequest - one request to the broker's API (v2: NGSIv2's). The path, with its query string, follows the API's
// base; the answer and its body are in allocP. false: the broker did not answer.
//
extern bool brokerRequest(CorAlloc* allocP, bool v2, CorRestVerb verb, const char* path, const char* tenant, const char* body, BrokerAnswer* answerP);

#endif  // CONCORD_BROKER_H_
