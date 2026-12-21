//
// FILE            isoTime.c - ISO 8601 DateTime text to nanoseconds and back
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
#include <stdio.h>                       // snprintf
#include <time.h>                        // struct tm, timegm, gmtime_r

#include "isoTime.h"                     // Own interface



// -----------------------------------------------------------------------------
//
// digits - n decimal digits at s; -1 if any is not one
//
static int digits(const char* s, int n)
{
  int v = 0;

  for (int ix = 0; ix < n; ix++)
  {
    if ((s[ix] < '0') || (s[ix] > '9'))
      return -1;
    v = v * 10 + (s[ix] - '0');
  }

  return v;
}



// -----------------------------------------------------------------------------
//
// isoTimeParse - YYYY-MM-DDThh:mm:ss[.f...](Z|+hh:mm|-hh:mm) -> ns since the epoch; 0 if it is not that
//
int64_t isoTimeParse(const char* s)
{
  if (s == NULL)
    return 0;

  int year  = digits(&s[0], 4);
  int month = digits(&s[5], 2);
  int day   = digits(&s[8], 2);
  int hour  = digits(&s[11], 2);
  int min   = digits(&s[14], 2);
  int sec   = digits(&s[17], 2);

  if ((year < 0) || (s[4] != '-') || (month < 1) || (s[7] != '-') || (day < 1) || ((s[10] != 'T') && (s[10] != ' ')) ||
      (hour < 0) || (s[13] != ':') || (min < 0) || (s[16] != ':') || (sec < 0))
    return 0;

  const char* p    = &s[19];
  int64_t     frac = 0;

  if (*p == '.')
  {
    int64_t scale = 100000000;   // the first fraction digit is tenths: 10^8 ns

    ++p;
    while ((*p >= '0') && (*p <= '9'))
    {
      frac  += (*p - '0') * scale;
      scale /= 10;
      ++p;
    }
  }

  int offsetSec = 0;
  if ((*p == '+') || (*p == '-'))
  {
    int oh = digits(&p[1], 2);
    int om = (p[3] == ':') ? digits(&p[4], 2) : digits(&p[3], 2);

    if ((oh < 0) || (om < 0))
      return 0;

    offsetSec = (oh * 3600 + om * 60) * ((*p == '-') ? -1 : 1);
  }
  else if ((*p != 'Z') && (*p != 0))
    return 0;

  struct tm tm = { 0 };
  tm.tm_year = year - 1900;
  tm.tm_mon  = month - 1;
  tm.tm_mday = day;
  tm.tm_hour = hour;
  tm.tm_min  = min;
  tm.tm_sec  = sec;

  int64_t t = (int64_t) timegm(&tm) - offsetSec;

  return t * 1000000000LL + frac;
}



// -----------------------------------------------------------------------------
//
// isoTimeRender - ns -> YYYY-MM-DDThh:mm:ss.ffffffZ (microseconds); buf at least 28 bytes
//
char* isoTimeRender(int64_t ns, char* buf, int bufLen)
{
  time_t    t  = (time_t) (ns / 1000000000LL);
  int64_t   us = (ns % 1000000000LL) / 1000;
  struct tm tm;

  if (us < 0)
  {
    us += 1000000;
    t  -= 1;
  }

  gmtime_r(&t, &tm);
  snprintf(buf, bufLen, "%04d-%02d-%02dT%02d:%02d:%02d.%06lldZ",
           tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, (long long) us);

  return buf;
}
