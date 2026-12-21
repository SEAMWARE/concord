# Writing a sink

A sink is a shared library, `<name>.so`, in `--pluginDir`. It exports one function, `sinkRegister`, and needs only
the header `sink/CornusSink.h` - none of cornus's libraries - so the same `.so` can be loaded by any host that
implements the interface.

## The interface

```c
#include "CornusSink.h"

typedef struct CornusSinkDriver
{
  const char*  alias;              // the plugin's name, e.g. "kafka"
  const char*  version;
  int          abiVersion;         // CORNUS_SINK_ABI_VERSION, as built
  CorArg*      args;               // the sink's options, NULL for none

  void*      (*init)(const char* name, const CornusSinkHost* hostP);
  int        (*write)(void* sinkP, const CornusRecord* recordV, int records);
  void       (*close)(void* sinkP);
} CornusSinkDriver;
```

**`sinkRegister(CornusSinkDriver* driverP)`** fills the driver and returns 0. cornus calls it when it loads the
library, before the command line is parsed, and refuses a sink built for another `abiVersion`.

**`args`** is a table of options (`CorArg`, as in `corArgs/CorArg.h`, terminated by `CORARGS_END`): cornus adds them
to its own, with their environment variables (`CORNUS_<OPTION>`), and fills the variables they point to before
`init`. Name them after the sink (`--kafkaTopic`): every sink's options share one namespace.

**`init(name, hostP)`** - once, after the options are parsed. `name` is the sink's name as `--sinks` gave it;
`hostP->log(severity, sinkName, file, line, function, message)` writes to cornus's log (`'E'`, `'W'`, `'I'`, `'T'`).
Returns the sink's state - passed to `write` and `close` - or NULL, and cornus does not start.

**`write(sinkP, recordV, records)`** - a batch of records, in the order cornus took the notifications in. Called from
one thread, the sink's own; never concurrently with itself.

- Return **0 only when the batch is durable**: written so that a crash of everything after the return loses none of
  it. cornus then moves its cursor past the batch, and never gives it again.
- Return anything else when it is not, or may not be: cornus waits (1 s, doubling to 30 s) and calls `write` again
  with **the same records** - possibly more after them. Never return 0 for part of a batch.
- The records and every string in them are valid during the call only: copy what you keep.

A batch given again may have been partly written the first time. The record's `key` is the same each time: a sink
that can, uses it (or a name derived from the first record's key, as the parquet sink does) to write a retried batch
over its earlier attempt; one that cannot leaves duplicates that a reader removes by key.

**`close(sinkP)`** - once, after the last `write`: flush and release.

## The record

`CornusRecord` - [The record](records.md) describes every member. Times are nanoseconds since the epoch, 0 when
absent; strings are NUL-terminated, NULL when absent. `valueKind` says which value member is set. `sink/cornusRecordJson.c`
renders a record as the JSON the jsonl and kafka sinks write; a sink may compile it in.

## A minimal sink

```c
// countSink.c - counts the records; durable at once, as it keeps nothing
#include <stdio.h>
#include <stdlib.h>
#include "corArgs/CorArg.h"
#include "CornusSink.h"

typedef struct { const CornusSinkHost* hostP; long long n; } CountSink;

static void* countInit(const char* name, const CornusSinkHost* hostP)
{
  CountSink* sP = calloc(1, sizeof(CountSink));
  sP->hostP = hostP;
  return sP;
}

static int countWrite(void* sinkP, const CornusRecord* recordV, int records)
{
  CountSink* sP = sinkP;
  char       msg[64];

  sP->n += records;
  snprintf(msg, sizeof(msg), "%lld records so far", sP->n);
  sP->hostP->log('I', "count", __FILE__, __LINE__, __func__, msg);
  return 0;
}

static void countClose(void* sinkP) { free(sinkP); }

__attribute__((visibility("default"))) int sinkRegister(CornusSinkDriver* driverP)
{
  driverP->alias      = "count";
  driverP->version    = "0.1.0";
  driverP->abiVersion = CORNUS_SINK_ABI_VERSION;
  driverP->args       = NULL;
  driverP->init       = countInit;
  driverP->write      = countWrite;
  driverP->close      = countClose;
  return 0;
}
```

    gcc -O2 -fPIC -fvisibility=hidden -shared -I<cornus>/sink -I<cor-libs> -o count.so countSink.c
    cornus --sinks count --pluginDir . ...

`plugins/jsonl/jsonlSink.c` is a complete sink of about 200 lines; `plugins/parquet/parquetSink.c` and
`plugins/kafka/kafkaSink.c` are the others. The makefile builds a sink in `plugins/<name>/` into `sinks/<name>.so`.

## Testing it

The [tests](testing.md) run cornus against a throwaway broker; a sink of your own goes in `--sinks` beside `jsonl`,
whose file is the reference: the same keys in both.
