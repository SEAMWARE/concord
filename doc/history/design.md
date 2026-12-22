# How the design came to be

The [design](../design.md) as it is; this page is how it got there, for whoever wonders why. Dates are those of the
changes.

## 2026-12-22 - the name

The project was started under the working name **cornus** (Cygnus + Kafnus + cor) and named **concord** on
2026-12-22: the repository (SEAMWARE/cornus became SEAMWARE/concord), the program, its `CONCORD_*` variables, the
sink interface's names (version 3), the default directories, the Kafka topic and the subscription ids.

## 2026-12-21 - phase 1

**The change cache: reset, then an undo log.** A sink's write that failed first reset the change cache, so that the
batch, read again, would not take its own changes for "already seen". It made every attribute of the batch's
entities a record again - unchanged ones too: the sink-down test found 11 records where 8 changes had been made.
The cache now logs what a batch changes, and commits or rolls back with the write.

**A gap's end: the first notification, not the start.** A restart's gap first ended when concord started. Measured
against coraine, the broker sent nothing for 30 s after the notification that had failed while concord was down - its
default cooldown - so changes of those 30 s were missing with no gap saying so. A gap now ends with the first
notification that comes through. concord also sets `endpoint.cooldown` (1 s) in its subscriptions, from TS
104-175 5.2.6.6.1, which a broker's default does not override.

**A broker that does not answer is not a gap.** The checker first wrote a gap at every check the broker did not
answer - one every 2 s in a test with the broker down. A broker that does not answer says nothing about its
subscriptions; a gap now opens only when one is found gone.

**Refused notifications are gaps.** A notification answered 503 (journal full) or 413 was first only logged. The
broker does not send it again, so the history had a hole nothing in it showed; a refusal now opens a gap.

**A broker down at start.** concord first stopped when the broker did not answer at start - a crash loop for a broker
and concord started together. It now starts, and subscribes when the broker answers.

**Keys across sources.** The record key was first a hash of entity, attribute, datasetId and time: two brokers
holding the same data with the same system times (copied with them) gave the same keys, and a reader removing
duplicates by key would drop one broker's history. Source and tenant are in the key now.

**A Relationship's several targets** were first written as `value`; they are under `object` now, as one target is.

**Stopping.** The listener's event loop was first stopped before the journal writer had answered what it was writing:
notifications in the journal were left unanswered, and the broker counted them as failed. Found by holding each
journal write 300 ms (`--testJournalDelay`): 4 of about 15 notifications unanswered, every run. The loop now stops
after the answers are sent.

**Parquet file names.** Named after the batch's first record, so that a batch written again replaces its file; a name
per attempt left 7 duplicate rows in the test that writes a batch and then reports it failed.
