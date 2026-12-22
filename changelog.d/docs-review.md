### Fixed

- A second concord started on a journal directory that one is already using exits with an error. Before, both ran and
  wrote the same journal segments, cursors and alive file.

### Documentation

- Operations: availability (one process, no standby; a concord that does not come back writes no gap; moving it to
  another host with its journal), and the trust domain (no credentials toward the broker).
- The record: one per attribute instance that changed - an unchanged attribute writes nothing.
- Selections: why local scope. Sinks: the parquet sink writes to a file system directory.
