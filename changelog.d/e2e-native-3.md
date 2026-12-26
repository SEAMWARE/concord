### Fixed

- A sink whose cursor could not be saved went on writing batches. After a restart, all of them were written again as
  one batch, cut elsewhere: the parquet sink got a new file beside the old ones, and their rows twice. A sink now
  tries its cursor save again (1 s, doubling to 30 s) before it writes its next batch: after a crash, at most one
  batch is written again, into the file it was written to before.

### Documentation

- The parquet sink's "no row twice" held only for a retried batch: the duplicates of a gap or a restart come in
  batches of their own, in parquet too. The docs say so, and that a restart starts with an empty change cache.
