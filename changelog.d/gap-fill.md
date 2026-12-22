### New

- A gap is filled from the broker's history: when a gap closes, concord asks the broker's temporal API
  (`GET /ngsi-ld/v1/temporal/entities`, by `modifiedAt`) for the gap's attribute changes, writes them as records with
  the keys their notifications would have given, and then a `gapFilled` record with the gap's `gapFrom` and
  `receivedAt`. Entity deletions are not filled; NGSIv2 selections are not filled. `--gapMargin` (1 s) widens the time
  asked for on each side, `--noGapFill` turns filling off. A fill cut short by a stop runs again at the next start.
  ([Filling a gap](doc/guarantees.md#filling-a-gap))

### Changed behaviour

- The sink ABI is 4: `ConcordOpGapFilled` is a new `op`. A sink built for ABI 3 is refused; rebuilt, it gets the new
  op's name from `concordOpName` (the parquet sink now does too, and wrote any `op` but `updated` and `deleted` as
  `gap`). ([Writing a sink](doc/writing-a-sink.md))
