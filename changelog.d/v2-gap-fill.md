### New

- An NGSIv2 selection's gap is filled from coraine's history, through the NGSI-LD temporal API: each attribute change
  of the gap is made the NGSIv2 notification it would have been (service path from the entity's Scope, attribute
  types, metadata, times in milliseconds) and written as the notification's record, with its key. A condition with an
  `expression` (`q`, `mq`, a geo-query) is not filled. ([NGSIv2](doc/guarantees.md#ngsiv2))
