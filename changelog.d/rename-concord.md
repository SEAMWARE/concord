### Changed behaviour

- The name is **concord** (the working name was cornus): the repository SEAMWARE/concord, the program `concord`, the
  variables `CONCORD_*`, the default directories `/var/lib/concord` and `$PREFIX/lib/concord/sinks`, the Kafka topic
  `concord.records`, the subscription ids `urn:ngsi-ld:Subscription:concord:<source>:<n>` and the NGSIv2
  descriptions `concord:<source>:...`, the image `quay.io/seamware/concord`, the docs at
  fiware-concord.readthedocs.io.
- The sink interface is version 3: its names are `Concord*` (`ConcordSink.h`, `CONCORD_SINK_ABI_VERSION`) - a sink
  built for version 2 is refused; rebuild it.
