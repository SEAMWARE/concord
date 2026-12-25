# Roadmap

What comes next, in the order it is planned. The order follows what the first users asked for: Spark, GIS,
Snowflake, Flink.

## Next

- **PostGIS sink** - the history as rows of a PostgreSQL table with a geometry column: QGIS and ArcGIS read it
  directly.
- **GeoParquet** - the parquet sink's geometry as WKB with GeoParquet metadata (DuckDB's spatial extension), for the
  GIS tools and Spark (Apache Sedona) that read it.
- **Object storage for the parquet sink** - S3 and compatible stores (MinIO), through DuckDB's httpfs.
- **Fewer, larger Parquet files** - a compaction of a day's files when the day is over.
- **IVM recipes for Flink SQL and Feldera** - as RisingWave's and Materialize's ([Incremental views](ivm.md)): the views
  of `doc/ivm/<engine>.sql`, each tested end to end against the broker's entities.
- **Other brokers in the tests** - the e2e tests against Scorpio, Stellio and Orion-LD as well as coraine.
- **Metrics** - Prometheus `GET /metrics`: notifications taken, refused, records per sink, backlog, gaps.
- **Credentials** - a token (or OAuth2 client credentials) toward the broker, for its subscriptions and the gap
  filling, so that both see what that identity may see; and a secret the broker sends with each notification
  (`endpoint.receiverInfo`, TS 104-175), checked by concord.
- **More than one instance** - a concord that takes over from another without a shared disk, or two that take the same
  notifications with the same keys. The design is open.

## Then

- **The sink interface as a library of its own**, shared with the coraine broker, which is to load concord's sinks:
  the history written by the broker itself, without notifications.
- **MQTT notifications** - concord as an MQTT subscriber, for brokers that notify over MQTT (TS 104-243).
- **Snowflake** - through its Kafka connector today; a sink of its own (Snowpipe Streaming) if that is asked for.
- **Packages** - `.deb` packages and multi-architecture images (amd64, arm64), as coraine has.
- **A topic of the values now** - beside the history, a compacted topic with a message per attribute instance (its
  newest change; a deletion as a tombstone), for engines and readers that keep only the last message per key. It
  needs concord to know each instance's newest change across restarts, and an entity deletion's instances.
- **A sink added later from the journal's end** - an option for a new sink to start with what comes next, not with
  the oldest notification the journal holds.

## Not planned

- **Transforming records** (renaming, aggregating, filtering by value): that is for what reads the history - Spark,
  Flink, a database, an IVM engine ([Incremental views](ivm.md)). concord keeps the history as the broker told it.
