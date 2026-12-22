# Quick start

A broker, concord, and the broker's history as Parquet files and JSON lines - with Docker Compose, from a clone of
this repository.

## 1. The image

    git clone https://github.com/SEAMWARE/concord.git && cd concord
    docker/vendor-libs.sh                                 # the cor-libs, from clones beside this one (BASE=~/git)
    docker build -f docker/Dockerfile -t concord:local .

`docker/vendor-libs.sh` takes the libraries concord is built on from local clones of the
[cor-libs](https://github.com/SEAMWARE-cor) (`corBase`, `corLog`, `corAlloc`, `corArgs`, `corTree`, `corJson`,
`corHttp`, `corRest`); [Building from source](building.md) says how to get them.

## 2. A broker and concord

    docker compose -f docker/docker-compose.yml up -d

This starts [coraine](https://coraine.readthedocs.io) on port 1026 and concord on 8668. concord subscribes to every
entity of the broker (`type "*"`) and keeps the history in the volume `concord-data`: Parquet files under
`/var/lib/concord/parquet`, JSON lines in `/var/lib/concord/records.jsonl`. `BROKER_PORT` and `CONCORD_PORT_HOST`
move the ports on the host.

    curl localhost:8668/health
    {"status":"ok","version":"0.1.0","journalStart":0,"journalEnd":0}

## 3. Changes

    curl localhost:1026/ngsi-ld/v1/entities -H 'Content-Type: application/json' -d '{
      "id": "urn:ngsi-ld:Machine:M1", "type": "Machine",
      "temperature": {"type": "Property", "value": 20, "unitCode": "CEL"},
      "location":    {"type": "GeoProperty", "value": {"type": "Point", "coordinates": [2.1, 41.4]}}
    }'
    curl -X PATCH localhost:1026/ngsi-ld/v1/entities/urn:ngsi-ld:Machine:M1/attrs -H 'Content-Type: application/json' \
         -d '{"temperature": {"type": "Property", "value": 21, "unitCode": "CEL"}}'

## 4. The history

The records, one per attribute per change - two for the create, one for the update (the location did not change):

    docker compose -f docker/docker-compose.yml exec concord cat /var/lib/concord/records.jsonl

    {"key":"eb795662b4bf99d4","op":"updated","source":"broker","entityId":"urn:ngsi-ld:Machine:M1","entityType":"Machine","attr":"temperature","attrType":"Property","value":20,"unitCode":"CEL",...}
    {"key":"0b46724b0fc966a7","op":"updated",...,"attr":"location","attrType":"GeoProperty","value":{"type":"Point","coordinates":[2.1,41.4]},"geometry":{...},...}
    {"key":"00c44a7d9ad0c38a","op":"updated",...,"attr":"temperature","attrType":"Property","value":21,"unitCode":"CEL",...}

The same in Parquet, read with [DuckDB](https://duckdb.org) (or Spark: `spark.read.parquet("history")`):

    docker compose -f docker/docker-compose.yml cp concord:/var/lib/concord/parquet ./history
    duckdb -c "SELECT entityId, attr, valueInteger, unitCode, modifiedAt
               FROM read_parquet('history/*/*.parquet', hive_partitioning = true) ORDER BY modifiedAt"

    ┌────────────────────────┬─────────────┬──────────────┬──────────┬───────────────────────────────┐
    │        entityId        │    attr     │ valueInteger │ unitCode │          modifiedAt           │
    ├────────────────────────┼─────────────┼──────────────┼──────────┼───────────────────────────────┤
    │ urn:ngsi-ld:Machine:M1 │ temperature │           20 │ CEL      │ 2026-12-21 18:41:02.506541+00 │
    │ urn:ngsi-ld:Machine:M1 │ location    │         NULL │ NULL     │ 2026-12-21 18:41:02.506541+00 │
    │ urn:ngsi-ld:Machine:M1 │ temperature │           21 │ CEL      │ 2026-12-21 18:41:02.519916+00 │
    └────────────────────────┴─────────────┴──────────────┴──────────┴───────────────────────────────┘

## 5. Kafka too

    CONCORD_SINKS=parquet,jsonl,kafka docker compose -f docker/docker-compose.yml --profile kafka up -d

adds a Kafka and the kafka sink: each record a message on the topic `concord.records`, keyed by the entity id. A sink
added to a running concord starts with the oldest notification the journal still holds.

## 6. Another broker

concord takes any NGSI-LD broker: set `CONCORD_BROKERURL` to it, and `CONCORD_NOTIFYURL` to the address at which the
broker reaches concord. [Installation](installation.md) has the rest.

    docker compose -f docker/docker-compose.yml down        # -v also removes the volumes, the history with them
