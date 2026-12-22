# Installation & Administration

concord is one executable and its sink plugins. It needs a broker to subscribe to, a port the broker can reach, and
a directory on disk for its journal. Every option is a command-line option and an environment variable
([options](options.md)); there is no configuration file beyond an optional selection file.

## Docker

The image ([Building](building.md#the-docker-image)) has concord and every sink, runs as user 8668, keeps its state
in the volume `/var/lib/concord`, listens on 8668, and logs to stdout as well as to `/var/lib/concord/concord.log`:

    docker run -d --name concord \
      -e CONCORD_BROKERURL=http://broker:1026 \
      -e CONCORD_NOTIFYURL=http://concord:8668 \
      -e CONCORD_SINKS=parquet \
      -v concord-data:/var/lib/concord \
      concord:local

Its health check is `GET /health`. [`docker/docker-compose.yml`](https://github.com/SEAMWARE/concord/blob/main/docker/docker-compose.yml)
runs it with a broker, and Kafka with `--profile kafka` - the [quick start](quick-start.md).

### The environment

| variable | |
|---|---|
| `CONCORD_BROKERURL` | the broker (required) |
| `CONCORD_NOTIFYURL` | how the broker reaches concord - in Compose, the service name |
| `CONCORD_SINKS` | `parquet`, `kafka`, `jsonl`, comma-separated |
| `CONCORD_ENTITYTYPES` / `CONCORD_SELECTIONFILE` | what is kept ([selections](selections.md)); the file mounted in the container |
| `CONCORD_TENANTS` | the tenants |
| `CONCORD_PARQUETDIR` | default `/var/lib/concord/parquet` |
| `CONCORD_KAFKABROKERS`, `CONCORD_KAFKATOPIC`, `CONCORD_KAFKACONFIG` | the kafka sink |
| `CONCORD_<OPTION>_FILE` | an option's value from a file - a secret (`CONCORD_KAFKACONFIG_FILE=/run/secrets/kafka`) |

## Standalone

From source ([Building](building.md)): `make install` puts `concord` in `/usr/local/bin` and the sinks in
`/usr/local/lib/concord/sinks`, where concord looks for them.

    concord --brokerUrl http://broker:1026 --notifyUrl http://this-host:8668 \
           --journalDir /var/lib/concord --sinks parquet --parquetDir /data/history

### As a systemd service

```ini
# /etc/systemd/system/concord.service
[Unit]
Description=concord - NGSI-LD history into data sinks
After=network-online.target
Wants=network-online.target

[Service]
User=concord
EnvironmentFile=/etc/concord/concord.env
ExecStart=/usr/local/bin/concord
Restart=on-failure
StateDirectory=concord
LogsDirectory=concord

[Install]
WantedBy=multi-user.target
```

```bash
# /etc/concord/concord.env
CONCORD_BROKERURL=http://broker:1026
CONCORD_NOTIFYURL=http://this-host:8668
CONCORD_JOURNALDIR=/var/lib/concord
CONCORD_LOGDIR=/var/log/concord
CONCORD_SINKS=parquet
CONCORD_PARQUETDIR=/var/lib/concord/parquet
```

## State

Everything concord keeps is in `--journalDir`: the journal segments (`<offset>.jnl`), a cursor per sink
(`cursor.<sink>`), and `alive` (the time of the last subscription check). Kept, a restart goes on where it stopped;
deleted, concord starts afresh - what the journal held for the sinks is gone, and nothing marks it.

On the broker, concord's subscriptions (`urn:ngsi-ld:Subscription:concord:<source>:<n>`) expire a day
(`--subscriptionTtl`) after the last renewal. To remove them at once: `DELETE /ngsi-ld/v1/subscriptions/<id>`.

[Operating concord](operations.md) has the sizing, what to watch, upgrading.
