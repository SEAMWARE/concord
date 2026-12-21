# Installation & Administration

cornus is one executable and its sink plugins. It needs a broker to subscribe to, a port the broker can reach, and
a directory on disk for its journal. Every option is a command-line option and an environment variable
([options](options.md)); there is no configuration file beyond an optional selection file.

## Docker

The image ([Building](building.md#the-docker-image)) has cornus and every sink, runs as user 8668, keeps its state
in the volume `/var/lib/cornus`, listens on 8668, and logs to stdout as well as to `/var/lib/cornus/cornus.log`:

    docker run -d --name cornus \
      -e CORNUS_BROKERURL=http://broker:1026 \
      -e CORNUS_NOTIFYURL=http://cornus:8668 \
      -e CORNUS_SINKS=parquet \
      -v cornus-data:/var/lib/cornus \
      cornus:local

Its health check is `GET /health`. [`docker/docker-compose.yml`](https://github.com/SEAMWARE/cornus/blob/main/docker/docker-compose.yml)
runs it with a broker, and Kafka with `--profile kafka` - the [quick start](quick-start.md).

### The environment

| variable | |
|---|---|
| `CORNUS_BROKERURL` | the broker (required) |
| `CORNUS_NOTIFYURL` | how the broker reaches cornus - in Compose, the service name |
| `CORNUS_SINKS` | `parquet`, `kafka`, `jsonl`, comma-separated |
| `CORNUS_ENTITYTYPES` / `CORNUS_SELECTIONFILE` | what is kept ([selections](selections.md)); the file mounted in the container |
| `CORNUS_TENANTS` | the tenants |
| `CORNUS_PARQUETDIR` | default `/var/lib/cornus/parquet` |
| `CORNUS_KAFKABROKERS`, `CORNUS_KAFKATOPIC`, `CORNUS_KAFKACONFIG` | the kafka sink |
| `CORNUS_<OPTION>_FILE` | an option's value from a file - a secret (`CORNUS_KAFKACONFIG_FILE=/run/secrets/kafka`) |

## Standalone

From source ([Building](building.md)): `make install` puts `cornus` in `/usr/local/bin` and the sinks in
`/usr/local/lib/cornus/sinks`, where cornus looks for them.

    cornus --brokerUrl http://broker:1026 --notifyUrl http://this-host:8668 \
           --journalDir /var/lib/cornus --sinks parquet --parquetDir /data/history

### As a systemd service

```ini
# /etc/systemd/system/cornus.service
[Unit]
Description=cornus - NGSI-LD history into data sinks
After=network-online.target
Wants=network-online.target

[Service]
User=cornus
EnvironmentFile=/etc/cornus/cornus.env
ExecStart=/usr/local/bin/cornus
Restart=on-failure
StateDirectory=cornus
LogsDirectory=cornus

[Install]
WantedBy=multi-user.target
```

```bash
# /etc/cornus/cornus.env
CORNUS_BROKERURL=http://broker:1026
CORNUS_NOTIFYURL=http://this-host:8668
CORNUS_JOURNALDIR=/var/lib/cornus
CORNUS_LOGDIR=/var/log/cornus
CORNUS_SINKS=parquet
CORNUS_PARQUETDIR=/var/lib/cornus/parquet
```

## State

Everything cornus keeps is in `--journalDir`: the journal segments (`<offset>.jnl`), a cursor per sink
(`cursor.<sink>`), and `alive` (the time of the last subscription check). Kept, a restart goes on where it stopped;
deleted, cornus starts afresh - what the journal held for the sinks is gone, and nothing marks it.

On the broker, cornus's subscriptions (`urn:ngsi-ld:Subscription:cornus:<source>:<n>`) expire a day
(`--subscriptionTtl`) after the last renewal. To remove them at once: `DELETE /ngsi-ld/v1/subscriptions/<id>`.

[Operating cornus](operations.md) has the sizing, what to watch, upgrading.
