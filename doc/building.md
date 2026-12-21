# Building from source

cornus is C, built with `make` and gcc, on the [cor-libs](https://github.com/SEAMWARE-cor) - the libraries of the
coraine broker.

## What it needs

| | |
|---|---|
| gcc, make | any recent; the code is also built as C17 (`make c17`) |
| the cor-libs | `corBase`, `corLog`, `corAlloc`, `corArgs`, `corTree`, `corJson`, `corHttp`, `corRest`: clones **beside** cornus's (`../corBase`, ...), each built there with `make` |
| libmicrohttpd, OpenSSL, zlib | for corRest and corHttp (`libmicrohttpd-dev libssl-dev zlib1g-dev`) |
| librdkafka | the kafka sink (`librdkafka-dev`) |
| DuckDB | the parquet sink: the release's `libduckdb.so` and `duckdb.h` under `DUCKDB_DIR` (default `/usr/local`) - [github.com/duckdb/duckdb/releases](https://github.com/duckdb/duckdb/releases), `duckdb-shared-libs-linux-<arch>.tar.gz`. Without it, the parquet sink is not built |

```bash
cd ~/git
for lib in corBase corLog corAlloc corArgs corTree corJson corHttp corRest; do
  git clone https://github.com/SEAMWARE-cor/$lib.git && make -C $lib
done
git clone https://github.com/SEAMWARE/cornus.git && make -C cornus
```

`COR_LIBS=<dir>` builds against cor-lib clones elsewhere than `..`.

## Targets

| | |
|---|---|
| `make` | `cornus` and `sinks/<name>.so` in the clone |
| `make BUILD=debug` | `-g -O0`, and the traces (`--traceLevels`) |
| `make c17` | the same with `-std=c17` |
| `make install` | `$PREFIX/bin/cornus` and `$PREFIX/lib/cornus/sinks/` (`PREFIX=/usr/local`; `DESTDIR` for packaging). `--pluginDir`'s default is `$PREFIX/lib/cornus/sinks` of the build |
| `make test` | the e2e tests ([Testing](testing.md)) |
| `make docs` | this site, into `html/` (`pip install -r doc/requirements.txt` first) |

## The Docker image

    docker/vendor-libs.sh                          # the cor-libs from the clones beside this one, as committed
    docker build -f docker/Dockerfile -t cornus:local .

`docker/vendor-libs.sh` exports each cor-lib's committed tree (`git archive`; `REF=origin/main` for main instead of
the checked-out branch) into `docker/vendor/`, with `MANIFEST.txt` naming the commit of each - the image is built
from what the clones hold, not from whatever is on GitHub at that moment. The image builds DuckDB's release in
(`--build-arg DUCKDB_VERSION=...`), runs as user 8668, and has every sink.
