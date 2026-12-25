# FIWARE Generic Enabler - compliance checklist

concord is a candidate FIWARE Generic Enabler in the **Core Context Management** chapter, with the context-data
connectors (Draco, Cosmos, QuantumLeap). This page tracks the requirements of
[FIWARE/contribution-requirements](https://github.com/FIWARE/contribution-requirements) against the repository, in
the FIWARE Foundation's (FF) order: **New GE** (the bar for acceptance as Incubated), **Incubated** (expected within
months of acceptance), **Full GE**.

Status: ✅ done · ⚠️ a gap we close ourselves · ⛔ a step of the FF, an account, or a decision that is not a commit.

Last verified against the repository: **2026-12-21**.

## New Generic Enabler - the bar for acceptance as Incubated

| Requirement | State | Note |
|---|---|---|
| Presented to the TSC for candidature, accepted into a Chapter | ⛔ | Core Context Management, beside Draco, Cosmos and QuantumLeap |
| Shows how it integrates within the FIWARE architecture | ✅ | [Architecture fit](#architecture-fit) below |
| Signed harmonized Entity CLA; `CONTRIBUTING.md` holds the CLA templates | ✅ | [`CLA-individual.md`](https://github.com/SEAMWARE/concord/blob/main/CLA-individual.md), [`CLA-entity.md`](https://github.com/SEAMWARE/concord/blob/main/CLA-entity.md) - the Harmony HA-CLA-I/E 1.0 texts filled in for concord, linked from `CONTRIBUTING.md` |
| Codebase available on GitHub | ✅ | [`github.com/SEAMWARE/concord`](https://github.com/SEAMWARE/concord), public |
| Appropriate open-source licence | ✅ | Apache 2.0, `LICENSE`, an SPDX line in every source file |
| Instantiable directly in a running state, without referring to other dependent technologies | ✅ | one process; with the `parquet` or `jsonl` sink it needs nothing but a broker and a directory. `docker compose -f docker/docker-compose.yml up` runs it with a broker ([Quick start](quick-start.md)) |
| `Dockerfile` in the codebase | ✅ | `docker/Dockerfile`, `docker/docker-compose.yml` |
| Basic documentation in Markdown, complete enough for usage | ✅ | `doc/`, built by MkDocs |
| - a Quick Start guide | ✅ | [Quick start](quick-start.md) |
| - Admin installation: standalone with configuration files | ✅ | [Installation](installation.md) - and a systemd unit with an environment file |
| - Admin installation: Docker / docker-compose with `ENV` variables | ✅ | same; every option is a `CONCORD_<OPTION>` variable, a secret a `_FILE` one |
| - Developer documentation: how to use the API programmatically | ✅ | concord's API is NGSI-LD's notification endpoint and `GET /health` ([Design](design.md), [Operating](operations.md)); its programmatic interface is the sink plugin's: [Writing a sink](writing-a-sink.md) |
| - User documentation: the GUI | n/a | there is no GUI |
| - API specification | ✅ | concord consumes NGSI-LD notifications (TS 104-175, clause 10; ETSI's OpenAPI on ETSI Forge); its own `GET /health` and the record are specified in [Operating](operations.md) and [The record](records.md) |
| Stateful component: state persisted between instantiations, no manual set-up | ✅ | the journal directory - a volume in the image ([Installation](installation.md#state)) |
| Commitment to complete the remaining Incubated requirements | ✅ | this page |

## Submission

| Item | State | Value |
|---|---|---|
| URLs of the repositories holding the code base | ⛔ | `SEAMWARE/concord`, and the cor-libs it builds on: `SEAMWARE-cor/corBase`, `corLog`, `corAlloc`, `corArgs`, `corTree`, `corJson`, `corHttp`, `corRest` |
| Version of the first catalogue release, a real tag | ✅ | [`v0.1.0`](https://github.com/SEAMWARE/concord/releases/tag/v0.1.0), 2026-12-24 - image `quay.io/seamware/concord:0.1.0` |
| Location of the official `Dockerfile` | ✅ | `docker/Dockerfile` |
| URL of the documentation, Read the Docs | ⛔ | `https://fiware-concord.readthedocs.io` - the project is not created yet |
| Owner / caretaker | ✅ | Ken Zangelin |
| Elevator pitch, "What is?", "Why use?" | ✅ | below |

## Submission texts

**Elevator pitch:**

> concord keeps the history of any NGSI-LD broker - every change, as flat records in Kafka, Parquet or JSON lines,
> with nothing lost once it is taken and every gap written down.

**What is concord?**

> concord is a context-data connector of the Core Context Management chapter: it subscribes to an NGSI-LD broker
> through the standard API - any broker - and turns every change it is notified of into records, one per attribute
> instance per change, for data sinks. A notification is answered only once it is on disk in concord's journal, and
> each sink moves on only when its write is durable; where the history may have a hole - concord down, a subscription
> lost, a notification refused - a gap record says so, with its start and end. Kafka, Parquet and JSON-lines sinks
> come with it; a sink is a plugin with a small C interface. It is one process, written in C on the libraries of the
> coraine broker.

**Why use concord?**

> Because a history that silently misses changes is worse than none: nobody knows which numbers to trust. concord
> says exactly what it has - every change it took, every gap it could not avoid, and a key per change that makes
> duplicates harmless - and puts it where the analytics already are: Kafka for Spark, Flink and Snowflake, Parquet
> for Spark, DuckDB and a data lake. It needs nothing from the broker beyond NGSI-LD subscriptions, nothing to run
> beyond one process and a directory, and a new destination is a plugin of a few hundred lines.

## Architecture fit

- **Chapter: Core Context Management**, with the connectors that persist context history - Draco, Cosmos,
  QuantumLeap. concord is one of them: it makes the history of what a broker holds and puts it in third-party
  storage.
- **Northbound**, it is an NGSI-LD **subscriber**: any broker of the chapter - coraine, Orion-LD, Scorpio, Stellio -
  is its source, through subscriptions it creates and keeps, and notifications over HTTP. It subscribes through
  NGSIv2 as well, so Orion's history is kept the same way.
- **Southbound**, it writes to the systems that analyse history: Kafka (Spark Structured Streaming, Flink, Snowflake's
  connector), Parquet files (Spark, DuckDB, a data lake), JSON lines. More sinks are plugins
  ([Roadmap](roadmap.md): PostGIS for GIS, object storage).
- **With coraine**, the broker built on the same libraries, the same sinks are to load in the broker itself.

```text
  applications · IoT Agents ──NGSI-LD──▶ NGSI-LD broker (any: coraine, Orion-LD, Scorpio, Stellio)
                                                │
                                                │ notifications (subscriptions concord creates and keeps)
                                                ▼
                         ┌──────────────────────────────────────────────┐
                         │ concord                                       │
                         │   receiver → journal (disk) → records        │
                         │   sinks (plugins): kafka · parquet · jsonl   │
                         └───────┬──────────────────┬───────────────────┘
                                 ▼                  ▼
                               Kafka             Parquet files
                                 │                  │
                   Spark · Flink · Snowflake    Spark · DuckDB · data lake
```

## Incubated Generic Enabler - expected within months of acceptance

| Requirement | State | Note |
|---|---|---|
| Entry in the FIWARE Catalogue under the agreed chapter | ⛔ | after acceptance |
| Mirroring GitHub webhook | ⛔ | FF |
| Read the Docs project | ⛔ | `mkdocs.yml` and `.readthedocs.yaml` are ready (`fail_on_warning: true`); the project is to be created |
| Read the Docs styled with the FIWARE and chapter CSS | ✅ | `fiware_readthedocs.css` in `mkdocs.yml`; the chapter badge on the [home page](index.md) |
| Automatic documentation generation | ✅ | `mkdocs.yml` + `.readthedocs.yaml`; the option tables generated from the source (`tools/optionsTable.py`, checked in CI) |
| Analytics for the Read the Docs portal | ⚠️ | with the Read the Docs project |
| Docker image in FIWARE's Docker Hub / quay.io | ⛔ | `quay.io/seamware/concord` is public, each release pushed by `.github/workflows/release.yml`; FIWARE's copy is a FF step |
| Roadmap available and linked from FIWARE's | ✅ / ⛔ | [Roadmap](roadmap.md); the link is the FF's |
| Release schedule aligned with FIWARE's | ⛔ | once in the Catalogue |
| Access for the FIWARE monitoring tool | ⛔ | FF |

## Full Generic Enabler

| Requirement | State | Note |
|---|---|---|
| All FIWARE MUST requirements | ⚠️ | this page's ⚠️ rows |
| OpenSSF Best Practices badge, passing | ⚠️ | to apply for: `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `CHANGELOG.md`, issue and pull-request templates and tests in CI are in place |
| Real need and adoption, presented to the TSC | ⛔ | not presented yet - the first release, 0.1.0, is out |
| Stack Overflow tag | ✅ | [`fiware`](https://stackoverflow.com/questions/tagged/fiware), FIWARE's own, linked from the README and the home page |
| Pull requests approved by a third party; CI green before merging | ⚠️ | every change through a pull request, reviewed by the maintainer; CI on every pull request - `main` to require it once CI has run green |

## Other general requirements

| Requirement | State | Note |
|---|---|---|
| GitHub Issues for issue tracking | ✅ | |
| README - description, table of contents, install, usage, API, licence | ✅ | |
| README - badges: chapter, licence, docs, support, CI | ✅ | the container badge resolves (`quay.io/seamware/concord`); the docs badge once the Read the Docs project exists |
| Documentation in Markdown | ✅ | |
| Repository description and topics | ✅ | |
| Configurable through environment variables | ✅ | `CONCORD_<OPTION>` for every option |
| No fixed ports in the image | ✅ | `--port` / `CONCORD_PORT` |
| Security policy | ✅ | `SECURITY.md`; GitHub private vulnerability reporting on |
| Contributing guide, code of conduct, changelog | ✅ | `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `CHANGELOG.md` with `changelog.d/` |
| Issue and pull-request templates | ✅ | `.github/` |
| Tests, run automatically | ✅ | the e2e tests on every pull request ([Testing](testing.md)) |
| Tutorial | ✅ | [Quick start](quick-start.md) |
