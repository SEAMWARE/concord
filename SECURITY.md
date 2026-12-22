# Security policy

## Reporting a vulnerability

**Please do not open a public issue for a security problem.**

Use GitHub's private vulnerability reporting:

> [**Report a vulnerability**](https://github.com/SEAMWARE/concord/security/advisories/new)

That opens a private advisory visible only to the maintainers: the report, the discussion, the fix and the
disclosure stay in one place, and a CVE can be requested from it.

If you cannot use GitHub advisories, open a regular issue saying only that you have a security report and asking
for a contact - no details - and a maintainer will reply with a private channel.

### What to include

Whatever you have. These help most:

- the version and commit - `concord --version`, or `GET /health`
- the sinks and options it runs with, and whether its port was reachable from outside the host
- a request that triggers it, ideally as `curl`
- what you expected and what happened

A crash, a hang, a memory error, a record written for a tenant other than the notification's, or a way to make
concord write outside its directories are all worth reporting, even if you are not sure they are exploitable.

### What to expect

- an acknowledgement within a few working days
- an assessment of whether we agree it is a vulnerability, with reasoning
- a fix on a private branch, with a test that fails without it
- coordinated disclosure: the advisory is published with the release that fixes it, and you are credited unless you
  ask not to be

There is no bounty programme.

## Supported versions

concord is pre-1.0. Fixes land on `main` and in the next release; older releases are not patched.

| Version | Supported |
|---------|-----------|
| `main` | ✅ |
| latest release | ✅ |
| anything older | ❌ - upgrade |

## Deployment notes that are not vulnerabilities

- **concord's port has no authentication.** Anything that can reach `POST /notify/<source>` can write into the
  history. Keep the port on a network only the broker reaches, or behind a proxy that checks the caller.
- **concord speaks HTTP, not HTTPS.** TLS belongs to a proxy in front of it; to the broker, the URL in `--brokerUrl`
  decides.
- **Tenants are a namespace, not a security boundary.** A notification's `NGSILD-Tenant` header decides the
  record's tenant; the broker's subscriptions are the tenants' only source.
- **Secrets in options** - a Kafka password in `--kafkaConfig` - are best given as `CONCORD_KAFKACONFIG_FILE`, a file
  (a Docker or Kubernetes secret), so that they are in no environment and no process list.
