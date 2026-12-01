<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query NATS Servers and JetStream Streams, Consumers and KV Stores in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-nats/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-nats/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-nats/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-nats?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/nats/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-nats</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

NATS keeps its state in two places: the monitoring endpoints that describe the servers, and
JetStream, which stores streams, consumers, key-value buckets and objects. Both answer in JSON
meant for one tool at a time. This worker turns them into **SQL tables in DuckDB**: join consumer
lag with stream sizes, count messages per subject, decode JSON payloads, diff KV history, and
check which servers are slow, all next to your Parquet, CSV or warehouse tables.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/nats/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'nats' AS nats (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-nats'
);

-- Version, JetStream status and load of every server
SELECT server_name, version, jetstream_enabled, connections,
  round(uptime_seconds / 3600, 1) AS uptime_hours
FROM nats.main.server_info()
ORDER BY server_name;

-- The 20 connections that published the most messages
SELECT name, account, ip, in_msgs, out_msgs
FROM nats.main.connections(sort := 'msgs_from', max_rows := 20)
ORDER BY in_msgs DESC;

-- Cluster routes by round-trip time
SELECT server_name, remote_name, rtt_seconds * 1000 AS rtt_ms, pending_bytes
FROM nats.main.routes()
ORDER BY rtt_ms DESC;
```

## Secrets and configuration

Every function except `subject_matches` reads a `nats` DuckDB secret. Nothing is read
implicitly: no `~/.nats` contexts, no `nsc` stores, no environment variables.

| Field | Meaning |
|---|---|
| `SERVERS` | Comma-separated `nats://`, `tls://`, `ws://` or `wss://` URLs. Default `nats://127.0.0.1:4222`. |
| `TOKEN` | Token authentication. |
| `USER`, `PASSWORD` | User/password authentication. |
| `NKEY_SEED` | NKey authentication: the user seed (`SU...`). |
| `CREDS` | Decentralized (JWT) authentication: the **contents** of a `.creds` file (user JWT plus seed). |
| `TLS_CA`, `TLS_CERT`, `TLS_KEY` | PEM text: a CA to verify the server, and a client certificate and key for mutual TLS. |
| `MONITORING_URL` | Comma-separated HTTP monitoring base URLs, one per server (`http://n1:8222,http://n2:8222`). |
| `JETSTREAM_DOMAIN` | JetStream domain to address (leaf nodes, multi-domain deployments). |

Use exactly one of `TOKEN`, `USER`, `NKEY_SEED` and `CREDS`. Secret values (`PASSWORD`,
`TOKEN`, `NKEY_SEED`, `CREDS`, `TLS_KEY`) are redacted in `duckdb_secrets()` and never stored
in scan state, logged or returned.

With several secrets, give the extra ones a `SCOPE` (any string, e.g. `SCOPE 'nats://sys'`) so
they never compete with the default, and pick one per call with `secret_name := '<name>'`:

```sql
CREATE SECRET nats_sys (TYPE nats, SERVERS 'nats://n1:4222', USER 'sys', PASSWORD '...', SCOPE 'nats://sys');
SELECT server_name, version, connections FROM nats.main.server_info(secret_name := 'nats_sys');
```

### Which credentials each function needs

- **JetStream, KV and object-store functions** (`account_info`, `streams`, `stream_subjects`,
  `consumers`, `messages`, `kv_buckets`, `kv_entries`, `object_stores`, `objects`) read the
  account the secret authenticates as. They need permission to call `$JS.API.>` (INFO, LIST,
  NAMES, `STREAM.MSG.GET`, and `CONSUMER.CREATE` / `CONSUMER.DELETE` for the scan's own
  ephemeral consumers) and to subscribe to `_INBOX.>`.
- **Monitoring functions** use the HTTP endpoints when `MONITORING_URL` is set: they need only
  network access to the monitoring port (8222), which shows every account. Without
  `MONITORING_URL` they send `$SYS.REQ.SERVER.PING.<ENDPOINT>` requests, which require a user
  of the **system account** (`system_account` in the server config, or the operator's system
  account in JWT mode); every server in the cluster answers, so you get one row per server.
  An application-account user without `MONITORING_URL` gets an error saying exactly this.

## Documentation

- **[Orchard: Query NATS Servers and JetStream Streams, Consumers and KV Stores](https://query.farm/products/orchard/connectors/nats/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/nats/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
