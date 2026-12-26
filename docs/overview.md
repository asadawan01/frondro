# frondro: how it fits together

frondro shows live Docker logs, stats and lifecycle events from one or more hosts in the browser, and keeps a
searchable history of them. This page is the map: what runs where, how the data moves, and where to read next.

## What runs where

- **The central host** runs the whole stack from one compose file
  ([`deploy/docker-compose/docker-compose.yml`](../deploy/docker-compose/docker-compose.yml)): the dashboard, the
  backend, the message bus, the stores, and an agent for its own Docker engine. `make up` starts it.
- **A remote host** runs only an agent, installed with one command from the dashboard, or from a bundle the central
  host builds ([`operator-runbook.md`](operator-runbook.md) §2). The agent dials out to the central host's NATS
  listener over TLS; nothing dials in.
- **The agent is the only process that talks to Docker.** It reads the Docker socket and never writes to it. Every
  other service reaches the data through NATS or the backend.

The default stack has eleven services. Two more are opt-in: `agent_02` (the `multihost` profile, a second agent on the
same engine, for testing) and `sre-agent` (the `sre` profile).

| Service | Role | Host port binding | What it may touch |
|---|---|---|---|
| `nats` | NATS server with JetStream: the durable log and event streams, and Core NATS for requests, stats and heartbeats | `NATS_PUBLISH_ADDR:4222` (default `127.0.0.1`; TLS and a per-identity `.creds` required; `make up` refuses `0.0.0.0` and IPv6). The monitoring port 8222 is never published | its data volume and its conf. Every identity is a JWT user with its own `.creds` and allow-list (`deploy/nats/permissions.json`): one agent per host, `backend`, `provisioner`, `archiver` and `metrics-writer` |
| `centrifugo` | WebSocket fan-out to browsers | `PUBLISH_ADDR:8000` (default `127.0.0.1`) | calls the backend's subscribe and refresh hooks. It has no NATS access |
| `backend` | REST API, NATS client, JetStream consumers, Centrifugo publisher, the subscribe authority, and the enrollment listener for new hosts | the API on `127.0.0.1:8080` only; the enrollment listener on `NATS_PUBLISH_ADDR:8443` (default `127.0.0.1`; the port is `ENROLLMENT_PUBLISH_PORT`; TLS; enrolling takes a one-time token, downloading the install script and the agent image does not) | the `issuer`; NATS as `backend` and Centrifugo's server API; the log store and both metric stores (reads, and the admin delete), on their internal networks. No Docker socket |
| `issuer` | Adds, rotates and removes remote hosts, and issues their one-time enrollment tokens, for the backend alone | none: internal network `issuer` only | the signing keys it needs, the host records and the host registry, and NATS as its own system-account user. No Docker socket |
| `agent` | The only reader of Docker: logs, stats, events and container metadata | none. It opens no listening port | the Docker socket (only the agent services mount it) and NATS as `agent` |
| `agent_02` | The `multihost` profile's second agent: `host_02` on the same Docker engine. Never in the default stack | none | as `agent`, with its own identity |
| `logstore` | VictoriaLogs, the log archive | none: internal network `logstore` only | its volume |
| `archiver` | Writes every host's archive batches into the log store | none | NATS as `archiver`; the log store |
| `metricstore` | VictoriaMetrics, the raw metrics tier (500 ms dedup, kept 30 days) | none: internal network `metricstore` only | its volume |
| `metricstore_rollup` | VictoriaMetrics, the rollup metrics tier (one point a minute, kept 100 years) | none: internal network `metricstore` only | its volume |
| `metrics-writer` | Writes every host's metrics into the raw tier, rolls finished minutes into the rollup tier, and enforces the removed-container retention and the rollup budget | none | NATS as `metrics-writer`; both metric stores |
| `web` | The Next.js dashboard | `PUBLISH_ADDR:3000` (default `127.0.0.1`) | the backend, in-network, through same-origin relays under `/api/` for the browser (the SRE assistant's under `/api/sre/`) and `/api/mcp` for MCP clients. Its one secret is the read-only SRE shared secret, used server-side; it holds no socket |
| `sre-agent` | The optional SRE assistant: a chat over the system, read through MCP; off by default (the `sre` profile and `SRE_AGENT_ADDR`, [`sre-agent.md`](sre-agent.md)) | none; gRPC 50051 only inside compose | its own volume; the backend's MCP endpoint as the `sre-agent` user; OpenAI. Never the Docker socket, NATS or a store |

## The diagram

```text
central host
------------
browser --HTTP-------> web (same-origin /api relays) --REST--> backend
browser <-WebSocket--> centrifugo <--subscribe / refresh hooks-- backend
                       centrifugo <--publish------------------- backend
backend <--> nats  (JetStream: logs, events, status; Core NATS: requests, stats)
nats --OBS_ARCHIVE--> archiver ------> logstore
nats --OBS_METRICS--> metrics-writer -> metricstore, metricstore_rollup
backend --history reads, admin delete--> logstore, metricstore, metricstore_rollup
browser --HTTP--> web /api/sre --gRPC--> sre-agent --MCP--> backend   (optional)
                                         sre-agent --HTTPS--> OpenAI  (optional)

every host, the central one included
------------------------------------
Docker socket --read only--> agent --NATS over TLS, dialled out--> nats
```

## How the data moves

**Live view.** The agent follows each container's logs, samples its stats and watches Docker's events. Logs and
events go into JetStream, so a backend restart loses nothing; stats and heartbeats go over Core NATS. The backend
consumes them and publishes to Centrifugo, which fans each container's channel out to the browsers watching it.
Centrifugo asks the backend before it lets a browser subscribe. The browser never holds a NATS credential.

**Log history.** Each agent also publishes its containers' lines in batches to the archive stream. The archiver writes
them into the log store (VictoriaLogs). The backend reads the store for the viewer's older pages, for `/history`
search and for the MCP log tools; the agent's own buffer still serves the live tail. Operations:
[`operator-runbook.md`](operator-runbook.md) §9.

**Metrics history.** Each agent publishes its stats samples to the metrics stream. The metrics writer stores them at
full resolution in the raw tier and rolls each finished minute into the rollup tier. The backend reads both for the
Stats tab's history ranges and for the MCP stats-history tool. Operations:
[`operator-runbook.md`](operator-runbook.md) §10.

**MCP and the SRE assistant.** The backend serves a read-only MCP endpoint, reached through the dashboard at
`/api/mcp` with a per-client bearer token ([`mcp.md`](mcp.md)). The optional SRE assistant is one more MCP client:
it reads the system through the same tools, under its own service identity, and sends its prompts to OpenAI with
either an API key (the default) or a ChatGPT plan ([`sre-agent.md`](sre-agent.md)).

## Where to read next

- [`README.md`](../README.md): what frondro is, the Quickstart and the requirements.
- [`operator-runbook.md`](operator-runbook.md): adding a host, rotating credentials, the archive and the metric stores.
- [`protocol.md`](protocol.md): every message on the wire and who publishes and consumes it.
- [`nats-subjects.md`](nats-subjects.md): every NATS subject, its transport and who may use it.
- [`security.md`](security.md): what is enforced, with its code and tests, and what is not.
- [`mcp.md`](mcp.md): connecting an MCP client and the tools it gets.
- [`sre-agent.md`](sre-agent.md): turning on the SRE assistant and choosing its model provider.
