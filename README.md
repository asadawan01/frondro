<p align="center"><img src="apps/web/app/icon.svg" width="96" alt="frondro logo"></p>

# frondro

Live Docker logs, stats and lifecycle events from every host you run, in the browser, with searchable history.

> **Not hardened for internet exposure.** Keep frondro on loopback (the default) or on a private network you trust,
> and replace its four placeholder secrets before anyone else can reach it. See [Security](#security).

A small read-only agent on each host is the only process that talks to Docker. It publishes over NATS with TLS, and
a central backend fans the data out to browsers through Centrifugo and keeps the history in VictoriaLogs and
VictoriaMetrics.

## Features

- **Live logs, stats and events.** Open a container and its log view shows the last lines, then live output as it
  arrives. The stats strip and the status badges update live.
- **Log history.** Every container's lines are archived on the central host. Scroll back to the first line, search
  across containers and hosts at `/history`, and open removed containers read-only
  ([`docs/operator-runbook.md`](docs/operator-runbook.md) §9).
- **Metrics history.** CPU, memory and network for every sampled container: full detail for 30 days, one point a
  minute for 100 years ([`docs/operator-runbook.md`](docs/operator-runbook.md) §10).
- **Multiple hosts.** Each host runs only an agent, which dials out to the central host
  ([Multiple hosts](#multiple-hosts)).
- **A read-only MCP endpoint**, off by default, so an MCP client such as Claude Code can read logs, stats and history
  ([`docs/mcp.md`](docs/mcp.md)).
- **An optional SRE assistant**: a chat that investigates through the same read-only tools
  ([`docs/sre-agent.md`](docs/sre-agent.md)). It is off by default and uses an OpenAI API key by default. Signing in
  with a ChatGPT plan instead is opt-in and for one person only: chats are refused while more than one frondro user
  exists.

> Not affiliated with or endorsed by OpenAI. ChatGPT is a trademark of OpenAI.

## What frondro does not do

- **High availability.** Every component runs once; losing one interrupts the service.
- **Load-tested retention.** The NATS stream limits are bounded but not validated under load.
- **Single sign-on.** Users sign in with a username and password.
- **Container control.** frondro never starts, stops or restarts a container.
- **Terminal access.** There is no shell into a container.
- **Metrics history everywhere.** Containers beyond the number an agent samples, hosts with metrics off and old agents
  show "Not recorded".
- **The ChatGPT plan for more than one person.** It is refused while more than one frondro user exists.
- **Per-user conversations.** The SRE assistant reads what any signed-in user can, and every user sees every
  conversation.

frondro's first release shipped with these known limits. The list is kept word for word, and each line says where
it stands now:

- Multi-host subject isolation is configured but not proven with two agents. **Now:** proven live with two agents;
  each agent's NATS credential reaches only its own host's subjects.
- Cross-user authorization denial (the `authz` hook returns `true`). **Now:** still true for reading: every
  signed-in user can view every host and container; only admin actions check a role.
- TLS / mTLS between agents, backend and NATS. **Now:** the NATS listener requires TLS and a per-identity credential
  (no client certificates); the dashboard and backend speak plain HTTP.
- High availability of any component. **Now:** still not provided.
- Long-term queryable log history. **Now:** built: every container's logs are archived on the central host and
  searchable, within the disk and retention limits.
- Audit trail. **Now:** still none beyond single log lines for token changes and history deletes.
- Rate limiting per user or per host. **Now:** still none for login, REST or subscribe; MCP reads share a per-host
  budget.
- Load-validated JetStream retention sizing. **Now:** still not validated; the stream limits are placeholders.

[`docs/security.md`](docs/security.md) says what each one means in practice, and what *is* enforced.

## Quickstart

You need Git, Docker with Compose 5.5 or later, Go 1.26 or later and GNU Make; see [Requirements](#requirements).

```sh
git clone https://github.com/asadawan01/frondro.git
cd frondro
cp .env.example .env
```

**On a Linux engine host only** (not Docker Desktop), set `DOCKER_SOCKET_GID` in `.env` to the output of
`stat -c %g /var/run/docker.sock` now, before the first `make up`. The default `0` is right for Docker Desktop.
Then start the stack:

```sh
make up
```

Open `http://127.0.0.1:3000` and sign in as `admin` with the password the first `make up` wrote to
`.hostctl/admin_password` (read it with `cat .hostctl/admin_password`). Stop the stack with `make down`; `make logs`
follows it.

- **What `make up` does:** it creates `.hostctl/` (the NATS operator, every service's credentials and a development
  TLS authority), starts NATS and provisions its streams, then builds and starts the rest of the stack and waits
  until it is healthy.
- **Leave `HOST_ID` as `host_01`.** `make up` mints the agent's NATS identity for that host
  (`hostctl add -exist-ok host_01`), and the agent's grants cover only it, so any other value is refused on the
  agent's first subscribe or publish.
- **The first `make up` is slow**, because it pulls images, npm packages and Go modules. Later runs rebuild from
  source and are quicker.
- **What you should see:** the host **Local Docker host** (its id is `host_01`) and its containers. Open a running container: its log view shows the
  container's last lines, then live output as it arrives. The stats strip and the status badges update live.
- **Settings → "Initial tail"** (100 / 500 / 1,000 / 5,000) sets how many recent lines a log view loads when it
  opens. A change applies to the next open, not to a view already open.
- **The admin password is this install's own.** The first `make up` generates it, keeps only its bcrypt hash in
  `.hostctl/registry/persistence.json` and writes the password to `.hostctl/admin_password` (git-ignored). Later
  runs never change it. Read [Security](#security) before you let anyone else reach the dashboard.

## Requirements

- **Git.**
- **Docker Engine with Compose 5.5 or later** (`docker compose version`). On Windows and macOS, use Docker Desktop.
  The tests and `make gates` read the output of `docker compose config`, which Compose 2.x prints differently, so
  they fail on it. CI pins the same version.
- **Go 1.26 or later** (`go.mod`). `make up` runs `go run ./scripts/provision-streams` on the host once the containers
  are healthy.
- **GNU Make.** On Windows the Makefile runs its recipes in the Git for Windows `sh`. Override the path with
  `make <target> SH_WINDOWS=/path/to/sh.exe`.
- **Network access on the first `make up`**, to pull base images, npm packages and Go modules.
- **Only for `make gates` and `make drills`:** Node 22 or later with pnpm 12 or later. Running the stack needs neither,
  because the dashboard is built inside its image.
- **Only for `make gates`:** uv 0.10.8 exactly (`required-version` in `apps/sre-agent/pyproject.toml`), then
  `make python-deps` once. It installs Python 3.12 if none is found, plus `apps/sre-agent`'s locked environment.
  Running the stack needs neither, because the SRE agent is built inside its image.

## Configuration

Every setting is a key in [`.env.example`](.env.example), each with a one-line description; `cp .env.example .env`
and edit `.env`. `make up` validates it. Commented keys are optional.

Four keys hold placeholder secrets that are the same in every clone: `SESSION_SIGNING_KEY`, `CENTRIFUGO_API_KEY`,
`CENTRIFUGO_TOKEN_SECRET` and `CENTRIFUGO_PROXY_SECRET`. On loopback they are harmless. Before any other device can
reach the dashboard, replace each with a random value of at least 32 bytes, for example the output of
`openssl rand -hex 32`. While `PUBLISH_ADDR` is not loopback, `make up` refuses to start until all four are replaced.

## Multiple hosts

A remote host runs only an agent. The central host builds the agent's bundle with `hostctl`, and the agent dials out
to the central host's NATS listener over TLS. Adding a host, its NATS address and rotating its credentials are in
[`docs/operator-runbook.md`](docs/operator-runbook.md) §1 and §2.

### Reaching the dashboard from another device

To reach the dashboard from another device on a private network, such as a Tailscale tailnet:

1. Replace the four placeholder secrets in `.env` (see [Configuration](#configuration)).
2. Set `PUBLISH_ADDR` in `.env` to one IPv4 address this host owns on that network (for a tailnet,
   `tailscale ip -4`).
3. Run `make up`, and browse to `http://<PUBLISH_ADDR>:3000`.

Only `web` (3000) and `centrifugo` (8000) move. `backend` (8080) and `nats` (4222) stay on `127.0.0.1` whatever
`PUBLISH_ADDR` says; NATS moves only through `NATS_PUBLISH_ADDR`, for remote agents. Before you do this:

- The network is the trust boundary: anyone on it who has a login reads every container's logs.
- The bind fails at `make up` if that interface is not up yet.
- Host-side tooling assumes the loopback default: `scripts/drills` (`rig.mjs`) and the backend readiness integration
  test, which then skips silently.

## Security

frondro is not hardened for exposure to the internet. Keep it on loopback, which is the default, or on a private
network you trust.

- `.env.example` ships four placeholder secrets that are the same in every clone: `SESSION_SIGNING_KEY`,
  `CENTRIFUGO_API_KEY`, `CENTRIFUGO_TOKEN_SECRET` and `CENTRIFUGO_PROXY_SECRET`. Replace them with random values of at
  least 32 bytes (for example `openssl rand -hex 32`) before any other device can reach the dashboard. Off loopback,
  `make up` refuses to start while any of them is unchanged, so they cannot be forgotten.
- The admin password is generated per install and kept in `.hostctl/admin_password`.
- The dashboard, the backend and MCP speak plain HTTP. Only the NATS listener requires TLS.
- Every signed-in user can read every host's logs, metrics and history.

[`docs/security.md`](docs/security.md) lists what is enforced, with the code and tests behind each control, and what
is not.

## Architecture

The agent is the only process that touches Docker, and it only reads. Live data travels over NATS (JetStream for logs
and events, Core NATS for requests and stats) to the backend, which publishes it to browsers through Centrifugo; the
history goes to VictoriaLogs and VictoriaMetrics on the central host. [`docs/overview.md`](docs/overview.md) has the
service table, the diagram and the data paths. The message contract is in [`docs/protocol.md`](docs/protocol.md), and
every NATS subject and who may use it is in [`docs/nats-subjects.md`](docs/nats-subjects.md).

## Development

| Command | What it does |
|---|---|
| `make build` | Compile every Go package |
| `make test` | Unit tests (`go test ./...`) |
| `make test-integration` | Tests behind the integration build tag; needs the stack up (`make up`) |
| `make lint` | `gofmt`, `go vet`, `golangci-lint`, `buf lint` and `buf breaking` |
| `make fmt` | Rewrite Go sources in `gofmt` form |
| `make proto` | Regenerate the committed generated code (Go, and the SRE agent's Python and TypeScript) from `proto/` |
| `make proto-check` | Fail if the committed code differs from what `proto/` generates |
| `make web-deps` | Install `apps/web`'s Node dependency tree (the only target that installs Node packages on the host) |
| `make python-deps` | Install `apps/sre-agent`'s locked Python environment (the only target that installs Python packages on the host) |
| `make gates` | Every standing gate, fail-fast |

`make gates` needs `go`, `git`, `docker`, `buf`, `golangci-lint`, `uv`, `pnpm` and `node`, with `make python-deps`
and `make web-deps` done.

`make lint` needs `golangci-lint` and `buf` for its later steps. Without either, that step skips loudly and still
exits 0, so a checkout with only the Go toolchain works. Install them with:

```sh
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.13.2
go install github.com/bufbuild/buf/cmd/buf@v1.73.0
```

Set `LINT_REQUIRE_GOLANGCI=1` or `LINT_REQUIRE_BUF=1` to make the matching skip a hard failure. `buf breaking` compares
your work against `HEAD`. To audit the last commit, run `make lint BUF_BREAKING_REF=HEAD~1`.

`make proto` and `make proto-check` do **not** degrade: they need `buf`, `uv` with `make python-deps` done, and `node`
with `make web-deps` done, and exit 2 without any of them. No `protoc` is needed: every generator is pinned by `go.mod`,
`uv.lock` or `pnpm-lock.yaml` (`protoc-gen-go` runs through `go run`). On Windows,
`scripts/gen-proto.ps1 [-Check [-Root <path>]]` is the PowerShell equivalent.

`make gates` runs the three frontend gates last (`pnpm --dir apps/web run typecheck`, `lint` and `test`), and they are
hard: it never degrades. It also needs an installed `apps/web/node_modules` (`make web-deps`); the gate itself never
touches the network. Before the frontend gates it runs the four Python gates (`python-lint`, `python-typecheck`,
`python-test`, `sre-config-valid`), equally hard. They need `uv` and an installed `apps/sre-agent/.venv`
(`make python-deps`), and they run offline. `make build`, `make lint` and `go test ./...` stay Go-only.

### Drills

`make drills` runs `make up` (rebuild, provision streams) and then the failure-injection suite in `scripts/drills/`.
`make drills DRILLS_ARGS="--only 2b"` runs one leg, or a comma list, still after `make up`.

- **What it needs:** everything `make up` needs, plus Node 22 or later (stdlib only; there is no `npm install`). On
  Windows, run it from Git Bash.
- **Time and disruption:** it takes about 35 minutes and is disruptive. It stops, kills, pauses, partitions and
  recreates stack services. Never run it while a browser session is watching the stack.
- **Exit codes:** `scripts/drills/drills.mjs` exits 0 when every leg passes, 1 on any FAIL or INCONCLUSIVE, and 2
  when the rig is blocked and nothing was judged. Through Make, any non-zero result shows up as `Error <n>`. Its flags
  and outputs are described at the top of `scripts/drills/drills.mjs`.

## Documentation

- [`docs/overview.md`](docs/overview.md): how the services fit together.
- [`docs/operator-runbook.md`](docs/operator-runbook.md): adding hosts, credentials, the archive and the metric stores.
- [`docs/protocol.md`](docs/protocol.md): every message on the wire, who publishes and consumes it.
- [`docs/nats-subjects.md`](docs/nats-subjects.md): every NATS subject, its transport and who may use it.
- [`docs/security.md`](docs/security.md): what is enforced, with evidence, and what is not.
- [`docs/mcp.md`](docs/mcp.md): connecting an MCP client and the eleven read-only tools.
- [`docs/sre-agent.md`](docs/sre-agent.md): the optional SRE assistant.

## Contributing and licence

frondro is released under the [MIT licence](LICENSE). frondro's MIT licence covers frondro's own code. It does not
cover OpenAI's names or marks.

Contributions are welcome: read [CONTRIBUTING.md](CONTRIBUTING.md) first. Report security problems privately as
described in [SECURITY.md](SECURITY.md). Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).
