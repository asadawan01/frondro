<p align="center"><img src="apps/web/app/icon.svg" width="96" alt="frondro logo"></p>

<h1 align="center">frondro</h1>

<p align="center">
  <b>Every container on every host. Live, and long after it's gone.</b><br>
  Live Docker logs, stats and lifecycle events from every host you run, in the browser, with searchable history.
</p>

<p align="center">
  <a href="https://frondro.dev">Website</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="docs/security.md">Security model</a> ·
  <a href="https://github.com/asadawan01/frondro/releases">Releases</a>
</p>

<p align="center">
  Read-only · No inbound ports on remote hosts · No telemetry · Free, MIT licensed
</p>

<a href="https://frondro.dev/"><img src="docs/images/hero-live.avif" alt="The frondro dashboard: a sidebar lists the containers on edge-01; a container’s logs stream in with a live CPU, memory and network strip above them; an error line is marked with a red bar and icon."></a>

<sub>Live logs and stats, streaming from a container on edge-01.</sub>

> **Not hardened for internet exposure.** Keep frondro on loopback (the default) or on a private network you trust,
> and replace its four placeholder secrets before anyone else can reach it. See [Security](#security).

## Why not just `docker logs`?

| Task | `docker logs` + SSH | frondro |
|---|---|---|
| Many hosts | One terminal per host | Every host in one sidebar |
| Live stats | `docker stats`, right now only | Live, plus 30 days at full detail |
| After a container is removed | Its logs are gone | Logs and metrics kept, read-only |
| Search | `grep`, one container at a time | All hosts and containers at once |
| Metrics → logs | Match timestamps by hand | Click a chart point, land on the line |
| Access needed | Shell on every host | A read-only agent; no inbound ports |
| AI assistance | Paste logs into a chat | Read-only tools, with cited answers |

## Features

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.webp">
  <img src="docs/images/overview-light.webp" alt="The frondro Overview page with three hosts online and a list of containers needing attention.">
</picture>

<sub>The Overview: hosts online, containers running, and what needs attention.</sub>

### Live logs, stats and events

Open a container and its log view shows the last lines, then live output as it arrives. Filter by text, stream or
level; pause with Space, jump to the latest line with End. The stats strip and the status badges update live.

### Log history back to the first line

Every container's lines are archived on the central host. Scroll up past the live view, across container recreations,
to the first line. Removed containers open read-only ([`docs/operator-runbook.md`](docs/operator-runbook.md) §9).

<a href="https://frondro.dev/#history"><img src="docs/images/scroll-back.avif" alt="Scrolling up a container’s logs loads older archived lines; a divider names the earlier container; then a removed container opens read-only as Archived."></a>

<sub>Scrolling past the live view into archived history, across a container recreation, to the first line.</sub>

### One search across every host

Search every host and container at once at `/history`, or narrow it down. A volume chart, split by stdout and stderr,
shows when it happened; click a bar to zoom into that window.

<a href="https://frondro.dev/#search"><img src="docs/images/search-all-hosts.avif" alt="On the History page a search for ‘timeout’ returns matches from several hosts and containers; clicking a bar on the volume chart zooms into that window."></a>

<sub>One search across every host, with a volume chart split by stdout and stderr.</sub>

### Metrics history, linked to the logs

CPU, memory and network for every sampled container: full detail for 30 days, one point a minute for 100 years. Click
a point on a chart to open the logs at that moment ([`docs/operator-runbook.md`](docs/operator-runbook.md) §10). A
recreated container's charts continue across its earlier containers, with a labelled line at each redeploy.

<a href="https://frondro.dev/#metrics"><img src="docs/images/spike-to-line.avif" alt="The Stats tab switches to 1 hour; a drag across a spike zooms in; clicking a point opens the Logs tab at that time with the line selected."></a>

<sub>An hour of memory history, zoomed to a spike, then straight to the logs from that moment.</sub>

### Add a host with one command

Each host runs only an agent, which dials out to the central host. After a one-time setup of the central host, name
the new host in the dashboard and paste one command on the server ([Multiple hosts](#multiple-hosts)).

<a href="https://frondro.dev/#hosts"><img src="docs/images/add-host.avif" alt="In Hosts &amp; Agents, Add Host is filled in for web-01; the command is pasted into a terminal on that server; the dashboard then shows that web-01 is online."></a>

<sub>Adding web-01 from the dashboard: one pasted command, and it's online.</sub>

## AI, on your terms

Both are off by default, and both use the same eleven read-only tools. They can read your logs; they can't touch
your hosts.

### Your own AI client (MCP)

A read-only MCP endpoint lets Claude Code, VS Code, Codex or Kilo Code read logs, stats and history through a token
you create ([`docs/mcp.md`](docs/mcp.md)).

<a href="https://frondro.dev/#ai"><img src="docs/images/mcp-client.avif" alt="A token is created in frondro Settings and its config copied; in a terminal an AI coding assistant calls frondro’s MCP tools and summarises the errors it found."></a>

<sub>An AI client reading frondro through the read-only MCP tools.</sub>

### The SRE assistant

Press Investigate on a container: a chat investigates through the same tools and cites the log lines and chart ranges
behind every claim ([`docs/sre-agent.md`](docs/sre-agent.md)). It uses an OpenAI API key by default. Signing in with a
ChatGPT plan instead is opt-in and for one person only: chats are refused while more than one frondro user exists.

<a href="https://frondro.dev/#ai"><img src="docs/images/investigate.avif" alt="Clicking Investigate slides in a chat panel over the still-streaming container page; the assistant answers with a verdict, a confidence score and clickable citation chips; opening a chip scrolls to its evidence."></a>

<sub>The SRE assistant, open over the live logs; its answer cites the evidence.</sub>

> Not affiliated with or endorsed by OpenAI. ChatGPT is a trademark of OpenAI.

## What frondro does not do

- **High availability.** Every component runs once; losing one interrupts the service.
- **Load-tested retention.** The NATS stream limits are bounded but not validated under load.
- **Single sign-on.** Users sign in with a username and password.
- **Container control.** frondro never starts, stops or restarts a container.
- **Terminal access.** There is no shell into a container.
- **Any server type.** The pasted install command works on x86-64 Linux servers only.
- **Graded rights and an audit record.** There is one admin role for hosts and MCP tokens. A host change leaves a log
  line with the user's name, and nothing more.
- **Agents that update themselves.** An upgrade is a command that you paste on the host.
- **Metrics history everywhere.** Containers beyond the number an agent samples, hosts with metrics off and old agents
  show "Not recorded".
- **The ChatGPT plan for more than one person.** It is refused while more than one frondro user exists.
- **Per-user conversations.** The SRE assistant reads what any signed-in user can, and every user sees every
  conversation.

[`docs/security.md`](docs/security.md#not-enforced) has the full list, with the limits of host management.

<details>
<summary><b>The known limits frondro's first release shipped with, and where each stands now</b></summary>
<br>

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
- Audit trail. **Now:** still none beyond single log lines for token changes, history deletes and host changes; only a
  host change's line names the user.
- Rate limiting per user or per host. **Now:** still none for login, REST or subscribe; MCP reads share a per-host
  budget.
- Load-validated JetStream retention sizing. **Now:** still not validated; the stream limits are placeholders.

</details>

[`docs/security.md`](docs/security.md) says what each one means in practice, and what *is* enforced.

## How it works

One central host runs frondro. Every other host runs only a small read-only agent that connects out to it.

```mermaid
flowchart LR
  subgraph remote["Remote hosts: no inbound ports"]
    a1["Docker + frondro agent"]
    a2["Docker + frondro agent"]
  end
  subgraph central["Central host"]
    nats["NATS, TLS"] --> backend["Backend"]
    backend --> cf["Centrifugo, live fan-out"]
    backend --> vl["VictoriaLogs, log history"]
    backend --> vm["VictoriaMetrics, metrics history"]
    web["Dashboard"]
  end
  a1 -- "outbound TLS" --> nats
  a2 -- "outbound TLS" --> nats
  browser["Your browser"] --> web
  cf --> browser
```

The agent is the only process that touches Docker, and it only reads. Live data travels over NATS (JetStream for logs
and events, Core NATS for requests and stats) to the backend, which publishes it to browsers through Centrifugo; the
history goes to VictoriaLogs and VictoriaMetrics on the central host. [`docs/overview.md`](docs/overview.md) has the
service table, the full diagram and the data paths. The message contract is in [`docs/protocol.md`](docs/protocol.md),
and every NATS subject and who may use it is in [`docs/nats-subjects.md`](docs/nats-subjects.md).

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

A remote host runs only an agent, which dials out to the central host's NATS listener over TLS. To add one, sign in as
an admin, open **Hosts & Agents**, choose **Add Host**, and paste the command it shows on the server. The server needs
Linux on x86-64, Docker with Compose 2.24 or later, and `curl` 7.44 or later. It makes its own key, which never leaves
it. **Rotate**, **Upgrade** and **Remove** are on the same page.

The central host needs one setup step first: an address that the servers can reach, and two open ports. That step is in
[`docs/operator-runbook.md`](docs/operator-runbook.md) §1, and adding a host is in §2. For a server that cannot use the
command, `hostctl` builds a bundle that you copy there by hand (§2 too).

### Reaching the dashboard from another device

To reach the dashboard from another device on a private network, such as a Tailscale tailnet:

1. Replace the four placeholder secrets in `.env` (see [Configuration](#configuration)).
2. Set `PUBLISH_ADDR` in `.env` to one IPv4 address this host owns on that network (for a tailnet,
   `tailscale ip -4`).
3. Run `make up`, and browse to `http://<PUBLISH_ADDR>:3000`.

Only `web` (3000) and `centrifugo` (8000) move. The backend's API port (8080) always stays on `127.0.0.1`. `nats`
(4222) and the enrollment listener for new hosts (8443) stay there too, whatever `PUBLISH_ADDR` says; they move only
through `NATS_PUBLISH_ADDR`, for remote hosts. Before you do this:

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
- The dashboard, the backend and MCP speak plain HTTP. Only the NATS listener and the enrollment listener for new
  hosts require TLS.
- Every signed-in user can read every host's logs, metrics and history.

[`docs/security.md`](docs/security.md) lists what is enforced, with the code and tests behind each control, and what
is not.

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
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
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

`make host-drill` takes one remote host through its whole life in containers: it enrolls with the pasted command,
streams logs, is upgraded, rotated and removed, and stays refused after central signs its account again.

- **What it needs:** Docker with a linux/amd64 engine, and Go. The first run downloads the images it needs. It does not
  need the stack.
- **What it starts:** a few containers under random names on a network of their own, with no published port. **One of
  them is privileged**, because it runs a Docker engine of its own and plays the server.
- **What it leaves alone:** the running stack, `.hostctl/`, `.env`, and every container, image, volume and network that
  it did not make. It removes its own at the end; Docker's build cache stays.
- **Time and exit codes:** about 3 minutes once the images are there. The script `scripts/drills/host-lifecycle.sh`
  exits 0 when the drill passes, 1 when it fails, and 2 when it could not run. Through Make, any non-zero result shows
  up as `Error <n>`.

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
