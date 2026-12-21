# MCP client guide — over the tailnet

This guide turns on the read-only MCP endpoint, creates a token in Settings, and connects a client on the
operator's PC to it. What the endpoint enforces, and what it does not, is in [`security.md`](security.md).

## 1. What it is

- **One URL:** `http://<central-tailnet-ip>:3000/api/mcp`, where the address is the central host's `PUBLISH_ADDR`.
  `web`'s `/api/mcp` relay forwards it to the backend's `POST /mcp`, which stays on loopback. Port 8080 is never
  published (`apps/web/app/api/mcp/route.ts`; `apps/backend/internal/api/routes.go:300-310`).
- **Read-only and stateless:** Streamable HTTP with JSON responses, from the official go-sdk v1.8.0
  (`apps/backend/internal/mcp/server.go:208-210`). There is no session, no push and no write.
- **Its name:** the server introduces itself as `frondro`, title `frondro`, version `1`. Its one icon is the frondro
  fern mark as an SVG `data:` URI, `sizes: ["any"]` (`apps/backend/internal/mcp/identity.go`, drawing
  `apps/backend/internal/mcp/frondro-mark.svg`). A client that renders SVG icons may show it; others show the name.
  Under protocol 2026-07-28 the go-sdk repeats this identity in every result's `_meta`
  (`io.modelcontextprotocol/serverInfo`), about 14 KB a reply, outside the 64 KiB tool-result cap. Your client's own
  name for the server (§5) is separate.
- **Off by default:** `MCP_ENABLED=false` (`.env.example:74`). Off, the URL answers 404.
- **Tokens are managed in Settings:** an admin creates, re-dates and deletes them on the **MCP ACCESS** card, and
  the backend keeps only each token's SHA-256.
- **Egress:** tool results, container log lines included, go to your client's model provider, unredacted. That now
  includes everything the archive retains, back to each container's first archived line, not only the newest 5,000
  lines. It is an accepted egress by design, not a leak to fix. It also includes metrics history: container names,
  ids and numbers, with no log content. With the SRE agent on, what it
  reads through MCP, container log excerpts included, redacted by its own patterns, also goes to OpenAI
  ([`sre-agent.md`](sre-agent.md) §1).

## 2. Placeholders

Replace each one before you run a command.

| Placeholder | Meaning |
|---|---|
| `<central-tailnet-ip>` | the central host's tailnet IPv4, the value of its `PUBLISH_ADDR` |
| `<user>` | an admin user in the central host's registry (§3) |
| `<token>` | an MCP token, shown as `obs_mcp_…`. Never write a real one into a file you share or commit |

The central host's backend container is `docker-observability-backend-1`, from the compose project name. It is not
a placeholder.

## 3. Enable it

**Central host, repository root.** Back up `.env` outside the repository:

```sh
cp -p .env ~/env-before-mcp
```

Then, in an editor, set `MCP_ENABLED=true`. If your `.env` has no such line, add one.
Check it:

```sh
grep -n '^MCP_ENABLED=' .env
```

`grep` shows the one `MCP_ENABLED=true` line.

**The admin role.** Only a user whose registry line carries `"role": "admin"` sees the MCP ACCESS card and may call
the admin routes. Open `<HOSTCTL_STATE_DIR>/registry/persistence.json` (default `.hostctl/`) in an editor and check
that `<user>`'s line has it, as the `admin` user's does from the committed seed (`deploy/backend/persistence.json:4`).
If it does not, add `"role": "admin"` to that line. Then restart:

```sh
make up
```

Nothing else is needed. Compose sets `BACKEND_MCP_TOKEN_FILE` (`deploy/docker-compose/docker-compose.yml:139`),
there is no signing key and no lifetime setting, and tokens can be created while MCP is off. `make up` recreates the
backend with the new environment. Delete `~/env-before-mcp` once MCP works.

- **A later role edit** needs `docker restart docker-observability-backend-1`: the backend reads its users once,
  at start.
- **A user with no role is a viewer.** It fails closed: no card, and 403 from every admin route.
- **A role other than `admin`, `operator` or `viewer`** makes the backend refuse the registry at start, so check
  that `make up` reports the backend healthy.

## 4. Create a token

**On the PC, in a browser,** signed in as `<user>`. Open Settings at the tailnet address, not `127.0.0.1`: the
config blocks carry the page's origin.

```text
http://<central-tailnet-ip>:3000/settings
```

1. Find **MCP ACCESS** and choose **Create token**.
2. Give it a label of 1–64 characters: letters, digits, space, `.`, `_` and `-`. Name the client it is for.
3. Choose an expiry: 7, 30 or 90 days, or a date. The server accepts 1 hour to 90 days, measured from the change.
4. The reveal shows the token **once**, as `obs_mcp_…`, with two config blocks per client (§5). After **Done**, it
   cannot be shown again.

Over plain `http://` the browser gives the page no clipboard, so a Copy button reports "Copy is unavailable here…"
(`apps/web/src/features/settings/McpTokenReveal.tsx:24`). Select the text and copy it by hand.

- **The limit is 20 tokens,** expired ones included. Delete one to create another.
- **Give each client its own token,** so that deleting one leaves the others working.
- **Never put a token in a URL.** It belongs in the `Authorization` header only.

## 5. Add it to a client

The reveal shows each client's two blocks: one with the token inline, and one that reads it from a variable or a
prompt. The forms below are the card's (`clientConfigs` in `apps/web/src/features/settings/mcpAccess.ts`), with
`<token>` where the inline block carries the token. Every block registers the server under the client-side name
`docker-logs`. That is your client's key for it, not the server's own name (`frondro`, §1).

| Client | Status |
|---|---|
| Claude Code | verified on a live stack |
| VS Code | format from the client's docs (checked 2026-11-02); connection checked on a live stack |
| Codex | format from the client's docs (checked 2026-11-02); connection checked on a live stack |
| Kilo Code | format from the client's docs (checked 2026-11-02); connection checked on a live stack |
| SRE agent (server-side) | on the compose network at `http://backend:8080/mcp`, as the `sre-agent` user; set up by [`operator-runbook.md`](operator-runbook.md) §11 |

### Claude Code

The documented form (`claude mcp add`: options before the name, `--header` after the URL):

```text
claude mcp add --transport http <name> <url> --header "Authorization: Bearer <token>"
```

The card's inline block is that command with the token in it, so pasted as is it stays in your shell history.
**The history-safe form, on the PC in Git Bash:** `read -rs T` shows nothing; paste the token and press Enter.

```sh
read -rs T
U='http://<central-tailnet-ip>:3000/api/mcp'
H="Authorization: Bearer $T"
claude mcp add --transport http --scope user docker-logs "$U" --header "$H"
unset T H
```

The entry is named `docker-logs`, so its tools are `mcp__docker-logs__<tool>`.

| Scope | Where it is stored | Who gets it |
|---|---|---|
| `--scope local` (the default) | `~/.claude.json`, under the current project | you, in this project only |
| `--scope project` | `.mcp.json` in the project root, meant for version control | everyone with the repository |
| `--scope user` (**recommended**) | `~/.claude.json` | you, in every project |

`--header` stores the token in plaintext in `~/.claude.json`, which is outside any repository. **Never pass a
literal token with `--scope project`**: it would land in a file meant to be committed.

**The `.mcp.json` alternative**, the card's second block, keeps the token out of every file. In the project root:

```json
{
  "mcpServers": {
    "docker-logs": {
      "type": "http",
      "url": "http://<central-tailnet-ip>:3000/api/mcp",
      "headers": { "Authorization": "Bearer ${MCP_TOKEN}" }
    }
  }
}
```

Claude Code expands `${MCP_TOKEN}` from the environment, so set it, unseen, in the shell that starts `claude`:

```sh
read -rs MCP_TOKEN
export MCP_TOKEN
```

- **If `MCP_TOKEN` is unset,** the config still loads, `claude mcp list` warns, and the literal text `${MCP_TOKEN}`
  is sent, which gets 401. An empty value counts as set.
- **Name it `MCP_TOKEN`.** In a remote server's `url` and `headers`, credential variables such as
  `ANTHROPIC_API_KEY` and `ANTHROPIC_AUTH_TOKEN` read as empty.
- **Approval:** a project-scope server prompts for approval in an interactive session
  (`claude mcp reset-project-choices` resets the choice). `claude -p` loads it without asking.
- The file holds no secret, but it names your tailnet address. This repository commits no `.mcp.json`.

### VS Code

The inline block goes in your user `mcp.json` (Command Palette › **MCP: Open User Configuration**), which lives in
your profile, outside any repository:

```json
{
  "servers": {
    "docker-logs": {
      "type": "http",
      "url": "http://<central-tailnet-ip>:3000/api/mcp",
      "headers": { "Authorization": "Bearer <token>" }
    }
  }
}
```

The second block goes in `.vscode/mcp.json` or the user `mcp.json`. VS Code asks for the token the first time the
server starts, and keeps it:

```json
{
  "inputs": [
    {
      "type": "promptString",
      "id": "docker-logs-token",
      "description": "Docker Logs MCP token",
      "password": true
    }
  ],
  "servers": {
    "docker-logs": {
      "type": "http",
      "url": "http://<central-tailnet-ip>:3000/api/mcp",
      "headers": { "Authorization": "Bearer ${input:docker-logs-token}" }
    }
  }
}
```

Merge a block into the file's `servers`, and `inputs`, rather than replacing the file.

### Codex

Either block goes in `~/.codex/config.toml`, which the Codex CLI and IDE extension share. Inline:

```toml
[mcp_servers.docker-logs]
url = "http://<central-tailnet-ip>:3000/api/mcp"
http_headers = { "Authorization" = "Bearer <token>" }
```

Or read from `MCP_TOKEN`, which must be set in the environment Codex starts from:

```toml
[mcp_servers.docker-logs]
url = "http://<central-tailnet-ip>:3000/api/mcp"
bearer_token_env_var = "MCP_TOKEN"
```

Check with `codex mcp list`, or `/mcp` in a session.

### Kilo Code

The inline block goes in the global `~/.config/kilo/kilo.jsonc`:

```json
{
  "mcp": {
    "docker-logs": {
      "type": "remote",
      "url": "http://<central-tailnet-ip>:3000/api/mcp",
      "headers": { "Authorization": "Bearer <token>" },
      "enabled": true
    }
  }
}
```

The second block reads `MCP_TOKEN` from the environment, and goes in the global file or a project's `kilo.jsonc`
or `.kilo/kilo.jsonc`. A project's config overrides the global one. Kilo writes the variable `{env:…}`, with no `$`:

```json
{
  "mcp": {
    "docker-logs": {
      "type": "remote",
      "url": "http://<central-tailnet-ip>:3000/api/mcp",
      "headers": { "Authorization": "Bearer {env:MCP_TOKEN}" },
      "enabled": true
    }
  }
}
```

Merge a block into the file's `mcp`. The older `mcp_settings.json` format is not covered.

### The SRE agent

The blocks in this section do not apply to it. The SRE agent is a server-side client on the compose network, not a
client on the PC: its endpoint is `mcp.endpoint` in `apps/sre-agent/config/agent.yaml`, and its token is set by
[`operator-runbook.md`](operator-runbook.md) §11.1. It reads as its own user, so its share of each store (2
per caller) is never a dashboard user's, and its agent reads stay inside MCP's 2-of-4 per host. Its calls write the
same one log line per call as any client's. It needs all eleven tools (`tools_missing` otherwise,
[`operator-runbook.md`](operator-runbook.md) §11.3). The guide is [`sre-agent.md`](sre-agent.md).

## 6. Check it

**On the PC, Git Bash, in the shell that set `U`:**

```sh
claude mcp list
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$U"
```

- `claude mcp list` shows `docker-logs` as connected.
- `curl`, which sends no token, prints `401`. That proves the relay and the endpoint are up and refuse
  an unauthenticated call.
- In a Claude Code session, `/mcp` shows `docker-logs` with eleven tools, `mcp__docker-logs__list_hosts` and so on.
- **Never check with `claude mcp get` or a debug log.** Either may show the configured header.

## 7. The tools

All eleven are read-only (`apps/backend/internal/mcp/server.go:55-67`, `:118-205`). The inputs are in
`mcp/tools.go:22-36`, `mcp/logtools.go:21-49`, `mcp/archivetools.go:30-66`, `mcp/stattools.go:12-16` and
`mcp/statshistory.go:19-25`. `?` marks an optional input. `get_container_stats_history` reads only the metric stores,
and the three tools after it read only the archive.

| Tool | Inputs | Returns |
|---|---|---|
| `list_hosts` | — | every host you may view, with its status (online, degraded, offline, unknown) and its newest heartbeat. It asks no agent |
| `get_host` | `host` | one host's status and live Docker summary: engine version, OS, architecture, container counts |
| `list_containers` | `host?`, `state?` (created, running, paused, restarting, removing, exited, dead, unknown), `include_removed?` (default false) | the containers on one host, or on every host. A host that does not answer is an error in its own entry, and the rest are still listed. With `include_removed`, each host's entry adds `removed`, the removed containers whose record the archive keeps, newest first; `removedOmitted` counts those that did not fit, and `archiveError` says when the host's archive could not be read |
| `get_container` | `container`, `host?` | one container's details |
| `get_container_logs` | `container`, `host?`, `lines?` (1–5000, default 100), `until?` (RFC 3339), `stream?` (stdout or stderr), `level?` (trace, debug, info, warn, error), `before?` and `after?` (a cursor this server returned), `since?` (RFC 3339), `chain?` (default true), `include_removed?` (default false) | lines, oldest first. The default call reads the newest lines from the agent and returns `olderCursor`, the hand-off into the archive; `before`, `after` and `since` read the archive, at most 1,000 lines a call, and `olderCursor`/`newerCursor` continue. With `chain`, a read back crosses into the earlier containers of the same service or name, each crossing a line of `kind` `divider` with that container's `containerId`. `source` (`archive` or `tail`) and `archive` (`archived`, `not_archived` or `unavailable`) say where the lines came from; `archiveHorizon` is the last archived line and `startReason` says the chain's first line was reached. `level` leaves out lines with no level |
| `search_container_logs` | `container`, `query` (1–256 characters, a plain substring, not a regex), `host?`, `case_sensitive?` (default false), `limit?` (1–500, default 50), `stream?`, `level?`, `until?`, `before?`, `since?`, `chain?`, `include_removed?` | the newest matches over all of the container's archived history, its earlier containers included, oldest first, each with a `cursor` for `get_log_context`. `olderCursor` continues with `before`, and the first call also returns `totalMatches`, a best-effort count. A container that is not archived is searched in its newest 5,000 lines from the agent, and `source`/`archive` say so |
| `get_container_stats` | `container`, `host?`, `include_samples?` | the latest, minimum, average and maximum of CPU %, memory, memory % and the network rates over the agent's window of about 5 minutes, plus up to 60 samples on request. Its description points to `get_container_stats_history` for anything older than about 5 minutes |
| `get_container_stats_history` | `container`, `since` (RFC 3339), `host?`, `until?` (RFC 3339, default now, at most 366 days after `since`), `points?` (10–60, default 30; a maximum, and fewer may come back), `chain?` (default true) | one container's recorded CPU, memory and network history beyond the agent's window, from both metric tiers, across its earlier containers by default: four summaries, the memory limit and online CPUs, and up to `points` evenly spaced points, oldest first. It never asks an agent for the data. See *Metrics history* below |
| `get_log_context` | `container`, `cursor` (any cursor these tools returned), `host?`, `lines_before?` and `lines_after?` (1–200, default 10), `chain?`, `include_removed?` | the archived lines around the cursor's position, oldest first; `anchor` is the index of the cursor's own line, or -1. It does not cross into an earlier container: a divider line and a cursor mark the edge |
| `get_log_histogram` | `container`, `host?`, `since?` (default the first archived line), `until?` (default now), `buckets?` (1–200, default 100), `query?`, `case_sensitive?`, `stream?`, `level?`, `chain?`, `include_removed?` | one container's archived line counts per time bucket, split stdout and stderr, across its earlier containers; `total` is the sum |
| `search_logs` | `query`, `host?`, `name?` (an exact container name), `compose_service?` (an exact compose service), `case_sensitive?`, `limit?` (1–500, default 50, shared by every container), `stream?`, `level?`, `since?`, `until?`, `include_removed?` | the matches in many containers' archives, grouped per container with each match's `cursor` and that container's `olderCursor` (continue it with `search_container_logs`). Only archived containers are searched, the most recently active first, one after another, each without its earlier containers. `containersNotSearched` counts those past 25, the limit or the time budget |

**Bounds** (`mcp/render.go:10-19`, `mcp/reads.go:15-16`, `mcp/archive.go:24`, `mcp/archivetools.go:26`,
`mcp/statshistory.go:27-29`, `mcp/server.go:46-49`):

- **64 KiB per reply,** measured as the result's JSON. The lines nearest the read's start are kept (the newest, for a
  read back from now), `omitted` counts the others, and a cursor continues exactly where the kept lines end.
- **2 KiB per line,** after ANSI codes are stripped. A longer line is cut and marked `truncated`.
- **The tail fallback reads at most the newest 5,000 lines; the archive has no line horizon.** An archive read
  returns at most 1,000 lines a call (`maxPageLimit`), and a cursor reaches the rest.
- **`search_logs` searches at most 25 containers.** `get_log_context` returns at most 200 + 200 lines, and
  `get_log_histogram` at most 200 buckets.
- **60 samples** at most with `include_samples`.
- **60 points** at most from `get_container_stats_history` (`points` 10–60, default 30, a maximum), over a range of
  at most 366 days. A bound outside these is refused with `invalid_arguments`, never clamped.
- **2 + 2 agent reads per host:** MCP holds at most 2 tail reads and 2 window reads per host at a time, out of each
  agent pool of 4, so the dashboard always keeps 2. A full share or pool is retried once after 500 ms, then answers
  `busy`.
- **Store reads** go through the backend's one `history.Service`, under `LOGSTORE_MAX_CONCURRENT_QUERIES` with at
  most 2 per caller. The caller is the token's owner, so MCP shares that user's two slots with their browser's
  history views. A full share is retried once after 500 ms, then answers `busy`. A store read never takes an agent
  read slot.
- **Metric-store reads** go through the backend's one `metricstore.Reader`, under `METRICSTORE_MAX_CONCURRENT_QUERIES`
  with at most 2 per caller per tier. The caller is the token's owner, so MCP shares that user's share with their
  open dashboard history charts. A full share is retried once after 500 ms, then answers `busy`. A metric-store read
  never takes an agent read slot.
- **25 s per call,** every phase included: the backend's 30 s write timeout less 5 s (`api/routes.go:308`,
  `CallBudget`). So `LOGSTORE_QUERY_TIMEOUT` above 25 s buys nothing for an MCP call.
- **Request bodies:** at most 1 MiB at the relay (`route.ts:12`) and 64 KiB at the backend (`server.go:49`).

**Naming a container.** `container` is an exact name, a full id, or an id prefix of at least 12 hex characters. It
is resolved on `host`, or on every host you may view when `host` is left out. The lookup never guesses: more than
one match is `ambiguous_container`, with the candidates listed. With `include_removed`, removed containers and those
only the archive knows are resolved too, the newest of one name on a host first. Timestamps are UTC RFC 3339.

**History: where a reply comes from** (`mcp/archive.go`, `mcp/archivetools.go`):

- **The vocabulary.** `source` is `archive` or `tail`: the store, or the agent's newest lines. `archive` is
  `archived`, `not_archived` (the store holds nothing for the container) or `unavailable` (the store did not answer).
- **The fallback.** Only a call with no `before`, `after` or `since` falls
  back to the agent's tail, when the container is not archived or the store is unavailable, and `source`/`archive`
  say so. A cursor or `since` call, and the three archive tools, never fall back: they answer `archive_disabled` or
  `archive_unavailable`. A busy store is retried once, then answers `busy`; it never falls back.
- **The default call** of `get_container_logs` reads the agent's tail, as before. For an archived container it
  returns `olderCursor` at the tail's oldest line, so the next call pages back into the archive from there.
- **Cursors** resume at the edge of the kept lines, under the 64 KiB cap, so no line is skipped between calls.
- **A `since`-only `search_container_logs`** reads oldest first, and its `newerCursor` has no `after` to continue
  with: narrow `since` instead.
- **Matching** is one rule on every path: case-insensitive unless `case_sensitive`, on the literal query, never a
  regex, and the archive and the tail fold case the same way. The tail matches after the ANSI strip and the archive
  matches the stored text, so a query that spans a colour code can match on one and not the other.
- **Seam twins.** A line stamped exactly at the hand-off from the agent's lines to the archive can appear on both
  sides once.
- **Lag.** The archive can trail the agent's tail by a few seconds; lines newer than `archiveHorizon` are not yet
  archived.
- **Unrecorded containers.** A container whose record is absent from its host's archive state is not searched by
  `search_logs`.

**Metrics history: `get_container_stats_history`** (`mcp/statshistory.go`):

- **What it reads.** The backend's one `metricstore.Reader`, over the raw tier (every sample, kept 30 days) and the
  rollup tier (one point a minute, kept 100 years), joined where the rollups end. It reads as the token's owner,
  after `CanViewHost` and `CanViewContainer`. The tool computes no rate: the rates are the stores'.
- **The fields.**
  - `hostId`, `containerId` and `containerName` (absent in the direct form).
  - `from` and `to`: the interval the points cover. `stepSeconds`: the step between points.
  - `coverage`: the share of points with any data, to 3 decimals.
  - `segments`: one or two `{from, to, stepSeconds, tier, status}`, rollup first; more when a container of the chain
    could not be read. `tier` is `raw` or `rollup`, and
    `status` is `ok` or `unavailable`.
  - Four summaries, `cpuPercent` (percent of one CPU), `memoryBytes`, `networkRxBytesPerSecond` and
    `networkTxBytesPerSecond`, each `{latest, min, avg, max}`, or `null` when no point carries the metric.
  - `memoryLimitBytes` and `onlineCpus`: the newest value that is set.
  - `points[]`, oldest first, each `{time, cpuPercent, cpuPercentMax, memoryBytes, memoryBytesMax,
    networkRxBytesPerSecond, networkTxBytesPerSecond}`. `time` is the end of the point's window, and `null` is no data.
  - `unsearched`: the hosts a lookup without `host` could not search.
  - `containers`, `startReason` and `candidates`: the containers the history covers, and why it stops (*Across
    redeploys* below). They are absent when the history is the named container's alone.
- **Across redeploys.** By default (`chain` true) the history continues into the earlier containers of the same
  compose service or name, linked by the same rules as `get_container_logs`. Each container is read by its own id,
  never by its name, and a point belongs to the container whose life the end of its window falls in, so the point
  whose window holds a redeploy shows the newer container. `containers` lists them newest first, each
  `{containerId, name, from, to}`: `from` is when the container was created (or first archived), and `to` is when the
  next newer one was created, `null` for the named container. `startReason` appears only when the chain stops
  inside the range: `container-start` (no earlier container), `ambiguous-predecessor` (more than one could be the
  earlier container; `candidates` lists those you may view, newest first) or `chain-limit` (the chain reached 32
  containers). A container with no record in the archive, or an archive that is off or cannot be read, is read
  alone. `chain=false` reads only the named container.
- **`points` is a maximum.** The step is rounded up to a clean value (2 seconds to 1 day, then whole days) and is
  never finer than twice the host's sample interval, so fewer points than asked may come back: 7 days gives 28 points
  at the default 30, and 30 days gives 30 at the default and 60 at 60.
- **History trails real time by about 30 s.** The newest point ends at or before `until` and at least 30 s before
  now: the stores may still be receiving the last 30 s, so those points are left out, and `coverage` and the
  summaries count only the points returned. Each point is a whole step, so the step still in progress is not included
  either: at a 1-day step ending now, `latest` is yesterday's average. When no point of the range has settled, or the
  range is shorter than one step, the reply is `{hostId, containerId, containerName, stepSeconds, note, unsearched}`:
  a note, with no points, summaries or coverage. For the current values, use `get_container_stats`.
- **Smoothing at coarse steps.** Each point is the average over its window, with CPU's and memory's peak beside it.
  `min`, `avg` and `latest` are taken over the points' averages, so at a 1-day step a short dip is smoothed. `max` is
  a true peak for CPU and memory, and the highest point for the network rates.
- **The direct form.** Pass `host` and the container's full 64-character id, and no agent is asked. It reads an
  offline host's containers and a removed container, even one with no log-archive record, which has no page in the
  dashboard. The reply then has no `containerName`. Any other `container` is looked up through the agents, as
  `get_container_stats` does.
- **One failed tier, or one container of the chain that could not be read, is still an answer.** That segment is
  `unavailable`, its points are `null` and `coverage` drops.
  Only when nothing can be read does the call fail, with `metrics_unavailable`.
- **Where the data starts.** History begins when the metrics writer first ran. A container older than that has
  nothing before it, and those points are `null`.
- **Size.** At most 60 points keep the reply within 64 KiB by construction; the widest measured is 19,096 B. Claude
  Code reads it inline (*Large replies* below).

**Tool errors** (`mcp/errors.go:15-37`, the messages at `:47-85`). A failed call returns `isError` with the text `<code>: <message>`, and the
message never echoes an argument:

| Code | Meaning |
|---|---|
| `invalid_arguments` | an input is out of range; the message names the rule |
| `host_not_found` | no host you may view has that id. A host you may not view reads the same |
| `container_not_found` | no container you may view matches. **A container you may not view reads as not found.** Hosts that could not be searched are listed |
| `prefix_too_short` | nothing has that name, and an id prefix needs at least 12 hex characters |
| `ambiguous_container` | more than one container matches; the candidates are listed |
| `host_unavailable` | the host's agent did not answer: offline, Docker unavailable, a timeout or the call budget. The message names the host's status |
| `bad_gateway` | the agent's reply was not usable |
| `canceled` | the request was cancelled |
| `busy` | the host's agent is busy with other log or stats reads, or your share of the archive's reads is in use, perhaps by an open history view in the dashboard, or your share of the metric stores' reads is in use, perhaps by an open stats history view; try again shortly |
| `archive_disabled` | the container's logs are not archived, or the archive is off. `get_container_logs` and `search_container_logs` without `before`, `after` or `since` still read its newest lines from the agent |
| `archive_unavailable` | the archive cannot be read right now. The same two calls without `before`, `after` or `since` still read the newest lines from the agent |
| `metrics_disabled` | "this container has no recorded metrics history on this host; get_container_stats still reads the agent's last 5 minutes of a running container": its host's publisher is off or its agent predates it, it is past the sampled-container limit, or it is not recorded yet |
| `metrics_unavailable` | "the metrics history cannot be read right now; get_container_stats still reads the agent's last 5 minutes of a running container": the metrics state or both metric tiers could not be read |
| `internal_error` | the server could not complete the request |

**Large replies.** Claude Code warns above 10,000 tokens. Above 25,000 by default (`MAX_MCP_OUTPUT_TOKENS`), it
saves the result to a file under `~/.claude/projects/…/tool-results`, and it does the same for any text result over
50,000 characters, whatever its token count. Our 64 KiB cap is above that line, so Claude Code reads a capped log
reply from a file. That is expected. A `get_container_stats_history` reply stays well under that line (19,096 B at
the widest measured), so it is always read inline. Its own `MCP_TIMEOUT` and `MCP_TOOL_TIMEOUT` need no change,
because the server ends every call within 25 s.

## 8. When it fails

- **401** with a bare `WWW-Authenticate: Bearer` and the body `{"version":1,"error":"unauthenticated"}`
  (`mcp/bearer.go:31` `challenge`, `:125` `writeUnauthenticated`). The cause may be:
  - no `Authorization` header, or the session cookie alone;
  - a malformed bearer: anything but `obs_mcp_` and 43 base64url characters;
  - a session token used as the bearer;
  - an unknown token: it was deleted, or the `mcp-tokens` volume was removed;
  - an expired token;
  - an owner who is no longer in the registry;
  - a literal `${MCP_TOKEN}`.

  These are deliberately indistinguishable. Claude Code shows the server as failed and does not fall back to OAuth,
  because the challenge names no authorization server. Re-date the token (§9) or create another (§4), then add it
  again (§5).
- **404 `404 page not found`:** MCP is off. `MCP_ENABLED` is not `true`.
- **405 with `allow: POST`:** the request was not a POST. The relay answers this whatever `MCP_ENABLED` says.
- **413:** the request body is over 1 MiB.
- **500 `internal_error`:** the user store failed. The backend logs one line with the request id.
- **502:** `web` could not reach the backend, or the backend did not answer within the relay's 35 s
  (`apps/web/src/lib/api/backend.ts:123`, `PASS_THROUGH_TIMEOUT_MS`). No request is held that long: every tool call ends within 25 s, and
  `subscriptions/listen` is answered at once.
- **`subscriptions/listen` is not a failure, and is never held.** The server pushes no notifications, so it
  advertises `tools: {}`, with no `listChanged`, and Claude Code opens no listen. A client that sends one anyway
  gets `200` `text/event-stream` at once: an acknowledgement that agrees to nothing (`"notifications":{}`), then
  the result, and the stream ends. At protocol `2026-07-28`, a listen without an `Mcp-Method` header gets `400`,
  JSON-RPC `-32020`, instead.
- **No answer at all:** the PC is not on the tailnet, or `PUBLISH_ADDR` is not that address.
- **Settings shows no MCP ACCESS card:** the signed-in user has no `"role": "admin"`, or the backend has not
  restarted since the role was added (§3).

## 9. Re-date or delete

Both are on the MCP ACCESS card, in the token's row, and both take effect at the next call, with no restart.

- **Change expiry** sets a new expiry, 7, 30 or 90 days or a date, measured from now. It also re-enables an expired
  token. The token itself is unchanged, so no client needs an edit.
- **Delete** asks you to confirm. The next call with that token gets 401. Then remove the server from each client
  that used it: for Claude Code, as below; for the others, delete the `docker-logs` entry you added in §5.

```sh
claude mcp remove docker-logs
```

**The store.** The backend keeps every token record in one file on its `mcp-tokens` volume. `make down` keeps the
volume, so the tokens survive it. To delete every record, after `make down`:

```sh
docker volume rm docker-observability_mcp-tokens
```

Never hand-edit the store while the backend runs: it reads the file only at start and rewrites it at each change,
so the edit is ignored, then lost. If you must, stop the backend, edit the file, then start it.

## 10. Why claude.ai and Desktop connectors cannot reach it

- **They connect from Anthropic's cloud.** A claude.ai custom connector "connects to your remote MCP server from
  Anthropic's cloud infrastructure, rather than from your local device", so the server must be reachable from
  Anthropic's IP ranges, and a private network or VPN fails. Claude Desktop's remote connectors are configured and
  brokered through your Claude account, so they come from Anthropic too
  ([Claude help center](https://support.claude.com/en/articles/11175166-getting-started-with-custom-connectors-using-remote-mcp),
  checked 2026-11-01). A tailnet address is unreachable for them.
- **There is no public HTTPS endpoint and no OAuth.** The endpoint takes a bearer token over plain HTTP.
- **Other local clients:** VS Code, Codex and Kilo Code take the same URL and header; their blocks are in §5.
  Cursor is not covered, and no Claude Desktop stdio bridge is provided.

The Claude Code facts in §5–§7 are from [code.claude.com/docs/en/mcp](https://code.claude.com/docs/en/mcp),
checked 2026-11-01 and 2026-11-02. The other clients' formats are from
[VS Code](https://code.visualstudio.com/docs/agents/reference/mcp-configuration),
[Codex](https://learn.chatgpt.com/docs/extend/mcp?surface=cli) and
[Kilo Code](https://kilo.ai/docs/features/mcp/using-mcp-in-kilo-code), checked 2026-11-02.

## 11. Security notes

- **The posture** is in [`security.md`](security.md): the *Enforced* MCP rows and the *Not enforced* MCP block.
- **Shown once, stored hashed.** The backend keeps only each token's SHA-256, in a mode-0600 file on its
  `mcp-tokens` volume. A lost token cannot be shown again: delete it and create another (§9, §4).
- **A token reads everything.** Authorization is `AllowAuthenticated`, so any valid token reads every host, every
  container, all retained history and all recorded metrics, removed containers included, whichever admin created
  it. MCP reads metrics history as the token's owner.
- **Each token names its creating admin.** The `mcp token changed` log line carries the action and the token's id
  only.
- **Where copies live:** the clipboard, and on Windows its history (Win+V); your shell history, if the card's
  inline command was pasted; `~/.claude.json` after `claude mcp add --header`; every client file holding an inline
  block; and any shell profile where you persist `MCP_TOKEN`. Clear the clipboard history after setup.
- **The transport is plain HTTP** inside the tailnet's WireGuard tunnel. Never enable MCP while `PUBLISH_ADDR` is
  anything but loopback or a tailnet address.
- **The SRE agent's token** is a `0600` file on the agent's volume, never in `.env`. Its owner, `sre-agent`, holds no
  role, and like any token it reads everything (`AllowAuthenticated`) ([`sre-agent.md`](sre-agent.md) §3).
