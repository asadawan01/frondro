# The SRE agent — operator and user guide

This guide turns the SRE agent on and off, sets up its identity and its model provider, explains the chat and its
case view, the budgets and the YAML, and lists what to do when something fails. What the agent enforces, and what it
does not, is in [`security.md`](security.md) (the SRE agent rows and the *SRE agent* block of *Not enforced*). The
identity procedure and the server's state are in [`operator-runbook.md`](operator-runbook.md) §11.

## Conventions

- **Placeholders.** `<host>` is a host id (`host_01`); `<container>` a container name or id; `<state>` the state
  directory, `HOSTCTL_STATE_DIR` (`.hostctl` by default); `<id>` a conversation id; `<key>` your OpenAI API key;
  `<file>` a ChatGPT credential file; `<central>` the central host's SSH destination. Replace each one before you run
  a command. Never write a real key, token or credential into a file you share or commit.
- **Where a block runs** is named above it: *Central host, repository root*; *the PC, the checkout's root*; or *a
  browser*.
- **The agent's container** is `docker-observability-sre-agent-1`, from the compose project name. Set it once per
  shell, on the central host:

  ```sh
  C=docker-observability-sre-agent-1
  ```

- **Every `sh` line is one command under 80 characters,** with no `#`, no trailing comment and no loop. Paste them
  one at a time. A secret is read with `read -rs`, which echoes nothing.
- **Help is the reference.** `docker exec "$C" sre-agent --help`, and `--help` after any command, print every flag
  (`apps/sre-agent/src/sre_agent/cli.py:338-379`).

## 1. What it is

A chat with an AI SRE agent about the system's containers. You ask a question, and each turn picks a route and shows
it:

- **Answer:** from what the conversation already holds, with no tool call;
- **Lookup:** a bounded loop of tool calls;
- **Investigate:** the differential investigation, which ends in a case file.

Follow-ups reuse the evidence already gathered. The agent reads only through MCP's eleven read-only tools
([`mcp.md`](mcp.md) §7), as the `sre-agent` user. It has no shell, file or web access, and nothing it reads can make
it act: log text is data. Every claim must cite evidence, and a claim that cites nothing, or cites a value or time
that does not match what it read, is dropped, visibly ("Dropped by the verifier").

It is **off by default.** It runs as the `sre-agent` service under the compose profile `sre`, and the `web`
service reaches it over gRPC inside the compose network. The port is never published.

**Egress.** What the agent reads through MCP, container log excerpts included, goes to OpenAI after redaction by its
six patterns (§10). This egress is by design. The OpenAI URLs are fixed in code, but the network does not
enforce them ([`security.md`](security.md), *Not enforced*, SRE agent).

**What it cannot see.** OOM kills, health checks, restart history and host-level metrics have no MCP tool, so the
investigation marks the hypotheses that need them untestable, never refuted, and lists the missing data as a blind
spot.

## 2. Enable it, and turn it off

**Prerequisites:** the stack runs (`make up`), and MCP is on (`MCP_ENABLED=true`, [`mcp.md`](mcp.md) §3).

1. **In an editor, set three keys in `.env`** on the central host:

   - `SRE_AGENT_ADDR=sre-agent:50051`, the address `web` calls;
   - `COMPOSE_PROFILES=sre`, or `COMPOSE_PROFILES=sre,multihost` where you use the `multihost` profile;
   - keep `SRE_LLM_PROVIDER=openai_api_key`, the default (§4).

   Keep the profile **in `.env`**, not only on the command line. `make up` reads `COMPOSE_PROFILES` from the
   process environment or `.env`, and when `sre` is missing it removes the agent (`Makefile:223-228`, `:273-275`).
   A later plain `make up`, such as a runbook step, would otherwise turn the agent off.

2. **Start it.** Central host, repository root:

   ```sh
   make up
   ```

   The first build of the agent's image takes a few minutes. `make up` prints
   `hostctl init: sre-agent shared secret created (secrets/sre_agent_shared_secret)` once, and `kept` after that.
   A newly minted secret recreates the stack, so that both readers, `sre-agent` and `web`, see it.

3. **The identity:** the `sre-agent` user and its MCP token (§3).
4. **A model provider:** the API key (§4) or, off by default, your ChatGPT plan (§5).
5. **Verify.** Central host, repository root:

   ```sh
   docker exec "$C" sre-agent mcp check
   docker exec "$C" sre-agent llm check
   ```

   Expected: `sre-agent mcp check: ready, 11 tools listed, 11 of 11 configured`, and
   `sre-agent llm check: ready (openai_api_key, key from …, 4 roles, …)`. `llm check` lists the models and spends
   no tokens. In the browser, the nav shows **SRE agent**.

**The two switches.** The entry points depend on the address alone; the profile decides whether the agent
runs.

| `SRE_AGENT_ADDR` | `sre` in `COMPOSE_PROFILES` | What the dashboard does |
|---|---|---|
| unset | either | no entry point renders, and every `/api/sre/…` route answers an empty 404 |
| `sre-agent:50051` | yes | on |
| `sre-agent:50051` | no | the entry points render, `/sre` says "Investigator unavailable", and the routes answer 503 `sre_unavailable` |

**Turning it off:** in an editor, unset `SRE_AGENT_ADDR` and drop `sre` from `COMPOSE_PROFILES`, then run `make up`.
It removes the container (`rm -sf sre-agent`) and keeps the `sre-agent-state` volume, so the conversations are
there when you turn it on again.

**Limits.** `SRE_AGENT_CPUS` (1.0) and `SRE_AGENT_MEMORY_LIMIT` (1GB, binary) bound the container
(`.env.example:150-151`). Both are provisional: not yet validated under load. The agent has **no restart policy**: after a crash or a host
reboot it stays down until `docker start "$C"` or `make up` with the profile.

## 3. The `sre-agent` user and its MCP token

The agent reads through MCP as its own registry user, `sre-agent`. Its store reads therefore use that user's share
of each store (2 per caller) and its agent reads stay inside MCP's 2-of-4 per host, so a dashboard user is never
starved by it. The user is created with the admin role only so that it can make its own
MCP token in Settings, and the role is then removed: the bearer check looks only the token's owner up, so the token
keeps working as a viewer's. The token is a `0600` file on the agent's own volume, `/var/lib/sre-agent/mcp-token`,
written by `sre-agent mcp set-token`; it is never in `.env`. A token expires after at most 90 days, so re-date it
before then.

Follow [`operator-runbook.md`](operator-runbook.md) §11.1; re-date or replace by §11.2; readiness reasons are
§11.3.

## 4. The model provider: an OpenAI API key

The default provider (`SRE_LLM_PROVIDER=openai_api_key`). There are two ways to give the agent the key.

**(a) On the dev stack:** in an editor, set `OPENAI_API_KEY=<key>` in `.env`, then `make up`. Compose passes it to
`sre-agent` only, never to another service and never as a build argument (`.env.example:144`).

**(b) On a server: the key file.** Central host, repository root:

```sh
read -rs K
printf '%s\n' "$K" | docker exec -i "$C" sre-agent llm set-key
unset K
docker restart "$C"
```

`set-key` validates the key (20 to 512 printable characters, no spaces), writes it to
`/var/lib/sre-agent/openai-api-key` with mode `0600`, never echoes it, and prints
`sre-agent llm set-key: written to /var/lib/sre-agent/openai-api-key; restart sre-agent to use it`. A malformed
paste prints `not an API key (20-512 printable characters, no spaces)` and changes nothing. A new key takes effect
at the next restart, hence the last line. The file **wins over** `OPENAI_API_KEY`.

**Check it.** Central host, repository root:

```sh
docker exec "$C" sre-agent llm check
```

It lists the models, spends no tokens, and prints
`sre-agent llm check: ready (openai_api_key, key from file, 4 roles, …)`; the source is `file` or `environment`. The
agent's start log carries `llm provider openai_api_key: key from <source>`, which names the source and never the
key. `sre-agent llm check --smoke` makes **one paid model call**; it is optional.

If `llm check` says `not ready: models_missing`, a model id in `apps/sre-agent/config/agent.yaml` is not offered to
your key. The ids are provisional. They are changed in the YAML, then a rebuild (§8), never by hand on a running
server.

**Never print the key.** No `printenv` of it, and no `cat` of its file.

## 5. The model provider: your ChatGPT plan (off by default)

The agent can use your ChatGPT plan instead of an API key. It is **off by default**, and it is never a fallback: an
agent set to the API key never uses the plan, and the reverse. The steps below are the built procedure, tested against a fake authorization server.

**One person only.** OpenAI's Sign in with ChatGPT terms let one plan serve one person. While the agent uses the plan
and this install has more than one user, the dashboard refuses to start a conversation, send a message or resume a
turn, with "The SRE agent is on a ChatGPT plan, which may serve only one person, and this frondro install has more
than one user. Ask the operator to switch the agent to an OpenAI API key." The request never reaches the model, so
nothing goes to OpenAI. Reading, cancelling and deleting conversations still work. The count is every user in the
registry except the agent's own `sre-agent` user (§3), so give that user exactly that name. The backend reads its
users only at start, so a user added or removed by hand counts from the next backend restart. To share the agent
with more than one person, use an API key (§4).

> Not affiliated with or endorsed by OpenAI. ChatGPT is a trademark of OpenAI.

**The ChatGPT mark.** The dashboard draws OpenAI's ChatGPT mark only on the **Continue with ChatGPT** action,
unmodified, and the provider chip names the plan in words. The ChatGPT name and mark belong to OpenAI, and frondro's
MIT licence does not cover them.

**Privacy.** On the plan path the agent sends OpenAI two things. First, the sign-in and each token refresh, to
`https://auth.openai.com`. Second, each model call, to `https://api.openai.com/v1`. A model call's prompt holds your
question, the conversation so far and what the agent read through MCP, container log excerpts included, after the
six redaction patterns (§10). The credential stays on your central host, in
`/var/lib/sre-agent/chatgpt-credentials.json`, mode `0600`, on the agent's own volume. Only its tokens leave, and only
to those two OpenAI endpoints. frondro sends nothing to its authors: no service has telemetry, analytics, crash
reporting or an update check.

1. **Sign in, on the PC, at the checkout's root.** This needs `uv` and `make python-deps`:

   ```sh
   uv run --project apps/sre-agent sre-agent auth login
   ```

   It opens a browser to sign in, and waits for the answer on a `127.0.0.1` callback, port 1455 by default
   (`--port`; `0` picks a free one), for up to 300 seconds (`--timeout`, 10 to 1800). It writes the credential file
   to `~/.config/sre-agent/chatgpt-credentials.json` (`--credentials` for another path, never inside a repository)
   and prints `copy this file to one host only, run sre-agent auth import there, then delete this copy`. `--new`
   registers again, ignoring a saved record.

2. **Copy it to the central host over SSH.** The PC, in Git Bash:

   ```sh
   scp ~/.config/sre-agent/chatgpt-credentials.json <central>:
   ```

3. **Import it.** Central host, in the directory that holds `<file>`:

   ```sh
   docker exec -i "$C" sre-agent auth import < <file>
   ```

   It writes `/var/lib/sre-agent/chatgpt-credentials.json`, mode `0600`, with this host's id.

4. **Delete both copies** outside the volume: `rm <file>` on the central host, and on the PC:

   ```sh
   rm ~/.config/sre-agent/chatgpt-credentials.json
   ```

5. **Switch the provider:** in an editor, set `SRE_LLM_PROVIDER=chatgpt_plan` in `.env`, then `make up`, which
   recreates the agent with the new value. `docker restart` keeps the old environment, so it does not switch. If the
   agent already uses the plan (a new sign-in after "Sign in again"), `docker restart "$C"` is enough.

The plan's status shows in the provider chip (§6) and in `llm check`'s readiness reasons (§9).

**Limits:**

- The Plus usage limit is shared with your own ChatGPT use. A turn that meets it pauses ("Paused by the ChatGPT
  plan"); Resume it after the reset.
- A refresh token is lost after 30 idle days; then sign in again.
- There is no logout or revocation from the app.
- On Windows the PC copy's `0600` is not enforced, so delete it at once.

**Egress:** the sign-in and the refresh go to `https://auth.openai.com`, and the model calls to
`https://api.openai.com/v1`. Both are code constants (`apps/sre-agent/src/sre_agent/llm/plan/endpoints.py:9-14`).

## 6. Using the chat

**Entry points**, all hidden while `SRE_AGENT_ADDR` is unset:

- the nav item **SRE agent**, and its Quick Open item;
- **Investigate** on a container's Logs and Stats tabs, which opens the chat in a panel over the container page,
  with that container and the range on screen as its context, above the container's recent conversations; closing
  and reopening it on the same container returns to the conversation it last showed.

The page `/sre` lists the conversations and starts free chats; `/sre/<id>` holds one conversation.

**A turn.** Its route badge reads **Answer**, **Lookup** or **Investigate** ("Choosing a route…" until the router
has picked). The draft streams first, then the verified segments replace it. "General" marks an explanation that
claims nothing about the system. "Dropped by the verifier (N)" lists what was removed, each with its reason.

**Citations.** Each claim carries chips that open its evidence in the dashboard:

- a metrics chip opens the Stats tab at the evidence's range (`?tab=stats&statsRange=<fromMs>_<toMs>`);
- a logs chip opens the Logs tab at the instant, with the line selected (`?logsAt=<RFC 3339>`). The value must
  match `logsAtInstant`'s grammar (`apps/web/src/lib/timestamp.ts:30`); it is normalised to UTC, wins over `?tab=`,
  and is dropped at the next tab switch. The link works with the agent off too;
- a removed container's chip opens its archive page.

**The case view.** The selected turn's case fills the main column. The thread and the composer sit in a side
column beside it from a 724 px chat, and below it, case first, in a narrower one. Drag the column's edge, or use
the arrow keys on it, to set the thread's width within [280 px, min(720 px, the chat − 360 px)]: the case always
keeps 360 px (`apps/web/src/features/sre/ThreadResizer.tsx:27`; `apps/web/src/styles/sre.css:50-61`).

- Above the tabs: the verdict header, and the **Incident timeline** canvas
  (`apps/web/src/features/sre/present.ts:212`): charts read through the dashboard's own history read,
  hatched where data is missing ("Missing data"), with each chart's gaps listed in words; a coverage gap is listed,
  not drawn.
- The tabs **Findings**, **Evidence** and **Run** (`apps/web/src/features/sre/present.ts:361`):
  - **Findings** holds *Hypotheses*, each with its standing (UNTESTABLE is not refuted), and an investigation's
    *Case file*, which has *Export Markdown*;
  - **Evidence** lists the records the turn gathered or cited, each with its citation chip, and **Cited** when the
    answer or the case file cites it;
  - **Run** holds the *Reasoning map*, whose running nodes pulse and say "Running" (reduced motion stops the
    pulse, not the word), and *Tools and budgets*: each call, with "Cached" or "N busy retries", and the
    *This turn* and *This conversation* gauges (tool calls, model calls, tokens, wall time, as "used of limit").
- The tabs keep their content mounted, so switching tabs or turns reads nothing new.
- The same view opens in Investigate's side panel (see *Entry points* above).

**Turn states:** "Working…", "Stopped at a budget", "Cancelled", "Failed: …", "Paused by the ChatGPT plan", and
"Interrupted: the agent restarted while this turn ran". The actions are **Cancel**, **Retry** and **Resume**.

**Sharing.** Conversations are shared. Any signed-in user, whatever the role, may chat, cancel, resume and delete.
Retention is 30 days or 500 conversations, whichever removes first (`agent.yaml` `server.retention`). A
conversation whose turn is running or paused is never removed. On the ChatGPT plan, turns are refused while more
than one person has an account (§5).

**The provider chip** sits in the `/sre` and `/sre/<id>` toolbars and in Investigate's side-panel header. It shows nothing while its read is pending or failed.

| Provider and state | Chip | Action |
|---|---|---|
| API key, ready | "API key" | — |
| plan, ready | "Using ChatGPT plan" | **Manage usage** |
| plan, paused | "Usage limit reached" | **Manage usage** |
| plan, sign-in required | "Sign in again" | **Continue with ChatGPT**: "Run `sre-agent auth login` on your PC, then `sre-agent auth import` on the server" (§5) |
| access refused | "Access refused" | — |
| unavailable | "Unavailable" | — |

While the provider is the plan, the notice "Not affiliated with or endorsed by OpenAI. ChatGPT is a trademark of
OpenAI." sits under the chip in every SRE frame, and the ChatGPT mark appears only on **Continue with ChatGPT** (§5).

The plan's welcome note shows once per browser. **Manage usage** opens `https://chatgpt.com/settings/usage` in a
new tab, with no referrer. It is the one link in the SRE pages that leaves the app.

## 7. Budgets

Every turn, and every conversation, is bounded on four counts (`apps/sre-agent/config/agent.yaml:63-65`):

| Budget | Tool calls | Model calls | Tokens | Wall time |
|---|---:|---:|---:|---:|
| a turn | 40 | 20 | 200,000 | 300,000 ms (5 min) |
| a conversation | 400 | 200 | 2,000,000 | 3,600,000 ms (1 h) |

A turn's limit never exceeds its conversation's, and none is 0. At a limit, the turn answers with what it
had and says so: "Stopped at a budget" (`OVER_BUDGET`).

Also bounded (`agent.yaml:66-76`):

- the history a turn sees: the last 6 turns, 4,000 characters each, plus a rolling summary of 4,000 characters;
- the evidence carried between turns: 24 items of 800 characters;
- a lookup: 5 steps of at most 4 calls;
- at most 4 turns running at once; a fifth gets `sre_resource_exhausted`.

The router costs one model call per turn. The numbers are provisional: not yet tuned on real workloads. To change one, edit
the YAML, validate it and rebuild (§8).

## 8. Authoring the YAML

The configuration is in `apps/sre-agent/config/`:

| File | Holds |
|---|---|
| `agent.yaml` | the providers and their model ids, `llm:`, `mcp:` (the endpoint, the classes, busy retries, the cache and the **redaction** patterns), `budgets:`, `conversation:` and `server:` |
| `graph.yaml` | the investigation graph: its nodes, their labels, and `max_loops` / `on_max_loops` |
| `hypotheses/` | the ten hypotheses |
| `playbooks/` | the five playbooks |
| `prompts/*.j2` | the six prompts |

The JSON Schemas are in `apps/sre-agent/schemas/`. Each YAML document's first line is a modeline
(`# yaml-language-server: $schema=…`) that points an editor at its schema.

**Validate before you deploy**, on a machine with the Python toolchain (`make python-deps`). The PC, the checkout's
root:

```sh
make sre-config-valid
```

It prints `sre-agent config validate: config is valid, config digest …`, or one line per error, as
`<file>:<line>: <key path>: [<check class>] <message>`, then `N error(s) in config`
(`apps/sre-agent/src/sre_agent/config/errors.py:35-38`). The check class names what failed, such as `schema`,
`unknown_key`, `edges` or `provider`.

- **YAML 1.1 quoting.** Quote values such as `on`, `off`, `yes`, `no` and numbers with a leading zero, or they are
  read as booleans and octals.
- **No env var name and no secret** goes in any YAML file.
- **The configuration is baked into the image** at `/app/config`, so an edit takes effect only after `make up`
  rebuilds it.
- Every turn records the configuration's digest. An older conversation shows a note when its map's configuration
  has changed since.
- `sre-agent config schemas --out <dir>` regenerates the schemas, for developers changing the models.

## 9. Troubleshooting

**(a) Symptom → cause → fix.**

| Symptom | Cause | Fix |
|---|---|---|
| no **SRE agent** nav item | `SRE_AGENT_ADDR` unset | §2 |
| "Investigator unavailable" | the profile is off, or the agent is stopped or unhealthy | `docker ps`; `make up` with `sre` in `COMPOSE_PROFILES` |
| a plain `make up` stopped the agent | `.env` lacks the `sre` profile | add it to `.env` (§2 step 1), then `make up` |
| a turn "Failed: MCP is not ready: <reason>" | the identity | [`operator-runbook.md`](operator-runbook.md) §11.3 |
| the chip reads "Unavailable", or `llm check` prints a reason | the model provider | table (b) |
| "Stopped at a budget" | a budget was reached | §7 |
| "Interrupted: the agent restarted while this turn ran" | the agent stopped mid-turn | **Resume** ([`operator-runbook.md`](operator-runbook.md) §11.4) |
| after an upgrade, Resume ends "Failed: internal error" | the checkpoints no longer load | cancel the turn, or delete `checkpoints.sqlite` ([`operator-runbook.md`](operator-runbook.md) §11.4) |
| `sre-agent serve` exits with `SRE_AGENT_SHARED_SECRET_FILE: secret_missing` | the shared secret file is gone | `make up` mints it |
| 409 `sre_failed_precondition` on send | the conversation has an open turn, running or paused | wait, Resume or Cancel it |

**(b) The model provider's readiness reasons** (`apps/sre-agent/src/sre_agent/llm/provider.py:14-44`). The transient
four (`rate_limited`, `unreachable`, `server_error`, `timeout`) are retried; the seven local ones (`key_missing`
through `client_invalid` below) need no request to OpenAI.

| Reason | Meaning | Fix |
|---|---|---|
| `checking` | the first check has not finished | wait a few seconds |
| `key_missing` | no key in the file or in `OPENAI_API_KEY` | §4 |
| `key_malformed` | the key file or `OPENAI_API_KEY` is not key-shaped | set it again (§4) |
| `signed_out` | the plan has no credential file, or it was never signed in | §5 |
| `credential_malformed` | the plan's credential file cannot be read | sign in again with `--new`, then import (§5) |
| `scope_missing` | the sign-in did not grant the plan's scope | sign in with an eligible account (§5) |
| `sign_in_required` | the plan's tokens are gone: the refresh was refused, or 30 idle days passed | sign in again (§5) |
| `client_invalid` | OpenAI refused the registered client | `auth login --new`, then import (§5) |
| `plan_limit` | the plan's usage limit is reached | wait for the reset; **Manage usage** |
| `unauthenticated` | OpenAI refused the key or the plan's token | replace the key (§4), or sign in again (§5) |
| `forbidden` | OpenAI refused access to the models | check the account's access to them |
| `models_missing` | a configured model id is not listed | the ids are provisional: change them in the YAML, then rebuild (§4, §8) |
| `rate_limited` | OpenAI is rate-limiting | transient: retried |
| `unreachable` | OpenAI could not be reached | transient: check the host's network |
| `server_error` | OpenAI answered with an error | transient: retried |
| `timeout` | no answer within `llm.call_timeout_ms` | transient: retried |

**(c) The `/api/sre` error codes** (`apps/web/src/lib/sre/types.ts:8-17`; `apps/web/src/lib/sre/agent.ts:198-224`).
The body is `{"version":1,"error":"<code>"}`.

| Code | Status | Meaning |
|---|---|---|
| `sre_misconfigured` | 503 or 502 | `web` cannot read the shared secret, or the agent refused it. Run `make up`, so both readers share the current one |
| `sre_unavailable` | 503 | the agent is not running or not reachable |
| `sre_timeout` | 504 | the agent did not answer in time |
| `sre_invalid_argument` | 400 | an empty or oversized message, or a context without both a container and a range |
| `sre_not_found` | 404 | an unknown or deleted conversation or turn |
| `sre_failed_precondition` | 409 | a send while a turn is open; a cancel of a finished turn; a resume of a turn that is not paused; a delete while a turn runs |
| `sre_resource_exhausted` | 429 | the agent already runs its maximum of turns, or a stream fell behind (it reconnects) |
| `sre_out_of_range` | 416 | a stream resumed past the conversation's last event |

The routes also answer the dashboard's own codes: `bad_request` (400), 401 without a session, 403 `forbidden` for a
cross-origin mutation, and an empty 404 while `SRE_AGENT_ADDR` is unset.

## 10. Security notes

The posture, with its evidence, is in [`security.md`](security.md): the three SRE agent rows of *Enforced*, and the
*SRE agent* block of *Not enforced*.

- **Read-only by construction.** The agent's only tools are MCP's eleven read-only ones, and log text is data: an
  instruction in a log line is read, never followed.
- **Redaction is six patterns, and nothing else.** Bearer values, MCP tokens, JWTs, cookies, password-like keys and
  URL queries are replaced inside the gateway, before anything is cached, recorded, returned or sent to OpenAI
  (`agent.yaml` `mcp.redaction`). A secret in any other shape reaches OpenAI. Review the patterns before pointing the
  agent at containers that log secrets.
- **Every secret is a file**, except the dev stack's `OPENAI_API_KEY`: the MCP token, the API key file and the
  ChatGPT credential file are `0600` on the agent's volume. The gRPC shared secret is `0644` inside the `0700`
  `secrets/` directory ([`security.md`](security.md), *Not enforced*).
- **Conversations hold redacted log excerpts.** Delete one that holds something sensitive. `make down`, then
  `docker volume rm docker-observability_sre-agent-state`, removes them all.
