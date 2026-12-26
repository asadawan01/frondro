# Operator runbook — hosts, credentials and remote agents

Every `hostctl` and `make` command in an `sh` block below is checked against `hostctl`'s own help and the
Makefile by `scripts/hostctl/runbook_test.go`. If one stops matching, `go test ./scripts/hostctl` fails.

This is the operator procedure for frondro's hosts. It covers the one-time central setup, adding a remote
Linux machine, the egress rule, rotating and removing a host's credential, `check`, troubleshooting, the
log archive (§9), the metrics history (§10) and the SRE agent's identity (§11).

**The normal way is the dashboard.** An administrator adds, rotates, upgrades, edits and removes remote hosts on
**Hosts & Agents** (`/admin/hosts`). Adding, rotating and upgrading each give one command to paste on the server.
Central never connects to a server: whoever has a shell there runs that command.

**`hostctl` is the setup tool and the recovery path.** `make up` runs it to set central up. Use it by hand:
- while the dashboard or the `issuer` service is down;
- for a server that is installed from a bundle (§2);
- for what `check` reports (§6).

Both change the same state, and every change `hostctl` makes is printed to stdout as it lands.

## Conventions

**Spelling.** There is no `hostctl` binary. Every command is
`go run ./scripts/hostctl <subcommand> [flags] [host_03]`, run from the repository root. Help, the
tool's messages and the bundle README write `hostctl …`; read that as `go run ./scripts/hostctl …`. In
prose, a name such as `hostctl add` names a subcommand; it is not a command to paste.

**Help is the reference.** `go run ./scripts/hostctl help` lists the subcommands, and
`go run ./scripts/hostctl <subcommand> -h` prints one subcommand's flags. This runbook cites help and
does not copy it.

**Placeholders.** Replace each one before you run a command:

| Placeholder | Meaning |
|---|---|
| `<state>` | `HOSTCTL_STATE_DIR`, default `.hostctl` (relative to the repository root) |
| `<central-ipv4>` | the one IPv4 address the central host publishes NATS on (§1) |
| `<remote>` | the remote host for `ssh` and `scp`, as `user@host` |
| `<gid>` | the remote host's docker group id (§2) |
| `<host_id>` | the id of the host, as the dashboard shows it |
| `<token>`, `<pin>` | the values of the lines `T=` and `P=` of a pasted command (§2) |
| `<version>` | the version `make version` prints, which names the upgrade pack's directory (§9.2, §12) |

`host_03` is the literal id of a host that is installed from a bundle, in all examples for one. Use your own id
everywhere if it differs. A placeholder left in place fails before anything runs: bash reads `<gid>` as a
redirect from a file that does not exist, and inside quotes `hostctl` refuses the value.

**Flags and files.**
- Flags precede the host id.
- Every subcommand reads `-env-file`, which defaults to `.env`, so the commands here leave it out.
- In Git Bash, write `<state>` as a relative path or as `/c/…`, never `C:…`: `scp` reads `C:` as a
  host name.
- Keep `<state>` outside a cloud-synced folder (OneDrive, Dropbox): it holds private keys.
- The registry is `<state>/registry/persistence.json`. `hostctl add` seeds it from the committed
  `deploy/backend/persistence.json`, which no tool writes, and gives the user `admin` a generated
  password, written to `<state>/admin_password` (mode 0600) with only its bcrypt hash in the registry; it
  is never re-minted. Never edit the seed.
- Hosts change only through the dashboard or `hostctl`, which wait for each other. **Never edit `hosts[]` by
  hand.** Users are added by hand, as §11.1 shows, and count from the backend's next start. **Edit them only while
  no host change runs**, in the dashboard or in `hostctl`: both write the whole file, and your edit
  could be lost, or undo theirs.

**Two hostctl commands at once.** `init`, `add`, `remove`, `rotate` and `rollback` take a lock on `<state>`,
so they wait for each other. That includes `make up`, which runs `init` and `add`. After 30 seconds a waiting
command gives up, changes nothing, and its message names who holds the lock and what to do. `check` and
`bundle` take no lock: beside a running change they may show a half-done state, so run them again. Never
run hostctl on one state directory from two systems at once, for example Windows and WSL: neither sees the
other's lock.

The `issuer` service, which makes the page's changes, takes the same lock for the moments in which it changes a
host. So the page and `hostctl` wait for each other too. The page gives up after 15 seconds: it says that the
state is locked and that nothing was changed. Try again.

Two crashes leave the lock behind:
- **A crashed `hostctl` can block the page.** This happens on Docker Desktop, or after a power cut. The page keeps
  saying that the state is locked by `hostctl`. The next `hostctl` command that changes the state clears it, for
  example the `init` in §8.
- **A crashed issuer can stop `hostctl`, and with it the next `make up`.** The issuer's next start clears what it
  left. If it cannot start, for example after `make down`, `hostctl` keeps saying that the issuer holds the lock.
  Clear it by hand:

```sh
# central host, repository root
make issuer-unlock
```

It needs the images that `make up` built, and Docker running. It never takes a lock that is really in use: then it
fails after 15 seconds, and you can run it again.

**Going back to an earlier release.** The first `init`, `add`, `remove` or `rotate` of this release (and so
the first `make up`) moves the account JWT and the rotation records from `<state>/operator/` to
`<state>/shared/`, and prints a line for each. The account JWT may also be signed by the operator signing key,
which an earlier release does not accept. That release then refuses the state, and its message advises removing
directories "to start over". **Do not follow that advice: it deletes every identity.** Prepare the state with
`hostctl rollback` instead:

1. Stop the stack:

   ```sh
   # central host, repository root
   make down
   ```

2. Prepare the state. `rollback` re-signs the account JWT with `operator.nk` when that is needed, and moves
   the files back. It connects to nothing, and running it again is safe: it also finishes a run that stopped.

   ```sh
   # central host, repository root
   go run ./scripts/hostctl rollback
   ```

3. Check out the earlier release. Run no other command of this release first: `init`, `add`, `remove`,
   `rotate` and `make up` move the files forward again.
4. With the earlier release checked out, check the state:

   ```sh
   # central host, repository root
   go run ./scripts/hostctl check
   ```

5. Start the stack:

   ```sh
   # central host, repository root
   make up
   ```

If step 2 prints `host … holds its own key`, that host stays connected, but the earlier release does not know
its key, and `check` reports it as `no-identity`. While that release runs, do not run the `add` it suggests,
which makes a second identity, and do not remove the host, which leaves its key valid.

If step 2 says that the issuer holds the lock, run `make issuer-unlock` (*Two hostctl commands at once* above),
then step 2 again.

**A bundle holds a secret.** `<state>/bundles/host_03/agent-host_03.creds` is the host's NATS
credential, with its private seed. Never commit it, mail it or share it. It travels only by `scp` to
its own host.

**Exit status.** A failure exits non-zero and prints the reason on stderr. `go run` reports every
failure as exit status 1, so read stderr, not the number.

**Blocks.**
- Commands are in `sh` blocks, one per line, with no prompt. The first line says where the block
  runs:
  - `# central host, repository root`: Git Bash on Windows (the Makefile's shell) or any POSIX shell.
  - `# remote host, ~/host_03`: bash on the remote Linux host, in the bundle directory. `~/<host_id>` is the
    directory of any host.
  - The clean-up lines of §5 have no such line, because they are the dashboard's own.
- Output is in `text` blocks. `…` marks an elided part, and a NATS identity is written `U·····`.
- From §9 on, blocks are paste-safe: no `#` line, no trailing comment, no loop,
  and each command is one line under 80 characters. The prose line above each block says where it
  runs, in the same words: central host, repository root; or remote host, `~/host_03`. A verification
  command prints a count or a state, never a secret.

## 1. Central setup (once)

A remote agent dials NATS directly over TLS on port 4222, at one address the central host owns. A server also
needs port 8443 at the same address while it enrolls, rotates or upgrades with a pasted command. The
dev stack publishes both on loopback, so this setup moves them once. While `NATS_PUBLISH_ADDR` is loopback,
**Hosts & Agents** says that new hosts cannot connect yet, and gives out no token.

1. Pick `<central-ipv4>`. It must be one unicast IPv4 address that the central host owns and the
   remote host can reach (e.g. `tailscale ip -4`). `hostctl pki` refuses `0.0.0.0` and any IPv6
   address.
2. In `.env` (copied from `.env.example` if you have none), set both keys to that address. If
   `NATS_TLS_SERVER_NAMES` already lists names, append `,<central-ipv4>` instead. `nats`,
   `localhost` and `127.0.0.1` are always on the certificate.

   ```dotenv
   NATS_PUBLISH_ADDR=<central-ipv4>
   NATS_TLS_SERVER_NAMES=<central-ipv4>
   ```

3. Run `make up`. It runs `hostctl init`, `hostctl add -exist-ok host_01` and `hostctl pki`. `pki`
   reissues the server certificate with the new address, and `make up` recreates the stack because
   `pki` printed `issued (`. Then confirm with `check`.

```sh
# central host, repository root
make up
go run ./scripts/hostctl check
```

Expected, among `make up`'s output:

```text
hostctl pki: server certificate issued (…) (pki/server.crt, expires …): …, <central-ipv4>
hostctl pki: nats publish address <central-ipv4>
```

4. Open the firewall, as *The two ports* below says.

   If another program already has 8443 on that address, `make up` fails with "port is already
   allocated": set `ENROLLMENT_PUBLISH_PORT` in `.env` to another port, and allow that one instead.

This step restarts the stack once. Adding, removing and rotating a host never restart anything.

**The two ports.** These are the only inbound ports that remote hosts need, and both are on the central host only.

| Port | Used by | When to open it |
|---|---|---|
| TCP 4222 on `<central-ipv4>` | every remote agent, all the time (NATS over TLS, with the host's own credential) | always, for the hosts' addresses only |
| TCP 8443 on `<central-ipv4>` (`ENROLLMENT_PUBLISH_PORT`) | the pasted command, while a server enrolls, rotates or upgrades | for the same addresses, before the command is pasted; close it afterwards |

- Port 8443 serves the exchange of a one-time token for an identity, and three downloads that are not secret: the
  install script, the agent image and the agent's compose file. Nothing of the dashboard or its API is there.
- Close it between uses, because it is the one port that answers without a credential. A running agent does not
  need it.
- On a tailnet such as Tailscale, use an access policy that lets only your hosts reach these two ports.
- On Docker Desktop for Windows, Windows Defender Firewall may block both.
- Never open the backend's own port, 8080. It stays on loopback.

Once NATS is off loopback, `127.0.0.1:4222` is no longer published. The NATS integration tests then
skip as blocked, and `scripts/drills` and `scripts/read-agent-heartbeat` assume the loopback default.

## 2. Add a host

### From the dashboard

**What the server needs:**
- §1 is done, and the server can reach `<central-ipv4>` on ports 4222 and 8443.
- Linux on x86-64: `uname -m` shows `x86_64`. The agent image has no other architecture.
- Docker Engine with Compose 2.24 or later, and `curl` 7.44 or later.
- A user who may use Docker: a member of the `docker` group, or root.

**Steps:**
1. In the dashboard, open **Hosts & Agents** and choose **Add Host**. Give a name and a host id. The id is
   permanent. *Log history* says how much of the logs that Docker already holds the server sends first.
2. Copy the command. It contains a token that works once and is shown only while the window is open.
3. On the server, paste **all lines at once** and add nothing. They run in `sh`, `bash`, `dash` and `zsh`. They
   do not run in `fish`: start `sh` first.
4. Wait for the last line, `install: host <host_id> is connected (agent …). Its files are in …`. The window in the
   dashboard then shows the host as online.

If the window was closed too early, or the token expired (`ENROLLMENT_TOKEN_TTL`), choose **New token** on the
host. The earlier command stops working. **Cancel** drops a host that has not enrolled.

The line `P=` is the fingerprint of central's enrollment certificate. If another server answers, `curl` stops
before anything runs and before the token is sent. The fingerprint does not protect the server from central
itself: whoever controls central decides what the command does.

Copy the command yourself, from a dashboard that you opened over HTTPS, through `localhost` or an SSH tunnel, or
over a network that encrypts. Over plain HTTP on any other network, somebody could read the token or change the
command. The page shows a warning then.

**What it leaves on the server:**
- the directory `~/<host_id>`, mode `0700`, with `docker-compose.yml`, `agent.env`, `ca.crt` and
  `agent-<host_id>.creds`. The last one holds the host's private key. The key was made on the server and has never
  left it.
- the image `docker-observability-agent`, and after an upgrade also `docker-observability-agent:previous`, the
  image that worked before.

**If it stops.** The command says what happened. A run that fails before it starts the agent puts back what it
changed. When the token has already been handed to the agent's `enroll` step, one of two sentences says what became
of it:

- `The token was not used and still works until it expires.` Correct the cause, then paste the same command again.
- `Do not use this token again. Ask for a new one in the dashboard (New token).` The token is used up, or nobody can
  be sure that it is not. Choose **New token**, then paste the new command.

| What it says | The token | What to do |
|---|---|---|
| a line from `curl` only, for example that the public key does not match | not used | Copy all lines again. If the key still does not match, something else answers at this address. If the connection is refused or times out, check port 8443 (§1). |
| a missing tool, Docker, the platform, Compose, or a directory that is not empty | not used | Correct what it names, then paste again. |
| `central has no install files yet` | not used | On central, run `make install-files` (`make up` runs it too). Then paste again. |
| `could not download …`, or `… does not match its checksum` | not used | Paste again. If the line is too slow for the image, use a bundle (below). |
| `Central refused the token: it is wrong, used, expired or cancelled.` | not good | **New token**. Every bad token gets this one answer. The issuer's log on central has the reason (§7). |
| `the agent started but did not connect within 60 seconds. It keeps trying.` | used | The server is enrolled. Follow the printed lines to see the agent's log, and check port 4222 (§1). To retry, use the host's **Upgrade** command, not the token. If there was a working image before, the lines to go back to it are printed too. |
| nothing: the run was killed, or the machine went down | see the page | If the page still shows the host as not enrolled, paste again. If it shows the host as enrolled, paste its **Upgrade** command. If neither works, use **New token** or **Rotate**. |

A run that was killed may leave a directory `~/agent-install.*`, the image tag
`docker-observability-agent:before-install`, or the new image. Delete the directory; the next run deals with the
rest.

### From a bundle

A bundle is made on central and copied to the server. Use it for a server that cannot reach port 8443, that has no
suitable `curl`, or whose line is too slow for the download; for a server that is not x86-64, if central has the same
platform; and while the dashboard or the issuer is down. **A bundle host's private key is made on central,** and
stays there until the host is rotated from the dashboard (§4). The rest of this part uses the id `host_03`.

**Prerequisites.**
- §1 is done.
- The remote runs Linux on the platform that `make agent-bundle` prints, which is `linux/amd64` when central is
  an x86-64 machine: `uname -m` shows `x86_64`. The image has a single architecture.
- The remote has Docker Engine with Compose 2.24.0 or later. The unit's `env_file` `path:` syntax
  needs it.
- You can `ssh` to the remote as a user who can run `docker`.

```sh
# central host, repository root
ssh <remote> uname -m
ssh <remote> docker compose version
```

**Steps.** Register the host, read the remote's docker group id (`<gid>`), build the bundle with the
agent image, and copy the bundle directory to the remote's home directory.

```sh
# central host, repository root
go run ./scripts/hostctl add host_03
ssh <remote> stat -c %g /var/run/docker.sock
make agent-bundle HOST=host_03 BUNDLE_ARGS="-docker-gid <gid>"
scp -rp <state>/bundles/host_03 <remote>:
```

Expected:

```text
hostctl add: host host_03 added: identity minted (creds/agent-host_03.creds), registry entry appended (registry/persistence.json)
…
hostctl bundle: NATS_URL tls://<central-ipv4>:4222, server name <central-ipv4>
…
make agent-bundle: …/bundles/host_03 holds host host_03's bundle; agent-image.tar is linux/amd64 only (…)
```

- The backend picks up `add` at its next registry reload (`BACKEND_REGISTRY_RELOAD_INTERVAL`, 5s), and
  `host_03` lists as `unknown`. There is no restart.
- A `notice: NATS_URL is loopback` line means §1 is not done.
- A refusal naming `pki/server.crt` is a TLS name mismatch (§7).
- The platform in the last line must match the remote.
- If the dashboard already showed the host as not enrolled, `add` replaces that entry. Set its name again there.

On the remote, log in with `ssh <remote>`. Set the bundle's modes (`scp -p` from Windows is not
trusted to keep them), load the image, and start the agent:

```sh
# remote host, ~/host_03
chmod 700 ~/host_03 && chmod 644 ~/host_03/*
cd ~/host_03
docker load -i agent-image.tar
docker compose --env-file agent.env up -d
docker compose --env-file agent.env logs agent
```

Always pass `--env-file agent.env`. The unit reads `HOST_ID` and `DOCKER_SOCKET_GID` from it.

Expected: the agent's log shows `nats connected`. Back on the central host, the backend logs
`host_03` going from `unknown` to `online`, with no restart. Finish with `check`:

```sh
# central host, repository root
docker compose -f deploy/docker-compose/docker-compose.yml --env-file .env logs backend | grep 'host status changed' | grep host_03
go run ./scripts/hostctl check
```

```text
… "msg":"host status changed","host_id":"host_03", … "from":"unknown","to":"online", …
hostctl check: state directory …
hostctl check: host host_01 ok: identity U····· (creds/agent-host_01.creds)
hostctl check: host host_03 ok: identity U····· (creds/agent-host_03.creds)
hostctl check: 2 hosts, 0 inconsistencies
```

### The enroll step by hand, without the install script

The pasted command runs a script, and the script calls the agent's own `enroll`. You can call it yourself when the
script cannot run on the server but port 8443 is reachable. It needs a token from **Add Host** or **New token**, the
agent image and the agent's compose file. The upgrade pack holds the last two (§9.2).

1. On the server, make the directory. The name is the host id:

   ```sh
   # remote host, home directory
   mkdir -m 700 ~/<host_id>
   ```

2. On central, build the pack and copy it there:

   ```sh
   # central host, repository root
   make agent-upgrade-pack
   scp -p <state>/upgrade/<version>/* <remote>:<host_id>/
   ```

3. On the server, load the new image first. An older agent does not know `enroll`. Take the values of `T` and `P`
   from the lines `T=` and `P=` of the command in the dashboard. `base` is its address without `/install`:

   ```sh
   # remote host, ~/<host_id>
   docker load -i agent-image.tar
   T=<token>
   P=<pin>
   base=https://<central-ipv4>:8443
   dir=$PWD
   gid=$(stat -c %g /var/run/docker.sock)
   printf '%s\n' "$T" | docker run --rm -i --pull never --user "$(id -u):$(id -g)" \
     --mount "type=bind,source=$dir,target=/host" docker-observability-agent \
     enroll -url "$base" -pin "$P" -docker-gid "$gid" -dir /host
   ```

4. Start the agent. By default a new agent sends all the logs that Docker still holds; the first line limits that to
   the last 30 days. Leave that line out if you want everything, and for a rotation:

   ```sh
   # remote host, ~/<host_id>
   printf '\nLOG_ARCHIVE_BACKFILL_MAX_AGE=720h\n' >> agent.env
   docker compose --env-file agent.env up -d --force-recreate
   docker compose --env-file agent.env logs --tail 20 agent
   ```

`enroll` ends with 0 when it is done, 1 when it failed and 2 when it was called wrongly. 125 to 127 are Docker's
own. After 1 or 2 the directory holds what it held before, and the output says what became of the token.

## 3. The egress rule (remote host)

The agent opens no inbound port. It needs outbound TCP to `<central-ipv4>:4222` (its `NATS_URL`)
only. Allow that and nothing else. The remote needs no inbound port at all.

**The agent and the machine are two things.** The running agent needs 4222 and nothing else. The machine itself needs
8443 on central while it enrolls, rotates or upgrades with a pasted command. The rule below does not block that,
because it matches only the agent's own network.

Apply the rule after the agent's first start (§2), because the agent's network `obs-agent_default` exists
only from then on. This example uses iptables' `DOCKER-USER` chain, which Docker evaluates before its
own rules:

```sh
# remote host, ~/host_03
net=$(docker network inspect obs-agent_default --format '{{(index .IPAM.Config 0).Subnet}}')
sudo iptables -I DOCKER-USER -s "$net" -j REJECT
sudo iptables -I DOCKER-USER -s "$net" -d <central-ipv4> -p tcp --dport 4222 -j ACCEPT
sudo iptables -S DOCKER-USER
docker compose --env-file agent.env ps
```

Expected: `-S` lists the `ACCEPT` above the `REJECT`, and `ps` shows the `agent` service with nothing
under `PORTS`.

How the example works, and its limits:
- `-I` inserts at the top, so the `ACCEPT` added second sits above the `REJECT`.
- Replies to the agent do not match `-s`, so they pass.
- The rules assume the iptables backend, and they do not survive a reboot. Persist them with your
  distribution's tool.
- If the third command fails (an unreplaced `<central-ipv4>`), the `REJECT` is already in place and
  the agent is cut off until you run it again with the address.
- Do not use `ufw` for this. `ufw allow out` and its default outgoing policy act on the `OUTPUT`
  chain, but container egress is forwarded and never passes through it. Docker also documents Docker
  and ufw as incompatible.

## 4. Rotate a host's credential

A rotation gives a host a new identity. The old one stays valid beside it until you finish, so the host is never cut
off in between.

### From the dashboard

1. On **Hosts & Agents**, choose **Rotate** on the host. Copy the command, and paste it on the server as in §2. The
   agent makes a new key there and restarts with it. Its settings in `agent.env` stay.
2. Check the command's last line: `install: host <host_id> is connected (agent …)`.
3. Choose **Finish**. That revokes the old identity within seconds.

**Why Finish is held back.** It is offered only once central has seen the agent restart after the new identity was
issued. That shows a restart. It does **not** show which key the agent uses, so look at the command's last line
first. If Finish stays held back, paste the command that the host's details show there. It restarts the agent with
the identity stored on the server. Then reload the list.

- **New token** on a rotation that waits for Finish starts it again and revokes the newer identity. If the server
  already uses that one, it is cut off until you paste the new command.
- The last registered host can be rotated.
- This also works for a host that was installed from a bundle. From then on the host holds its own key. After
  **Finish** its old key opens nothing any more, and the next `make up` deletes the old `.creds` file on central.
  Delete `<state>/bundles/<host_id>` yourself, if it is still there: it holds a copy of the old key.
- The agents of the central stack (`host_01`, and `host_02` with the `multihost` profile) are not rotated here. Use
  `hostctl`.

### With `hostctl`

Use this while the dashboard or the issuer is down, for a server that cannot reach port 8443, and to finish a rotation
that the dashboard cannot. **It makes the new private key on central,** also for a host that held its own key
until now. `rotate` mints a new identity beside the old one, so both are live. You then
install the new credential on the remote. `rotate -finish` then revokes the old identity.

**Step 1: mint.**

```sh
# central host, repository root
go run ./scripts/hostctl rotate host_03
go run ./scripts/hostctl check
```

```text
hostctl rotate: state directory …
hostctl rotate: host host_03 rotation recorded: previous identity U····· (shared/rotating/agent-host_03.jwt)
hostctl rotate: host host_03 identity U····· minted (creds/agent-host_03.creds)
hostctl rotate: host host_03 has two live identities: install the new bundle, then run hostctl rotate -finish host_03
…
hostctl check: host host_03 FAIL rotation-pending: host host_03 has two live identities (previous U·····): install the new bundle, then run hostctl rotate -finish host_03
hostctl check: 2 hosts, 1 inconsistencies
```

`check` exits non-zero until `-finish`. That is expected.

**Step 2: install the new credential.** Re-bundle with `hostctl bundle`, which rewrites the bundle
files beside the existing `agent-image.tar` and does not rebuild the image. Copy only the `.creds`:

```sh
# central host, repository root
go run ./scripts/hostctl bundle -docker-gid <gid> host_03
scp -p <state>/bundles/host_03/agent-host_03.creds <remote>:host_03/
```

```sh
# remote host, ~/host_03
chmod 644 ~/host_03/agent-host_03.creds
docker compose --env-file agent.env up -d --force-recreate
docker compose --env-file agent.env logs agent
```

`--force-recreate` is required: a single-file bind keeps the old file until the container is
recreated.

**Step 3: finish.** Wait until the new container's log shows `nats connected` and the host is `online`
again (the backend log in §2). Then:

```sh
# central host, repository root
go run ./scripts/hostctl rotate -finish host_03
go run ./scripts/hostctl check
```

```text
hostctl rotate: state directory …
hostctl rotate: host host_03 previous identity U····· revoked (shared/app.jwt)
…
hostctl rotate: host host_03 rotation finished: identity U····· is its only live identity
…
hostctl check: 2 hosts, 0 inconsistencies
```

**Warning.** Running `-finish` before the remote runs the new credential cuts the host off. It
revokes the identity the remote still holds (see "Revoked credential" in §7). `-finish` connects to
`tls://<central-ipv4>:4222`, so the stack must be up. It does not wait for a restart as the dashboard does.

`rotate -finish` also finishes a rotation that was started in the dashboard. Use it when the page holds Finish back
and you know that the server runs with the new identity.

## 5. Remove a host

Before removing a host, delete the history of any removed container you want gone (§9.7). Once the host is
removed from the registry, its containers' log lines and metric series can no longer be read or deleted through
the app.

### From the dashboard

On **Hosts & Agents**, choose **Remove** on the host and confirm. Its connection closes within seconds. From then on
central refuses it, also after a `make up`. The backend drops the host at its next registry reload, with no
restart.

Then clean up the server. The page shows these lines with the host's id filled in. Paste them there, as the user who
installed the agent, or as root:

```sh
H=<host_id>
cd ~/${H:?} && docker compose --env-file agent.env down &&
cd ~ && rm -rf ~/$H &&
docker image rm docker-observability-agent docker-observability-agent:previous
```

- If the agent was installed elsewhere, change `~/${H:?}` and `~/$H`. The install command's last line named the
  directory.
- `:previous` exists only after an upgrade. A message that this image does not exist is harmless.
- **If one line fails, the rest does not run,** and pasting everything again often fails earlier. Do what is left by
  hand:
  - `cd` failed: the directory is somewhere else, or this is another user. Find the agent with
    `docker ps -a --filter label=com.docker.compose.project=obs-agent`.
  - `down` failed: remove that container with `docker rm -f`, then the directory and the images.
  - `rm` failed: the directory belongs to another user. Delete it as that user or as root, then remove the images.

The page refuses to remove the last registered host, because one is always needed: add another host first. It also
refuses the agents of the central stack, `host_01` and `host_02`.

A host that was installed from a bundle also has files on central. Delete `<state>/bundles/<host_id>`: no tool does
it. The next `make up` deletes the host's revoked `.creds`.

### With `hostctl`

Revoke the host first, then stop its agent, then delete both copies of the bundle.

```sh
# central host, repository root
go run ./scripts/hostctl remove host_03
```

```text
hostctl remove: state directory …
hostctl remove: host host_03 identity U····· revoked (shared/app.jwt)
…
hostctl remove: APP pushed to tls://<central-ipv4>:4222 (code 200)
…
hostctl remove: host host_03 removed
```

On the remote, paste the clean-up lines above with `H=host_03`. Then, on central, delete the bundle:

```sh
# central host, repository root
rm -rf <state>/bundles/host_03
go run ./scripts/hostctl check
```

- The backend drops the host at its next registry reload, with no restart.
- `remove` refuses the last registered host, because the registry and the backend need at least one.
  Add another host first.
- An agent you forget to `down` restart-loops on its revoked credential, about once a minute
  (`restart: unless-stopped`). NATS refuses it, but it is noise. `down` it.
- No tool deletes `<state>/bundles/host_03`, and it still holds the revoked seed. Delete it.
- `down` may wait the full stop grace if the agent is still making its first connection.
- On the dev stack, `make up` re-adds `host_01` (and `host_02` under `COMPOSE_PROFILES=multihost`),
  because it runs `add -exist-ok` for them. Removing either lasts only until the next `make up`.

## 6. `check`

```sh
# central host, repository root
go run ./scripts/hostctl check
```

`check` is offline. It reads `<state>`, connects to nothing and changes nothing, so it is safe to run
at any time. It covers every host, also those added from the dashboard. Beside a running change it may show a
half-done state: run it again.
- It prints one line per registered host, then a line for each identity without a host and each
  pending rotation.
- The last line is `hostctl check: <n> hosts, <k> inconsistencies`.
- With any inconsistency it exits non-zero and prints `hostctl check: inconsistent (<k>)` on stderr.
- Each `FAIL` line ends with its fix, written `hostctl …`. Run it as `go run ./scripts/hostctl …`.

| Kind | Meaning | Fix |
|---|---|---|
| `no-identity` | a registered host with no `creds/agent-<id>.creds` and no `shared/enrolled/agent-<id>.jwt` (the public record of a host that holds its own key) | `add -exist-ok <id>`, or `remove <id>` |
| `revoked-identity` | a registered host whose identity is revoked: a removal stopped part-way | `remove <id>`; or, on the page, **Remove** again |
| `bad-identity` | the host's `.creds`, or its `shared/enrolled/agent-<id>.jwt`, does not verify (another operator, a tag other than `host:<id>`, or a seed mismatch); or the host has both and no rotation joins them | by hand: hostctl does not repair it. If the line says that no rotation joins them, `remove <id>`, then add the host again |
| `no-host` | a `creds/agent-<x>.creds` or a `shared/enrolled/agent-<x>.jwt` with no registered host; the line says whether it is live or revoked | `remove <x>` (a misnamed file: delete it by hand) |
| `rotation-pending` | a rotation between its two steps, or an orphaned or malformed record | `rotate -finish <id>` or `remove <id>`; re-run `rotate <id>` if the line says the first step did not complete. Or, on the page, **Finish** (§4), or **New token** if the page says that a new token was cut off halfway |

## 7. Troubleshooting

### TLS name mismatch

- **Symptom:** the agent logs `nats tls refused`, or `bundle` (and so `make agent-bundle`) refuses:
  "NATS_PUBLISH_ADDR … is not on pki/server.crt, so the remote agent could not verify the server".
- **Cause:** one of these:
  - the address is not in `NATS_TLS_SERVER_NAMES`;
  - the certificate was reissued (`make pki` or a bare `pki`) without recreating the stack, so `nats`
    still serves the old one;
  - the `ca.crt` on the server comes from another state directory.
- **Fix:**
  - List the address in `NATS_TLS_SERVER_NAMES` and run `make up`.
  - After a `make pki` or a bare `pki` that printed `issued (`, run `make down` and then `make up`. A
    plain `make up` would see `kept` and not recreate. The refusal's "run make pki" is not enough on
    a running stack.
  - If the CA changed, re-bundle and copy the whole bundle again (§2). For a host that enrolled with a pasted
    command, choose **Rotate** in the dashboard and paste the command: it brings the new `ca.crt`. It keeps
    `agent.env`, and says so if central's address there is no longer the right one. The **Upgrade** command
    changes neither file.

```sh
# central host, repository root
make down
make up
```

### Revoked credential

- **Symptom:** the agent logs `Authorization Violation` when it connects, or "authentication revoked"
  on a live connection. The unit restart-loops, and the host is `offline`.
- **Cause:** the host's identity was revoked. Either the host was removed, or the rotation was finished before the
  remote ran the new credential, or a new token was made for a rotation that the remote had already installed.
- **Fix:**
  - If the host was removed, finish §5 on the remote.
  - If the host uses pasted commands, choose **Rotate** or **New token** in the dashboard and paste the command. It
    needs no working credential on the host. The **Upgrade** command does not help: it keeps the identity.
  - If the host uses a bundle and `-finish` ran too early, install the current bundle: §4 step 2 (`bundle`, copy the
    `.creds`, `up -d --force-recreate`). The current identity is live.

### Duplicate agent

- **Symptom:** the host is `degraded` with reason `duplicate_agent`. That means two sessions with
  overlapping receive windows: two agents running at once on one credential. A restart never flags it.
- **Cause:** the files of one host run on two machines, for example after a copy of a virtual machine.
- **Fix:**
  - On each candidate machine, list the agents. On every machine but the right one, run
    `docker compose --env-file agent.env down` in the host's directory.
  - The flag clears within `BACKEND_HOST_OFFLINE_AFTER` (35s).
  - If you cannot reach the extra machine, rotate the host (§4), install the new identity on the right machine
    only, then finish the rotation, which revokes the copy's identity.

```sh
# remote host, ~/host_03
docker ps --filter label=com.docker.compose.project=obs-agent
```

### Clock skew

- **Symptom:** the host is `degraded` with reason `clock_skew`. Its `clockOffsetMs` (REST) is beyond
  `BACKEND_CLOCK_SKEW_WARN` (2s) either way.
- **Meaning:** `clockOffsetMs` is the backend's receive time minus the agent's send time. Positive
  means the agent's clock is behind, and negative means it is ahead.
- **Fix:** check time sync on the remote. If `timedatectl status` does not show
  `System clock synchronized: yes`, enable sync with `set-ntp`. If it does, check the central host's
  clock. The reason clears at the next heartbeat once the offset is back within 2s.

```sh
# remote host, ~/host_03
timedatectl status
sudo timedatectl set-ntp true
```

### `exec format error`

- **Symptom:** the agent container exits, and its log shows `exec format error`.
- **Cause:** the remote is not on the platform that `make agent-bundle` printed. The image has a
  single architecture (`linux/amd64`). The pasted command checks this first and refuses.
- **Fix:** use an amd64 host.

### Compose says "set HOST_ID" or "set DOCKER_SOCKET_GID"

- **Cause:** the command lacks `--env-file agent.env`, or `DOCKER_SOCKET_GID` is empty because the
  bundle was written without `-docker-gid`.
- **Fix:** always pass `--env-file agent.env`. For an empty gid, re-bundle with
  `BUNDLE_ARGS="-docker-gid <gid>"` (§2), or set `DOCKER_SOCKET_GID=<gid>` in the `agent.env` of the host's
  directory.

### `add` refuses a revoked identity

- **Symptom:** `add host_03` exits non-zero with "… is revoked in shared/app.jwt (a remove did not
  complete): re-run hostctl remove host_03".
- **Fix:** finish the removal, then add the host again:

```sh
# central host, repository root
go run ./scripts/hostctl remove host_03
go run ./scripts/hostctl add host_03
```

### The page says …

These are the answers of **Hosts & Agents** when a change does not go through. Hosts, logs and
metrics keep working meanwhile.

| The page says | Meaning | What to do |
|---|---|---|
| "the identity state is locked … nothing was changed" (`busy`) | `hostctl` or another change held the lock for 15 seconds | Try again. If it stays, see *Two hostctl commands at once* (Conventions). |
| "the revocation is saved, but the NATS server did not take it" (`not_applied`) | the server started before it trusted the issuer's key | Run `make down`, then `make up`, then repeat the action. The text says whether hosts stay connected until then. |
| "… did not confirm it. Repeat this to complete it" (`unconfirmed`) | the change is saved, but the NATS server has not shown it | Choose the same action again. |
| "The issuer did not answer in time. The change may have been made" (`outcome_unknown`) | nobody knows yet | Reload the list first. Do not assume that it failed. |
| "The issuer service does not answer. Nothing was changed." (`issuer_unavailable`) | the `issuer` container is down or still starting | Look at its log (below). Hosts, logs and metrics are not affected. Until it runs, use `hostctl`. |
| "host … is neither registered nor pending", after Remove was repeated | the first Remove did it | Nothing on central. Clean up the server (§5). |

On the server, a refused token always gives the same answer: `Central refused the token: it is wrong, used, expired or
cancelled.` It does not say which, so that nobody can test tokens. The issuer's log has the reason:

```sh
# central host, repository root
docker logs --tail 50 docker-observability-issuer-1
```

## 8. Reference

One command per `help` row. Each runs on the central host, from the repository root.

**`init`:** create the operator, accounts, agent signing key and service users once, and converge them
on `deploy/nats/permissions.json`. It also makes three files for the issuer service, each once: the operator
signing key `<state>/issuer/operator-signing.nk`, the system-account user `<state>/issuer/system.creds` and the
shared secret `<state>/secrets/issuer_shared_secret`. It prints `issuer user <uid>:<gid>`, the user that owns
the files the issuer changes; `make up` runs `init` and starts the issuer as that user. `init` also keeps a public
copy of every bundled host's identity in `<state>/shared/bundled/`, never its key, and deletes what the issuer
could not: when the dashboard finishes the rotation of a bundled host, or removes one, the old `.creds` is revoked
at once, and **the next `make up`, or the next `add`, `remove` or `rotate`, deletes the retired file**.

```sh
# central host, repository root
go run ./scripts/hostctl init
```

**`add`:** mint the host's identity and register it. `-exist-ok` accepts a host that is already
complete (exit 0, `kept`).

```sh
# central host, repository root
go run ./scripts/hostctl add -exist-ok host_03
```

**`remove`:** revoke the identity, push the account to the server, and delete the `.creds` and the
registry entry (§5).

```sh
# central host, repository root
go run ./scripts/hostctl remove host_03
```

**`rotate`:** mint a second identity, then `-finish` revokes the first (§4).

```sh
# central host, repository root
go run ./scripts/hostctl rotate host_03
go run ./scripts/hostctl rotate -finish host_03
```

**`check`:** the offline consistency check (§6). It also prints `issuer user <uid>:<gid>`, and a `retired:` line
for each revoked `.creds`, or record of a removed host, that the next `make up` deletes. That line is not a
failure.

```sh
# central host, repository root
go run ./scripts/hostctl check
```

**`bundle`:** write `<state>/bundles/host_03/` (unit, `agent.env`, `.creds`, `ca.crt`, README).
`make agent-bundle HOST=host_03 BUNDLE_ARGS="-docker-gid <gid>"` runs it and then adds
`agent-image.tar`.

```sh
# central host, repository root
go run ./scripts/hostctl bundle -docker-gid <gid> host_03
```

**`pack`:** write `<state>/upgrade/<version>/` (the agent unit and `README-upgrade.md`), the upgrade
pack every host shares. `make agent-upgrade-pack` runs it with the version it resolves, then adds
`agent-image.tar` (§9.2).

```sh
# central host, repository root
go run ./scripts/hostctl pack -version <version>
```

**`publish`:** write `<state>/install/`, the files that new hosts download from central: the agent image, the
agent unit and their checksums. None of them is secret. `make install-files` is the usual way: it reads the
image's details, saves the image and runs `publish` twice, the second time with `-saved`. `make up` runs it.

```sh
# central host, repository root
go run ./scripts/hostctl publish -image-id <id> -platform linux/amd64 -version <version>
```

**`pki`:** create the dev CA once, and issue or reissue the NATS server certificate and the enrollment
certificate. A reissued enrollment certificate keeps its key, `<state>/pki/enroll.key`, so the `sha256//…`
fingerprint that `pki` prints stays the same. `make up` and `make pki` run it.

```sh
# central host, repository root
go run ./scripts/hostctl pki
```

**`rollback`:** prepare the state for an earlier release, offline. Follow *Going back to an earlier release*
(Conventions); do not run it for anything else.

```sh
# central host, repository root
go run ./scripts/hostctl rollback
```

**`make disk-check`:** warn, never refuse, when the filesystem holding Docker's data cannot fit the
running store's disk limit plus 20 % of the filesystem (§9.6), and a metrics line: free space less the
archive's and the rollup tier's remaining growth, against the floor (§10). `make up` runs it last; it
always exits 0. Central host, repository root:

```sh
make disk-check
```

**Restart after a bare `init` or `pki`.** If either one prints a change (`created`, `updated`,
`written` or `issued (`), the running stack does not see it. Run `make down` and then `make up`. A
plain `make up` would see `kept` and not recreate. The same holds when a `make up` stopped part-way after
printing a change. Until then the server may not trust the issuer's key: finishing a rotation or removing a host
from the dashboard then answers `not_applied`. Nothing was cut off. Run `make down`, then `make up`, and repeat the action.

**Replacing the operator signing key.** That key can sign changes to the account JWT. If it may have leaked,
delete it and run `make up`. `init` makes a new key, the old one is then no longer trusted, and the stack
restarts once. No host is affected. Central host, repository root:

```sh
rm <state>/issuer/operator-signing.nk
make up
```

**Heartbeat interval.** `bundle` copies the central `AGENT_HEARTBEAT_INTERVAL` into `agent.env`, and
the backend's stale and offline thresholds assume the two match. If the central value changes,
re-bundle and install the new `agent.env`. A host that enrolled with a pasted command has no bundle: change
`AGENT_HEARTBEAT_INTERVAL` in its `agent.env` by hand, then run the last of these commands there.

```sh
# central host, repository root
go run ./scripts/hostctl bundle -docker-gid <gid> host_03
scp -p <state>/bundles/host_03/agent.env <remote>:host_03/
```

```sh
# remote host, ~/host_03
chmod 644 ~/host_03/agent.env
docker compose --env-file agent.env up -d --force-recreate
```

**A bundle's unit running on Windows.** If a bundle agent runs from `<state>/bundles/<id>/` on a Windows
host, run `docker compose --env-file agent.env down` in that directory before re-bundling the same
host. Windows may refuse to replace a bind-mounted `.creds` while the unit runs.

## 9. The log archive

Every container's log on every host is copied, from its first line, into the central log store. Each agent reads its host's logs and publishes them over NATS; the
central `archiver` writes them into `logstore`, a VictoriaLogs on the named volume
`docker-observability_logstore-data`. The store has no published port and sits on the internal network
`logstore`, which it, `archiver` and `backend` join. Its Basic Auth password is
`<state>/secrets/logstore_password`, which `hostctl init` mints once and which reaches those three
services only. Its delete key, `<state>/secrets/logstore_delete_key`, which `hostctl init` also mints
once, reaches `logstore` and `backend` only. The backend reads the store for the dashboard's history and
MCP, and deletes from it for an admin (§9.7). Start the central stack with `make up`, never a bare
`docker compose up`: `make up` validates the store settings and hands the store its disk flag.

**In the dashboard.** A log view opens on the tail and then live. Scrolling up loads older pages back to the
first archived line, and on into the previous container of the same service behind a divider; a marker says
where and why it stops. The window stays bounded: scrolling far up detaches the view from live, and *Jump to
latest* returns to it. Filter, stream, level and find run over all history, and *Jump to Time…*, *Download
Range…* and *Fill from archive* are available. Removed containers are listed on their host's page ("Removed —
history kept") and open read-only in archive mode. `/history` searches across containers and hosts, with a
histogram. Admins see the Archive status card in Settings (§9.6) and can delete a removed container's history
(§9.7). The MCP log tools read the same history ([`mcp.md`](mcp.md)). With the store down or the archive off,
everything behaves as before, with a notice saying so. Every signed-in user and every MCP token reads all
retained history ([`security.md`](security.md)).

### 9.1 First deployment (central host)

Before you start:
- The filesystem holding Docker's data needs `LOGSTORE_MAX_DISK` (default `5GB`) plus 20 % of the
  filesystem free, and about 1 GiB more for the archive's JetStream buffer (`OBS_ARCHIVE`).
- The upgrade recreates every central container, and Docker deletes a container's log with it. Copy
  out anything you still need from the central containers' own logs first: their lines from before
  the upgrade are never archived.

Central host, repository root:

```sh
git pull
make up
```

Expected, among `make up`'s lines (the first run after the upgrade):

```text
hostctl init: account APP updated (…) (JetStream disk … MiB)
hostctl init: user archiver created (creds/archiver.creds)
hostctl init: logstore password created (secrets/logstore_password)
hostctl init: logstore disk limit -retention.maxDiskSpaceUsageBytes=5368709120
make disk-check: ok: limit 5120 MiB; free … MiB + store 0 MiB >= limit + 20% of … MiB
```

A later `make up` prints `kept` for both. Then every agent backfills everything Docker still holds:
two containers at a time, at most 4 MB/s per host, so 10 GB takes about 43 minutes. Meanwhile the
store's memory grows (a 4.3 M-row day left it about 0.95 GB of heap), so leave `LOGSTORE_MEMORY_LIMIT`
unset or at `2GB` or more. The archiver holds about `ARCHIVER_MAX_ACK_PENDING` × 256 KiB (about
0.5 GiB at the default 2048); lower that key in `.env` to hold less. Watch it, central host,
repository root:

```sh
docker logs --tail 20 docker-observability-archiver-1
docker system df -v
```

### 9.2 Upgrading remote hosts

**The normal way is the dashboard.** An administrator finds **Upgrade this host** on the host's own page and on
**Hosts & Agents**, while the host's version badge says it differs from the central stack or its version is
unknown. The panel leads with one command to paste on the host: it downloads the image and the unit from the
central server (port 8443, §1) and restarts the agent. **The upgrade pack is the manual way,** for a host that
cannot reach that port or has no suitable `curl`. Both work for a host that enrolled with a pasted command and for
one from a bundle, and both keep the host's identity: its `agent.env`, its `.creds` and `ca.crt` stay as they are.
After either way, reload the page to confirm the badge has cleared.

Upgrade the central host first: an agent with the log archive on exits 1 while it is newer than the
central stack. Until the central host is upgraded, such a remote can set `LOG_ARCHIVE_MAX_CONTAINERS=0`
(§9.5). Build the upgrade pack right after upgrading the central host (§9.1), from the same tree, so
both report one version (§12). The pack holds the agent image, the unit and `README-upgrade.md`, and
nothing host-specific, so one pack serves every host. Build it and copy it into the host's
directory, central host, repository root:

```sh
make agent-upgrade-pack
scp -p <state>/upgrade/<version>/* <remote>:host_03/
```

`<version>` is the version the last line of `make agent-upgrade-pack` names. Install it, remote host,
`~/host_03`:

```sh
cd ~/host_03
docker load -i agent-image.tar
docker compose --env-file agent.env up -d
docker compose --env-file agent.env logs --tail 20 agent
```

The log shows `nats connected`, and `archive collector started` when the archive is on. The host keeps
its `agent.env`, its `.creds` and `ca.crt`: the pack replaces only the image, the unit and its own
README. Each version keeps its own directory under `<state>/upgrade/`, so an older pack can be installed
the same way. A directory no host needs can be deleted.

The dashboard shows the steps of this section too, folded under the command and filled in for the host.

A host whose agent predates the log archive backfills every log line Docker still holds on its first
start. To set a floor first, append `LOG_ARCHIVE_BACKFILL_MAX_AGE` to its `agent.env` (for example
`720h`, the last 30 days), as §9.5 appends a line: a backup, then `>>`.

A full re-bundle, `make agent-bundle HOST=host_03 BUNDLE_ARGS="-docker-gid <gid>"` (§2), stays for a
first install from a bundle and after a rotation with `hostctl`. Its new `agent.env` replaces the old one:
re-apply any line you had changed, as §9.5 does (a backup, then `>>`).

### 9.3 Docker log rotation

Docker's log file is the archive's buffer: while the archiver, the store or NATS is down, an agent
stops reading and later resumes where it stopped. A line Docker rotates away before then is lost. The
rule: `max-size` × `max-file`, divided by a container's log rate, must exceed the
longest archive outage you tolerate. Check the driver and its options, on each host:

```sh
docker info --format '{{.LoggingDriver}}'
cat /etc/docker/daemon.json
docker inspect -f '{{.HostConfig.LogConfig}}' <container>
```

Defaults: `json-file` never rotates (`max-size` -1, `max-file` 1), so its buffer is the disk; `local`
keeps 5 compressed files of 20 MB. A `log-driver` or `log-opts` change in `daemon.json` (values are
strings) applies only to containers created after the Docker daemon restarts.

### 9.4 Back up and restore the store

A cold copy of the volume: stop the archiver and the store, copy, start the store, then the archiver.
The archive pauses meanwhile and loses nothing, because `OBS_ARCHIVE` and Docker's log files hold the
lines. On Git Bash, first run `export MSYS_NO_PATHCONV=1`. Back up, central host, repository root:

```sh
V=docker-observability_logstore-data:/vlogs
I=nats:2.14.6-alpine
docker stop docker-observability-archiver-1 docker-observability-logstore-1
mkdir -p ~/lsbak
docker run --rm -v $V:ro -v ~/lsbak:/b $I tar czf /b/vlogs.tgz -C /vlogs .
chmod 600 ~/lsbak/vlogs.tgz
docker start docker-observability-logstore-1
docker inspect -f '{{.State.Health.Status}}' docker-observability-logstore-1
docker start docker-observability-archiver-1
```

Start the archiver once the store reports `healthy`. Restore, with the same `V` and `I`, central host,
repository root:

```sh
docker stop docker-observability-archiver-1 docker-observability-logstore-1
docker run --rm -v $V $I find /vlogs -mindepth 1 -delete
docker run --rm -v $V -v ~/lsbak:/b $I tar xzf /b/vlogs.tgz -C /vlogs
docker start docker-observability-logstore-1
docker inspect -f '{{.State.Health.Status}}' docker-observability-logstore-1
docker start docker-observability-archiver-1
```

Caveats:
- A restore rewinds the store, not the archive's progress record: lines archived after the backup are
  absent and are not read again.
- The tarball holds every container's log history. Keep it like a secret.

### 9.5 Turn the archive off on one host

On a remote host, remote host, `~/host_03`:

```sh
cp -p agent.env ~/agent.env.bak
printf '\nLOG_ARCHIVE_MAX_CONTAINERS=0\n' >> agent.env
docker compose --env-file agent.env up -d
```

On the central host (both `agent` and `agent_02`), central host, repository root:

```sh
cp -p .env ~/env.bak
printf '\nLOG_ARCHIVE_MAX_CONTAINERS=0\n' >> .env
make up
```

At `0` the agent is exactly as before the archive; the store and the archiver keep running. To turn
it back on, copy the backup back over the file and run the same `up` again.

### 9.6 Settings, password and disk check

The settings are in `.env` (see `.env.example`); `make up` refuses a bad value (exit 2, naming it):
- `LOGSTORE_MAX_DISK`: a size in binary `B`, `KB`, `MB` or `GB` (`5GB` = 5 GiB; `5GiB` is refused), or
  a whole `N%` of the filesystem holding Docker's data, which counts everything on it. The store keeps
  at least its last two days even past the limit.
- `LOGSTORE_RETENTION`: `<n>d`, `<n>w` or `<n>y`, 1d to 100y. The store refuses a row older than this,
  so when you shorten it, set `LOG_ARCHIVE_BACKFILL_MAX_AGE` to the same span in hours (`30d` = `720h`,
  `4w` = `672h`, `1y` = `8760h`) in `.env` and in every `agent.env`. `make up` prints a warning naming
  the hours until `.env` has it.
- `LOGSTORE_MEMORY_PERCENT` (a soft cache budget) and `LOGSTORE_MEMORY_LIMIT` (a hard cap; §9.1).
- `ARCHIVER_DURABLE_WAIT`: keep `8s` or raise it; never lower it.
- `LOGSTORE_QUERY_TIMEOUT`: a page, histogram, search or status read, and an MCP call, each run under a
  25 s budget, so a value above `25s` buys nothing for them; only an export's inner walks can use more,
  within the export's 15-minute cap.

Rotate the store's password, central host, repository root (`make up` recreates the stack):

```sh
rm <state>/secrets/logstore_password
make up
```

Rotate the store's delete key, central host, repository root:

```sh
rm <state>/secrets/logstore_delete_key
make up
```

`make up` prints `logstore delete key created` and recreates the stack, so the backend and the store
read the new key. Never write the key file by hand.

After freeing disk space, check again, central host, repository root:

```sh
make disk-check
```

`make disk-check` prints `ok`, a `warning` with the numbers (lower `LOGSTORE_MAX_DISK` or free space),
or `skipped (<reason>)` when the store is not running.

Troubleshooting:
- The store exits with `invalid value`: the stack was started with a bare `docker compose up`, which
  skips `make up`'s check (and reads a size such as `5GB` as decimal). Run `make up`.
- A remote agent exits 1 right after its upgrade: the central host is not upgraded yet (§9.2).
- `make up` stops at `hostctl init` naming a `LOGSTORE_*` key: fix that line in `.env`.

### 9.7 Delete a container's history

An admin deletes a container's history, its logs and its metrics, in the dashboard:
- **Who and where:** an admin, on a **removed** container's archive page (its host's page, "Removed —
  history kept"), with *Delete history*, then *Confirm*. A viewer sees no such action, and the backend
  refuses one with 403.
- **What it removes:** that container's log lines and its metric series in both tiers. Its record stays,
  so the container is still listed and opens on an empty history. Its earlier and later containers keep theirs.
- **Progress:** the metrics go at once. The log store runs its delete in the background; the page polls
  and shows *Deleting* until the store reports no active delete, then *History deleted*.
- **It cannot be cancelled** once started.
- **The cost:** the log store rewrites the parts that hold the rows, one delete at a time, and history
  reads may slow while it runs.
- **Disk:** the metric stores free a deleted series' space only when they next merge the parts that hold
  it. The writer force-merges only after its own deletions (§10.7), so an admin delete frees no space at
  once.
- **Backups:** a delete does not reach a backup taken before it (§9.4). Delete or replace such a
  tarball if the lines must be gone. No backup procedure exists for the metric stores.
- **A live container is refused** (409 `container_not_removed`) while either the log archive or the
  metrics state still records it live: stop and remove it first, then delete its history. If Docker
  removed it moments ago, try again shortly. A container removed while its host's metrics publisher was
  off may stay live in the metrics state, so its history cannot be deleted until that state catches up.
- **Nothing recorded** (404 `archive_disabled`): neither the log archive nor the metrics state records
  the container.
- **A failed store** answers 503, and the delete may be incomplete. Repeating it is safe.
- **A host removed from the registry** cannot have its history read or deleted through the app. Its lines
  leave only by `LOGSTORE_MAX_DISK` or `LOGSTORE_RETENTION` (§9.6). Its metric series likewise stay, the
  rollup tier's for its retention (§10.3), so delete them before removing the host (§5).

## 10. Metrics history

Every sampled container's CPU, memory and network samples are kept durably, beyond the agent's 5-minute
window. Each agent publishes its host's metrics to `OBS_METRICS`; the central
`metrics-writer` writes them into two open-source single-node VictoriaMetrics stores: `metricstore`, the
raw tier (500 ms dedup, kept 30 days), and `metricstore_rollup`, the rollup tier (one point a minute,
kept 100 years). Their data sits on the named volumes `docker-observability_metricstore-data` and
`docker-observability_metricstore-rollup-data`, which `make down` keeps. The stores have no published
port and sit on the internal network `metricstore`, which only they, `metrics-writer` and `backend`
join. Their Basic Auth password `<state>/secrets/metricstore_password` and their delete and force-merge
key `<state>/secrets/metricstore_delete_key` are minted once by `hostctl init` and reach the two stores,
`metrics-writer` and `backend` only. Start the central stack with `make up`, never a
bare `docker compose up`: `make up` validates the `METRICSTORE_*` and `METRICS_*` settings and hands
both stores the free-disk floor in bytes. Neither store nor the writer has a restart policy: a crashed
one stays down until the next `make up`, and `OBS_METRICS` buffers meanwhile within its bounds.

Values marked *provisional* here (500 ms, 20 %, 1 GB, 6 GB, 30 d, and every sizing figure) come from a
test rig and are not yet validated on real hosts. They are not capacity targets.

**In the dashboard.** The Stats tab's `1 min` and `5 min` ranges stay live. The history ranges are `1 h`,
`6 h`, `24 h`, `7 d`, `30 d`, `90 d`, `1 y` and *Custom…*; *Custom* takes local times, or UTC under the UTC
preference, as its labels say. The URL keeps the range: `?statsRange=` is one of `1m 5m 1h 6h 24h 7d 30d 90d
1y`, or `<fromMs>_<toMs>` for a custom range, and a page's default range is not written. Drag across a chart
to zoom in, down to one minute, and click a point to open the logs from the start of its window. A missing
point is a gap, never bridged. Containers that share a network namespace (`network_mode: container:<name>` or
`service:<name>`) report the same network figures, so do not add them up. A removed container's archive page
opens its Stats tab on *Lifetime*, the container's life up to a year, and offers the history ranges, never a
live one. Admins see the Metrics status card in Settings (§10.8). MCP reads the same history with
`get_container_stats_history` ([`mcp.md`](mcp.md)). With the stores down, live stats and every log feature
behave as before, and the history views say so. Every signed-in user and every MCP token reads all recorded
metrics ([`security.md`](security.md)). The wordings these views show are in §10.8.

### 10.1 First deployment (central host)

Before you start: the filesystem holding Docker's data needs the floor (`METRICSTORE_MIN_FREE_DISK`,
default 1 GB) plus the rollup budget (`METRICS_ROLLUP_MAX_DISK`, default 6 GB) plus the log archive's
limit (§9.1) free, and the raw tier's size from §10.2. `make disk-check` tells you after the first run.

Central host, repository root:

```sh
git pull
make up
```

Expected, among `make up`'s lines (the first run after the upgrade):

```text
hostctl init: user metrics-writer created (creds/metrics-writer.creds)
hostctl init: metricstore password created (secrets/metricstore_password)
hostctl init: metricstore delete key created (secrets/metricstore_delete_key)
hostctl init: metricstore floor -storage.minFreeDiskSpaceBytes=1073741824
make disk-check: ok: limit 5120 MiB; free … MiB + store … MiB >= limit + 20% of … MiB
make disk-check: metrics ok: free … MiB - archive growth … MiB - rollup growth 6144 MiB >= floor 1024 MiB; now raw 0 MiB, rollup 0 MiB
```

A later `make up` prints `kept` for the user and both secrets. Check both stores, central host, repository root:

```sh
docker ps --filter name=metricstore --format '{{.Names}} {{.Status}}'
```

Both lines end in `(healthy)`. The writer runs too; check it, central host, repository root:

```sh
docker ps --filter name=metrics-writer --format '{{.Names}} {{.Status}}'
```

The line ends in `(healthy)`. It consumes `OBS_METRICS`, writes the raw tier, rolls each finished
minute into the rollup tier about `METRICS_ROLLUP_DELAY` (default 24 h) after it ends, and, when
configured, deletes removed containers' series (§10.7); its readiness and counters are on `:8082`
inside the compose network (`/health/ready`, `/metrics`).

### 10.2 Sizing (provisional)

Rig figures, synthetic; not a capacity target:
- **Memory.** One store's RSS is about 21.6 MB idle and 410.9 MB at its peak while ingesting a day.
  Both stores together peaked at 266.7 MB at `METRICSTORE_MEMORY_PERCENT=20`. Under a 4 GB cap there was
  no OOM, at 0.044 of the limit. Leave `METRICSTORE_MEMORY_LIMIT` unset.
- **Raw tier.** About containers × 6 series × samples per day × days kept × 1.88 B, plus 355 B per new
  series. The raw tier is bounded by its retention only, so `make disk-check` prints its size but does
  not project it.
- **Rollup tier.** About containers × 8 series × 525,600 minutes × 1.31 B per year, plus its index,
  until `METRICS_ROLLUP_MAX_DISK` is met by deleting removed containers' series.
- **Worked example.** 96 containers (3 hosts × 32): the raw tier holds about 2.6 GiB at 30 days, and
  the rollup tier grows about 1.06 GiB a year, as measured on a test rig. Count your own containers
  with `docker ps -q | wc -l` on each host and add them up.
- **Shared disk.** `make disk-check` assumes every named volume lives on Docker's data root (the default
  `local` driver), so one free-space reading serves the log store and both metric stores. With a
  `LOGSTORE_MAX_DISK` in `%`, the metric stores' bytes count as filesystem use and shrink the log
  archive's room.

### 10.3 Retention changes

`METRICSTORE_RAW_RETENTION` (default `30d`) and `METRICSTORE_ROLLUP_RETENTION` (default `100y`) take
`<n>d`, `<n>w` or `<n>y`, 1d to 100y; `make up` refuses anything else, and a raw retention at or below
`METRICS_ROLLUP_DELAY` (default `24h`), because no window would be final before it left the raw tier.
Change one, central host, repository root (the store is recreated with the new flag):

```sh
cp -p .env ~/env.bak
printf '\nMETRICSTORE_RAW_RETENTION=60d\n' >> .env
make up
```

Lowering a retention hides older data at once but frees its disk only by whole part and month. Raising
it again revives what is still on disk.

### 10.4 The floor

About 2 seconds after free space drops below the floor, both stores turn read-only (they answer 503).
`metrics-writer` stops acknowledging, `OBS_METRICS` sheds its oldest batches, counted, and logs keep
archiving, because the log store's own threshold is 10 MB. The stores recover by themselves, without a
restart, once space is freed; they overshoot the floor by less than 1 MB.

Check the projection, central host, repository root:

```sh
make disk-check
```

It prints the log line, then `metrics ok`, a `metrics warning` with the numbers (lower
`METRICS_ROLLUP_MAX_DISK` or `LOGSTORE_MAX_DISK`, or free space), or `metrics skipped (<reason>)` when a
store is not running. Count the stores' own switches to read-only, central host, repository root (each
switch line also carries the store's own bytes-left figure):

```sh
docker logs docker-observability-metricstore-1 2>&1 | grep -c read-only
docker logs docker-observability-metricstore_rollup-1 2>&1 | grep -c read-only
```

The always-on free-space reading is the Metrics status card's tier rows (Settings, admins only;
§10.8). Change the floor with `METRICSTORE_MIN_FREE_DISK` (binary `B`, `KB`, `MB` or `GB`, 64MB to
1024GB; `1GiB` is refused), central host, repository root:

```sh
cp -p .env ~/env.bak
printf '\nMETRICSTORE_MIN_FREE_DISK=2GB\n' >> .env
make up
```

### 10.5 Secrets

Rotate the stores' password, central host, repository root (`make up` recreates the stack):

```sh
rm <state>/secrets/metricstore_password
make up
```

Rotate the stores' delete key, central host, repository root:

```sh
rm <state>/secrets/metricstore_delete_key
make up
```

The delete key deletes series and force-merges without the password, so keep it like a password and
never copy it out of `<state>`. Never write either file by hand. The stores' built-in web UI (vmui)
cannot be turned off; it is reachable only from the `metricstore` network and asks for Basic Auth.

### 10.6 Pin moves

The store image is pinned by digest in `deploy/docker-compose/docker-compose.yml` (both services) and in
`apps/backend/internal/metricstore/metricstoretest/metricstoretest.go`. Move all three together, then
run the store client's integration tests against the new pin, repository root:

```sh
go test -tags=integration ./apps/backend/internal/metricstore/...
```

`go test ./internal/skeleton` fails while the compose pin and `metricstoretest.Image` differ.

### 10.7 Rollups, removed containers and the budget

The writer rolls each finished window of `METRICS_ROLLUP_RESOLUTION` (default `1m`) into the rollup
tier once the window's end is `METRICS_ROLLUP_DELAY` old, and publishes how far it has got as the host's
rollup watermark.
- **The delay's bounds.** The writer refuses to start (exit 2) with a delay below
  `OBS_METRICS_MAX_AGE` plus 1 h 30 m, or with a delay plus 2 h above `METRICSTORE_RAW_RETENTION`.
  `make up` checks only that the delay is below the raw retention (`.env.example`), so read the
  writer's log after changing either.
- **Choose `METRICS_ROLLUP_RESOLUTION` before the first rollup.** Changing it later thins the old
  history to the new grid and clips the first window after the change.
- **Removed containers.** `METRICS_REMOVED_RETENTION` (default `0`) keeps everything. Set to a duration
  (`1h` to `876000h`), it deletes a removed container's series from both tiers no sooner than that long
  after its removal plus about the delay + 1 h, checked hourly: `1h` behaves like about 25 h.
- **The budget.** Over `METRICS_ROLLUP_MAX_DISK` (default `6GB`; `0` = no budget), the writer deletes
  removed containers' series, oldest removal first, from both tiers. The raw tier is never
  budget-trimmed: its retention reclaims it.
- **The warning.** A deleted series' index is never reclaimed on a 100 y tier, so the budget may delete
  every removed container and still warn. Near the floor merges are skipped, so the budget deletes
  and then warns. The warning is `metrics_writer_rollup_budget_exceeded` = 1 plus a rate-limited log
  line. Count it, central host, repository root:

```sh
docker logs docker-observability-metrics-writer-1 2>&1 | grep -c 'its budget'
```

- **Remedies.** A larger `METRICS_ROLLUP_MAX_DISK`, or a lower `METRICSTORE_ROLLUP_RETENTION` (§10.3).
- **Over 4096 removals.** A host with more than 4096 removed containers loses its oldest records,
  counted in `metrics_writer_cleanup_untracked_total`; their series stay until the admin delete
  (§9.7).

### 10.8 Reading the history views and the Metrics status card

Each wording below is copied from its constant, cited by `file:line`. If the two differ, the code is
right.

**(a) The Stats tab's history view** (`apps/web/src/features/stats/StatsHistory.tsx:52-73`). The `1 min`
and `5 min` ranges are live and keep their own text (`LIVE_COPY`, `apps/web/src/features/stats/stats.tsx:223`);
every other range reads the recorded history.

History ranges follow a recreated container's earlier containers, as the Logs tab does; the `1 min` and
`5 min` ranges, the header and Details describe the current container only.

| Wording | Constant | When it shows | What to do |
|---|---|---|---|
| "Recorded history from … to …. Drag across a chart to zoom in, or click a point to open the logs from that time." | `HISTORY_COPY` `:52` | a history range with points | — |
| "Points before … come from long-term summaries; zooming in there may show less detail." | `NOTE_BEFORE` `:53` | the chart reaches both tiers: points before the date come from the rollup tier. Shown when any part of the rollup tier answered; the date is the end of its last piece. It describes the points on screen, not a zoom boundary: zooming in there may still return full detail | nothing; the date is the rollup watermark, about `METRICS_ROLLUP_DELAY` (24 h) ago |
| "Points in this range come from long-term summaries; zooming in may show less detail." | `NOTE_ALL` `:54` | every point on the chart comes from the rollup tier (the range is older than the raw retention, or its step is coarse) | nothing |
| "Loading the recorded history…" | `LOADING` `:55` | the read is in flight | — |
| "Nothing was recorded for this container in this range." | `EMPTY` `:56` | the read answered with no point. History starts when the writer first ran (§10.1) | pick another range |
| "Points from … to … couldn't be read right now, so they are missing." — with several spans, "Points from … to …, from … to … and from … to … couldn't be read right now, so they are missing." | `PARTIAL` `:58` | a tier, or one container of the chain, did not answer; the other points render | the card's tier rows, (b) |
| "**Not recorded.** No metrics history is stored for this container. Its host may have metrics turned off, run an older agent, sample more containers than its limit, or not have recorded it yet." | `NOT_RECORDED` `:63` | 404 `metrics_disabled`: the host's publisher is off (`METRICS_RESOLUTION=0`), its agent predates the publisher (the card's publisher row says *Not reported*), the container is past the agent's sampled-container limit, it is not recorded yet, or its record was evicted past 4096 removals (`metrics_writer_cleanup_untracked_total`, §10.7) | the card's host rows; upgrade the bundle (§9.2) |
| "The metrics history can't be read right now." | `UNAVAILABLE` `:64` | 503 `metrics_unavailable`: the metrics state or both tiers did not answer, or the read timed out | the card, (b); the stores' `docker ps` line (§10.1) |
| "The metrics history is busy. Try again in a moment." | `BUSY` `:65` | 503 `busy`: the viewer's 2 reads per tier, or the backend's pool of `METRICSTORE_MAX_CONCURRENT_QUERIES` (default 8), are in use. The same user's MCP calls share that viewer's 2 | wait, or close other history charts |
| "This range can't be shown. Pick a shorter range." | `INVALID_RANGE` `:66` | 400 `invalid_range`: the range is over 366 days | a shorter range |
| "This range can't be shown. Pick another range." | `INVALID` `:67` | any other 400 | another range |
| "This host is no longer registered." | `HOST_GONE` `:68` | the host was removed from the registry (§5) | — |
| "You can't view this container's metrics history." | `DENIED` `:69` | the route guard refused the read | — |
| "… · <the stop text below>" (the stop's time, then its full text) | `CHAIN_STOP` `:73` | under the header, when the chain stops inside the range | as the stop text below |
| "Earlier container … (…)" — the name and the first 12 characters of the id | `earlierLabel`, `apps/web/src/features/stats/statsChain.ts:21` | a dashed line at a redeploy, labelled with the earlier container, and the tooltip of that container's points | nothing |
| "Start of this service's history" | `historyStartText`, `apps/web/src/features/logs/logStore.ts:144` | a solid line where the chain stops inside the range: no earlier container links to the oldest one shown | nothing |
| "History stops here · more than one earlier container could come before this one: …" | `historyStartText`, `apps/web/src/features/logs/logStore.ts:156` | the chain stops because more than one earlier container could come first; up to five are named | open the candidates from the archived list (§9) |
| "History stops here · this chart follows at most 32 containers of this service" | `CHAIN_LIMIT_TEXT`, `apps/web/src/features/stats/statsChain.ts:18` | the range reaches back past 32 containers of the service | a Custom range ending earlier |

**(b) The Metrics status card** (Settings, admins only; `apps/web/src/features/settings/MetricsStatusCard.tsx`;
the body is `GET /api/v1/admin/metrics/status`, `apps/backend/internal/api/metricsstatus.go`). The backend
reads every source at once and a source that fails says so in its own row, while the rest render. The card
fetches once when Settings opens: reload the page to refresh it.

| Row | Source | What it shows | When its source fails |
|---|---|---|---|
| Raw tier, Rollup tier (`:153-154`) | each store's `/metrics`, and its `-retentionPeriod` | data stored, free space against the floor, retention; a red *read-only* badge at the floor | "The raw tier did not answer." / "The rollup tier did not answer." |
| Rollup budget (`:155-162`) | the backend's `METRICS_ROLLUP_MAX_DISK` against the rollup tier's data bytes | used of limit, "· over budget" past it; "No budget: METRICS_ROLLUP_MAX_DISK is 0." when it is 0 | "… · its use is unknown while the rollup tier is down." |
| Metrics writer (`:164`) | the writer's `/metrics` | "Answering. Its gap counts start from its last start." | "The metrics writer did not answer, so the gaps and its budget check are unknown." |
| OBS_METRICS (`:165-175`) | the stream's info | bytes of its limit, batches waiting, the age limit | "OBS_METRICS’s state could not be read." |
| Store auth retries (`:176`) | the backend's own counters | read and delete retries after a 401, since the backend started | — |
| As of (`:177`) | the server's clock | `generatedAt` | — |
| one row per host (`:99`, `:85`) | the host's metrics state document and its heartbeat | resolution, the newest sample's age, the rollup lag, containers, gap windows; the publisher's line (*No heartbeat yet*, *Not reported* for an agent older than the publisher, *Publisher off*, or its batch counts) | "Its metrics state could not be read" |

Reading it:
- **Ages and lag are the server's,** as of `generatedAt`, never the browser's clock. A negative age, written
  "… ahead of the server’s clock", means the host's clock is ahead (§7, *Clock skew*).
- **The rollup lag includes `METRICS_ROLLUP_DELAY`,** so a lag of about 24 h is normal at the default
  (§10.7).
- **Gap windows count since the writer last started,** so a writer restart resets them to 0.

**(c) The five warnings** (`MetricsStatusCard.tsx:34-60`), derived by the backend (`metricsstatus.go`):

| Warning | Text | Trigger | Remedy |
|---|---|---|---|
| `read_only` | "Read-only. A metric tier reached its free-disk floor (`METRICSTORE_MIN_FREE_DISK`) and stores nothing more, so metrics stop there while logs keep archiving. Free space on its disk." | a tier that answered is read-only | §10.4 |
| `near_floor` | "Near the floor. A metric tier has less than twice its free-disk floor left; at the floor it turns read-only and metrics stop. Free space on its disk or shorten its retention." | a tier that answered has less than twice its floor free | §10.4, §10.3 |
| `over_budget` | "Over budget. The rollup tier holds more than `METRICS_ROLLUP_MAX_DISK`; the writer deletes removed containers’ series to bring it back under." | the rollup tier's data bytes exceed the budget | §10.7 |
| `budget_exceeded` | "Budget can’t be met. The rollup tier is over `METRICS_ROLLUP_MAX_DISK` and the writer has no removed container left to delete: raise the budget or shorten `METRICSTORE_ROLLUP_RETENTION`." | the writer's `metrics_writer_rollup_budget_exceeded` is 1 | §10.7 |
| `rollup_gaps` | "Rollup gaps. The writer fell further behind than the raw tier keeps and skipped ahead; the skipped minutes, counted per host below since the writer started, are missing from the long-term tier." | a host has gap windows since the writer started | find the writer's down time (§10.1's `docker ps` line); §10.7 |

## 11. The SRE agent's identity

The SRE agent (`sre-agent`, under the `sre` compose profile) reads the system only through the backend's MCP
endpoint, `POST /mcp`, as one dedicated registry user named `sre-agent`. Its store
reads therefore use that user's share of the stores (2 of `LOGSTORE_MAX_CONCURRENT_QUERIES` and 2 of
`METRICSTORE_MAX_CONCURRENT_QUERIES`), never a dashboard user's, and its agent reads stay inside MCP's 2-of-4
share per host. With both store limits at 4 or more (the defaults are 8), a dashboard history view open at the
same time never gets `busy` because of the agent.

The user is created with the admin role so that it can make its own MCP token in Settings, and the role is then
removed: the bearer check looks only the token's owner up, so the token keeps working as a viewer's. The token is a
`0600` file on the agent's own volume, `/var/lib/sre-agent/mcp-token`, which the agent writes itself; compose fixes
that path, and `.env` never names it. MCP must be on (`MCP_ENABLED=true`, `docs/mcp.md` §3). The backend reads its
users only at start, so the procedure restarts it twice.

Enabling the agent, its model provider, the chat and troubleshooting are in [`sre-agent.md`](sre-agent.md);
this section keeps the identity and the server's state.

### 11.1 Create the user and its token

1. Start the stack with the agent. Central host, repository root:

   ```sh
   COMPOSE_PROFILES=sre make up
   ```

   `sre-agent` runs, healthy, and logs `mcp not ready: token_missing`.

2. Make a throwaway password and print its bcrypt hash. Central host, repository root:

   ```sh
   read -rs P
   docker run --rm httpd:2.4-alpine htpasswd -bnBC 10 "" "$P" | tr -d ':\n'
   ```

3. In an editor, add `{ "username": "sre-agent", "password_hash": "<the hash>", "role": "admin" }` to `users`
   in `<state>/registry/persistence.json`.

4. Restart the backend so that it reads the new user. Central host, repository root:

   ```sh
   docker restart docker-observability-backend-1
   ```

5. In a browser, sign in as `sre-agent` with the throwaway password, then open Settings → MCP ACCESS →
   *Create token*. Use the label `sre-agent` and an expiry of 90 days. Copy the token by hand: it is shown
   once. Sign out.

6. Write the token into the agent. `read -rs` echoes nothing. Central host, repository root:

   ```sh
   C=docker-observability-sre-agent-1
   read -rs T
   printf '%s\n' "$T" | docker exec -i "$C" sre-agent mcp set-token
   unset T P
   ```

   It prints `sre-agent mcp set-token: written to /var/lib/sre-agent/mcp-token`. A malformed paste prints
   `not an MCP token (obs_mcp_ and 43 characters)` and leaves the file as it was.

7. Remove the role and retire the password. Make the hash of a random password nobody keeps. Central host,
   repository root:

   ```sh
   Q=$(openssl rand -base64 24)
   docker run --rm httpd:2.4-alpine htpasswd -bnBC 10 "" "$Q" | tr -d ':\n'
   unset Q
   ```

   In the editor, replace `sre-agent`'s `password_hash` with this hash and delete its `"role"`.

8. Restart the backend again. Central host, repository root:

   ```sh
   docker restart docker-observability-backend-1
   ```

9. Verify that the token works after the role is removed, and that its file is `0600`. Central host,
   repository root:

   ```sh
   docker exec "$C" sre-agent mcp check
   docker exec "$C" stat -c %a /var/lib/sre-agent/mcp-token
   ```

   Expected:

   ```text
   sre-agent mcp check: ready, 11 tools listed, 11 of 11 configured
   600
   ```

   Signed in as `admin`, the MCP ACCESS card lists the token with owner `sre-agent`. The agent takes the token
   at its next readiness probe (every `mcp.readiness_retry_ms`, 15 s by default), with no restart.

### 11.2 Re-date, replace, remove

- **Re-date** before it expires: any admin, on the MCP ACCESS card, in the `sre-agent` row (every owner's
  tokens are listed there). It takes effect at once, with no agent restart.
- **Replace:** repeat §11.1 steps 2 to 9. A new `set-token` takes effect at the agent's next readiness probe.
- **Remove:** delete the token on the MCP ACCESS card. The agent's next call meets 401 and it turns
  `mcp not ready: unauthenticated`. Keep the retired `sre-agent` user: deleting it would make any token of
  its 401 as well, and as a role-less user with an unknown password it can do nothing.

### 11.3 Readiness reasons

`sre-agent mcp check` prints the reason, and `sre-agent` logs it on every change. Readiness never affects the
container's health: a not-ready agent stays up, and probes again every `mcp.readiness_retry_ms`.

| Reason | Meaning | Fix |
|---|---|---|
| `starting` | the first probe has not finished | wait a few seconds |
| `token_missing` | no token file, or an empty one | §11.1 steps 2 to 9 |
| `token_malformed` | the file does not hold one `obs_mcp_` token | §11.1 step 6 again |
| `unauthenticated` | the backend refused the token: deleted, expired, or its user removed | re-date or replace it (§11.2) |
| `mcp_disabled` | the backend answers `404 page not found`: MCP is off | set `MCP_ENABLED=true` (`docs/mcp.md` §3), then `make up` |
| `unreachable` | the backend did not answer | check `docker ps` for the backend; `make up` |
| `timeout` | the backend took longer than `mcp.call_timeout_ms` | check the backend's logs |
| `server_error` | the backend answered with an error | check the backend's logs |
| `tools_missing` | the backend lists fewer tools than `agent.yaml` names; the reason names them | the backend predates a tool: upgrade it |

### 11.4 The agent's server and its state

`sre-agent` serves the web application over gRPC on port 50051 inside the compose network. The port
is never published: `docker port docker-observability-sre-agent-1` prints nothing, and only `web` reaches it. Every call
carries the shared secret, and a call without it is refused `UNAUTHENTICATED`. `web` calls the agent only when `.env`
sets `SRE_AGENT_ADDR=sre-agent:50051`. Unset, every `/api/sre/…` route answers 404 and no SRE entry point renders.

- **The secret** is `<state>/secrets/sre_agent_shared_secret`, 64 hex characters minted once by `hostctl init`
  (`make up` prints `hostctl init: sre-agent shared secret created`, then `kept`). Compose binds it read-only into
  `sre-agent` at `/run/secrets/sre_agent_shared_secret`, and into `web`; `.env` never names it. A
  missing or malformed file stops `sre-agent serve` with `SRE_AGENT_SHARED_SECRET_FILE: secret_missing` (or
  `secret_malformed`, `secret_unset`), and the value is never printed.
- **Rotate it:** delete the file, then `make up`. `hostctl init` mints a new one, and both readers restart with it.

  ```sh
  rm <state>/secrets/sre_agent_shared_secret
  make up
  ```

- **Its state** is two SQLite files on the `sre-agent-state` volume, `/var/lib/sre-agent`:
  `conversations.sqlite` (the conversations, their turns and the append-only event log) and `checkpoints.sqlite`
  (LangGraph's checkpoints, used only to resume a turn). `make down` keeps the volume.
- **Retention** is `server.retention` in `apps/sre-agent/config/agent.yaml` (`max_age`, `max_conversations`;
  whichever removes first). The agent applies it at start and every hour, and never removes a conversation whose
  turn is running or paused. Deleting a conversation in the UI removes its rows, its events and its checkpoints.
- **A stop or a kill** leaves each running turn paused: at the next start the turn shows `PAUSED` (interrupted)
  with its events intact, and Resume continues it from its last checkpoint. The dashboard is unaffected.
- **After an upgrade whose checkpoints no longer load**, a resumed turn ends `FAILED` ("internal error"). Cancel
  the paused turns, or stop the agent and delete `checkpoints.sqlite` from the volume. The event log is kept, so
  every conversation stays readable even when it cannot resume.

## 12. Versions

`make up`, `make agent-bundle` and `make agent-upgrade-pack` stamp every image they build with one
version string. The agent
reports it in its heartbeat, and the Overview shows it for each host. The central stack reports its own
version as `centralVersion` in the response to `GET /api/v1/me`, and the Overview shows it once, as
"Central" in the page header, so it reads beside each host's agent version. The host page shows the
agent's version too, under "About this host". For an administrator, a badge beside each agent's version
compares it with the central version as an exact string: no badge when they match, "Differs from
central (…)" when they do not, whichever is newer, and "Version unknown" when the agent reports `dev`
or nothing. A central stack that reports `dev` has nothing to compare against, so it shows no "Differs"
badge. The string takes one of these forms:

| Version | Meaning |
|---|---|
| `v0.1.0` | built exactly at the release tag `v0.1.0` |
| `v0.1.0-51-gcfbb9c3` | built 51 commits after `v0.1.0`, at commit `cfbb9c3` |
| `…-dirty` (a suffix) | built with uncommitted changes to tracked files |
| `cfbb9c3` (a bare hash) | no `v*` tag is reachable from the commit, usually a clone without its tags |
| `dev` | built outside `make`, or from a copy of the source without git |

`make` takes the string from `git describe --tags --match 'v*' --dirty --always`. When git gives
nothing (no git installed, or a download instead of a clone), it prints a warning and the images
report `dev`. A string outside letters, digits and `. _ + -`, longer than 64 characters, or starting
with `-` stops `make up` before it changes anything.

### 12.1 Fetch the tags, then check the string

A clone needs its tags to give the release form; without them every build reports a bare hash. Fetch
them, then print the string the next `make up` will stamp. Central host, repository root:

```sh
git fetch --tags
make version
```

### 12.2 Read an image's version

Each image carries the string as its `org.opencontainers.image.version` label. Central host,
repository root:

```sh
docker image inspect -f '{{json .Config.Labels}}' docker-observability-agent
```

The same command reads `docker-observability-backend` (which the archiver and the metrics writer
also run) and `docker-observability-web`; `docker-observability-sre-agent` exists only after a
`make up` with the `sre` profile. An image built with the same version as the central stack's reports
the same string, and `make agent-bundle` and `make agent-upgrade-pack` save an agent image stamped with
the version `make version` prints at that moment; `make agent-upgrade-pack` refuses an image whose label
differs. `make agent-upgrade-pack` refuses `dev`, and names a pack built from uncommitted changes
`…-dirty` with a notice.
