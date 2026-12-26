# Makefile — the build surface every later task and standing gate extends.
#
# Override seams keep the guards below observable and the tools swappable:
#   GO_LIST               how the Go package set is discovered (override to probe the
#                         empty-package branch: `make build GO_LIST='true'`)
#   GOLANGCI_LINT         how `golangci-lint` is resolved; absent on PATH degrades to a
#                         loud skip and exit 0 (the *Done when* clause allows a checkout
#                         with only the Go toolchain installed)
#   LINT_REQUIRE_GOLANGCI set to 1 to turn that skip into a hard failure
#   BUF                   how `buf` is resolved; absent on PATH, `make lint` skips buf lint
#                         and buf breaking loudly and exits 0, while `make proto` and
#                         `make proto-check` fail with exit 2 (no false-green freshness gate)
#   LINT_REQUIRE_BUF      set to 1 to turn the buf skip in `make lint` into a hard failure
#   BUF_BREAKING_REF      git ref `buf breaking` compares against (default HEAD, i.e. the work
#                         in progress vs the last commit; empty skips it; HEAD~1 audits the
#                         last commit after the fact)
#   PROTO_GEN_ROOT        the tree whose generated roots (packages/generated-proto, apps/sre-agent/src/observability,
#                         apps/web/src/gen) `make proto-check` compares freshly generated code against (default .;
#                         tests point it at a copy; L2-M3-P02)
#   COMMITTED_CREDENTIALS_ROOT  work tree the no-committed-credentials gate scans; must be the top of a
#                               git work tree (default .; tests point it at a fixture repo)
#   SUBJECT_LITERALS_ROOT tree the no-subject-literals gate scans (default .; tests point it
#                         at a planted fixture)
#   AGENT_GRANTS_ROOT     tree whose deploy/nats/permissions.json the agent-grants-host-scoped
#                         gate checks (default .; tests point it at a planted fixture)
#   NATS_TLS_ROOT         tree whose nats-server.conf, compose file, .env.example and deploy/agent/
#                         unit and agent.env.example (L1-M3-I10) the nats-tls-required gate checks
#                         (default .; tests point it at a planted fixture)
#   LOG_HYGIENE_ROOT      tree the no-log-content-in-logs gate scans (default .; tests point it
#                         at a planted fixture)
#   DOCKER_SDK_ONLY_ROOT  tree the docker-sdk-only gate scans (default .; tests point it at a
#                         planted fixture)
#   ENV_DOCUMENTED_ROOT   tree the env-documented gate scans, .env.example included (default .;
#                         tests point it at a planted fixture)
#   PNPM                  how `pnpm` is resolved for the three frontend gates and `make web-deps`;
#                         absent on PATH, `make gates` fails hard (it never degrades) while
#                         `make build`, `make lint` and `go test ./...` stay Go-only
#   UV                    how `uv` is resolved for the three Python gates and `make python-deps`; it must
#                         be exactly the version apps/sre-agent/pyproject.toml requires (0.10.8). Absent on
#                         PATH, `make gates` fails hard and never degrades (L2-M3-I02)
#   DOCKER              how the Docker CLI is resolved for `up`/`down`/`logs` and the
#                         compose-config gate (default docker.exe on Windows, docker elsewhere)
#   STACK_COMPOSE_FILE  the compose file for the stack targets and the compose-config gate
#   STACK_ENV_FILE        the env file `up`/`down`/`logs` interpolate (default .env)
#   STACK_GATE_ENV_FILE   the env file the compose-config gate validates against (default
#                         .env.example, so a clean checkout validates the documented contract)
#   STREAMS_DIR           the stream definitions `make up` provisions, and whose max_bytes total `hostctl init`
#                         sizes APP's JetStream disk from (default deploy/nats/streams; L1-M2-I08 D4)
#   PROVISION_NATS_ADDR   the NATS URL `make up` provisions through, verified against the dev CA `hostctl pki`
#                         reports (default tls://<NATS_PUBLISH_ADDR>:4222, the address `hostctl pki` validated
#                         and printed; the listener refuses plaintext; L1-M1-I06 D3)
#   NODE                  how Node (>= 22, stdlib only) is resolved for `make drills` (default node)
#   DRILLS_ARGS           flags passed through to scripts/drills/drills.mjs, e.g.
#                         `make drills DRILLS_ARGS="--only 2b"` (Make variables, not env keys)
#   BUNDLE_ARGS           flags passed through to `hostctl bundle` by `make agent-bundle`, e.g.
#                         BUNDLE_ARGS="-server tls://h:4222 -docker-gid 999" (a Make variable, not an
#                         env key; L1-M3-I10)
#   DISK_CHECK_INPUT      `make disk-check`'s numbers instead of the Docker probe, as
#                         "<flag>=<value> <fs_kib> <free_kib> <store_kib>", e.g.
#                         "retention.maxDiskSpaceUsageBytes=5368709120 104857600 52428800 0" (empty:
#                         probe the running logstore; tests set it; L1-M8-I12 D10), optionally followed
#                         by the metric stores' "<floor_bytes> <budget_bytes> <raw_kib> <rollup_kib>"
#                         (L2-M1-I01 D12; with 4 fields the metrics line is skipped)
#   STACK_VERSION         the version every image `make up`, `make agent-bundle` and `make agent-upgrade-pack` build is
#                         stamped with (build args
#                         AGENT_VERSION, BACKEND_VERSION, WEB_VERSION, SRE_AGENT_VERSION and the image label
#                         org.opencontainers.image.version); empty (default) = `git describe --tags --match 'v*' --dirty
#                         --always`, else dev with a warning; refused unless [0-9A-Za-z][0-9A-Za-z._+-]*, at most 64
#                         bytes (L2-M4-I05 D1-D4). Tests set it, so no test runs git (D11)
#   VERSION_GIT           how git is resolved for STACK_VERSION only (tests: a missing binary drives the dev fallback)
#   HOSTCTL               how `make install-files` runs hostctl (default go run ./scripts/hostctl; a test gives it a
#                         built binary and runs in a copy of the tree); the other targets do not read it

# SHELL is set explicitly so recipes behave identically on a Windows dev host and on
# Linux (MVP_DESIGN.md §6.7). `-o pipefail` is deliberately absent: Linux /bin/sh is often
# dash, which rejects it.
ifeq ($(OS),Windows_NT)
SH_WINDOWS ?= C:/Program Files/Git/usr/bin/sh.exe
SHELL := $(SH_WINDOWS)
# docker.exe, not docker: Docker Desktop's bin directory also holds an extension-less `docker`
# script whose `#!/usr/bin/env sh` fails when Git's usr/bin is not on PATH (make run from cmd
# or PowerShell), and Git's sh picks that script before the .exe.
DOCKER ?= docker.exe
else
SHELL := /bin/sh
DOCKER ?= docker
endif
PNPM ?= pnpm
UV ?= uv
.SHELLFLAGS := -eu -c

GO_LIST ?= go list ./...
GOLANGCI_LINT ?= golangci-lint
LINT_REQUIRE_GOLANGCI ?= 0
BUF ?= buf
LINT_REQUIRE_BUF ?= 0
BUF_BREAKING_REF ?= HEAD
PROTO_GEN_ROOT ?= .
COMMITTED_CREDENTIALS_ROOT ?= .
SUBJECT_LITERALS_ROOT ?= .
AGENT_GRANTS_ROOT ?= .
NATS_TLS_ROOT ?= .
LOG_HYGIENE_ROOT ?= .
DOCKER_SDK_ONLY_ROOT ?= .
ENV_DOCUMENTED_ROOT ?= .
STACK_COMPOSE_FILE ?= deploy/docker-compose/docker-compose.yml
STACK_ENV_FILE ?= .env
# A hostctl status line reporting a change, which `make up` answers with --force-recreate (L1-M1-X04 D6):
# a reissued server or enrollment certificate, a new or changed operator, a new operator signing key, a created or
# changed APP account, user or issuer system user, a new issuer shared secret (L2-M5-I08 D15), a rewritten server
# include, a new log store password (L1-M8-I12 D4) or delete key (L1-M9-B28 D4), a new metric store password or
# delete key (L2-M1-I01 D9), a new sre-agent shared secret, so both readers, sre-agent and web, see it (L2-M3-W04 D18),
# a new admin password, so the backend reads its hash (L2-M4-X08 D7), or a host whose identity or registry entry was just made. A steady state is all `kept`.
BOOTSTRAP_CHANGED := ^hostctl pki: (server|enrollment) certificate issued \(|^hostctl init: (operator (created|updated)|operator signing key created|account APP (created|updated)|user [^ ]+ (created|updated)|issuer system user (created|updated)|server include written)|^hostctl add: host [^ ]+ (added|registered)|^hostctl init: logstore password created|^hostctl init: logstore delete key created|^hostctl init: metricstore password created|^hostctl init: metricstore delete key created|^hostctl init: sre-agent shared secret created|^hostctl init: issuer shared secret created|^hostctl add: admin password created
STACK_GATE_ENV_FILE ?= .env.example
STREAMS_DIR ?= deploy/nats/streams
PROVISION_NATS_ADDR ?=
NODE ?= node
DRILLS_ARGS ?=
HOST ?=
BUNDLE_ARGS ?=
DISK_CHECK_INPUT ?=
STACK_VERSION ?=
VERSION_GIT ?= git
HOSTCTL ?= go run ./scripts/hostctl

# L2-M4-I05 D1-D4: resolve the one version of this run into $$ver; a failed describe is dev (warned), a malformed one exits 2.
# Shell-time, once per recipe run, so no other target ever runs git (D2); `$@` names the running target.
RESOLVE_STACK_VERSION = ver='$(subst ','\'',$(STACK_VERSION))'; \
	if [ -z "$$ver" ]; then ver="$$({ $(VERSION_GIT) describe --tags --match 'v*' --dirty --always 2>/dev/null || true; } | tr -d '\r')"; fi; \
	if [ -z "$$ver" ]; then ver=dev; echo "make $@: git describe gave no version (no git, or not a git clone); images report dev" >&2; fi; \
	case "$$ver" in -*|*[!0-9A-Za-z._+-]*) echo "make $@: version \"$$ver\" is not a usable image version (letters, digits, . _ + -, at most 64 bytes, not starting with -)" >&2; exit 2;; esac; \
	if [ $${\#ver} -gt 64 ]; then echo "make $@: version \"$$ver\" is longer than 64 bytes" >&2; exit 2; fi

.PHONY: build test test-integration test-exclusive lint fmt up issuer-unlock down logs disk-check install-files pki agent-bundle agent-upgrade-pack version drills host-drill proto proto-check gates web-deps python-deps python-env-check python-lint python-typecheck python-test sre-config-valid

## build — compile every Go package in the module
build:
	@pkgs="$$($(GO_LIST) 2>/dev/null || true)"; \
	if [ -z "$$pkgs" ]; then \
		echo "make build: not yet implemented — no Go packages in the module yet"; \
	else \
		echo "==> go build ./..."; \
		go build ./...; \
	fi

## test — unit tests
test:
	@pkgs="$$($(GO_LIST) 2>/dev/null || true)"; \
	if [ -z "$$pkgs" ]; then \
		echo "make test: not yet implemented — no Go packages in the module yet"; \
	else \
		echo "==> go test ./..."; \
		go test ./...; \
	fi

## test-integration — tests behind the `integration` build tag (needs the compose stack)
test-integration:
	@pkgs="$$($(GO_LIST) 2>/dev/null || true)"; \
	if [ -z "$$pkgs" ]; then \
		echo "make test-integration: not yet implemented — no Go packages in the module yet"; \
	else \
		echo "==> go test -tags=integration -timeout 30m ./..."; \
		go test -tags=integration -timeout 30m ./...; \
	fi

## test-exclusive — destructive multihost proofs, L1-M2-X07 (D1) and L1-M3-X09 (host lifecycle): needs `COMPOSE_PROFILES=multihost make up` and the stack to itself; ~30 min. L1-M8-I12's archive proof (TestI12ArchiveLive) needs only `make up`. L1-M8-X16's lossless drill (TestX16ArchiveDrill, ~12 min) kills the agent, the archiver, the store and NATS in turn; it needs `make up`, and `multihost` adds host_02 as the agent leg's control. L2-M1-I01's metric store proof (TestI01MetricstoreLive) needs only `make up`. L2-M1-B02's writer proof (TestB02MetricsWriterLive) needs only `make up`; it stops the raw tier for about a minute. L2-M1-X02's metrics drill (TestX02MetricsDrill, ~16 min) first checks that the running writer is the one built (blocked otherwise), then kills the agent (SIGKILL, then SIGTERM), the writer, each store and NATS in turn, swaps both stores for read-only clones and one agent for a metrics-off clone, and kills one agent under a second host's watch (agent_02 under `multihost`, else a drill-owned host_02 agent; blocked without a host_02 identity). TestX02RollupLive compares the stack's finished rollup windows with the raw tier and needs the raw tier up for METRICS_ROLLUP_DELAY + 2 h. `-p 1` keeps the drill from killing the stores under the comparator.
test-exclusive:
	go test -tags=integration,exclusive -count=1 -p 1 -timeout 120m -v -run '^Test(X07|X09|I12|X16|I01|B02|X02)' ./internal/skeleton/ ./apps/backend/cmd/metrics-writer/

## lint — standing gates: go-fmt, go-vet, golangci-lint, buf-lint, buf-breaking
lint:
	@out="$$(gofmt -l . 2>/dev/null || true)"; \
	if [ -n "$$out" ]; then \
		echo "make lint: gofmt found unformatted files:"; \
		echo "$$out"; \
		echo "make lint: run 'make fmt' to fix"; \
		exit 1; \
	fi; \
	echo "==> gofmt -l . (clean)"
	@pkgs="$$($(GO_LIST) 2>/dev/null || true)"; \
	if [ -z "$$pkgs" ]; then \
		echo "make lint: not yet implemented — no Go packages in the module yet"; \
	else \
		echo "==> go vet ./..."; \
		go vet ./...; \
	fi
	@if ! command -v $(GOLANGCI_LINT) >/dev/null 2>&1; then \
		echo "make lint: golangci-lint not found on PATH — skipping (install: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.13.2)"; \
		if [ "$(LINT_REQUIRE_GOLANGCI)" = "1" ]; then \
			echo "make lint: LINT_REQUIRE_GOLANGCI=1 — that skip is a hard failure"; \
			exit 1; \
		fi; \
	else \
		pkgs="$$($(GO_LIST) 2>/dev/null || true)"; \
		if [ -z "$$pkgs" ]; then \
			echo "make lint: not yet implemented — no Go packages for golangci-lint yet"; \
		else \
			echo "==> $(GOLANGCI_LINT) config verify"; \
			$(GOLANGCI_LINT) config verify; \
			echo "==> $(GOLANGCI_LINT) run"; \
			$(GOLANGCI_LINT) run; \
		fi; \
	fi
	@if ! command -v $(BUF) >/dev/null 2>&1; then \
		echo "make lint: buf not found on PATH — skipping buf lint and buf breaking (install: go install github.com/bufbuild/buf/cmd/buf@v1.73.0)"; \
		if [ "$(LINT_REQUIRE_BUF)" = "1" ]; then \
			echo "make lint: LINT_REQUIRE_BUF=1 — that skip is a hard failure"; \
			exit 1; \
		fi; \
	else \
		echo "==> $(BUF) lint"; \
		$(BUF) lint; \
		ref="$(BUF_BREAKING_REF)"; \
		if [ -z "$$ref" ]; then \
			echo "make lint: buf breaking skipped — BUF_BREAKING_REF is empty"; \
		elif ! git ls-tree -r --name-only "$$ref" -- proto 2>/dev/null | grep -q '\.proto$$'; then \
			echo "make lint: buf breaking skipped — baseline $$ref has no .proto files (first proto change, not a git checkout, or unknown ref)"; \
		else \
			echo "==> $(BUF) breaking --against .git#ref=$$ref"; \
			$(BUF) breaking --against ".git#ref=$$ref"; \
		fi; \
	fi

## fmt — rewrite Go sources in canonical gofmt form
fmt:
	@echo "==> gofmt -w ."
	@gofmt -w .

## up / down / logs — local compose stack (MVP-M1-I02), then JetStream streams provisioned idempotently (MVP-M1-I03); `--build` so a code change never starts a stale image (MVP-M4-W12)
## up first bootstraps HOSTCTL_STATE_DIR (`hostctl init`, `add -exist-ok host_01`, `pki`; each idempotent and
## each checked; L1-M1-X04 D1, D6), recreates the stack when any of them changed something (BOOTSTRAP_CHANGED:
## a single-file bind keeps the old inode), and hands compose the absolute state directory pki prints
## (backslashes as /) for the PKI, .creds, include and registry binds. nats starts first and the streams are
## provisioned before the rest starts: a new operator's APP account holds no stream, and the backend exits
## without OBS_LOGS (MVP-M2-B05 D13). provision-streams verifies the server against its CA and authenticates
## with the state directory's creds/provisioner.creds (L1-M1-X04 D2), through the one address nats publishes 4222
## on: the NATS_PUBLISH_ADDR pki validated and printed (it refuses 0.0.0.0 and IPv6 before compose runs), unless
## PROVISION_NATS_ADDR is set (L1-M1-I06 D1, D3). Profiles (L1-M1-I07 D2-D4): when `config --services` lists agent_02
## (COMPOSE_PROFILES=multihost from the process env or .env), up also runs `hostctl add -exist-ok host_02` before
## pki and any compose call, so a first registration recreates the stack; otherwise it removes a leftover
## agent_02 before the final up. The sre profile (L2-M3-I02 D24; COMPOSE_PROFILES=sre adds sre-agent): when
## `config --services` does not list sre-agent, up also removes a leftover sre-agent before the final up (rm -sf keeps
## its sre-agent-state volume), so turning the profile off turns the agent off. down and logs reach every profile
## (COMPOSE_PROFILES='*').
## Log archive (L1-M8-I12): `hostctl init` also validates the LOGSTORE_* settings, mints the store password and
## prints the store's one disk flag, which every compose call below gets as LOGSTORE_DISK_FLAG/_VALUE (D3); a new
## password recreates the stack (BOOTSTRAP_CHANGED). The last step is `make disk-check`, which warns, never refuses.
## Metrics history (L2-M1-I01): `hostctl init` also validates the METRICSTORE_* and METRICS_* keys, mints the metric
## stores' password and delete key, and derives their free-disk floor in bytes, which every compose call below gets as
## METRICSTORE_MIN_FREE_DISK_BYTES (D6).
## Admin password (L2-M4-X08): the hostctl add that creates the registry gives user admin a generated password, writes it to <state>/admin_password (0600, git-ignored) and stores only its bcrypt hash in the registry; its "admin password created" line recreates the stack (BOOTSTRAP_CHANGED).
## Placeholder secrets (L2-M4-I04): `hostctl init` refuses, before anything is written, while PUBLISH_ADDR is not loopback and any of SESSION_SIGNING_KEY or the three CENTRIFUGO_* secrets still holds its dev-only- placeholder, so no container starts.
## Issuer (L2-M5-B11): `hostctl init` also prints the uid:gid that owns the state the issuer writes; the final up runs the
## issuer as that user (ISSUER_USER). init waits for the state's lock: a leftover of a stopped issuer needs `make issuer-unlock`.
## Version (L2-M4-I05): up resolves STACK_VERSION first (a malformed value stops it before hostctl init) and passes it to the final build, so every image it builds carries it.
## Install files: after the final up, `make install-files` puts the agent image that this run built where the backend offers
## it to new hosts, so no host is offered an agent that is newer than the running central stack. When the final up fails,
## the files of the previous run stay.
## Length: the whole recipe is one argument of sh, and Windows cuts an argument at a little over 8 KB. So up reads the two file
## paths into $envf and $compf once and uses those: repeated in full, a long path would push the recipe over that limit.
up:
	@$(RESOLVE_STACK_VERSION); \
	envf="$(STACK_ENV_FILE)"; compf="$(STACK_COMPOSE_FILE)"; \
	echo "==> go run ./scripts/hostctl init -env-file $$envf -streams $(STREAMS_DIR)"; \
	init="$$(go run ./scripts/hostctl init -env-file "$$envf" -streams "$(STREAMS_DIR)")"; rc=$$?; printf '%s\n' "$$init"; \
	if [ $$rc -ne 0 ]; then echo "make up: hostctl init failed" >&2; exit 1; fi; \
	disk="$$(printf '%s\n' "$$init" | sed -n 's/^hostctl init: logstore disk limit -//p' | tr -d '\r')"; \
	if [ -z "$$disk" ]; then echo "make up: hostctl init printed no logstore disk limit" >&2; exit 1; fi; \
	dflag="$${disk%%=*}"; dvalue="$${disk#*=}"; \
	floor="$$(printf '%s\n' "$$init" | sed -n 's/^hostctl init: metricstore floor -storage\.minFreeDiskSpaceBytes=//p' | tr -d '\r')"; \
	if [ -z "$$floor" ]; then echo "make up: hostctl init printed no metricstore floor" >&2; exit 1; fi; \
	issuer="$$(printf '%s\n' "$$init" | sed -n 's/^hostctl init: issuer user //p' | tr -d '\r')"; \
	if [ -z "$$issuer" ]; then echo "make up: hostctl init printed no issuer user" >&2; exit 1; fi; \
	echo "==> go run ./scripts/hostctl add -env-file $$envf -exist-ok host_01"; \
	add="$$(go run ./scripts/hostctl add -env-file "$$envf" -exist-ok host_01)"; rc=$$?; printf '%s\n' "$$add"; \
	if [ $$rc -ne 0 ]; then echo "make up: hostctl add failed" >&2; exit 1; fi; \
	echo "==> docker compose -f $$compf --env-file $$envf config --services"; \
	services="$$($(DOCKER) compose -f "$$compf" --env-file "$$envf" config --services)"; \
	services="$$(printf '%s\n' "$$services" | tr -d '\r')"; \
	multihost=""; add2=""; \
	if printf '%s\n' "$$services" | grep -qx agent_02; then multihost=1; \
		echo "==> go run ./scripts/hostctl add -env-file $$envf -exist-ok -name \"Local Docker host (agent_02)\" -description \"Second agent of the multihost profile, same Docker engine\" host_02"; \
		add2="$$(go run ./scripts/hostctl add -env-file "$$envf" -exist-ok -name "Local Docker host (agent_02)" -description "Second agent of the multihost profile, same Docker engine" host_02)"; rc=$$?; printf '%s\n' "$$add2"; \
		if [ $$rc -ne 0 ]; then echo "make up: hostctl add host_02 failed" >&2; exit 1; fi; \
	fi; \
	echo "==> go run ./scripts/hostctl pki -env-file $$envf"; \
	pki="$$(go run ./scripts/hostctl pki -env-file "$$envf")"; rc=$$?; printf '%s\n' "$$pki"; \
	if [ $$rc -ne 0 ]; then echo "make up: hostctl pki failed" >&2; exit 1; fi; \
	state="$$(printf '%s\n' "$$pki" | sed -n 's/^hostctl pki: state directory //p' | tr '\\' '/')"; \
	if [ -z "$$state" ]; then echo "make up: hostctl pki printed no state directory" >&2; exit 1; fi; \
	natsaddr="$$(printf '%s\n' "$$pki" | sed -n 's/^hostctl pki: nats publish address //p')"; \
	if [ -z "$$natsaddr" ]; then echo "make up: hostctl pki printed no nats publish address" >&2; exit 1; fi; \
	prov="$(PROVISION_NATS_ADDR)"; if [ -z "$$prov" ]; then prov="tls://$$natsaddr:4222"; fi; \
	recreate=""; if printf '%s\n' "$$init" "$$add" "$$add2" "$$pki" | grep -Eq '$(BOOTSTRAP_CHANGED)'; then recreate="--force-recreate"; fi; \
	printf '%s\n' "==> docker compose -f $$compf --env-file $$envf up -d --wait --wait-timeout 120 $$recreate nats"; \
	HOSTCTL_STATE_DIR="$$state" LOGSTORE_DISK_FLAG="$$dflag" LOGSTORE_DISK_VALUE="$$dvalue" METRICSTORE_MIN_FREE_DISK_BYTES="$$floor" $(DOCKER) compose -f "$$compf" --env-file "$$envf" up -d --wait --wait-timeout 120 $$recreate nats; \
	printf '%s\n' "==> go run ./scripts/provision-streams -dir $(STREAMS_DIR) -env-file $$envf -server $$prov -tls-ca $$state/pki/ca.crt -creds $$state/creds/provisioner.creds"; \
	go run ./scripts/provision-streams -dir "$(STREAMS_DIR)" -env-file "$$envf" -server "$$prov" -tls-ca "$$state/pki/ca.crt" -creds "$$state/creds/provisioner.creds"; \
	if [ -z "$$multihost" ]; then \
		printf '%s\n' "==> COMPOSE_PROFILES='*' docker compose -f $$compf --env-file $$envf rm -sf agent_02 (not in the selected profiles)"; \
		HOSTCTL_STATE_DIR="$$state" LOGSTORE_DISK_FLAG="$$dflag" LOGSTORE_DISK_VALUE="$$dvalue" METRICSTORE_MIN_FREE_DISK_BYTES="$$floor" COMPOSE_PROFILES='*' $(DOCKER) compose -f "$$compf" --env-file "$$envf" rm -sf agent_02; \
	fi; \
	if ! printf '%s\n' "$$services" | grep -qx sre-agent; then \
		printf '%s\n' "==> COMPOSE_PROFILES='*' docker compose -f $$compf --env-file $$envf rm -sf sre-agent (not in the selected profiles)"; \
		HOSTCTL_STATE_DIR="$$state" LOGSTORE_DISK_FLAG="$$dflag" LOGSTORE_DISK_VALUE="$$dvalue" METRICSTORE_MIN_FREE_DISK_BYTES="$$floor" COMPOSE_PROFILES='*' $(DOCKER) compose -f "$$compf" --env-file "$$envf" rm -sf sre-agent; \
	fi; \
	printf '%s\n' "==> STACK_VERSION=$$ver ISSUER_USER=$$issuer docker compose -f $$compf --env-file $$envf up -d --build --wait --wait-timeout 120 $$recreate"; \
	STACK_VERSION="$$ver" ISSUER_USER="$$issuer" HOSTCTL_STATE_DIR="$$state" LOGSTORE_DISK_FLAG="$$dflag" LOGSTORE_DISK_VALUE="$$dvalue" METRICSTORE_MIN_FREE_DISK_BYTES="$$floor" $(DOCKER) compose -f "$$compf" --env-file "$$envf" up -d --build --wait --wait-timeout 120 $$recreate; \
	if ! HOSTCTL_STATE_DIR="$$state" "$(MAKE)" --no-print-directory install-files STACK_ENV_FILE="$$envf"; then \
		echo "make up: the stack is up, but the install files are not up to date; correct the error above and run make install-files" >&2; exit 1; \
	fi; \
	"$(MAKE)" --no-print-directory disk-check STACK_COMPOSE_FILE="$$compf" STACK_ENV_FILE="$$envf"

## issuer-unlock — clear the lock a stopped issuer left on the identity state (L2-M5-B11 D13): a one-off container of the
## issuer's own image takes the lock and frees it, because only the side that left it can tell it is a leftover. It works
## with the stack up or down, builds nothing, and never takes a lock that a running hostctl or issuer holds. The state
## directory and the user come from `hostctl check`, which takes no lock; its exit code speaks of the hosts, so it is ignored.
issuer-unlock:
	@echo "==> go run ./scripts/hostctl check -env-file $(STACK_ENV_FILE)"; \
	check="$$(go run ./scripts/hostctl check -env-file "$(STACK_ENV_FILE)")" || true; \
	state="$$(printf '%s\n' "$$check" | sed -n 's/^hostctl check: state directory //p' | tr -d '\r' | tr '\\' '/')"; \
	if [ -z "$$state" ]; then echo "make issuer-unlock: hostctl check printed no state directory" >&2; exit 1; fi; \
	issuer="$$(printf '%s\n' "$$check" | sed -n 's/^hostctl check: issuer user //p' | tr -d '\r')"; \
	if [ -z "$$issuer" ]; then echo "make issuer-unlock: hostctl check printed no issuer user" >&2; exit 1; fi; \
	printf '%s\n' "==> ISSUER_USER=$$issuer docker compose -f $(STACK_COMPOSE_FILE) --env-file $(STACK_ENV_FILE) run --rm --no-deps issuer unlock"; \
	HOSTCTL_STATE_DIR="$$state" ISSUER_USER="$$issuer" $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)" run --rm --no-deps issuer unlock

down:
	@echo "==> COMPOSE_PROFILES='*' docker compose -f $(STACK_COMPOSE_FILE) --env-file $(STACK_ENV_FILE) down (every profile)"
	@COMPOSE_PROFILES='*' $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)" down

logs:
	@echo "==> COMPOSE_PROFILES='*' docker compose -f $(STACK_COMPOSE_FILE) --env-file $(STACK_ENV_FILE) logs -f --tail=200 (every profile)"
	@COMPOSE_PROFILES='*' $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)" logs -f --tail=200

## disk-check — warn, never refuse, when the filesystem holding Docker's data cannot fit the running store's disk limit (L1-M8-I12 D10); `make up` runs it last; always exits 0
## It warns when free + store < limit + 20% of the filesystem; an N% limit is N% of the filesystem less what everything
## else on it uses, so it warns for N > 80. The limit is the running logstore's -retention.maxDisk* argument; a
## throwaway container of nats's image mounts only the stores' volumes, read-only (never --volumes-from: that would carry
## the password), for df and du; on Docker Desktop that is the VM's disk. A failed probe prints `skipped (<reason>)`.
## A second line, metrics (L2-M1-I01 D12), warns when free - the archive's remaining growth - the rollup tier's remaining
## budget < the metric stores' floor, so metrics would stop before the archive and the rollup tier reach their limits.
## DISK_CHECK_INPUT replaces the probe. Numbers only: it prints no setting, path or secret.
disk-check:
	@export MSYS_NO_PATHCONV=1; input="$(DISK_CHECK_INPUT)"; why=""; whym=""; \
	if [ -z "$$input" ]; then \
		svcid() { $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)" ps -q "$$1" 2>/dev/null | tr -d '\r' | head -n 1; }; \
		id="$$(svcid logstore)" || id=""; \
		if [ -z "$$id" ]; then why="logstore is not running"; fi; \
		if [ -z "$$why" ]; then \
			lim="$$($(DOCKER) inspect -f '{{range .Args}}{{println .}}{{end}}' "$$id" 2>/dev/null | tr -d '\r' | sed -n 's/^-\(retention\.maxDisk[A-Za-z]*=[0-9]*\)$$/\1/p' | head -n 1)" || lim=""; \
			vol="$$($(DOCKER) inspect -f '{{range .Mounts}}{{if eq .Destination "/vlogs"}}{{.Name}}{{end}}{{end}}' "$$id" 2>/dev/null | tr -d '\r')" || vol=""; \
			nid="$$(svcid nats)" || nid=""; img=""; \
			if [ -n "$$nid" ]; then img="$$($(DOCKER) inspect -f '{{.Config.Image}}' "$$nid" 2>/dev/null | tr -d '\r')" || img=""; fi; \
			if [ -z "$$lim" ]; then why="the store has no numeric disk limit argument"; \
			elif [ -z "$$vol" ]; then why="the store has no volume at /vlogs"; \
			elif [ -z "$$img" ]; then why="nats is not running"; fi; \
		fi; \
		rid="$$(svcid metricstore)" || rid=""; uid="$$(svcid metricstore_rollup)" || uid=""; \
		if [ -z "$$rid" ] || [ -z "$$uid" ]; then whym="a metric store is not running"; \
		else \
			floor="$$($(DOCKER) inspect -f '{{range .Args}}{{println .}}{{end}}' "$$rid" 2>/dev/null | tr -d '\r' | sed -n 's/^-storage\.minFreeDiskSpaceBytes=\([0-9][0-9]*\)$$/\1/p' | head -n 1)" || floor=""; \
			blabel="$$($(DOCKER) inspect -f '{{index .Config.Labels "metrics_rollup_max_disk"}}' "$$uid" 2>/dev/null | tr -d '\r')" || blabel=""; \
			budget="$$(printf '%s\n' "$$blabel" | awk '{ v = toupper($$0) } v == "0" { print 0; exit } v ~ /^[0-9]+(B|KB|MB|GB)$$/ { n = v; sub(/[A-Z]+$$/, "", n); u = substr(v, length(n) + 1); \
				printf "%.0f\n", n * ((u == "B") ? 1 : (u == "KB") ? 1024 : (u == "MB") ? 1048576 : 1073741824); exit }')" || budget=""; \
			rvol="$$($(DOCKER) inspect -f '{{range .Mounts}}{{if eq .Destination "/vmdata"}}{{.Name}}{{end}}{{end}}' "$$rid" 2>/dev/null | tr -d '\r')" || rvol=""; \
			uvol="$$($(DOCKER) inspect -f '{{range .Mounts}}{{if eq .Destination "/vmdata"}}{{.Name}}{{end}}{{end}}' "$$uid" 2>/dev/null | tr -d '\r')" || uvol=""; \
			if [ -z "$$floor" ]; then whym="the raw tier has no numeric floor argument"; \
			elif [ -z "$$budget" ]; then whym="the rollup tier has no readable budget label"; \
			elif [ -z "$$rvol" ] || [ -z "$$uvol" ]; then whym="a metric store has no volume at /vmdata"; fi; \
		fi; \
		if [ -z "$$why" ]; then \
			set -- -v "$$vol:/vlogs:ro"; cmd='df -Pk /vlogs | tail -n 1; du -sk /vlogs'; \
			if [ -z "$$whym" ]; then set -- "$$@" -v "$$rvol:/vmraw:ro" -v "$$uvol:/vmroll:ro"; cmd="$$cmd; du -sk /vmraw; du -sk /vmroll"; fi; \
			probe="$$($(DOCKER) run --rm --pull never --network none "$$@" "$$img" sh -c "$$cmd" 2>/dev/null | tr -d '\r')" || probe=""; \
			input="$$lim $$(printf '%s\n' "$$probe" | awk 'NR==1{f=$$2; a=$$4} NR==2{s=$$1} END{print f, a, s}')"; \
			if [ -z "$$whym" ]; then input="$$input $$floor $$budget $$(printf '%s\n' "$$probe" | awk 'NR==3{r=$$1} NR==4{u=$$1} END{print r, u}')"; fi; \
		fi; \
	fi; \
	res="skip noarchive"; \
	if [ -z "$$why" ]; then \
		res="$$(printf '%s\n' "$$input" | awk 'NF >= 4 && $$1 ~ /^retention\.maxDisk(SpaceUsageBytes|UsagePercent)=[0-9]+$$/ && $$2 ~ /^[0-9]+$$/ && $$3 ~ /^[0-9]+$$/ && $$4 ~ /^[0-9]+$$/ && $$2 > 0 { \
			split($$1, kv, "="); fs = $$2; free = $$3; st = $$4; \
			if (kv[1] == "retention.maxDiskUsagePercent") lim = kv[2] * fs / 100 - (fs - free - st); else lim = kv[2] / 1024; \
			printf "%s %.0f %.0f %.0f %.0f ", (free + st < lim + fs / 5) ? "warning" : "ok", int(lim / 1024), int(free / 1024), int(st / 1024), int(fs / 1024); \
			if (NF == 4) { print "none"; next } \
			if (NF != 8 || $$5 !~ /^[0-9]+$$/ || $$6 !~ /^[0-9]+$$/ || $$7 !~ /^[0-9]+$$/ || $$8 !~ /^[0-9]+$$/) { print "skip"; next } \
			lg = lim - st; if (lg < 0) lg = 0; rg = 0; if ($$6 > 0) { rg = $$6 / 1024 - $$8; if (rg < 0) rg = 0 } \
			printf "%s %.0f %.0f %.0f %.0f %.0f %.0f %s\n", (free - lg - rg < $$5 / 1024) ? "warning" : "ok", int(free / 1024), int(lg / 1024), int(rg / 1024), \
				int($$5 / 1048576), int($$7 / 1024), int($$8 / 1024), ($$6 > 0) ? "b" : "z"; next } \
			{ print "skip noarchive" }')" || res="skip noarchive"; \
	fi; \
	set -- $$res; \
	case "$$1" in \
		ok) echo "make disk-check: ok: limit $$2 MiB; free $$3 MiB + store $$4 MiB >= limit + 20% of $$5 MiB";; \
		warning) echo "make disk-check: warning: the filesystem holding Docker's data cannot fit the store's limit: free $$3 MiB + store $$4 MiB < limit $$2 MiB + 20% of $$5 MiB; lower LOGSTORE_MAX_DISK or free space (operator runbook section 9)" >&2;; \
		*) echo "make disk-check: skipped ($${why:-the probe printed no usable numbers})";; \
	esac; \
	if [ "$$1" = ok ] || [ "$$1" = warning ]; then shift 5; else shift 1; fi; \
	z=""; if [ "$${8:-}" = z ]; then z="; METRICS_ROLLUP_MAX_DISK=0, so the rollup tier's growth is not projected"; fi; \
	case "$${1:-skip}" in \
		ok) echo "make disk-check: metrics ok: free $$2 MiB - archive growth $$3 MiB - rollup growth $$4 MiB >= floor $$5 MiB; now raw $$6 MiB, rollup $$7 MiB$$z";; \
		warning) echo "make disk-check: metrics warning: free $$2 MiB - archive growth $$3 MiB - rollup growth $$4 MiB < floor $$5 MiB, so metrics stop at the floor before the archive and the rollup tier reach their limits; lower METRICS_ROLLUP_MAX_DISK or LOGSTORE_MAX_DISK, or free space (operator runbook section 10)$$z" >&2;; \
		none) echo "make disk-check: metrics skipped ($${whym:-no metric store numbers})";; \
		noarchive) echo "make disk-check: metrics skipped (the log archive's numbers are missing)";; \
		*) echo "make disk-check: metrics skipped ($${whym:-the probe printed no usable metric store numbers})";; \
	esac

## install-files — write <state>/install/, the one set of files that new hosts download from central (the agent image, the
## agent unit and their checksums), from the agent image that `make up` built. `make up` runs it; it builds nothing itself.
## hostctl publish says whether the image has changed, and only then is it saved and the set replaced; a failure on the way
## leaves the previous set in use. An image that is not linux/amd64 is a notice, not a failure: no install files are written.
install-files:
	@info="$$($(DOCKER) image inspect -f '{{.Id}} {{.Os}}/{{.Architecture}} {{index .Config.Labels "org.opencontainers.image.version"}}' docker-observability-agent | tr -d '\r')"; \
	set -- $$info; id="$${1-}"; platform="$${2-}"; label="$${3-}"; \
	if [ -z "$$id" ]; then echo "make install-files: there is no agent image; make up builds it" >&2; exit 1; fi; \
	publish() { \
		echo "==> hostctl publish -env-file $(STACK_ENV_FILE) -image-id $$id -platform $$platform -version $$label $$*"; rc=0; \
		out="$$($(HOSTCTL) publish -env-file "$(STACK_ENV_FILE)" -image-id "$$id" -platform "$$platform" -version "$$label" "$$@")" || rc=$$?; \
		printf '%s\n' "$$out"; \
		if [ $$rc -ne 0 ]; then echo "make install-files: hostctl publish failed" >&2; exit 1; fi; \
	}; \
	publish; \
	file="$$(printf '%s\n' "$$out" | sed -n 's/^hostctl publish: save the image to //p' | tr -d '\r' | tr '\\' '/')"; \
	if [ -n "$$file" ]; then \
		printf '%s\n' "==> docker save -o $$file docker-observability-agent"; \
		$(DOCKER) save -o "$$file" docker-observability-agent || { echo "make install-files: docker save failed; the previous install files stay in use" >&2; exit 1; }; \
		publish -saved; \
	fi

## pki — dev CA (created once, never reissued) and the NATS server certificate in HOSTCTL_STATE_DIR (default .hostctl); reissues the server certificate when NATS_TLS_SERVER_NAMES changes (L1-M1-I04)
pki:
	@echo "==> go run ./scripts/hostctl pki -env-file $(STACK_ENV_FILE)"
	@go run ./scripts/hostctl pki -env-file "$(STACK_ENV_FILE)"

## agent-bundle — HOST=<host_id> [BUNDLE_ARGS="-server tls://h:4222 -docker-gid N"]: hostctl bundle writes <state>/bundles/<id>/, then the agent image is rebuilt and saved into it as agent-image.tar (L1-M3-I10)
## A hostctl refusal stops it before any build. The image is rebuilt, as `make up --build` does, so a bundle never
## ships a stale agent (spec D16); it holds the dev engine's platform only, which the last line prints (D19).
## Version (L2-M4-I05): agent-bundle resolves STACK_VERSION before hostctl bundle (a malformed value stops it there) and
## passes it to `build agent`, so the saved image carries the string `make up` stamps.
agent-bundle:
	@if [ -z "$(HOST)" ]; then echo "make agent-bundle: set HOST=<host_id>, a host hostctl add registered (e.g. make agent-bundle HOST=host_03)" >&2; exit 2; fi
	@$(RESOLVE_STACK_VERSION); \
	echo "==> go run ./scripts/hostctl bundle -env-file $(STACK_ENV_FILE) $(BUNDLE_ARGS) $(HOST)"; \
	out="$$(go run ./scripts/hostctl bundle -env-file "$(STACK_ENV_FILE)" $(BUNDLE_ARGS) "$(HOST)")"; rc=$$?; printf '%s\n' "$$out"; \
	if [ $$rc -ne 0 ]; then echo "make agent-bundle: hostctl bundle failed" >&2; exit 1; fi; \
	dir="$$(printf '%s\n' "$$out" | sed -n 's/^hostctl bundle: bundle directory //p' | tr '\\' '/')"; \
	if [ -z "$$dir" ]; then echo "make agent-bundle: hostctl bundle printed no bundle directory" >&2; exit 1; fi; \
	echo "==> STACK_VERSION=$$ver docker compose -f $(STACK_COMPOSE_FILE) --env-file $(STACK_ENV_FILE) build agent"; \
	STACK_VERSION="$$ver" $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)" build agent; \
	printf '%s\n' "==> docker save -o $$dir/agent-image.tar docker-observability-agent"; \
	$(DOCKER) save -o "$$dir/agent-image.tar" docker-observability-agent; \
	platform="$$($(DOCKER) image inspect -f '{{.Os}}/{{.Architecture}}' docker-observability-agent | tr -d '\r')"; \
	printf '%s\n' "make agent-bundle: $$dir holds host $(HOST)'s bundle; agent-image.tar is $$platform only (multi-architecture images are L3); copy the directory to the host (README.md)"

## agent-upgrade-pack — write <state>/upgrade/<version>/, the upgrade pack every remote host shares: hostctl pack writes the
## agent unit and README-upgrade.md, then the agent image is built once with `make version`'s string, refused unless it carries
## that string as its org.opencontainers.image.version label, and saved there as agent-image.tar (L2-M4-I06 D2-D4, D16).
## No HOST, no docker group id, no agent.env or .creds: a host keeps its settings. make agent-bundle stays for first installs
## and rotations. A version ending -dirty is a notice; dev is refused (D6, D7).
agent-upgrade-pack:
	@$(RESOLVE_STACK_VERSION); \
	echo "==> go run ./scripts/hostctl pack -env-file $(STACK_ENV_FILE) -version $$ver"; \
	out="$$(go run ./scripts/hostctl pack -env-file "$(STACK_ENV_FILE)" -version "$$ver")"; rc=$$?; printf '%s\n' "$$out"; \
	if [ $$rc -ne 0 ]; then echo "make agent-upgrade-pack: hostctl pack failed" >&2; exit 1; fi; \
	dir="$$(printf '%s\n' "$$out" | sed -n 's/^hostctl pack: pack directory //p' | tr '\\' '/')"; \
	if [ -z "$$dir" ]; then echo "make agent-upgrade-pack: hostctl pack printed no pack directory" >&2; exit 1; fi; \
	echo "==> STACK_VERSION=$$ver docker compose -f $(STACK_COMPOSE_FILE) --env-file $(STACK_ENV_FILE) build agent"; \
	STACK_VERSION="$$ver" $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)" build agent; \
	info="$$($(DOCKER) image inspect -f '{{.Os}}/{{.Architecture}} {{index .Config.Labels "org.opencontainers.image.version"}}' docker-observability-agent | tr -d '\r')"; \
	platform="$${info%% *}"; label="$${info#* }"; \
	if [ "$$label" != "$$ver" ]; then echo "make agent-upgrade-pack: the built agent image is labelled \"$$label\", not $$ver; nothing saved" >&2; exit 1; fi; \
	printf '%s\n' "==> docker save -o $$dir/agent-image.tar docker-observability-agent"; \
	$(DOCKER) save -o "$$dir/agent-image.tar" docker-observability-agent; \
	printf '%s\n' "make agent-upgrade-pack: $$dir is pack $$ver for every host; agent-image.tar is $$platform only; copy it into each host's bundle directory (README-upgrade.md, operator runbook 9.2)"

## version — print the version `make up`, `make agent-bundle` and `make agent-upgrade-pack` stamp into every image they
## build: STACK_VERSION if set, else git describe --tags --match 'v*' --dirty --always, else dev (L2-M4-I05 D1, D17); exits 2 on a malformed value
version:
	@$(RESOLVE_STACK_VERSION); printf '%s\n' "$$ver"

## drills — make up (rebuild from HEAD, provision streams), then the scripted failure-injection suite (MVP-M5-X08; docs/mvp/drill-suite.md); ~35 min, disruptive; drills.mjs exits 0 all PASS · 1 any non-PASS · 2 rig blocked, which make reports as `Error <n>` (make itself exits 2 on any non-zero)
drills: up
	@echo "==> $(NODE) scripts/drills/drills.mjs $(DRILLS_ARGS)"
	@$(NODE) scripts/drills/drills.mjs $(DRILLS_ARGS)

## host-drill — a remote host's whole life in containers: enroll, logs, upgrade, rotate, remove (needs Docker; starts a privileged container; touches neither the stack nor its state)
host-drill:
	@"$(SHELL)" scripts/drills/host-lifecycle.sh

## proto / proto-check — protobuf codegen and the proto-generated-fresh gate (scripts/gen-proto.sh); both need uv with
## apps/sre-agent/.venv and node with apps/web/node_modules (`make python-deps`, `make web-deps`); never installs (L2-M3-P02)
proto:
	@BUF="$(BUF)" "$(SHELL)" scripts/gen-proto.sh

proto-check:
	@BUF="$(BUF)" "$(SHELL)" scripts/gen-proto.sh --check "$(PROTO_GEN_ROOT)"

## web-deps — install the apps/web Node dependency tree (MVP-M2-W01 D3). This is the only
## target that installs Node packages on the host (the `web` image installs its own inside
## `docker build`): `make gates` never installs, it only checks that apps/web/node_modules
## exists, so the aggregate stays hermetic.
web-deps:
	@if ! command -v $(PNPM) >/dev/null 2>&1; then \
		echo "make web-deps: $(PNPM) not found on PATH - install Node >= 20.9.0 and pnpm >= 12 (set PNPM=<interpreter> to override)"; \
		exit 1; \
	fi; \
	echo "==> $(PNPM) --dir apps/web install --frozen-lockfile"; \
	"$(PNPM)" --dir apps/web install --frozen-lockfile

## python-deps — install apps/sre-agent's locked Python environment, dev tools included, into apps/sre-agent/.venv
## (L2-M3-I02 D16). This is the only target that installs Python packages on the host and the only Python target
## that reaches the network (the sre-agent image installs its own inside `docker build`); it installs Python 3.12 too
## if uv finds none. `make gates` never installs.
python-deps:
	@if ! command -v $(UV) >/dev/null 2>&1; then \
		echo "make python-deps: $(UV) not found on PATH - install uv 0.10.8 (set UV=<path> to override)"; \
		exit 1; \
	fi; \
	echo "==> $(UV) --directory apps/sre-agent sync --locked"; \
	"$(UV)" --directory apps/sre-agent sync --locked

## python-env-check — the Python gates' shared precondition (L2-M3-I02 D16): uv on PATH, apps/sre-agent/.venv present
## (`uv sync --check` passes on a missing .venv), and the lock and the environment fresh (`sync --check` fails on a
## stale lock or environment; `run --no-sync` alone would not notice). It never installs and never reaches the network.
python-env-check:
	@if ! command -v $(UV) >/dev/null 2>&1; then \
		echo "make python-env-check: $(UV) not found on PATH - the Python gates cannot run (install uv 0.10.8, or set UV=<path>)"; \
		exit 1; \
	fi; \
	if [ ! -d apps/sre-agent/.venv ]; then \
		echo "make python-env-check: apps/sre-agent/.venv is missing - run 'make python-deps' first"; \
		exit 1; \
	fi; \
	echo "==> $(UV) --directory apps/sre-agent sync --locked --offline --check"; \
	if ! "$(UV)" --directory apps/sre-agent sync --locked --offline --check; then \
		echo "make python-env-check: apps/sre-agent/uv.lock or .venv is stale - run 'uv lock' there if pyproject.toml changed, then 'make python-deps'"; \
		exit 1; \
	fi

## python-lint — standing gate python-lint (L2-M3-I02 D21; L2_DESIGN.md §7 item 16): ruff check and ruff format --check
## over apps/sre-agent, offline and never syncing (D16)
python-lint: python-env-check
	@echo "==> $(UV) --directory apps/sre-agent run --frozen --no-sync --offline ruff check"
	@"$(UV)" --directory apps/sre-agent run --frozen --no-sync --offline ruff check
	@echo "==> $(UV) --directory apps/sre-agent run --frozen --no-sync --offline ruff format --check"
	@"$(UV)" --directory apps/sre-agent run --frozen --no-sync --offline ruff format --check

## python-typecheck — standing gate python-typecheck (L2-M3-I02 D21): mypy --strict over apps/sre-agent's src and tests;
## tools: the sre/v1 Python generator (L2-M3-P02)
python-typecheck: python-env-check
	@echo "==> $(UV) --directory apps/sre-agent run --frozen --no-sync --offline mypy --strict src tests tools"
	@"$(UV)" --directory apps/sre-agent run --frozen --no-sync --offline mypy --strict src tests tools

## python-test — standing gate python-test (L2-M3-I02 D21; L2_DESIGN.md §8.1): pytest over apps/sre-agent/tests
python-test: python-env-check
	@echo "==> $(UV) --directory apps/sre-agent run --frozen --no-sync --offline pytest"
	@"$(UV)" --directory apps/sre-agent run --frozen --no-sync --offline pytest

## sre-config-valid — standing gate sre-config-valid (L2-M3-S01 D16; L2_DESIGN.md §7 item 16, §9): every committed
## SRE agent YAML under apps/sre-agent/config loads, passes the startup checks and compiles; offline, never syncing
sre-config-valid: python-env-check
	@echo "==> $(UV) --directory apps/sre-agent run --frozen --no-sync --offline sre-agent config validate --config-dir config"
	@"$(UV)" --directory apps/sre-agent run --frozen --no-sync --offline sre-agent config validate --config-dir config

## gates — every standing gate in one fail-fast command (MVP-M1-X03): no-committed-credentials first (L1-M1-X02 D10: the cheapest guard for the costliest failure; it needs git), no-subject-literals, agent-grants-host-scoped (L1-M1-P02: right after it), nats-tls-required (L1-M1-X03: right after that), the three other MVP scanners, compose-config (the central stack, then the remote agent unit deploy/agent against its example env, L1-M3-I10 D5), no-proto-service + agent-no-listener, proto-generated-fresh (the Go, sre/v1 Python and TypeScript roots, L2-M3-P02), then lint with golangci-lint and buf required, then the four Python gates (L2-M3-I02 D8: uv required, offline, never installing; sre-config-valid after python-test, L2-M3-S01), then the three frontend gates (MVP-M2-W01 D2: hard and last)
gates:
	@echo "==> go run ./scripts/check-committed-credentials $(COMMITTED_CREDENTIALS_ROOT)"
	@go run ./scripts/check-committed-credentials "$(COMMITTED_CREDENTIALS_ROOT)"
	@echo "==> go run ./scripts/check-subject-literals $(SUBJECT_LITERALS_ROOT)"
	@go run ./scripts/check-subject-literals "$(SUBJECT_LITERALS_ROOT)"
	@echo "==> go run ./scripts/check-agent-grants $(AGENT_GRANTS_ROOT)"
	@go run ./scripts/check-agent-grants "$(AGENT_GRANTS_ROOT)"
	@echo "==> go run ./scripts/check-nats-tls $(NATS_TLS_ROOT)"
	@go run ./scripts/check-nats-tls "$(NATS_TLS_ROOT)"
	@echo "==> go run ./scripts/check-log-hygiene $(LOG_HYGIENE_ROOT)"
	@go run ./scripts/check-log-hygiene "$(LOG_HYGIENE_ROOT)"
	@echo "==> go run ./scripts/check-docker-sdk-only $(DOCKER_SDK_ONLY_ROOT)"
	@go run ./scripts/check-docker-sdk-only "$(DOCKER_SDK_ONLY_ROOT)"
	@echo "==> go run ./scripts/check-env-documented $(ENV_DOCUMENTED_ROOT)"
	@go run ./scripts/check-env-documented "$(ENV_DOCUMENTED_ROOT)"
	@echo "==> docker compose -f $(STACK_COMPOSE_FILE) --env-file $(STACK_GATE_ENV_FILE) config --quiet (all profiles)"
	@COMPOSE_PROFILES='*' $(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_GATE_ENV_FILE)" config --quiet
	@echo "==> docker compose -f deploy/agent/docker-compose.yml --env-file deploy/agent/agent.env.example config --quiet --no-env-resolution"
	@$(DOCKER) compose -f deploy/agent/docker-compose.yml --env-file deploy/agent/agent.env.example config --quiet --no-env-resolution
	@echo "==> go test -count=1 -v -run '^(TestNoServiceBlockUnderProto|TestAgentOpensNoListener)$$' ./internal/skeleton"
	@go test -count=1 -v -run '^(TestNoServiceBlockUnderProto|TestAgentOpensNoListener)$$' ./internal/skeleton
	@echo "==> make proto-check"
	@"$(MAKE)" --no-print-directory proto-check
	@echo "==> make lint LINT_REQUIRE_GOLANGCI=1 LINT_REQUIRE_BUF=1"
	@"$(MAKE)" --no-print-directory lint LINT_REQUIRE_GOLANGCI=1 LINT_REQUIRE_BUF=1 GO_LIST='go list ./...'
	@echo "==> make python-lint python-typecheck python-test sre-config-valid"
	@"$(MAKE)" --no-print-directory python-lint python-typecheck python-test sre-config-valid
	@if ! command -v $(PNPM) >/dev/null 2>&1; then \
		echo "make gates: $(PNPM) not found on PATH - the frontend gates cannot run (install Node >= 20.9.0 and pnpm, or set PNPM=<interpreter>)"; \
		exit 1; \
	fi; \
	if [ ! -d apps/web/node_modules ]; then \
		echo "make gates: apps/web/node_modules is missing - run 'make web-deps' first"; \
		exit 1; \
	fi; \
	echo "==> $(PNPM) --dir apps/web run typecheck"; \
	"$(PNPM)" --dir apps/web run typecheck; \
	echo "==> $(PNPM) --dir apps/web run lint"; \
	"$(PNPM)" --dir apps/web run lint; \
	echo "==> $(PNPM) --dir apps/web run test"; \
	"$(PNPM)" --dir apps/web run test
	@echo "make gates: all standing gates passed"

# The private tree's own gates (gates-private: the planning-corpus checks, then every gate above) live in a
# file the public export never carries; -include skips it silently where it is absent (L2-M4-X07 D2).
-include release/gates-private.mk
