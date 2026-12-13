// Drill rig primitives (MVP-M3-X05 §5, D12; consolidated by MVP-M5-X08). Shared plumbing for
// the failure-injection suite: process wrappers with timeouts, container stderr tailing stamped
// on the host clock, a Prometheus text scrape, the agent heartbeat reader, `docker stats` RSS
// sampling, `docker network` partition helpers and SIGINT-safe cleanup registration.
//
// Node ESM, stdlib only. Run by `make drills`; never by `go test` (X08 D2 — the
// `docker-sdk-only` gate's Rule C walks .go files, and every drill's core action is a Docker CLI
// call from the host: `docker compose kill/stop/start/pause`, `docker restart`, `docker network`).
//
// It measures and writes down; it never instruments or tunes (D16).
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';

export const HERE = path.dirname(fileURLToPath(import.meta.url));
export const REPO = path.resolve(HERE, '..', '..');
export const COMPOSE_FILE = path.join(REPO, 'deploy', 'docker-compose', 'docker-compose.yml');
export const ENV_FILE = path.join(REPO, '.env');

export const BACKEND_ORIGIN = 'http://127.0.0.1:8080';
export const CENTRIFUGO_WS = 'ws://127.0.0.1:8000/connection/websocket';
export const DEV_USER = 'admin';
const DEV_PASSWORD = 'dev-only-admin-password'; // the committed seed's public dev password, for an install created before L2-M4-X08 (D6)
export const HOST_ID = 'host_01';

/** RigBlocked aborts the whole run with exit 2 and writes no numbers (§6.3, §6.5). */
export class RigBlocked extends Error {}

// ---------- clocks and formatting ----------
/** The host wall clock, sub-millisecond. Every bound in this task is host-clock to host-clock (R7). */
export const nowMs = () => performance.timeOrigin + performance.now();
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const log = (...a) => console.log(`[${new Date().toISOString().slice(11, 19)}]`, ...a);
export const r2 = (x) => (x == null || Number.isNaN(x) ? null : Math.round(x * 100) / 100);

// ---------- process execution ----------
export function exec(cmd, args, { timeoutMs = 180_000, env, cwd = REPO } = {}) {
  return new Promise((resolve) => {
    const p = spawn(cmd, args, { windowsHide: true, env: env ?? process.env, cwd });
    let out = '';
    let err = '';
    p.stdout.on('data', (d) => (out += d));
    p.stderr.on('data', (d) => (err += d));
    const timer = setTimeout(() => p.kill('SIGKILL'), timeoutMs);
    p.on('error', (e) => {
      clearTimeout(timer);
      resolve({ code: -1, out, err: `${err}${e}` });
    });
    p.on('close', (code) => {
      clearTimeout(timer);
      resolve({ code, out, err });
    });
    p.stdin.end();
  });
}

export const docker = (args, o) => exec('docker', args, o);
/**
 * compose runs `docker compose` against the stack. `o.env` replaces the child's environment:
 * Compose interpolation takes the shell over `--env-file`, so leg 12 passes LOG_LEVEL=debug this
 * way and `.env` is never edited (X08 D7).
 */
export const compose = (args, o) => docker(['compose', '-f', COMPOSE_FILE, '--env-file', ENV_FILE, ...args], o);

// ---------- docker network (X08 leg 14 and preflight check 9) ----------
/** networksOf returns `{ <network>: { aliases: [...] } }` for a container, read live — never a hard-coded name. */
export async function networksOf(idOrName) {
  const res = await docker(['inspect', idOrName, '--format', '{{json .NetworkSettings.Networks}}']);
  if (res.code !== 0) return null;
  const raw = JSON.parse(res.out.trim() || '{}') ?? {};
  const out = {};
  for (const [name, n] of Object.entries(raw)) out[name] = { aliases: Array.isArray(n?.Aliases) ? n.Aliases : [] };
  return out;
}

export const networkDisconnect = (net, idOrName) => docker(['network', 'disconnect', net, idOrName], { timeoutMs: 60_000 });

export const networkConnect = (net, idOrName, aliases = []) =>
  docker(['network', 'connect', ...aliases.flatMap((a) => ['--alias', a]), net, idOrName], { timeoutMs: 60_000 });

// ---------- rig facts (§6.1 §1) ----------
export async function rigFacts() {
  // Read-only git: the commit the running binaries were built from. Nothing here changes git state.
  const sha = await exec('git', ['rev-parse', 'HEAD']);
  const dv = await docker(['version', '--format', '{{.Server.Version}}']);
  const cv = await docker(['compose', 'version', '--short']);
  return {
    git_sha: sha.code === 0 ? sha.out.trim() : 'unknown',
    rig: {
      docker: dv.out.trim(),
      compose: cv.out.trim(),
      node: process.version,
      os: `${os.type()} ${os.release()} ${os.arch()}`,
    },
  };
}

/** composePs returns one row per compose service, tolerating both compose JSON shapes. */
export async function composePs() {
  const ps = await compose(['ps', '-a', '--format', 'json']);
  const raw = ps.out.trim();
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [parsed];
  } catch {
    return raw.split('\n').filter(Boolean).map((l) => JSON.parse(l));
  }
}

/** containerEnv reads a running container's environment as a plain object. */
export async function containerEnv(idOrName) {
  const res = await docker(['inspect', idOrName, '--format', '{{json .Config.Env}}']);
  if (res.code !== 0) throw new RigBlocked(`docker inspect ${idOrName} failed: ${res.err.trim()}`);
  const pairs = JSON.parse(res.out.trim() || '[]');
  const env = {};
  for (const pair of pairs) {
    const i = pair.indexOf('=');
    if (i > 0) env[pair.slice(0, i)] = pair.slice(i + 1);
  }
  return env;
}

export async function imageId(idOrName) {
  const res = await docker(['inspect', idOrName, '--format', '{{.Image}}']);
  return res.code === 0 ? res.out.trim() : null;
}

// ---------- stderr tailing, stamped on the host clock ----------
/**
 * Tail follows a container's stderr/stdout from now on, stamping each line with the host clock at
 * arrival (R7: the daemon clock enters no bound in this task). `docker logs -f --since` is used
 * rather than `--tail 0` so a line written in the same millisecond as the injection is not lost.
 */
export class Tail {
  constructor(containerIdOrName) {
    this.name = containerIdOrName;
    this.lines = []; // { atMs, text }
    this.child = null;
    this.closed = false;
    this.pending = '';
  }

  start() {
    const since = Math.floor(Date.now() / 1000);
    this.child = spawn('docker', ['logs', '-f', '--since', String(since), this.name], {
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const onData = (chunk) => {
      this.pending += chunk;
      let i;
      while ((i = this.pending.indexOf('\n')) >= 0) {
        const text = this.pending.slice(0, i).replace(/\r$/, '');
        this.pending = this.pending.slice(i + 1);
        if (text.trim()) this.lines.push({ atMs: nowMs(), text });
      }
    };
    this.child.stdout.setEncoding('utf8');
    this.child.stderr.setEncoding('utf8');
    this.child.stdout.on('data', onData);
    this.child.stderr.on('data', onData);
    this.child.on('error', () => {});
    // `docker logs -f` ends when its container stops; drills.mjs refresh() restarts a closed tail.
    this.child.on('close', () => (this.closed = true));
    return this;
  }

  stop() {
    if (this.child) {
      this.child.kill();
      this.child = null;
    }
    this.closed = true;
  }

  /** since(ms) returns the stamped lines that arrived at or after a host-clock instant. */
  since(ms) {
    return this.lines.filter((l) => l.atMs >= ms);
  }

  /** waitFor polls for the first stamped line at/after `fromMs` matching `predicate`. */
  async waitFor(predicate, { fromMs = 0, timeoutMs = 120_000 } = {}) {
    const deadline = nowMs() + timeoutMs;
    for (;;) {
      const hit = this.lines.find((l) => l.atMs >= fromMs && predicate(l.text));
      if (hit) return hit;
      if (nowMs() >= deadline) return null;
      await sleep(250);
    }
  }
}

// ---------- backend /metrics (§6.5 check 8, drill 4) ----------
/**
 * scrapeMetrics parses the backend's unauthenticated Prometheus text endpoint
 * (apps/backend/internal/api/routes.go:160) into { name: number }, summing labelled series.
 */
export async function scrapeMetrics(origin = BACKEND_ORIGIN) {
  const res = await fetch(`${origin}/metrics`);
  if (res.status !== 200) throw new Error(`GET /metrics returned ${res.status}`);
  const text = await res.text();
  const out = {};
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue;
    const m = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(-?[0-9.eE+]+)$/.exec(line.trim());
    if (!m) continue;
    const value = Number(m[3]);
    if (!Number.isFinite(value)) continue;
    out[m[1]] = (out[m[1]] ?? 0) + value;
  }
  return out;
}

// ---------- backend session (§6.5 check 4) ----------
/** adminPassword is <HOSTCTL_STATE_DIR>/admin_password (pkiState exports the directory; default
 *  .hostctl under the repo), or the dev password for an install created before L2-M4-X08. */
export function adminPassword() {
  const dir = process.env.HOSTCTL_STATE_DIR || '.hostctl';
  const file = path.join(path.isAbsolute(dir) ? dir : path.join(REPO, dir), 'admin_password');
  try {
    const pw = fs.readFileSync(file, 'utf8').trim();
    if (pw) return pw;
  } catch {
    // absent: an install created before L2-M4-X08
  }
  return DEV_PASSWORD;
}

export async function backendSession(origin = BACKEND_ORIGIN) {
  const login = await fetch(`${origin}/api/v1/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: DEV_USER, password: adminPassword() }),
  });
  if (login.status !== 200) return { loginStatus: login.status, tokenStatus: 0 };
  const cookies = login.headers.getSetCookie().map((c) => c.split(';')[0]).join('; ');
  const minted = await fetch(`${origin}/api/v1/realtime/token`, { method: 'POST', headers: { Cookie: cookies } });
  // `cookies` is returned as well for MVP-M3-X06 leg 8, which needs one session-guarded
  // GET /api/v1/hosts/{hostId}/containers (routes.go:39 behind withSession at :173) to reach the
  // backend's only nats_no_responder_total increment site. Existing callers ignore it.
  return { loginStatus: login.status, tokenStatus: minted.status, cookies };
}

// ---------- Centrifugo server API (drill 2b's observation path, D20a) ----------
export const CENTRIFUGO_API = 'http://127.0.0.1:8000/api';

/**
 * centrifugoApiKey reads CENTRIFUGO_API_KEY out of the repo's .env. This is not a new key (D17
 * forbids those): it is the one the running Centrifugo was started with, read so the harness can
 * ask the broker what it holds. Nothing is published — the drill only reads history.
 */
export const centrifugoApiKey = () => envFileValue('CENTRIFUGO_API_KEY');

/** envFileValue reads one key's value out of the repo's `.env`, as compose would resolve it. */
export function envFileValue(key) {
  const prefix = `${key}=`;
  const text = fs.readFileSync(ENV_FILE, 'utf8');
  const line = text.split(/\r?\n/).find((l) => l.startsWith(prefix));
  if (!line) return null;
  // `.env` allows an inline comment after whitespace and compose strips it before substituting.
  // A naive read keeps it, yields a key four times too long, and the broker answers 401 — which
  // looks exactly like a stale stack. Strip the comment and any surrounding quotes.
  let v = line.slice(prefix.length).replace(/\s+#.*$/, '').trim();
  if (/^".*"$|^'.*'$/.test(v)) v = v.slice(1, -1);
  return v;
}

/**
 * channelHistory returns the publications Centrifugo is holding for a channel, newest first.
 *
 * Why drill 2b judges delivery here rather than at a subscribed client: the observer's drain rate
 * is below the agent's publish rate (D20a), so under the very overflow this drill induces,
 * Centrifugo disconnects the client as a slow consumer (close 3008) before the warning is sent.
 * Asking the broker what reached the channel isolates the delivery claim from how fast any one
 * client can drink. It proves the envelope reached the channel a browser subscribes to — which is
 * what it is called in the record, never "a browser" (D15 v).
 *
 * Bounded by the logs namespace's history: size 1200, ttl 60 s (deploy/centrifugo/config.json),
 * so this is asked promptly after the burst and a miss is reported as a miss, never as absence.
 * `epoch` and `offset` are the stream position (X08 leg 9: an epoch change is history lost).
 */
export async function channelHistory(channel, apiKey, limit = 1200) {
  let res;
  try {
    res = await fetch(`${CENTRIFUGO_API}/history`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-API-Key': apiKey },
      body: JSON.stringify({ channel, limit, reverse: true }),
    });
  } catch (err) {
    return { status: 0, error: String(err?.message ?? err), publications: null, epoch: null, offset: null };
  }
  if (res.status !== 200) return { status: res.status, publications: null, epoch: null, offset: null };
  const body = await res.json();
  if (body?.error) return { status: 200, error: body.error, publications: null, epoch: null, offset: null };
  const r = body?.result ?? {};
  return { status: 200, publications: r.publications ?? [], epoch: r.epoch ?? null, offset: r.offset ?? null };
}

/**
 * centrifugoInfo asks the server API for its client count and its server-side disconnect codes
 * (`centrifugo.client.num_server_disconnects.code.<code>` in the node's metrics, a per-interval
 * snapshot refreshed every `metrics.interval` s). X08 leg 15 needs the server's side: a reader
 * blocked at TCP cannot receive the close frame, so it sees 1006 whatever the server sent.
 * Returns null when the API cannot be read.
 */
export async function centrifugoInfo(apiKey) {
  try {
    const res = await fetch(`${CENTRIFUGO_API}/info`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'X-API-Key': apiKey }, body: '{}',
      signal: AbortSignal.timeout(5_000),
    });
    if (res.status !== 200) return null;
    const nodes = (await res.json())?.result?.nodes;
    if (!Array.isArray(nodes)) return null;
    const disconnects = {};
    for (const n of nodes) {
      for (const [k, v] of Object.entries(n?.metrics?.items ?? {})) {
        const m = /^centrifugo\.client\.num_server_disconnects\.code\.(\d+)$/.exec(k);
        if (m) disconnects[m[1]] = (disconnects[m[1]] ?? 0) + Number(v);
      }
    }
    return { clients: nodes.reduce((a, n) => a + Number(n?.num_clients ?? 0), 0), disconnects };
  } catch {
    return null;
  }
}

// ---------- the dev PKI (L1-M1-X03) ----------
/** NATS_TLS_URL is the stack's NATS client port; the listener refuses plaintext (invariant 10). */
export const NATS_TLS_URL = 'tls://127.0.0.1:4222';

/**
 * pkiState asks `hostctl pki` for the state directory, the one resolver `make up` also uses
 * (spec L1-M1-X03 D12). It must report the CA and the server certificate kept — `make drills`
 * has just run `make up`, so anything else means the PKI moved under the run. The directory is
 * normalised to `/` exactly as the Makefile does and exported as HOSTCTL_STATE_DIR, so every
 * `compose()` call renders the same bind sources as `make up` and recreates nothing. It also
 * returns the provisioner .creds `make up` minted, the heartbeat reader's identity (L1-M1-X04 D2).
 */
export async function pkiState() {
  const res = await exec('go', ['run', './scripts/hostctl', 'pki', '-env-file', ENV_FILE], { timeoutMs: 300_000 });
  const kept = res.code === 0 && /^hostctl pki: CA kept/m.test(res.out) && /^hostctl pki: server certificate kept/m.test(res.out);
  const m = /^hostctl pki: state directory (.+)$/m.exec(res.out);
  if (!kept || !m) {
    throw new RigBlocked(`hostctl pki (exit ${res.code}) did not keep the dev PKI — run \`make up\` first: ${(res.err || res.out).trim()}`);
  }
  const stateDir = m[1].trim().replaceAll('\\', '/');
  process.env.HOSTCTL_STATE_DIR = stateDir;
  const credsFile = `${stateDir}/creds/provisioner.creds`;
  let isFile = false;
  try {
    isFile = fs.statSync(credsFile).isFile();
  } catch {
    // a missing file is the RigBlocked below
  }
  if (!isFile) throw new RigBlocked(`no ${credsFile} — run \`make up\` first`);
  return { stateDir, caFile: `${stateDir}/pki/ca.crt`, credsFile };
}

// ---------- the agent heartbeat, read from outside the agent process ----------
/**
 * HeartbeatReader wraps scripts/read-agent-heartbeat (Go, MVP-M2-X04 D3) — the agent's metric
 * surface is AgentHeartbeat over Core NATS and nothing else (invariant 3; telemetry.proto:94-107).
 * The Go command is built once into the run's output directory so a continuous `-count 0` reader
 * is a single killable process rather than a `go run` wrapper around one. It reads over TLS,
 * verified against `caFile`, the dev CA from pkiState (L1-M1-X03), as the provisioner identity in
 * `credsFile` (L1-M1-X04).
 */
export class HeartbeatReader {
  constructor(outDir, caFile, credsFile) {
    this.bin = path.join(outDir, process.platform === 'win32' ? 'read-agent-heartbeat.exe' : 'read-agent-heartbeat');
    this.tls = ['-server', NATS_TLS_URL, '-tls-ca', caFile, '-creds', credsFile];
  }

  async build() {
    const res = await exec('go', ['build', '-o', this.bin, './scripts/read-agent-heartbeat'], { timeoutMs: 300_000 });
    if (res.code !== 0) throw new RigBlocked(`building read-agent-heartbeat failed: ${res.err.trim() || res.out.trim()}`);
    return this;
  }

  /** once waits for the next heartbeat and returns its verbatim JSON line plus the parsed object. */
  async once(timeoutMs = 25_000) {
    const res = await exec(this.bin, [...this.tls, '-count', '1', '-timeout', `${Math.round(timeoutMs / 1000)}s`], {
      timeoutMs: timeoutMs + 30_000,
    });
    if (res.code !== 0) return { line: null, heartbeat: null, error: res.err.trim() || res.out.trim() };
    const line = res.out.trim().split('\n').filter(Boolean).pop();
    if (!line) return { line: null, heartbeat: null, error: 'no heartbeat printed' };
    return { line, heartbeat: JSON.parse(line), error: null };
  }

  /** onceOrBlock is `once`, but a failure is a blocked rig rather than a soft null. */
  async onceOrBlock(timeoutMs = 25_000) {
    const hb = await this.once(timeoutMs);
    if (!hb.heartbeat) throw new RigBlocked(`read-agent-heartbeat: ${hb.error}`);
    return hb;
  }

  /**
   * sample starts a continuous reader. Every heartbeat is stamped on arrival and retained, so
   * drill 7 can assert over *every* heartbeat taken while a client was subscribed rather than
   * over a poll that might have missed one.
   */
  sample() {
    const samples = [];
    let stopped = false;
    let child = null;
    const spawnOne = () => {
      // A reader that timed out — the agent publishes no heartbeat at all while NATS is down
      // (R2) — is respawned, so an outage costs a gap in the samples and not the sampler.
      child = spawn(this.bin, [...this.tls, '-count', '0', '-timeout', '120s'], {
        windowsHide: true,
        cwd: REPO,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      let pending = '';
      child.stdout.setEncoding('utf8');
      child.stdout.on('data', (chunk) => {
        pending += chunk;
        let i;
        while ((i = pending.indexOf('\n')) >= 0) {
          const line = pending.slice(0, i).trim();
          pending = pending.slice(i + 1);
          if (!line) continue;
          try {
            samples.push({ atMs: nowMs(), line, heartbeat: JSON.parse(line) });
          } catch {
            /* a partial line at the process's end */
          }
        }
      });
      child.stderr.resume();
      child.on('error', () => {});
      child.on('close', () => {
        if (!stopped) setTimeout(spawnOne, 1_000);
      });
    };
    spawnOne();
    return {
      samples,
      /** between returns the heartbeats stamped inside a host-clock window. */
      between: (fromMs, toMs) => samples.filter((s) => s.atMs >= fromMs && s.atMs <= toMs),
      /** waitFor polls for the first heartbeat at/after `fromMs` satisfying `predicate`. */
      waitFor: async (predicate, { fromMs = 0, timeoutMs = 60_000 } = {}) => {
        const deadline = nowMs() + timeoutMs;
        for (;;) {
          const hit = samples.find((s) => s.atMs >= fromMs && predicate(s.heartbeat));
          if (hit) return hit;
          if (nowMs() >= deadline) return null;
          await sleep(250);
        }
      },
      stop: () => {
        stopped = true;
        if (child) child.kill();
      },
    };
  }
}

// ---------- docker stats RSS sampling (drill 2) ----------
/**
 * RssSampler polls `docker stats --no-stream` on one container. R4: cgroup v2 memory.current
 * includes file cache and Go returns memory to the OS lazily, so only the *delta* from a
 * pre-injection median is meaningful; the absolute figure is recorded but judged on nothing.
 */
export class RssSampler {
  constructor(containerIdOrName, everyMs) {
    this.name = containerIdOrName;
    this.everyMs = everyMs;
    this.samples = []; // { atMs, mib }
    this.timer = null;
    this.busy = false;
  }

  start() {
    const tick = async () => {
      if (this.busy) return;
      this.busy = true;
      try {
        const res = await docker(['stats', '--no-stream', '--format', '{{.MemUsage}}', this.name], { timeoutMs: 20_000 });
        const mib = parseMemUsageMiB(res.out.trim());
        if (mib !== null) this.samples.push({ atMs: nowMs(), mib });
      } catch {
        /* a sample lost to a busy daemon is skipped, never retried into a backlog */
      } finally {
        this.busy = false;
      }
    };
    void tick();
    this.timer = setInterval(tick, this.everyMs);
    return this;
  }

  stop() {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  between(fromMs, toMs) {
    return this.samples.filter((s) => s.atMs >= fromMs && s.atMs <= toMs);
  }
}

/** parseMemUsageMiB reads the left half of docker stats' "12.3MiB / 7.6GiB" into MiB. */
export function parseMemUsageMiB(text) {
  const m = /^([0-9.]+)\s*([KMGT]?i?B)\s*\//.exec(text);
  if (!m) return null;
  const n = Number(m[1]);
  if (!Number.isFinite(n)) return null;
  const unit = m[2].toUpperCase();
  const scale = { B: 1 / 1048576, KIB: 1 / 1024, KB: 1 / 1024, MIB: 1, MB: 1, GIB: 1024, GB: 1024, TIB: 1048576, TB: 1048576 };
  const f = scale[unit];
  return f === undefined ? null : n * f;
}

export function median(values) {
  if (!values.length) return null;
  const s = [...values].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
}

// ---------- cleanup registration, SIGINT-safe (§6.3) ----------
const cleaners = [];
let cleaned = false;

/** onCleanup registers a teardown step. Registration order is reversed at teardown. */
export function onCleanup(fn) {
  cleaners.push(fn);
}

export async function runCleanup() {
  if (cleaned) return;
  cleaned = true;
  for (const fn of cleaners.reverse()) {
    try {
      await fn();
    } catch (err) {
      log(`WARNING: a cleanup step failed: ${err?.message ?? err}`);
    }
  }
}

export function ensureDir(dir) {
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

// ---------- persisting evidence safely ----------
/**
 * redact rewrites the value of any `subject` attribute in a captured log line to its last two
 * dot-separated segments.
 *
 * This is not cosmetic. The `no-subject-literals` gate walks every non-Markdown file under the
 * repository root, and the run's output directory is not exempt — so a verbatim agent log line
 * copied into report.json would put a quoted subject prefix on disk and fail `make gates`. The
 * suffix is also all any drill judges on (D12: drill 1 matches the suffix `rpc.logs.stop`).
 */
export function redact(text) {
  if (typeof text !== 'string') return text;
  return text
    .replace(/("subject"\s*:\s*")([^"]*)(")/g, (_m, a, value, c) => `${a}…${subjectSuffix(value)}${c}`)
    .replace(/(\bsubject=)(\S+)/g, (_m, a, value) => `${a}…${subjectSuffix(value)}`);
}

/** subjectSuffix is the last two dot-separated segments of a subject, e.g. `logs.stop`. */
export function subjectSuffix(subject) {
  const parts = String(subject).split('.');
  return parts.slice(-2).join('.');
}

/** parseGoDuration reads Go's duration rendering ("45s", "2m30s", "1h0m0s") into seconds. */
export function parseGoDuration(text) {
  if (typeof text !== 'string') return null;
  const re = /([0-9.]+)(ns|us|µs|ms|s|m|h)/g;
  const unit = { ns: 1e-9, us: 1e-6, 'µs': 1e-6, ms: 1e-3, s: 1, m: 60, h: 3600 };
  let total = 0;
  let matched = false;
  let m;
  while ((m = re.exec(text)) !== null) {
    const n = Number(m[1]);
    if (!Number.isFinite(n)) return null;
    total += n * unit[m[2]];
    matched = true;
  }
  return matched ? total : null;
}

/**
 * composeLogsSince returns one compose service's operational log lines written since an ISO
 * instant, oldest first. MVP-M3-X06 legs 11 and 12 read the platform's own logs: leg 11 counts
 * token occurrences across all four services, leg 12 JSON-parses them for the structured field
 * set. `--since` scopes the read to the leg's own window so neither leg judges residue from an
 * earlier one, and `--no-log-prefix` keeps the JSON parseable.
 *
 * Callers redact() anything they persist — see redact above for why that is load-bearing.
 */
export async function composeLogsSince(service, sinceIso, { timeoutMs = 120_000 } = {}) {
  const res = await compose(['logs', '--no-color', '--no-log-prefix', '--since', sinceIso, service], { timeoutMs });
  return `${res.out}\n${res.err}`.split('\n').filter((l) => l.trim().length > 0);
}

/** firstStartupConfig finds a service's `<name> starting` line and returns its `config` object. */
export async function startupConfig(containerIdOrName, msg) {
  const res = await docker(['logs', containerIdOrName], { timeoutMs: 60_000 });
  const all = `${res.out}\n${res.err}`;
  for (const line of all.split('\n')) {
    if (!line.includes(`"${msg}"`)) continue;
    try {
      const parsed = JSON.parse(line.trim());
      if (parsed.config) return parsed.config;
    } catch {
      /* not the JSON line we want */
    }
  }
  return null;
}
