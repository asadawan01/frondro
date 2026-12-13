// MVP-M3-X05 headless drill client (spec specs/spec_MVP-M3-X05.md §5, §6.7; forked from the
// retired MVP-M2-X04 spike client (removed by MVP-M5-X08) per D1). One raw JSON protocol-v2
// Centrifugo connection per process. It is NOT a browser and is never called one (D15 v): it
// measures delivery to a WebSocket client, never render or paint. Spawned by drills.mjs.
//
//   node client.mjs --backend <origin> --ws <url> --host <id> --container <id> --label <l>
//                   --user <u> --password <p> [--events] [--stats] [--max-seq <n>]
//                   [--close | --silent-vanish] [--lean] [--slow-ms <n>]
//
// --close         (default) the `leave` command sends a WebSocket close frame: Centrifugo sees
//                 the disconnect at once and sub_refresh simply stops. Drill 6a.
// --silent-vanish the `leave` command holds the socket open and stops answering pings, so
//                 Centrifugo must detect the client by its own ping/pong timeout. Drill 6b.
// --lean          no per-sequence bookkeeping and at most one `pub` line per second
//                 ({n_since_last, gen, recvMs}): a witness cheap enough to survive 2b's burst.
// --slow-ms <n>   once started, every WebSocket message blocks the event loop for n ms — the
//                 slow reader of leg 15 (§29.8). Both default off (MVP-M5-X08 §6.4).
//
// stdout: one JSON line per event. stdin: `start <run>` | `stop` | `leave` | `exit`.
// No NATS subject appears in this file: a Centrifugo channel is not a subject (D12, §6.7).
import process from 'node:process';

const argv = process.argv.slice(2);
const arg = (name, fallback) => {
  const i = argv.indexOf(`--${name}`);
  return i >= 0 ? argv[i + 1] : fallback;
};
const flag = (name) => argv.includes(`--${name}`);

const BACKEND = arg('backend');
const WS_URL = arg('ws');
const HOST_ID = arg('host');
const CONTAINER_ID = arg('container');
const LABEL = arg('label');
const USER = arg('user');
const PASSWORD = arg('password');
const MAX_RETAINED_SEQ = Number(arg('max-seq', '20000'));
const WANT_EVENTS = flag('events');
// --stats is MVP-M3-X06 leg 12's seam: the agent publishes a stats sample only while a stats
// stream is open, and a stats stream opens only when something subscribes to the stats channel
// (proxy.go:419 -> demand). Off by default, so no MVP-M3-X05 leg changes behaviour (X06 D18).
const WANT_STATS = flag('stats');
const SILENT_VANISH = flag('silent-vanish');
const LEAN = flag('lean');
const SLOW_MS = Number(arg('slow-ms', '0'));
const SLOW_CELL = SLOW_MS > 0 ? new Int32Array(new SharedArrayBuffer(4)) : null;

// channel.go:35, :41, :48 — the namespace, built by concatenation and never quoted as a subject.
const LOGS_NAMESPACE = 'logs';
const EVENTS_NAMESPACE = 'events';
const STATS_NAMESPACE = 'stats';
const LOGS_CHANNEL = `${LOGS_NAMESPACE}:${HOST_ID}:${CONTAINER_ID}`;
const EVENTS_CHANNEL = `${EVENTS_NAMESPACE}:${HOST_ID}`;
const STATS_CHANNEL = `${STATS_NAMESPACE}:${HOST_ID}:${CONTAINER_ID}`;

/** The host wall clock, sub-millisecond: every bound in this task is host-clock to host-clock (R7). */
const nowMs = () => performance.timeOrigin + performance.now();

const emit = (kind, extra = {}) => process.stdout.write(`${JSON.stringify({ label: LABEL, kind, ...extra })}\n`);
const die = (message) => {
  emit('fatal', { message });
  process.exit(1);
};

// ---------- per-run state ----------
let run = null; // null until `start`
let entries = 0; // entries accepted after the (streamGeneration, sequence) exclusion
let duplicates = 0; // D15 iii: a repeated (streamGeneration, sequence) is excluded and counted
let seen = new Map(); // bounded at MAX_RETAINED_SEQ (invariant 5): oldest key evicted first
let gens = new Map(); // gen -> {min, max, distinct, firstMs, lastMs}
let genRuns = []; // receipt-order runs of one generation; a gen in two runs is interleaving

function resetRun(name) {
  run = name;
  leanSince = 0;
  leanLastMs = 0;
  entries = 0;
  duplicates = 0;
  seen = new Map();
  gens = new Map();
  genRuns = [];
}

function note(gen, sequence, recvMs) {
  const g = gens.get(gen);
  if (!g) {
    gens.set(gen, { min: sequence, max: sequence, distinct: 1, firstMs: recvMs, lastMs: recvMs });
    return;
  }
  if (sequence < g.min) g.min = sequence;
  if (sequence > g.max) g.max = sequence;
  g.distinct += 1;
  g.lastMs = recvMs;
}

function missingSequences() {
  let missing = 0;
  for (const g of gens.values()) missing += g.max - g.min + 1 - g.distinct;
  return missing;
}

function summary() {
  if (LEAN) return { run, entries, lean: true };
  return {
    run,
    entries,
    duplicate_publications: duplicates,
    missing_sequences: missingSequences(),
    generations: [...gens.entries()].map(([gen, g]) => ({
      gen,
      min: g.min,
      max: g.max,
      distinct: g.distinct,
      first_recv_ms: g.firstMs,
      last_recv_ms: g.lastMs,
    })),
    // One entry per contiguous receipt-order run of a single generation. AC4's "no publication
    // carrying G1 arrived after the first carrying G2" is exactly "no generation appears twice".
    generation_runs: genRuns.map((r) => ({ gen: r.gen, count: r.count, first_recv_ms: r.firstMs, last_recv_ms: r.lastMs })),
  };
}

let leanSince = 0; // --lean: entries since the last emitted pub line
let leanLastMs = 0;

function acceptLean(envelope, recvMs) {
  const n = (envelope.entries ?? []).length;
  entries += n;
  leanSince += n;
  if (recvMs - leanLastMs < 1_000) return;
  emit('pub', { run, gen: envelope.streamGeneration, n_since_last: leanSince, recvMs });
  leanSince = 0;
  leanLastMs = recvMs;
}

function accept(envelope, recvMs) {
  if (LEAN) {
    acceptLean(envelope, recvMs);
    return;
  }
  const gen = envelope.streamGeneration;
  let accepted = 0;
  let dup = 0;
  for (const entry of envelope.entries ?? []) {
    const key = `${gen}:${entry.sequence}`;
    if (seen.has(key)) {
      duplicates += 1;
      dup += 1;
      continue;
    }
    seen.set(key, true);
    if (seen.size > MAX_RETAINED_SEQ) seen.delete(seen.keys().next().value);
    entries += 1;
    accepted += 1;
    note(gen, Number(entry.sequence), recvMs);
  }
  if (accepted === 0) return;
  const last = genRuns[genRuns.length - 1];
  if (last && last.gen === gen) {
    last.count += accepted;
    last.lastMs = recvMs;
  } else {
    genRuns.push({ gen, count: accepted, firstMs: recvMs, lastMs: recvMs });
  }
  const sequences = (envelope.entries ?? []).map((e) => Number(e.sequence));
  emit('pub', {
    run,
    gen,
    first: Math.min(...sequences),
    last: Math.max(...sequences),
    n: accepted,
    dup,
    recvMs,
  });
}

// ---------- backend session and connection token (B08) ----------
let sessionCookies = '';

async function login() {
  const res = await fetch(`${BACKEND}/api/v1/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: USER, password: PASSWORD }),
  });
  if (res.status !== 200) die(`login returned ${res.status}`);
  sessionCookies = res.headers.getSetCookie().map((c) => c.split(';')[0]).join('; ');
  if (!sessionCookies) die('login returned no session cookie');
}

// The B08 connection token is short-lived (5 min); a drill outlives it, so the client refreshes
// it the way centrifuge-js would via getToken. A vanished client (6b) stops refreshing too.
async function connectionToken() {
  const res = await fetch(`${BACKEND}/api/v1/realtime/token`, { method: 'POST', headers: { Cookie: sessionCookies } });
  if (res.status !== 200) die(`realtime token returned ${res.status}`);
  const body = await res.json();
  if (!body.token) die('realtime token response carried no token');
  const lifetimeMs = Date.parse(body.expiresAt) - Date.now();
  return { token: body.token, refreshInMs: Math.max(15_000, Math.floor(lifetimeMs * 0.5)) };
}

await login();
const first = await connectionToken();

let vanished = false; // 6b: the socket is held and pings go unanswered from here on
let cmdId = 10;

function scheduleRefresh(inMs) {
  setTimeout(async () => {
    if (vanished) return;
    try {
      const next = await connectionToken();
      cmdId += 1;
      ws.send(JSON.stringify({ id: cmdId, refresh: { token: next.token } }));
      scheduleRefresh(next.refreshInMs);
    } catch (err) {
      emit('error', { message: `token refresh failed: ${err.message}` });
      scheduleRefresh(15_000);
    }
  }, inMs);
}

let ws;
try {
  // deploy/centrifugo/config.json:8 allows this origin; the manual drills use the same one.
  ws = new WebSocket(WS_URL, { headers: { Origin: 'http://localhost:3000' } });
} catch {
  ws = new WebSocket(WS_URL);
}

let pong = false;
let subscribedCount = 0;
const wantSubscriptions = 1 + (WANT_EVENTS ? 1 : 0) + (WANT_STATS ? 1 : 0);
const SUBSCRIBE_IDS = { 2: LOGS_CHANNEL, 3: EVENTS_CHANNEL, 4: STATS_CHANNEL };

ws.addEventListener('open', () => {
  ws.send(JSON.stringify({ id: 1, connect: { token: first.token, name: 'x05' } }));
});

ws.addEventListener('message', (ev) => {
  const recvMs = nowMs(); // stamped before any parsing, so decode cost is not charged upstream
  // Leg 15's injection: blocking the event loop stops socket reads (Node allows Atomics.wait on
  // the main thread). Only after `start`, so connect and subscribe are never slowed.
  if (SLOW_CELL && run !== null) Atomics.wait(SLOW_CELL, 0, 0, SLOW_MS);
  const text = typeof ev.data === 'string' ? ev.data : Buffer.from(ev.data).toString('utf8');
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    let msg;
    try {
      msg = JSON.parse(line);
    } catch {
      continue;
    }
    if (msg.id === 1) {
      if (msg.error) die(`connect refused: ${JSON.stringify(msg.error)}`);
      pong = msg.connect?.pong === true;
      emit('connected', { expires: msg.connect?.expires === true, ttl: msg.connect?.ttl ?? null });
      ws.send(JSON.stringify({ id: 2, subscribe: { channel: LOGS_CHANNEL } }));
      if (WANT_EVENTS) ws.send(JSON.stringify({ id: 3, subscribe: { channel: EVENTS_CHANNEL } }));
      if (WANT_STATS) ws.send(JSON.stringify({ id: 4, subscribe: { channel: STATS_CHANNEL } }));
    } else if (msg.id >= 2 && msg.id <= 4) {
      if (msg.error) die(`subscribe refused: ${JSON.stringify(msg.error)}`);
      subscribedCount += 1;
      emit('subscribed', { channel: SUBSCRIBE_IDS[msg.id], atMs: recvMs });
      if (subscribedCount === wantSubscriptions) {
        emit('ready', { atMs: recvMs });
        scheduleRefresh(first.refreshInMs);
      }
    } else if (typeof msg.id === 'number' && msg.id > 4) {
      if (msg.error) emit('error', { message: `refresh refused: ${JSON.stringify(msg.error)}` });
      else emit('refreshed', { expires: msg.refresh?.expires === true, ttl: msg.refresh?.ttl ?? null });
    } else if (msg.push?.pub) {
      const data = msg.push.pub.data;
      if (!data?.type) continue;
      if (data.type === 'log_batch') {
        if (run !== null) accept(data, recvMs);
      } else {
        // stats, stream_status, stream_warning and docker_event are low-volume and carry no
        // subject; they are forwarded whole so the record can quote the envelope verbatim.
        emit('env', { run, type: data.type, recvMs, data });
      }
    } else if (Object.keys(msg).length === 0) {
      // Centrifugo's ping. 6b's whole injection is declining to answer it.
      if (pong && !vanished) ws.send('{}');
    }
  }
});

ws.addEventListener('close', (ev) => {
  emit('closed', { code: ev.code, reason: ev.reason, atMs: nowMs() });
  // Report before leaving. A close the harness did not ask for — Centrifugo dropping this client
  // as a slow consumer under drill 2's flood — used to exit here with no summary at all, so
  // stopClient returned null and the drill could not tell "the envelope never arrived" from "the
  // observer had already left". The summary carries the close so the drill can tell them apart.
  emit('summary', { ...summary(), closed: { code: ev.code, reason: ev.reason } });
  process.exit(0);
});
ws.addEventListener('error', (ev) => emit('error', { message: String(ev.message ?? ev.error ?? 'websocket error') }));

// ---------- parent commands ----------
let pending = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  pending += chunk;
  let i;
  while ((i = pending.indexOf('\n')) >= 0) {
    const [cmd, a] = pending.slice(0, i).trim().split(/\s+/);
    pending = pending.slice(i + 1);
    if (cmd === 'start') {
      resetRun(a);
      emit('started', { run: a });
    } else if (cmd === 'stop') {
      emit('summary', summary());
      run = null;
    } else if (cmd === 'leave') {
      // The two demand-decay injections, chosen at spawn time by --close / --silent-vanish.
      const atMs = nowMs();
      if (SILENT_VANISH) {
        vanished = true;
        emit('left', { mode: 'silent-vanish', atMs });
      } else {
        emit('left', { mode: 'close', atMs });
        ws.close(1000, 'drill');
      }
    } else if (cmd === 'exit') {
      process.exit(0);
    }
  }
});
process.stdin.on('end', () => process.exit(0));
