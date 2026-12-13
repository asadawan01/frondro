// The failure-injection drill suite (MVP-M3-X05 §6, §8; legs 8-12 MVP-M3-X06; consolidated and
// made re-runnable by MVP-M5-X08). Every headless leg against the local compose stack, in one
// fixed order, each stating its bound BEFORE it injects, naming its observation path, and
// returning one of three verdicts (X05 D15), never collapsed (X08 D5):
//   PASS          the bound was stated before the run and met
//   FAIL          the bound was stated and not met — recorded and raised in the review, not fixed
//   INCONCLUSIVE  the injection could not be shown to have happened (never PASS, D15 ii)
//
// Run by `make drills` (which runs `make up` first, so the images are HEAD's — X08 D3); never by
// `go test` (X08 D2). Node stdlib only; --pull never (X05 D12). Record: docs/mvp/drill-suite.md.
//   node scripts/drills/drills.mjs [--out <dir>] [--only 2b,13,... | none] [--hold]
//        [--compare <dir|report.json>] [--no-compare] [--keep-generators] [--slow-ms <n>]
//        [--outage-seconds <n>] [--chatty-seconds <n>] [--chatty-rate <n>] [--burst-lines <n>]
//        [--timeout-scale <f>]
//
// Exit 0: every selected leg PASS · 1: harness error, or any selected leg FAIL or INCONCLUSIVE
// (or a metric-sweep row not PASS) · 2: rig blocked (a preflight check failed — no numbers, no
// report.json). The comparison block never changes the exit code (X08 D23).
//
// It measures and writes down; it never instruments or tunes (D16). Nothing under apps/,
// packages/, proto/ or deploy/ is read for anything but its running configuration.
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import process from 'node:process';

import {
  BACKEND_ORIGIN, CENTRIFUGO_WS, DEV_USER, HERE, HOST_ID, HeartbeatReader, RigBlocked,
  backendSession, compose, composePs, containerEnv, docker, ensureDir, imageId, log, networksOf, nowMs,
  parseGoDuration, r2, redact, rigFacts, runCleanup, scrapeMetrics, sleep, startupConfig, Tail, onCleanup,
  composeLogsSince, pkiState, adminPassword,
} from './rig.mjs';
import { DRILLS, metricSweep } from './cases.mjs';

// ---------- constants (§6.4 — D17: harness-local, flag-overridable, never env keys) ----------
export const K = {
  LEASE_S: 45, //                MVP_SCOPE.md:430 / leases.go:23 DefaultLeaseDuration
  IDLE_GRACE_S: 30, //           MVP_SCOPE.md:432 / leases.go:24 DefaultIdleGrace
  RENEW_INTERVAL_S: 20, //       MVP_SCOPE.md:431 STREAM_RENEW_INTERVAL
  DEMAND_TTL_S: 150, //          MVP_SCOPE.md:456 BACKEND_DEMAND_ENTRY_TTL default
  HEARTBEAT_S: 10, //            MVP_SCOPE.md AGENT_HEARTBEAT_INTERVAL
  SWEEP_OVERSHOOT_S: 2, //       leases.go:38 maxSweepInterval — the tolerance on every close bound (D7)
  SILENT_DETECT_S: 33, //        centrifugo-proxy-findings.md:247 — ping 25s + pong timeout 8s
  DECAY_CLEAN_BOUND_S: 225, //   D7 — demand TTL 150 + lease 45 + idle grace 30
  DECAY_SILENT_BOUND_S: 258, //  D7 — 225 + silent-client detection
  KILL_CLOSE_BOUND_S: 79, //     X08 D13 — lease 45 + idle grace 30 + 2 x sweep overshoot 2 (A09 H3 R2)
  NATS_OUTAGE_S: 60, //          card drill 2
  BACKEND_OUTAGE_S: 30, //       card drill 3
  RSS_HEADROOM_MIB: 64, //       drill 2 ceiling over the pre-outage median (R4: a sanity bound)
  RSS_RETURN_TOLERANCE_MIB: 16, // drill 2 return band
  RSS_RETURN_WINDOW_S: 60, //    how long after NATS returns the band must be re-entered
  RSS_SAMPLE_S: 5, //            docker stats sampling interval
  REDELIVERY_PAUSE_S: 45, //     drill 4 — above the backend consumer's 30s ack_wait
  CLIENTS: 3, //                 MVP_SCOPE.md:489 — three viewers on one container
  MAX_RETAINED_SEQ: 20_000, //   invariant 5 — the harness's own retention bound (X04 D13)
  REFRESH_INTERVAL_S: 54.033, // findings:241 — the measured Centrifugo sub_refresh interval (R1)
  // Drill 2's two workloads. An unbounded echo loop measured 236,022 lines/s, which overruns
  // Centrifugo's default per-client queue and gets the drill's OWN observer dropped as a slow
  // consumer: the client exits before anything is judged and the drill reads the silence as
  // "the envelope never arrived". Both legs are therefore rate-limited, and the rate is what
  // separates them — see the leg contracts in cases.mjs.
  CHATTY_RATE_LPS: 5_000, //        2a: fast enough to count drops through a NATS outage, slow
  //                                enough that the observer stays subscribed throughout.
  CHATTY_BURST_SLEEP_S: 0.05, //    pause between bursts; burst size carries the rate.
  // 2b is a bounded burst, not a rate: the observer's drain ceiling is below the agent's publish
  // rate, so no sustained rate both overflows the queue and keeps a witness. A burst overruns the
  // 4 MiB queue in well under a second, then the writer goes quiet and the warning — minted at
  // eviction and retried until delivered (queue.go:48) — lands in a calm channel.
  CHATTY_BURST_TOTAL_LINES: 300_000,
  // ---- MVP-M5-X08 §6.3 ----
  PARTITION_S: 90, //               leg 14 — outlasts stale detection, so reconnect runs every time (D8)
  STALE_DETECT_S: 80, //            20s ping x (3 + 1) — client.go:31-32, nats.go processPingTimer
  NATS_RECONNECT_BOUND_S: 16, //    cap 10 + jitter <2 + in-flight dial 2 + new dial 2 (client.go:96-108)
  REQUEST_BOUND_S: 6, //            BACKEND_NATS_REQUEST_TIMEOUT 5 + 1 (config.go:62)
  LOGS_RESUME_BOUND_S: 43, //       reconnect 16 + renew 20 + sweep 2 + start RPC 5
  CENTRIFUGO_RECOVERY_BOUND_S: 30, // one backend ack_wait (see REDELIVERY_PAUSE_S)
  EXIT_OBSERVE_S: 60, //            leg 13 — how long container_stopped is waited for
  NO_REOPEN_WINDOW_S: 30, //        leg 13 — new generations are counted until t0 + this
  SLOW_LEG_RATE_LPS: 2_000, //      X04 M3's figure, far under 2b's eviction range
  // Leg 15's per-message block, calibrated on this rig (spec §6.3 said 250; --slow-ms is the
  // leg's own lever): 20 ms keeps up (no cut-off in 120 s); 50 ms reads too slowly and the server
  // closes it 3012 no pong at ~66 s; 250 ms stalls TCP and the server's close is 3009 write error,
  // not a §6.3 code, while the blocked reader sees only 1006. See docs/mvp/drill-suite.md §8.
  SLOW_CLIENT_MS: 50,
  SLOW_CUTOFF_BOUND_S: 120, //      leg 15 — Docker Desktop's proxy buffers ahead of the queue (R2)
  FAST_MAX_GAP_S: 5, //             leg 15 — the control client's largest receipt gap
  HISTORY_POLL_MS: 500, //          2b — history re-read cadence after `stream warning delivered`
  HISTORY_POLL_S: 10, //            2b — how long history is re-read
};

// X08 D23 — bumped on any change to a bound, a workload or the order, so a comparison across
// versions is reported as not comparable instead of as a regression.
export const SUITE_VERSION = 'x08.1';
// X08 D4 — one order, one default. 2b runs cold, so first; every agent-metric leg precedes 8
// (an agent restart mints a new session and zeroes fields 8-13 — X06 D7 iii); 14 follows 8 so
// partition drops never enter metricSweep's first session; 12 recreates agent and backend, so last.
const SUITE_ORDER = ['2b', '1', '2a', '3', '5', '6a', '6b', '7', '4', '10', '9', '11', '13', '15', '8', '14', '12'];
// Arch §29 row → the legs that judge it (X08 §6.2); `—` legs answer scope §1.4 / §3.7 / §6.1.
const SECTION_29 = {
  '29.1': ['13'], '29.2': ['5'], '29.3': ['14', '8'], '29.4': ['1', '3'], '29.5': ['2a', '2b'],
  '29.6': ['4'], '29.7': ['9'], '29.8': ['15'], '—': ['6a', '6b', '7', '10', '11', '12'],
};
const sectionOf = (id) => {
  const hit = Object.entries(SECTION_29).find(([, legs]) => legs.includes(id));
  return hit && hit[0] !== '—' ? `§${hit[0]}` : '—';
};

const GENERATOR_IMAGE = 'nats:2.14.6-alpine'; // D14 — already pulled by the stack, so --pull never holds
const STEADY_NAME = 'obs-x05-steady';
const CHATTY_NAME = 'obs-x05-chatty';
const TOKEN_NAME = 'obs-x06-token'; // MVP-M3-X06 leg 11's workload
const FIELDS_NAME = 'obs-x06-fields'; // MVP-M3-X06 leg 12's workload
const EXIT_NAME = 'obs-x08-exit'; // MVP-M5-X08 leg 13's workload
const SLOW_NAME = 'obs-x08-slow'; // MVP-M5-X08 leg 15's workload
const CLIENT = path.join(HERE, 'client.mjs');
const OUT_ROOT = path.join(HERE, 'out');

// ---------- CLI (§6.2) ----------
const cli = process.argv.slice(2);
const opt = (name, fallback) => {
  const i = cli.indexOf(`--${name}`);
  return i >= 0 ? cli[i + 1] : fallback;
};
const flag = (name) => cli.includes(`--${name}`);

const STARTED = new Date();
const RUN_ID = `run-${STARTED.toISOString().replace(/[-:]/g, '').replace(/\.\d{3}Z$/, 'Z')}`;
const OUT = path.resolve(opt('out', path.join(OUT_ROOT, RUN_ID)));
const HOLD = flag('hold');
const KEEP_GENERATORS = flag('keep-generators');
const COMPARE = opt('compare', null);
const NO_COMPARE = flag('no-compare');
const OUTAGE_SECONDS = Number(opt('outage-seconds', K.NATS_OUTAGE_S));
const CHATTY_SECONDS = Number(opt('chatty-seconds', 45));
const CHATTY_RATE_LPS = Number(opt('chatty-rate', K.CHATTY_RATE_LPS));
const CHATTY_BURST_TOTAL_LINES = Number(opt('burst-lines', K.CHATTY_BURST_TOTAL_LINES));
const SLOW_MS = Number(opt('slow-ms', K.SLOW_CLIENT_MS));
const TIMEOUT_SCALE = Number(opt('timeout-scale', 1));
const ONLY = opt('only', null);
const SELECTED = ONLY === 'none' ? []
  : (ONLY ?? SUITE_ORDER.join(',')).split(',').map((s) => s.trim()).filter(Boolean);
for (const id of SELECTED) {
  if (!SUITE_ORDER.includes(id)) {
    console.error(`drills.mjs: --only ${id} is not one of ${SUITE_ORDER.join(',')} or none`);
    process.exit(1);
  }
}

// ---------- the report (§6.2) ----------
const report = {
  suite_version: SUITE_VERSION,
  run_id: RUN_ID,
  started_at: STARTED.toISOString(),
  git_sha: null,
  date: STARTED.toISOString().slice(0, 10),
  images: {},
  rig: {},
  section_29: SECTION_29,
  preflight: { checks: [] },
  drills: {},
  // MVP-M3-X06 §6.2 — null unless this run selected a sweep leg that resolves them (D18).
  metric_sweep: null,
  log_fields: null,
  token_check: null,
  duplicate_publications: 0,
  missing_sequences: 0,
  summary: null,
  comparison: null,
  exit: null,
};

// ---------- generators (D14) ----------
const generators = {};

/**
 * startGenerator runs one workload container detached and WITHOUT --rm: `docker restart` stops
 * and starts the same container, and --rm would delete it on the stop half — destroying drill 5's
 * own generator mid-drill (and leg 13 reads the exited container's state).
 */
async function startGenerator(name, script, { logOpts = [] } = {}) {
  await docker(['rm', '-f', name], { timeoutMs: 60_000 });
  const argv = [
    'run', '-d', '--pull', 'never', '--name', name, ...logOpts,
    '--entrypoint', 'sh', GENERATOR_IMAGE, '-c', script,
  ];
  const res = await docker(argv, { timeoutMs: 120_000 });
  if (res.code !== 0) throw new RigBlocked(`starting ${name} failed: ${res.err.trim() || res.out.trim()}`);
  const id = res.out.trim();
  if (!/^[0-9a-f]{64}$/.test(id)) throw new RigBlocked(`${name} did not report a 64-hex container id: ${id}`);
  generators[name] = { name, id, argv: ['docker', ...argv], startedMs: nowMs() };
  return generators[name];
}

/**
 * chattyScript builds a rate-limited workload loop. busybox sh has no rate limiter, so the loop
 * emits a burst and then sleeps, and the burst size carries the rate: lines = rate x
 * CHATTY_BURST_SLEEP_S. The achieved rate runs a little under the target — generatorRate
 * reports what was achieved and that is the number recorded. The counter stays the LAST field
 * on every line so generatorRate can read it off one line.
 */
function chattyScript(targetLps) {
  const perBurst = Math.max(1, Math.round(targetLps * K.CHATTY_BURST_SLEEP_S));
  return `i=0; while true; do n=0; while [ $n -lt ${perBurst} ]; do n=$((n+1)); i=$((i+1)); `
    + `echo "x05 chatty 0123456789012345678901234567890123456789 $i"; done; `
    + `sleep ${K.CHATTY_BURST_SLEEP_S}; done`;
}

const BURST_TRIGGER = '/tmp/x05-burst';
const BURST_FILE = '/tmp/x05-burstfile';
const BURST_READY = 'x08 burst ready';

/**
 * burstScript is drill 2b's workload (X08 D6 i). The burst is PRE-MATERIALIZED with awk before
 * anything watches, then released by one `cat`: the release rate is the page cache's, not a
 * shell loop's, so it no longer swings with the echo loop (3,349-9,400 lps, metrics.md:44-47).
 * The trickle either side is what opens the source and gives waitForPub something to see.
 */
function burstScript(totalLines) {
  const trickle = 'i=$((i+1)); echo "x05 chatty 0123456789012345678901234567890123456789 $i"; sleep 1';
  return `awk 'BEGIN{for(i=1;i<=${totalLines};i++) print "x05 chatty 0123456789012345678901234567890123456789 " i}' > ${BURST_FILE}; `
    + `echo "${BURST_READY} ${totalLines}"; `
    + `i=0; while [ ! -f ${BURST_TRIGGER} ]; do ${trickle}; done; `
    + `echo "x08 burst begin"; cat ${BURST_FILE}; echo "x08 burst end"; rm -f ${BURST_TRIGGER}; `
    + `while true; do ${trickle}; done`;
}

/** burstReady waits for burstScript's readiness line; false means the burst was never built. */
async function burstReady(name, timeoutMs) {
  const deadline = nowMs() + timeoutMs;
  for (;;) {
    const res = await docker(['logs', name], { timeoutMs: 60_000 });
    if (`${res.out}${res.err}`.includes(BURST_READY)) return true;
    if (nowMs() >= deadline) return false;
    await sleep(1_000);
  }
}

/** triggerBurst releases burstScript's middle phase inside an already-running generator. */
async function triggerBurst(name) {
  const res = await docker(['exec', name, 'touch', BURST_TRIGGER], { timeoutMs: 60_000 });
  if (res.code !== 0) {
    throw new RigBlocked(`triggering the burst in ${name} failed: ${res.err.trim() || res.out.trim()}`);
  }
}

/**
 * generatorRate reads the counter carried in the generator's own last line and divides by the
 * elapsed time. It is the achieved rate, not the requested one.
 */
async function generatorRate(name) {
  const g = generators[name];
  if (!g) return null;
  const res = await docker(['logs', '--tail', '1', g.id], { timeoutMs: 60_000 });
  const text = `${res.out}${res.err}`.trim();
  const m = /\s(\d+)\s*$/.exec(text);
  const seconds = (nowMs() - g.startedMs) / 1000;
  if (!m || seconds <= 0) return null;
  return Math.round((Number(m[1]) / seconds) * 100) / 100;
}

/** removeGenerator deletes one workload container. Leg 12 also uses the removal as a Docker event. */
async function removeGenerator(name) {
  await docker(['rm', '-f', name], { timeoutMs: 60_000 });
  delete generators[name];
}

async function removeGenerators() {
  for (const name of [STEADY_NAME, CHATTY_NAME, TOKEN_NAME, FIELDS_NAME, EXIT_NAME, SLOW_NAME]) {
    await docker(['rm', '-f', name], { timeoutMs: 60_000 });
  }
}

/**
 * x06Token mints leg 11's per-run marker: `X06TOKEN` + 16 random hex characters. No dot, no
 * `obs` prefix and no whitespace, so it can never be subject-shaped (invariant 4, and the
 * no-subject-literals gate scans this file) and cannot collide with the generator image's own
 * output or an earlier run's residue.
 */
function x06Token() {
  let hex = '';
  for (let i = 0; i < 16; i += 1) hex += Math.floor(Math.random() * 16).toString(16);
  return `X06TOKEN${hex}`;
}

// ---------- headless clients ----------
const liveClients = new Set();

/**
 * startClient spawns one headless subscriber. It is a WebSocket client standing in for a viewer
 * and is never called a browser (D15 v). `lean` and `slowMs` are X08 §6.4's two modes.
 */
function startClient(label, containerId, { events = false, stats = false, silentVanish = false, lean = false, slowMs = 0 } = {}) {
  const args = [
    CLIENT, '--backend', BACKEND_ORIGIN, '--ws', CENTRIFUGO_WS, '--host', HOST_ID,
    '--container', containerId, '--label', label, '--user', DEV_USER, '--password', adminPassword(),
    '--max-seq', String(K.MAX_RETAINED_SEQ), silentVanish ? '--silent-vanish' : '--close',
  ];
  if (events) args.push('--events');
  if (stats) args.push('--stats');
  if (lean) args.push('--lean');
  if (slowMs > 0) args.push('--slow-ms', String(slowMs));
  const child = spawn(process.execPath, args, { windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] });
  const c = {
    label, child, ready: false, readyMs: null, leftMs: null, closedMs: null,
    pubs: [], envelopes: [], errors: [], summary: null, alive: true,
  };
  let pending = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (chunk) => {
    pending += chunk;
    let i;
    while ((i = pending.indexOf('\n')) >= 0) {
      const line = pending.slice(0, i);
      pending = pending.slice(i + 1);
      if (!line.trim()) continue;
      try {
        onClientEvent(c, JSON.parse(line));
      } catch {
        /* a partial line at the process's end */
      }
    }
  });
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', (d) => c.errors.push(String(d).trim()));
  // A client Centrifugo dropped as a slow consumer has already exited, so the next `stop`/`exit`
  // write raises EPIPE asynchronously on the socket, which sendClient's try/catch cannot see —
  // unhandled, it kills the whole harness mid-run (MVP-M3-X06).
  child.stdin.on('error', () => {});
  child.on('close', () => (c.alive = false));
  liveClients.add(c);
  return c;
}

function onClientEvent(c, msg) {
  switch (msg.kind) {
    case 'ready':
      c.ready = true;
      c.readyMs = msg.atMs;
      break;
    case 'pub':
      // Bounded: one record per publication, capped at the harness's own retention (invariant 5).
      if (c.pubs.length < K.MAX_RETAINED_SEQ) c.pubs.push(msg);
      break;
    case 'env':
      if (c.envelopes.length < 2_000) c.envelopes.push(msg);
      break;
    case 'left':
      c.leftMs = msg.atMs;
      break;
    case 'summary':
      c.summary = msg;
      break;
    case 'closed':
      c.closedMs = msg.atMs;
      // The code and reason tell a Centrifugo-side disconnect apart from a close the drill asked for.
      c.closed = { code: msg.code, reason: msg.reason, atMs: msg.atMs };
      break;
    case 'fatal':
    case 'error':
      c.errors.push(msg.message);
      break;
    default:
      break;
  }
}

const sendClient = (c, line) => {
  try {
    c.child.stdin.write(`${line}\n`);
  } catch {
    /* the child may already be gone */
  }
};

async function waitReady(clients, timeoutMs = 30_000) {
  const deadline = nowMs() + timeoutMs * TIMEOUT_SCALE;
  // Never sleep past the deadline: with --timeout-scale 0.001 this is what makes a leg throw on
  // time (X08 A8's forced throw) instead of finding a fast client ready one poll late.
  while (nowMs() < deadline && clients.some((c) => !c.ready)) await sleep(Math.max(1, Math.min(200, deadline - nowMs())));
  const late = clients.filter((c) => !c.ready);
  if (late.length) {
    throw new Error(`clients failed to subscribe: ${late.map((c) => `${c.label} ${c.errors.join('|')}`).join(' · ')}`);
  }
}

async function stopClient(c) {
  // A client that already left with a close frame has exited: the summary it sent before
  // leaving (if any) is what there is.
  if (c.alive) {
    sendClient(c, 'stop');
    const deadline = nowMs() + 10_000;
    while (nowMs() < deadline && !c.summary && c.alive) await sleep(100);
  }
  sendClient(c, 'exit');
  c.child.kill();
  liveClients.delete(c);
  return c.summary;
}

async function killClients(clients) {
  for (const c of clients) await stopClient(c);
}

// ---------- container ids and tails, re-resolved between legs (X08 gotcha 3) ----------
/**
 * refresh re-reads the service container ids and restarts a stderr tail whose container changed
 * or whose `docker logs -f` ended (a stop ends it). Leg 8 stops the agent, leg 9 Centrifugo, and
 * leg 12 recreates agent and backend; every later leg must observe the live containers.
 */
async function refresh(ctx) {
  const rows = await composePs();
  const id = (service) => rows.find((r) => r.Service === service)?.ID ?? ctx.containers[service];
  const next = { agent: id('agent'), backend: id('backend'), nats: id('nats'), centrifugo: id('centrifugo') };
  for (const [key, service] of [['agentTail', 'agent'], ['centrifugoTail', 'centrifugo']]) {
    const tail = ctx[key];
    if (!tail || tail.closed || tail.name !== next[service]) {
      tail?.stop();
      ctx[key] = new Tail(next[service]).start();
    }
  }
  ctx.containers = next;
}

// ---------- preflight: nine checks, fail closed (X05 §6.5 + X08 D24) ----------
async function preflight(ctx) {
  const checks = report.preflight.checks;
  const record = (n, name, ok, detail) => {
    checks.push({ n, name, ok, detail: redact(String(detail)) });
    log(`preflight ${ok ? 'ok  ' : 'FAIL'} ${n} ${name}: ${detail}`);
    if (!ok) throw new RigBlocked(`preflight check ${n} (${name}) failed: ${detail}`);
  };

  // 1 — every compose service running, healthy where it has a healthcheck; image ids recorded.
  const rows = await composePs();
  const bad = rows.filter((r) => r.State !== 'running' || (r.Health && r.Health !== 'healthy'));
  record(1, 'services running', rows.length >= 4 && bad.length === 0,
    rows.map((r) => `${r.Service}=${r.State}${r.Health ? `/${r.Health}` : ''}`).join(' ') || 'no compose services');
  const row = (service) => rows.find((r) => r.Service === service);
  ctx.containers = {
    agent: row('agent').ID, backend: row('backend').ID,
    nats: row('nats').ID, centrifugo: row('centrifugo').ID,
  };
  report.images = { agent: await imageId(ctx.containers.agent), backend: await imageId(ctx.containers.backend) };

  // 9 — evaluated right after 1 (X08 D24): the agent shares at least one network with nats. Leg
  // 14 partitions the agent, and an interrupted leg 14 would otherwise surface as check 5's
  // misleading "no heartbeat".
  const agentNets = (await networksOf(ctx.containers.agent)) ?? {};
  const natsNets = (await networksOf(ctx.containers.nats)) ?? {};
  const shared = Object.keys(agentNets).filter((n) => Object.hasOwn(natsNets, n));
  const netHint = Object.keys(natsNets)[0] ?? '<net>';
  record(9, 'agent shares a network with nats', shared.length > 0,
    shared.length > 0 ? `shared=${shared.join(',')}`
      : `agent shares no network with nats — docker network connect ${netHint} ${ctx.containers.agent.slice(0, 12)}, or make down && make up`);

  // 2 — the agent container's environment holds no AGENT_LOG_CONTAINER_ID: the binary is
  // post-MVP-M3-A10, so a source exists only because demand asked for one.
  const agentEnv = await containerEnv(ctx.containers.agent);
  const configured = agentEnv.AGENT_LOG_CONTAINER_ID ?? '';
  record(2, 'agent has no configured container (post-A10)', configured === '', `AGENT_LOG_CONTAINER_ID=${JSON.stringify(configured)}`);

  // 3 — the five timing values, read from each service's own `… starting` config line: that is
  // the value the running process resolved, which is what the bounds are judged against.
  const agentCfg = await startupConfig(ctx.containers.agent, 'agent starting');
  const backendCfg = await startupConfig(ctx.containers.backend, 'backend starting');
  if (!agentCfg || !backendCfg) throw new RigBlocked('could not read the agent/backend startup config lines');
  const live = {
    stream_lease_default_s: parseGoDuration(agentCfg.stream_lease_default),
    stream_idle_grace_period_s: parseGoDuration(agentCfg.stream_idle_grace_period),
    agent_heartbeat_interval_s: parseGoDuration(agentCfg.heartbeat_interval),
    stream_renew_interval_s: parseGoDuration(backendCfg.stream_renew_interval),
    backend_demand_entry_ttl_s: parseGoDuration(backendCfg.demand_entry_ttl),
  };
  const want = {
    stream_lease_default_s: K.LEASE_S,
    stream_idle_grace_period_s: K.IDLE_GRACE_S,
    agent_heartbeat_interval_s: K.HEARTBEAT_S,
    stream_renew_interval_s: K.RENEW_INTERVAL_S,
    backend_demand_entry_ttl_s: K.DEMAND_TTL_S,
  };
  const mismatched = Object.keys(want).filter((k) => live[k] !== want[k]);
  record(3, 'timing values match the constants', mismatched.length === 0,
    Object.entries(live).map(([k, v]) => `${k}=${v}`).join(' '));
  report.rig.config = live;
  report.rig.agent_publish_queue_max_bytes = agentCfg.agent_publish_queue_max_bytes ?? null;

  // 4 — the browser-path credential works end to end: login then a realtime token.
  const session = await backendSession();
  record(4, 'login + realtime token 200 (post-B08)', session.tokenStatus === 200,
    `login=${session.loginStatus} token=${session.tokenStatus}`);

  // 5 — the zero-demand control (D14): a heartbeat arrives and the agent has opened nothing.
  const zero = await ctx.hb.onceOrBlock(2 * K.HEARTBEAT_S * 1000 + 15_000);
  record(5, 'zero-demand control: a heartbeat reads active_log_streams == 0',
    Number(zero.heartbeat.activeLogStreams) === 0, `activeLogStreams=${zero.heartbeat.activeLogStreams}`);
  report.preflight.zero_demand_heartbeat = redact(zero.line);

  // 6 — the Centrifugo proxy config is live, not silently mis-keyed (D13): `centrifugo
  // checkconfig` returns exit 0 on a misspelled key, so the startup lines are read instead.
  const clogs = await compose(['logs', 'centrifugo'], { timeoutMs: 120_000 });
  const proxyLines = `${clogs.out}\n${clogs.err}`.split('\n')
    .filter((l) => l.includes('proxy enabled for channels in namespace'))
    .map((l) => l.trim());
  const namespaces = ['logs', 'stats', 'events'];
  const covered = namespaces.filter((ns) => proxyLines.some((l) => new RegExp(`namespace[^a-z]*${ns}\\b`).test(l)));
  record(6, 'centrifugo proxies enabled for logs/stats/events', covered.length === namespaces.length,
    covered.length === namespaces.length ? proxyLines.join(' | ') : `covered=${covered.join(',')} lines=${proxyLines.length}`);
  report.preflight.centrifugo_proxy_lines = proxyLines;

  // 7 — the whole demand chain is live: one client subscribes and a source opens. Rig checks
  // are never scaled by --timeout-scale: the scale is for the legs (X08 A8's forced throw).
  const probe = startClient('preflight', ctx.steady.id);
  const readyBy = nowMs() + 30_000;
  while (nowMs() < readyBy && !probe.ready) await sleep(200);
  let opened = null;
  const deadline = nowMs() + 30_000;
  while (probe.ready && nowMs() < deadline) {
    const hb = await ctx.hb.once(K.HEARTBEAT_S * 1000 + 10_000);
    if (hb.heartbeat && Number(hb.heartbeat.activeLogStreams) === 1) {
      opened = hb;
      break;
    }
  }
  await stopClient(probe);
  record(7, 'one subscriber opens exactly one source within 30s', opened !== null,
    opened ? `activeLogStreams=${opened.heartbeat.activeLogStreams}` : `no heartbeat read 1 within 30s (probe ready=${probe.ready})`);
  report.preflight.demand_chain_heartbeat = redact(opened.line);

  // 8 — drill 4's injection is observable from outside: the counter exists on /metrics.
  const metrics = await scrapeMetrics();
  const hasRedeliveries = Object.hasOwn(metrics, 'jetstream_consumer_redeliveries_total');
  record(8, 'GET /metrics carries jetstream_consumer_redeliveries_total', hasRedeliveries,
    `jetstream_consumer_redeliveries_total=${metrics.jetstream_consumer_redeliveries_total}`);
}

// ---------- lines, summary and comparison (X08 §6.2) ----------
// Legs in SUITE_ORDER. Object.entries would put integer-like ids (1, 3, 13) before 2a/2b/6a/6b.
const orderedLegs = () => (report.rig.run_order ?? []).filter((id) => report.drills[id]).map((id) => [id, report.drills[id]]);
const headlineText = (t) => {
  if (!t) return 'no headline';
  const v = t.value_s == null ? 'not measured' : String(t.value_s);
  return `${t.name} ${v} ${t.bound_s == null ? '(recorded, no bound)' : `(bound ${t.op} ${t.bound_s})`}`;
};
const legLine = (id, d) => `drill ${id.padEnd(3)} ${sectionOf(id).padEnd(6)} ${d.verdict.padEnd(13)} `
  + `${headlineText(d.timing).padEnd(58)} leg ${d.duration_s}s`;
const historyLine = (d) => {
  const e = d.expected_by_design;
  if (!e) return null;
  const o = d.observed ?? {};
  return `  §29.7 history: lost=${e.observed} epoch ${o.epoch_before ?? '?'}→${o.epoch_after ?? '?'} — expected by design (MVP_SCOPE.md §10)`;
};

function printLeg(id, d) {
  log(legLine(id, d));
  if (d.notes) log(`  ${d.notes}`);
  const h = historyLine(d);
  if (h) log(h);
}

const fmtDuration = (s) => `${Math.floor(s / 60)}m${String(Math.round(s % 60)).padStart(2, '0')}s`;

/** loadBaseline finds the report this run compares against (X08 D23), or says why there is none. */
function loadBaseline() {
  if (NO_COMPARE) return { report: null, why: '--no-compare' };
  const read = (file) => {
    try {
      return JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch {
      return null;
    }
  };
  if (COMPARE) {
    const file = fs.existsSync(COMPARE) && fs.statSync(COMPARE).isDirectory() ? path.join(COMPARE, 'report.json') : COMPARE;
    const r = read(file);
    return r ? { report: r, file } : { report: null, why: `--compare ${COMPARE} has no readable report.json` };
  }
  // The newest earlier run of this suite version that ran every leg this run ran: a `--only`
  // run is compared against the last run that covered it, never against a narrower one.
  const candidates = fs.existsSync(OUT_ROOT) ? fs.readdirSync(OUT_ROOT).filter((d) => d.startsWith('run-')) : [];
  const found = candidates
    .map((d) => path.join(OUT_ROOT, d, 'report.json'))
    .filter((f) => path.dirname(f) !== OUT && fs.existsSync(f))
    .map((f) => ({ file: f, r: read(f) }))
    .filter(({ r }) => r && r.suite_version === SUITE_VERSION
      && Object.keys(report.drills).every((id) => r.drills?.[id]))
    .sort((a, b) => String(b.r.started_at).localeCompare(String(a.r.started_at)));
  if (!found.length) return { report: null, why: `no earlier run of suite ${SUITE_VERSION} covering these legs under ${path.relative(process.cwd(), OUT_ROOT) || OUT_ROOT}` };
  return { report: found[0].r, file: found[0].file };
}

function compareRuns() {
  const base = loadBaseline();
  if (!base.report) return { lines: [`compare: none — ${base.why}`], comparison: null };
  const against = path.relative(process.cwd(), base.file) || base.file;
  if (base.report.suite_version !== SUITE_VERSION) {
    return {
      lines: [`compare: not comparable — ${against} is suite ${base.report.suite_version ?? 'pre-x08'}, this run is ${SUITE_VERSION}`],
      comparison: { against, comparable: false, rows: [] },
    };
  }
  const t = (d) => (d?.timing && d.timing.value_s != null ? String(d.timing.value_s) : '—');
  const rows = orderedLegs().map(([id, d]) => {
    const prev = base.report.drills?.[id] ?? null;
    return {
      id, prev_verdict: prev?.verdict ?? null, now_verdict: d.verdict,
      headline: d.timing?.name ?? null, prev_value_s: prev?.timing?.value_s ?? null, now_value_s: d.timing?.value_s ?? null,
      changed: (prev?.verdict ?? null) !== d.verdict,
      prev_timing: t(prev), now_timing: t(d),
    };
  });
  const lines = [`compare against ${against} (suite ${base.report.suite_version}, ${base.report.started_at ?? base.report.date}, build ${String(base.report.git_sha).slice(0, 12)})`];
  for (const r of rows) {
    lines.push(`compare ${r.id.padEnd(3)} ${String(r.prev_verdict ?? '—').padEnd(12)} → ${r.now_verdict.padEnd(12)} `
      + `${r.prev_timing} → ${r.now_timing}${r.changed ? '  [CHANGED]' : ''}`);
  }
  const changed = rows.filter((r) => r.changed).length;
  lines.push(`compare: ${rows.length - changed}/${rows.length} leg verdict(s) match; the comparison never changes the exit code`);
  return {
    lines,
    comparison: { against, against_started_at: base.report.started_at ?? null, against_git_sha: base.report.git_sha ?? null, comparable: true, rows },
  };
}

function summaryMarkdown(summaryLine, compareLines) {
  const esc = (s) => String(s ?? '').replace(/\|/g, '\\|').replace(/\n/g, ' ');
  const out = [
    `# Drill suite run ${RUN_ID}`,
    '',
    `suite ${SUITE_VERSION} · build ${String(report.git_sha).slice(0, 12)} · started ${report.started_at}`,
    '',
    '| Leg | §29 | Verdict | Headline (bound stated before the run) | Leg s | Notes |',
    '|---|---|---|---|---|---|',
  ];
  for (const [id, d] of orderedLegs()) {
    const notes = [d.notes, historyLine(d)?.trim()].filter(Boolean).join(' · ');
    out.push(`| ${id} | ${sectionOf(id)} | ${d.verdict} | ${esc(headlineText(d.timing))} | ${d.duration_s} | ${esc(notes)} |`);
  }
  if (report.metric_sweep) {
    out.push('', '| Metric | Verdict | Before → after | Leg | Note |', '|---|---|---|---|---|');
    for (const [name, r] of Object.entries(report.metric_sweep)) {
      out.push(`| ${name} | ${r.verdict} | ${r.before} → ${r.after} | ${r.leg} | ${esc(r.note)} |`);
    }
  }
  out.push('', '```', summaryLine, ...compareLines, '```', '');
  return redact(out.join('\n'));
}

// ---------- main ----------
async function main() {
  ensureDir(OUT);
  log(`out: ${OUT}`);
  Object.assign(report, await rigFacts());
  log(`suite ${SUITE_VERSION} · git ${report.git_sha?.slice(0, 12)} · docker ${report.rig.docker} · compose ${report.rig.compose} · node ${report.rig.node}`);
  log(`§29 coverage: ${Object.entries(SECTION_29).map(([s, legs]) => `${s}→${legs.join('+')}`).join(' · ')}`);

  // The dev PKI `make up` just used (L1-M1-X03 D12): its CA verifies the heartbeat reader, and its
  // state directory, now in process.env, keeps every compose() call on the same bind sources.
  const pki = await pkiState();
  log(`pki: state directory ${pki.stateDir}`);

  // Built into this run's own directory: a rebuild over a shared path can hit a Windows lock on
  // the previous run's freshly written .exe and block the next run.
  const hb = await new HeartbeatReader(OUT, pki.caFile, pki.credsFile).build();

  onCleanup(async () => {
    for (const c of [...liveClients]) {
      sendClient(c, 'exit');
      c.child.kill();
    }
    liveClients.clear();
  });
  if (!KEEP_GENERATORS) onCleanup(removeGenerators);

  // D14 — one ~1 line/s workload shared by most legs; the rest start their own. Detached, never --rm.
  const steady = await startGenerator(STEADY_NAME,
    'i=0; while true; do i=$((i+1)); echo "x05 steady $i"; sleep 1; done');
  log(`generator ${STEADY_NAME} ${steady.id.slice(0, 12)} up`);

  const ctx = {
    K, OUT, report, hb, steady, log, TIMEOUT_SCALE, chattyScript, burstScript, burstReady, triggerBurst,
    CHATTY_RATE_LPS, CHATTY_BURST_TOTAL_LINES, SLOW_MS,
    OUTAGE_SECONDS, CHATTY_SECONDS, CHATTY_NAME, GENERATOR_IMAGE,
    startClient, waitReady, stopClient, killClients, sendClient, startGenerator, generatorRate,
    generators, containers: null,
    // MVP-M3-X06 legs 8-12.
    TOKEN_NAME, FIELDS_NAME, x06Token, composeLogsSince, backendSession, containerEnv, removeGenerator,
    // MVP-M5-X08 legs 13-15.
    EXIT_NAME, SLOW_NAME, refresh: () => refresh(ctx),
  };

  await preflight(ctx);

  // The agent's stderr, tailed and stamped on arrival: the lease close line, the `rpc handled`
  // line and the NATS connection lines are the legs' observation paths, and the agent opens no
  // listener that could serve them another way. refresh() keeps both tails on live containers.
  ctx.agentTail = null;
  ctx.centrifugoTail = null;
  await refresh(ctx);
  // One continuous heartbeat reader for the whole run: several legs judge on *every* heartbeat
  // in a window, which a poll could miss.
  ctx.sampler = hb.sample();
  onCleanup(async () => {
    ctx.agentTail?.stop();
    ctx.centrifugoTail?.stop();
    ctx.sampler.stop();
  });

  report.rig.generators = {
    steady: { image: GENERATOR_IMAGE, id: steady.id, argv: steady.argv, rate_lps: null },
  };

  report.rig.run_order = SUITE_ORDER.filter((id) => SELECTED.includes(id));
  log(`run order: ${report.rig.run_order.join(', ') || '(none)'}`);
  for (const id of report.rig.run_order) {
    log(`── drill ${id} (${sectionOf(id)}) ──`);
    const legStart = nowMs();
    try {
      await refresh(ctx);
      report.drills[id] = await DRILLS[id](ctx);
    } catch (err) {
      if (err instanceof RigBlocked) throw err;
      report.drills[id] = { verdict: 'INCONCLUSIVE', timing: null, notes: `the drill threw: ${redact(String(err?.message ?? err))}` };
      log(`drill ${id}: threw — ${err?.stack ?? err}`);
    }
    const d = report.drills[id];
    if (d.timing === undefined) d.timing = null;
    d.duration_s = r2((nowMs() - legStart) / 1000);
    printLeg(id, d);
  }

  report.rig.generators.steady.rate_lps = await generatorRate(STEADY_NAME);

  // MVP-M3-X06 §6.2, S6 — the nine-metric verdict, resolved across the legs of THIS run, when
  // the run selected a leg that drives a backend metric. Any unresolved or non-PASS row is a
  // non-zero exit: this is the check that stops a leg silently recording nothing.
  const sweepRan = ['8', '9', '10'].some((id) => SELECTED.includes(id));
  if (sweepRan) {
    report.metric_sweep = metricSweep(ctx, report);
    for (const [name, row] of Object.entries(report.metric_sweep)) {
      log(`metric ${name}: ${row.verdict} (${row.before} → ${row.after}) via leg ${row.leg}`);
    }
  }

  report.duplicate_publications = Object.values(report.drills)
    .reduce((n, d) => n + (d.observed?.duplicate_publications ?? 0), 0);
  report.missing_sequences = Object.values(report.drills)
    .reduce((n, d) => n + (d.observed?.missing_sequences ?? 0), 0);

  const verdicts = orderedLegs();
  const count = (v) => verdicts.filter(([, d]) => d.verdict === v).length;
  const sweepRows = Object.values(report.metric_sweep ?? {});
  const sweepPass = sweepRows.filter((r) => r.verdict === 'PASS').length;
  const sweepOk = sweepPass === sweepRows.length;
  report.exit = verdicts.every(([, d]) => d.verdict === 'PASS') && sweepOk ? 0 : 1;
  const durationS = r2((nowMs() - STARTED.getTime()) / 1000);
  report.summary = { pass: count('PASS'), fail: count('FAIL'), inconclusive: count('INCONCLUSIVE'), duration_s: durationS };

  const summaryLine = `suite ${SUITE_VERSION} · ${verdicts.length} legs · ${report.summary.pass} PASS · ${report.summary.fail} FAIL · `
    + `${report.summary.inconclusive} INCONCLUSIVE · metric rows ${report.metric_sweep ? `${sweepPass}/${sweepRows.length}` : '—'} PASS · `
    + `${fmtDuration(durationS)} · exit ${report.exit}`;
  const { lines: compareLines, comparison } = compareRuns();
  report.comparison = comparison;

  fs.writeFileSync(path.join(OUT, 'report.json'), `${JSON.stringify(report, null, 2)}\n`);
  fs.writeFileSync(path.join(OUT, 'summary.md'), summaryMarkdown(summaryLine, compareLines));
  log(`report written to ${path.join(OUT, 'report.json')} (+ summary.md)`);

  log('──────── suite ────────');
  for (const [id, d] of verdicts) printLeg(id, d);
  if (report.metric_sweep && !sweepOk) {
    log(`metric sweep: ${sweepRows.length - sweepPass} of ${sweepRows.length} row(s) unresolved or not PASS`);
  }
  log(summaryLine);
  for (const l of compareLines) log(l);

  if (HOLD) {
    log('--hold: the steady generator and one subscribed client stay up for the manual legs. Ctrl-C to stop.');
    const holder = startClient('hold', steady.id, { events: true });
    await waitReady([holder]);
    sendClient(holder, 'start hold');
    log(`--hold: subscribed to the steady container ${steady.id}`);
    for (;;) await sleep(60_000);
  }

  return report.exit;
}

process.on('SIGINT', () => {
  log('SIGINT — cleaning up');
  runCleanup().finally(() => process.exit(130));
});

let code = 0;
try {
  code = await main();
} catch (err) {
  if (err instanceof RigBlocked) {
    console.error(`drills.mjs: rig blocked — ${err.message}`);
    console.error('drills.mjs: no numbers written, no report.json.');
    code = 2;
  } else {
    console.error(`drills.mjs: ${err?.stack ?? err}`);
    code = 1;
  }
}
await runCleanup();
process.exit(code);
