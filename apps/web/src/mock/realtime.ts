/**
 * A stand-in for the Centrifugo client. Screens subscribe to the real channel names
 * (`logs:<host>:<container>`, `stats:<host>:<container>`, `events:<host>`) and receive the real
 * §40 envelopes, so replacing this file with `centrifuge-js` should not change a component.
 *
 * It also imitates the behaviour the UI has to be designed around:
 *  - one upstream producer per channel however many subscribers there are (§10);
 *  - the producer outlives its last subscriber by an idle grace period (§6.3), so navigating
 *    away and back resumes the same stream generation instead of re-tailing;
 *  - a late subscriber is caught up from recent history with the same sequences, which is what
 *    makes client-side dedupe observable;
 *  - connection loss with or without recovery (§12.2), dropped messages (§11), redelivered
 *    batches (§6.10), container restart/stop (§29.1–29.2) and agent loss (§29.3).
 */

import {
  ENVELOPE_VERSION,
  type DockerAction,
  type DockerEvent,
  type Envelope,
  type LogBatch,
  type LogEntry,
  type Stats,
} from "@/types/envelopes";

import { crashLines, nextLines, RATE, startupLines, type Line } from "./logLines";
import { world, type Profile, type WorldContainer } from "./world";

export type ConnectionState = "connected" | "reconnecting" | "recovering";

type Handler = (envelope: Envelope) => void;
type Sub = { handler: Handler; ready: boolean };

const RING_MAX = 5000;
const IDLE_GRACE_MS = 20_000;
const TICK_MS = 100;
const MB = 1024 ** 2;

let batchCounter = 0;
const newBatchId = (): string => `batch_${(++batchCounter).toString(36)}${Math.random().toString(36).slice(2, 6)}`;
const newGeneration = (): string => `gen_${Math.random().toString(16).slice(2, 10)}`;

// ---------------------------------------------------------------- connection
let connection: ConnectionState = "connected";
let recoverable = true;
let held: { channel: string; envelope: Envelope }[] = [];
const connectionListeners = new Set<() => void>();

function setConnection(next: ConnectionState): void {
  connection = next;
  connectionListeners.forEach((l) => l());
}

// ---------------------------------------------------------------- channels
const subs = new Map<string, Set<Sub>>();

function publish(channelName: string, envelope: Envelope): void {
  if (connection !== "connected") {
    if (recoverable) held.push({ channel: channelName, envelope });
    return;
  }
  deliver(channelName, envelope);
}

function deliver(channelName: string, envelope: Envelope): void {
  subs.get(channelName)?.forEach((sub) => {
    if (sub.ready) sub.handler(envelope);
  });
}

// ---------------------------------------------------------------- log producers
type LogProducer = {
  hostId: string;
  containerId: string;
  generation: string;
  sequence: number;
  ring: LogEntry[];
  carry: number;
  burstUntil: number;
  timer: number | null;
  stopTimer: number | null;
  lastBatch: LogBatch | null;
};

const logProducers = new Map<string, LogProducer>();
const logKey = (hostId: string, containerId: string): string => `logs:${hostId}:${containerId}`;

function toEntries(p: LogProducer, lines: Line[], at: number, spacingMs = 0): LogEntry[] {
  return lines.map((line, i) => ({
    sequence: p.sequence++,
    timestamp: new Date(at + i * spacingMs).toISOString(),
    stream: line.stream,
    message: line.message,
  }));
}

function remember(p: LogProducer, entries: LogEntry[]): void {
  p.ring.push(...entries);
  if (p.ring.length > RING_MAX) p.ring.splice(0, p.ring.length - RING_MAX);
}

function batchOf(p: LogProducer, entries: LogEntry[]): LogBatch {
  return {
    version: ENVELOPE_VERSION,
    type: "log_batch",
    batchId: newBatchId(),
    hostId: p.hostId,
    containerId: p.containerId,
    streamGeneration: p.generation,
    entries,
  };
}

function emitLines(p: LogProducer, lines: Line[]): void {
  if (lines.length === 0) return;
  const entries = toEntries(p, lines, Date.now());
  remember(p, entries);
  const batch = batchOf(p, entries);
  p.lastBatch = batch;
  publish(logKey(p.hostId, p.containerId), batch);
}

function isFlowing(c: WorldContainer | undefined): boolean {
  if (!c || c.state !== "running") return false;
  return world.host(c.hostId)?.status !== "offline";
}

function tickLogs(p: LogProducer): void {
  const c = world.container(p.hostId, p.containerId);
  if (!c || !isFlowing(c)) return;
  const bursting = Date.now() < p.burstUntil;
  const rate = bursting ? 1600 : RATE[c.profile] * (0.4 + Math.random() * 1.2);
  p.carry += (rate * TICK_MS) / 1000;
  const lines: Line[] = [];
  while (p.carry >= 1 && lines.length < 400) {
    const next = nextLines(bursting ? "nginx" : c.profile, new Date());
    lines.push(...next);
    p.carry -= Math.max(1, next.length);
  }
  emitLines(p, lines);
}

/** What Docker returns for `Tail: N` — recent history, stamped in the past. */
function seedTail(p: LogProducer, profile: Profile, tailLines: number, running: boolean): void {
  const rate = Math.max(RATE[profile], 0.05);
  const spacing = 1000 / rate;
  const lines: Line[] = [];
  if (!running) lines.push(...startupLines(profile));
  while (running && lines.length < tailLines) lines.push(...nextLines(profile, new Date()));
  const count = Math.min(lines.length, tailLines);
  const start = Date.now() - count * spacing - (running ? 0 : 3 * 3_600_000);
  lines.slice(0, count).forEach((line, i) => {
    const at = start + i * spacing + Math.random() * spacing * 0.6;
    // Re-render time-bearing lines so the text agrees with the row's timestamp.
    const fresh = running && /\d{2}:\d{2}:\d{2}/.test(line.message) ? (nextLines(profile, new Date(at))[0] ?? line) : line;
    remember(p, toEntries(p, [fresh], at));
  });
}

function ensureLogProducer(hostId: string, containerId: string, tailLines: number): LogProducer {
  const key = logKey(hostId, containerId);
  let p = logProducers.get(key);
  if (p) {
    if (p.stopTimer !== null) {
      window.clearTimeout(p.stopTimer);
      p.stopTimer = null;
    }
    return p;
  }
  p = { hostId, containerId, generation: newGeneration(), sequence: 0, ring: [], carry: 0, burstUntil: 0, timer: null, stopTimer: null, lastBatch: null };
  const c = world.container(hostId, containerId);
  if (c) seedTail(p, c.profile, tailLines, c.state === "running" || c.state === "restarting");
  const producer = p;
  p.timer = window.setInterval(() => tickLogs(producer), TICK_MS);
  logProducers.set(key, p);
  return p;
}

function releaseLogProducer(key: string): void {
  const p = logProducers.get(key);
  if (!p || p.stopTimer !== null) return;
  // Last lease gone: idle grace, then close the upstream stream (§10).
  p.stopTimer = window.setTimeout(() => {
    if (p.timer !== null) window.clearInterval(p.timer);
    logProducers.delete(key);
  }, IDLE_GRACE_MS);
}

function rollGeneration(p: LogProducer): void {
  p.generation = newGeneration();
  p.sequence = 0;
  p.ring = [];
  publish(logKey(p.hostId, p.containerId), {
    version: ENVELOPE_VERSION,
    type: "stream_status",
    hostId: p.hostId,
    containerId: p.containerId,
    streamGeneration: p.generation,
    status: "generation_changed",
  });
}

// ---------------------------------------------------------------- stats producers
type Curve = { cpu: number; mem: number; rx: number; tx: number; jitter: number };
const CURVES: Record<Profile, Curve> = {
  api: { cpu: 18, mem: 310 * MB, rx: 42_000, tx: 228_000, jitter: 0.5 },
  nginx: { cpu: 4.2, mem: 48 * MB, rx: 310_000, tx: 2_150_000, jitter: 0.45 },
  postgres: { cpu: 9.4, mem: 1420 * MB, rx: 124_000, tx: 486_000, jitter: 0.35 },
  redis: { cpu: 1.2, mem: 86 * MB, rx: 61_000, tx: 93_000, jitter: 0.3 },
  worker: { cpu: 36, mem: 424 * MB, rx: 18_000, tx: 26_000, jitter: 0.8 },
  tailscale: { cpu: 0.33, mem: 59_653_365, rx: 8_908, tx: 795_136, jitter: 0.25 },
  traefik: { cpu: 3.1, mem: 72 * MB, rx: 640_000, tx: 2_480_000, jitter: 0.4 },
  nats: { cpu: 5.6, mem: 214 * MB, rx: 880_000, tx: 910_000, jitter: 0.3 },
  mailhog: { cpu: 0, mem: 14 * MB, rx: 0, tx: 0, jitter: 0 },
  job: { cpu: 0, mem: 0, rx: 0, tx: 0, jitter: 0 },
  crashloop: { cpu: 22, mem: 31 * MB, rx: 900, tx: 400, jitter: 1 },
};

type StatsProducer = { hostId: string; containerId: string; timer: number; phase: number; cpu: number; memDrift: number; stopTimer: number | null };
const statsProducers = new Map<string, StatsProducer>();
const statsKey = (hostId: string, containerId: string): string => `stats:${hostId}:${containerId}`;

function sample(p: StatsProducer, c: WorldContainer, at: number): Stats {
  const curve = CURVES[c.profile];
  p.phase += 1;
  // A slow wave plus noise reads as load; pure noise reads as static.
  const wave = 1 + 0.35 * Math.sin(p.phase / 9) + 0.15 * Math.sin(p.phase / 2.3);
  const noise = (): number => 1 + (Math.random() - 0.5) * curve.jitter;
  p.cpu = p.cpu * 0.6 + curve.cpu * wave * noise() * 0.4;
  p.memDrift = (p.memDrift + 0.0009) % 0.12;
  return {
    version: ENVELOPE_VERSION,
    type: "stats",
    hostId: p.hostId,
    containerId: p.containerId,
    timestamp: new Date(at).toISOString(),
    cpuPercent: Math.max(0, p.cpu),
    memoryUsedBytes: Math.round(curve.mem * (1 + p.memDrift) * (1 + (Math.random() - 0.5) * 0.01)),
    memoryLimitBytes: c.memoryLimitBytes,
    networkRxBytesPerSecond: Math.max(0, curve.rx * wave * noise()),
    networkTxBytesPerSecond: Math.max(0, curve.tx * wave * noise()),
  };
}

// ---------------------------------------------------------------- lifecycle events
let eventCounter = 0;
const eventLog: DockerEvent[] = [];
const eventListeners = new Set<() => void>();

// The authoritative `docker_event` is nine keys with `image` and no `exitCode`, and seven
// actions rather than the prototype's nine (`MVP-M3-B13` D3/D4; §4.0 :98-102 — the real file
// wins). The mock produces exactly that shape, so a screen written against it is written
// against the wire.
function recordEvent(c: WorldContainer, action: DockerAction, at = Date.now()): DockerEvent {
  const event: DockerEvent = {
    version: ENVELOPE_VERSION,
    type: "docker_event",
    eventId: `evt_${(++eventCounter).toString(36).padStart(4, "0")}`,
    hostId: c.hostId,
    containerId: c.containerId,
    containerName: c.name,
    image: c.image,
    action,
    timestamp: new Date(at).toISOString(),
  };
  eventLog.push(event);
  return event;
}

function emitEvent(c: WorldContainer, action: DockerAction): void {
  const event = recordEvent(c, action, Date.now());
  eventListeners.forEach((l) => l());
  publish(`events:${c.hostId}`, event);
}

// Seed a believable week of history so the Events screen is not empty on first open.
(function seedEvents(): void {
  const H = 3_600_000;
  const script: [string, string, DockerAction, number][] = [
    ["host_01", "api", "create", 3 * H + 120_000],
    ["host_01", "db-migrate", "create", 3 * H + 90_000],
    ["host_01", "db-migrate", "start", 3 * H + 88_000],
    ["host_01", "db-migrate", "die", 3 * H + 41_000],
    ["host_01", "api", "start", 3 * H + 30_000],
    ["host_01", "worker", "restart", 3 * H + 20_000],
    ["host_prod_eu_02", "api", "restart", 3 * H + 10_000],
    ["host_prod_eu_02", "worker", "restart", 3 * H + 5_000],
    ["host_stg_01", "api", "die", 50 * 60_000],
    ["host_stg_01", "api", "start", 40 * 60_000],
    ["host_stg_01", "mailhog", "stop", 35 * 60_000],
    ["host_01", "thumbnailer", "die", 9 * 60_000],
    ["host_01", "thumbnailer", "start", 9 * 60_000 - 5_000],
    ["host_01", "thumbnailer", "die", 4 * 60_000],
    ["host_01", "thumbnailer", "start", 4 * 60_000 - 5_000],
    ["host_01", "web", "rename", 26 * H],
    ["host_01", "redis", "restart", 21 * 24 * H],
  ];
  script
    .sort((a, b) => b[3] - a[3])
    .forEach(([hostId, name, action, agoMs]) => {
      const c = world.containers(hostId).find((x) => x.name === name);
      if (c) recordEvent(c, action, Date.now() - agoMs);
    });
})();

// The crash-looping container keeps the inventory visibly alive without anyone touching it.
window.setInterval(() => {
  const c = world.allContainers().find((x) => x.profile === "crashloop");
  if (!c || world.host(c.hostId)?.status === "offline") return;
  if (c.state === "restarting") {
    simulate.startContainer(c.hostId, c.containerId);
  } else if (c.state === "running") {
    const p = logProducers.get(logKey(c.hostId, c.containerId));
    if (p) emitLines(p, crashLines());
    world.setContainerState(c.hostId, c.containerId, "restarting");
    emitEvent(c, "die");
  }
}, 9_000);

window.setInterval(() => world.tickHeartbeats(), 5_000);

// ---------------------------------------------------------------- public client
export const realtime = {
  connectionState: (): ConnectionState => connection,
  onConnectionChange(listener: () => void): () => void {
    connectionListeners.add(listener);
    return () => connectionListeners.delete(listener);
  },

  /**
   * Subscribe to a channel. For log channels the first delivery is recent history (the tail),
   * then live batches; both arrive through the same handler, as they do from Centrifugo.
   */
  subscribe(channelName: string, handler: Handler, options: { tailLines?: number } = {}): () => void {
    const sub: Sub = { handler, ready: false };
    const set = subs.get(channelName) ?? new Set<Sub>();
    subs.set(channelName, set);
    set.add(sub);

    const [kind, hostId, containerId] = channelName.split(":") as [string, string, string | undefined];
    let cancelled = false;

    if (kind === "logs" && containerId) {
      const tailLines = options.tailLines ?? 500;
      const p = ensureLogProducer(hostId, containerId, tailLines);
      // Subscribe + StartLogStream round trip. Everything below runs in one task so a live
      // batch can never interleave with the catch-up.
      window.setTimeout(() => {
        if (cancelled) return;
        const c = world.container(hostId, containerId);
        handler({ version: ENVELOPE_VERSION, type: "stream_status", hostId, containerId, streamGeneration: p.generation, status: "connected" });
        const history = p.ring.slice(-tailLines);
        for (let i = 0; i < history.length; i += 100) handler(batchOf(p, history.slice(i, i + 100)));
        if (c && (c.state === "exited" || c.state === "dead")) {
          handler({ version: ENVELOPE_VERSION, type: "stream_status", hostId, containerId, streamGeneration: p.generation, status: "container_stopped" });
        }
        sub.ready = true;
      }, 260);
    } else if (kind === "stats" && containerId) {
      const key = statsKey(hostId, containerId);
      let p = statsProducers.get(key);
      if (p?.stopTimer != null) {
        window.clearTimeout(p.stopTimer);
        p.stopTimer = null;
      }
      if (!p) {
        const producer: StatsProducer = { hostId, containerId, timer: 0, phase: Math.random() * 50, cpu: 0, memDrift: Math.random() * 0.1, stopTimer: null };
        producer.cpu = CURVES[world.container(hostId, containerId)?.profile ?? "job"].cpu;
        producer.timer = window.setInterval(() => {
          const c = world.container(hostId, containerId);
          if (c && isFlowing(c)) publish(key, sample(producer, c, Date.now()));
        }, 1000);
        statsProducers.set(key, (p = producer));
      }
      const producer = p;
      window.setTimeout(() => {
        if (cancelled) return;
        const c = world.container(hostId, containerId);
        // Prototype liberty: real stats are ephemeral (§5.3), so a real tile starts empty and
        // fills from the right. Seeding a minute keeps the first impression representative.
        if (c && isFlowing(c)) for (let i = 60; i >= 1; i--) handler(sample(producer, c, Date.now() - i * 1000));
        sub.ready = true;
      }, 200);
    } else {
      sub.ready = true;
    }

    return () => {
      cancelled = true;
      set.delete(sub);
      if (set.size > 0) return;
      subs.delete(channelName);
      if (kind === "logs") releaseLogProducer(channelName);
      if (kind === "stats") {
        const p = statsProducers.get(channelName);
        if (p && p.stopTimer === null) {
          p.stopTimer = window.setTimeout(() => {
            window.clearInterval(p.timer);
            statsProducers.delete(channelName);
          }, IDLE_GRACE_MS);
        }
      }
    };
  },

  /** Upstream sources currently open — what `active_docker_log_streams` would report. */
  activeSources: (): { logs: number; stats: number } => ({ logs: logProducers.size, stats: statsProducers.size }),

  events: (): DockerEvent[] => eventLog,
  onEvent(listener: () => void): () => void {
    eventListeners.add(listener);
    return () => eventListeners.delete(listener);
  },
};

// ---------------------------------------------------------------- scenarios (prototype panel)
export const simulate = {
  /** Drop the WebSocket. With `recover`, Centrifugo history replays the gap; without, it cannot. */
  dropConnection(ms: number, recover: boolean): void {
    if (connection !== "connected") return;
    recoverable = recover;
    held = [];
    setConnection("reconnecting");
    window.setTimeout(() => {
      setConnection("recovering");
      window.setTimeout(() => {
        const replay = held;
        held = [];
        setConnection("connected");
        replay.forEach(({ channel: name, envelope }) => deliver(name, envelope));
      }, 700);
    }, ms);
  },

  /** The agent's bounded queue overflowed: sequences are skipped and a warning says how many. */
  backpressure(hostId: string, containerId: string, count = 1842): void {
    const p = logProducers.get(logKey(hostId, containerId));
    if (!p) return;
    p.sequence += count;
    publish(logKey(hostId, containerId), {
      version: ENVELOPE_VERSION,
      type: "stream_warning",
      hostId,
      containerId,
      streamGeneration: p.generation,
      reason: "messages_dropped",
      count,
    });
  },

  /** JetStream redelivered a batch the backend had already published (§6.10). */
  redeliver(hostId: string, containerId: string): void {
    const p = logProducers.get(logKey(hostId, containerId));
    if (p?.lastBatch) publish(logKey(hostId, containerId), { ...p.lastBatch, batchId: newBatchId() });
  },

  burst(hostId: string, containerId: string, seconds = 6): void {
    const p = logProducers.get(logKey(hostId, containerId));
    if (p) p.burstUntil = Date.now() + seconds * 1000;
  },

  stopContainer(hostId: string, containerId: string): void {
    const c = world.container(hostId, containerId);
    if (!c || c.state === "exited") return;
    const p = logProducers.get(logKey(hostId, containerId));
    if (p) emitLines(p, [{ stream: "stdout", message: "received SIGTERM, shutting down gracefully" }]);
    world.setContainerState(hostId, containerId, "exited", 0);
    emitEvent(c, "die");
    emitEvent(c, "stop");
    if (p) publish(logKey(hostId, containerId), { version: ENVELOPE_VERSION, type: "stream_status", hostId, containerId, streamGeneration: p.generation, status: "container_stopped" });
  },

  startContainer(hostId: string, containerId: string): void {
    const c = world.container(hostId, containerId);
    if (!c || c.state === "running") return;
    world.setContainerState(hostId, containerId, "running");
    emitEvent(c, "start");
    const p = logProducers.get(logKey(hostId, containerId));
    if (p) {
      rollGeneration(p);
      emitLines(p, startupLines(c.profile));
    }
  },

  restartContainer(hostId: string, containerId: string): void {
    const c = world.container(hostId, containerId);
    if (!c) return;
    const p = logProducers.get(logKey(hostId, containerId));
    if (p) emitLines(p, [{ stream: "stdout", message: "received SIGTERM, shutting down gracefully" }]);
    world.setContainerState(hostId, containerId, "restarting");
    emitEvent(c, "die");
    window.setTimeout(() => {
      emitEvent(c, "restart");
      simulate.startContainer(hostId, containerId);
    }, 1800);
  },

  pauseContainer(hostId: string, containerId: string, paused: boolean): void {
    const c = world.container(hostId, containerId);
    if (!c) return;
    world.setContainerState(hostId, containerId, paused ? "paused" : "running");
    // `pause`/`unpause` are not forwarded by the agent (MVP_SCOPE.md:229), so the mock does not
    // publish an event the real wire never carries.
    world.touch();
  },

  /** Heartbeats stop: degraded first, offline once the expiry passes (§29.3). */
  hostOffline(hostId: string): void {
    world.setHostStatus(hostId, "degraded");
    window.setTimeout(() => {
      if (world.host(hostId)?.status === "degraded") world.setHostStatus(hostId, "offline");
    }, 4000);
  },

  hostOnline(hostId: string): void {
    world.setHostStatus(hostId, "online");
    // A reconnected agent reopens demanded streams under a new generation.
    logProducers.forEach((p) => {
      if (p.hostId === hostId) rollGeneration(p);
    });
  },
};
