/**
 * The REST surface, faked. Function-for-endpoint with ARCHITECTURE.md §14 so a screen written
 * against this module is written against the real API's shape:
 *
 *   getMe            GET  /api/v1/me
 *   listHosts        GET  /api/v1/hosts
 *   getHost          GET  /api/v1/hosts/:hostId
 *   listContainers   GET  /api/v1/hosts/:hostId/containers
 *   getContainer     GET  /api/v1/hosts/:hostId/containers/:containerId
 *   searchLogs       GET  /api/v1/hosts/:hostId/containers/:containerId/logs   (later, §13)
 *   containerAction  POST /api/v1/hosts/:hostId/containers/:containerId/{start|stop|restart}  (later, §48)
 *
 * Latency is simulated so loading states are visible, and an offline agent answers the way the
 * backend does when Core NATS reports no responder: 503 `host_unavailable` (§5.1).
 */

import { ApiError, type AuditEvent, type Container, type ContainerDetail, type HistoricalLogHit, type Host, type Me, type User } from "@/types/api";

import { ACCOUNTS, auditEvents, users } from "./data";
import { nextLines } from "./logLines";
import { simulate } from "./realtime";
import { toContainer, world } from "./world";

const SESSION_KEY = "porthole.session";

const wait = (min = 140, max = 380): Promise<void> => new Promise((r) => setTimeout(r, min + Math.random() * (max - min)));

function currentUsername(): string | null {
  try {
    return localStorage.getItem(SESSION_KEY);
  } catch {
    return null;
  }
}

export const api = {
  async login(username: string, password: string): Promise<Me> {
    await wait(500, 900);
    const me = ACCOUNTS[username.trim().toLowerCase()];
    if (!me || !password || password === "wrong") throw new ApiError(401, "unauthenticated");
    localStorage.setItem(SESSION_KEY, me.username);
    return me;
  },

  async logout(): Promise<void> {
    localStorage.removeItem(SESSION_KEY);
  },

  /** Prototype convenience: `?as=admin|operator|viewer` on any URL signs in as that account. */
  assumeFromUrl(): void {
    const as = new URLSearchParams(window.location.search).get("as");
    if (as && ACCOUNTS[as]) localStorage.setItem(SESSION_KEY, as);
  },

  /** Synchronous read for first paint; `getMe` is what a real screen would await. */
  sessionSync(): Me | null {
    const username = currentUsername();
    return username ? (ACCOUNTS[username] ?? null) : null;
  },

  async getMe(): Promise<Me> {
    await wait();
    const me = this.sessionSync();
    if (!me) throw new ApiError(401, "unauthenticated");
    return me;
  },

  async listHosts(): Promise<Host[]> {
    await wait();
    return [...world.hosts()];
  },

  async getHost(hostId: string): Promise<Host> {
    await wait();
    const host = world.host(hostId);
    if (!host) throw new ApiError(404, "host_not_found", hostId);
    return host;
  },

  async listContainers(hostId: string): Promise<Container[]> {
    const host = world.host(hostId);
    if (!host) {
      await wait();
      throw new ApiError(404, "host_not_found", hostId);
    }
    if (host.status === "offline") {
      // The request waits out its bounded NATS timeout before giving up.
      await wait(1100, 1400);
      throw new ApiError(503, "host_unavailable", hostId);
    }
    await wait(host.status === "degraded" ? 700 : 140, host.status === "degraded" ? 1100 : 380);
    return world.containers(hostId).map(toContainer);
  },

  async getContainer(hostId: string, containerId: string): Promise<ContainerDetail> {
    await wait();
    const c = world.container(hostId, containerId);
    if (!c) throw new ApiError(404, "not_found", hostId);
    return c;
  },

  // ---------------------------------------------------------------- beyond MVP

  async containerAction(hostId: string, containerId: string, action: "start" | "stop" | "restart" | "kill"): Promise<void> {
    await wait(300, 600);
    if (action === "start") simulate.startContainer(hostId, containerId);
    else if (action === "restart") simulate.restartContainer(hostId, containerId);
    else simulate.stopContainer(hostId, containerId);
  },

  async listUsers(): Promise<User[]> {
    await wait();
    return users;
  },

  async listAudit(): Promise<AuditEvent[]> {
    await wait();
    return auditEvents;
  },

  /** Historical search against the long-term store (§13, Stage E). */
  async searchLogs(params: { query: string; hostId: string | "all"; containerName: string | "all"; stream: "all" | "stdout" | "stderr"; rangeMs: number; limit?: number }): Promise<{ hits: HistoricalLogHit[]; total: number; buckets: { start: number; stdout: number; stderr: number }[]; tookMs: number }> {
    const started = performance.now();
    await wait(450, 900);
    const pool = world
      .allContainers()
      .filter((c) => (params.hostId === "all" || c.hostId === params.hostId) && (params.containerName === "all" || c.name === params.containerName) && c.profile !== "job");
    const now = Date.now();
    const needle = params.query.trim().toLowerCase();
    const hits: HistoricalLogHit[] = [];
    const bucketCount = 48;
    const bucketMs = params.rangeMs / bucketCount;
    const buckets = Array.from({ length: bucketCount }, (_, i) => ({ start: now - params.rangeMs + i * bucketMs, stdout: 0, stderr: 0 }));
    let guard = 0;
    while (pool.length > 0 && hits.length < 1500 && guard++ < 40_000) {
      const c = pool[Math.floor(Math.random() * pool.length)]!;
      // Skew toward "now" and add an incident hump so the histogram has a story.
      const skew = Math.random() < 0.3 ? 0.55 + Math.random() * 0.1 : Math.random();
      const at = now - params.rangeMs * (1 - skew);
      for (const line of nextLines(c.profile, new Date(at))) {
        if (params.stream !== "all" && line.stream !== params.stream) continue;
        if (needle && !line.message.toLowerCase().includes(needle)) continue;
        hits.push({ id: `hit_${hits.length}`, timestamp: new Date(at).toISOString(), hostId: c.hostId, containerId: c.containerId, containerName: c.name, stream: line.stream, message: line.message });
        const b = buckets[Math.min(bucketCount - 1, Math.floor((at - (now - params.rangeMs)) / bucketMs))]!;
        b[line.stream]++;
      }
    }
    hits.sort((a, b) => Date.parse(b.timestamp) - Date.parse(a.timestamp));
    const scale = Math.max(1, Math.round(params.rangeMs / 60_000 / 4));
    buckets.forEach((b) => {
      b.stdout *= scale;
      b.stderr *= scale;
    });
    return { hits: hits.slice(0, params.limit ?? 200), total: hits.length * scale, buckets, tookMs: Math.round(performance.now() - started) };
  },
};
