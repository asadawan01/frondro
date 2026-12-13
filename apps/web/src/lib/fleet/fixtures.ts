import type { Host } from "@/lib/api/types";
import type { HostStatus, HostStatusReasonType, HostStatusValueType } from "@/types/envelopes";

/**
 * Test-only fixtures for the wired `Host` and the `host_status` envelope (`L1-M4-W01`), on the
 * `fake.ts` precedent: no application module imports this file.
 */

const SEEN_AT = "2026-10-11T10:00:00.000Z";

/** One `GET /api/v1/hosts` item with all nine keys; `overrides` replace any of them. */
export function makeHost(hostId: string, overrides: Partial<Omit<Host, "hostId">> = {}): Host {
  return {
    hostId,
    name: `Host ${hostId}`,
    description: "",
    status: "online",
    reasons: [],
    lastSeenAt: SEEN_AT,
    agentId: `agent-${hostId}`,
    agentVersion: "1.0.0",
    clockOffsetMs: 0,
    ...overrides,
  };
}

/** One `host_status` envelope as the backend publishes it on `events:<hostId>`. */
export function hostStatusData(hostId: string, status: HostStatusValueType, reasons: HostStatusReasonType[] = []): HostStatus {
  return { version: 1, type: "host_status", hostId, status, reasons, lastSeenAt: SEEN_AT, agentId: `agent-${hostId}`, agentVersion: "1.0.0", clockOffsetMs: 0 };
}
