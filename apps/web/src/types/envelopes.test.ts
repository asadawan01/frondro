import { describe, expect, it } from "vitest";

import type { Envelope, HostStatus, Stats } from "./envelopes";
import {
  ENVELOPE_VERSION,
  EnvelopeType,
  HostStatusReason,
  HostStatusValue,
  REASON_MESSAGES_DROPPED,
  StreamStatusValue,
} from "./envelopes";

// Fixtures written from the Go struct tags in apps/backend/internal/centrifugo/envelope.go.
// They are typed as Envelope, so `tsc --noEmit` is half the proof: a renamed or dropped field
// stops compiling.
const FIXTURES: Envelope[] = [
  {
    version: ENVELOPE_VERSION,
    type: EnvelopeType.LogBatch,
    batchId: "01JB8Z5N0000000000000000",
    hostId: "host_01",
    containerId: "c".repeat(64),
    streamGeneration: "1",
    entries: [
      { sequence: 0, timestamp: "2026-09-17T10:00:00Z", stream: "stdout", message: "started" },
      { sequence: 1, timestamp: "2026-09-17T10:00:00.5Z", stream: "stderr", message: "warned" },
    ],
  },
  {
    version: ENVELOPE_VERSION,
    type: EnvelopeType.Stats,
    hostId: "host_01",
    containerId: "c".repeat(64),
    timestamp: "2026-09-17T10:00:01Z",
    cpuPercent: 12.5,
    memoryUsedBytes: 134_217_728,
    memoryLimitBytes: 2_147_483_648,
    networkRxBytesPerSecond: 1024,
    networkTxBytesPerSecond: 512,
  },
  {
    version: ENVELOPE_VERSION,
    type: EnvelopeType.StreamStatus,
    hostId: "host_01",
    containerId: "c".repeat(64),
    streamGeneration: "1",
    status: StreamStatusValue.ContainerStopped,
  },
  {
    version: ENVELOPE_VERSION,
    type: EnvelopeType.StreamWarning,
    hostId: "host_01",
    containerId: "c".repeat(64),
    streamGeneration: "1",
    reason: REASON_MESSAGES_DROPPED,
    count: 7,
  },
  {
    version: ENVELOPE_VERSION,
    type: EnvelopeType.DockerEvent,
    eventId: "01JB8Z5N1111111111111111",
    hostId: "host_01",
    containerId: "c".repeat(64),
    containerName: "api",
    image: "nginx:1.27",
    action: "die",
    timestamp: "2026-09-17T10:00:03Z",
  },
];

/** Exhaustive narrowing: a seventh envelope type would fail to compile at the `never` default. */
function summarize(envelope: Envelope): string {
  switch (envelope.type) {
    case "log_batch":
      return `log_batch:${envelope.entries.length}`;
    case "stats":
      return `stats:${envelope.cpuPercent}`;
    case "stream_status":
      return `stream_status:${envelope.status}`;
    case "stream_warning":
      return `stream_warning:${envelope.reason}`;
    case "docker_event":
      return `docker_event:${envelope.action}:${envelope.image}`;
    case "host_status":
      return `host_status:${envelope.status}`;
    default: {
      const exhaustive: never = envelope;
      return exhaustive;
    }
  }
}

describe("envelopes", () => {
  // T9 (AC4) — the mirror agrees with envelope.go's constants (`EnvelopeVersion`, the `Type*` and
  // `Status*` sets, `ReasonMessagesDropped`) on every value, narrows on `type`,
  // and carries the D-38 trap: RFC3339Nano trims trailing fractional zeros, so two spellings of
  // one instant are unequal as strings and equal only once parsed.
  it("T9 — constants match envelope.go, the union narrows on type, and timestamps are parsed not compared", () => {
    expect(ENVELOPE_VERSION).toBe(1);
    expect(Object.values(EnvelopeType)).toEqual([
      "log_batch",
      "stats",
      "stream_status",
      "stream_warning",
      "docker_event",
      "host_status",
    ]);
    expect(Object.values(StreamStatusValue)).toEqual([
      "connected",
      "ended",
      "container_stopped",
      "generation_changed",
    ]);
    expect(REASON_MESSAGES_DROPPED).toBe("messages_dropped");

    expect(FIXTURES.map(summarize)).toEqual([
      "log_batch:2",
      "stats:12.5",
      "stream_status:container_stopped",
      "stream_warning:messages_dropped",
      "docker_event:die:nginx:1.27",
    ]);
    for (const fixture of FIXTURES) {
      expect(fixture.version).toBe(ENVELOPE_VERSION);
    }

    const trimmed = "2026-09-17T10:00:00Z";
    const spelled = "2026-09-17T10:00:00.000Z";
    expect(trimmed).not.toBe(spelled);
    expect(Date.parse(trimmed)).toBe(Date.parse(spelled));
  });

  // T-K (MVP-M3-B12 AC5, D1) — the three rates are `number | null`, because the backend
  // publishes an underivable one as null and never as 0 (D-52). `tsc --noEmit` is most of the
  // proof: a consumer that typed them `number` would stop compiling, and one that reads the
  // value has to take the null branch first.
  it("T-K — an unset stats rate is null, and a consumer must handle it rather than read zero", () => {
    const unset: Stats = {
      version: ENVELOPE_VERSION,
      type: EnvelopeType.Stats,
      hostId: "host_01",
      containerId: "c".repeat(64),
      timestamp: "2026-09-17T10:00:02Z",
      cpuPercent: null,
      memoryUsedBytes: 134_217_728,
      memoryLimitBytes: 2_147_483_648,
      networkRxBytesPerSecond: null,
      networkTxBytesPerSecond: null,
    };
    const envelope: Envelope = unset;
    expect(summarize(envelope)).toBe("stats:null");

    const cpu = (s: Stats): string => (s.cpuPercent === null ? "stale" : s.cpuPercent.toFixed(1));
    expect(cpu(unset)).toBe("stale");
    expect(cpu({ ...unset, cpuPercent: 0 })).toBe("0.0");
    expect(cpu({ ...unset, cpuPercent: 12.5 })).toBe("12.5");
    expect([unset.networkRxBytesPerSecond, unset.networkTxBytesPerSecond]).toEqual([null, null]);
  });

  // T-B06 (L1-M2-B06 AC1; D6, D7, D12) — the mirror of envelope.go's HostStatus. The two wire
  // strings are the exact bytes the Go test T1 asserts, so a key the type lacks or adds fails here,
  // and both fixtures widen to Envelope under `tsc`. The domains match Go's declaration order, and a
  // consumer must take the `null` branch before reading a record field.
  it("T-B06 — host_status mirrors envelope.go: nine keys, closed domains, null before a heartbeat", () => {
    const online: HostStatus = {
      version: ENVELOPE_VERSION,
      type: EnvelopeType.HostStatus,
      hostId: "host_01",
      status: HostStatusValue.Online,
      reasons: [],
      lastSeenAt: "2026-10-10T09:00:05.123Z",
      agentId: "agent-host_01",
      agentVersion: "1.4.0",
      clockOffsetMs: -12,
    };
    const unknown: HostStatus = {
      version: ENVELOPE_VERSION,
      type: EnvelopeType.HostStatus,
      hostId: "host_02",
      status: HostStatusValue.Unknown,
      reasons: [],
      lastSeenAt: null,
      agentId: null,
      agentVersion: null,
      clockOffsetMs: null,
    };
    expect(JSON.parse('{"version":1,"type":"host_status","hostId":"host_01","status":"online","reasons":[],"lastSeenAt":"2026-10-10T09:00:05.123Z","agentId":"agent-host_01","agentVersion":"1.4.0","clockOffsetMs":-12}')).toEqual(online);
    expect(JSON.parse('{"version":1,"type":"host_status","hostId":"host_02","status":"unknown","reasons":[],"lastSeenAt":null,"agentId":null,"agentVersion":null,"clockOffsetMs":null}')).toEqual(unknown);
    const envelopes: Envelope[] = [online, unknown];
    expect(envelopes.map(summarize)).toEqual(["host_status:online", "host_status:unknown"]);

    expect(Object.values(HostStatusValue)).toEqual(["unknown", "online", "degraded", "offline"]);
    expect(Object.values(HostStatusReason)).toEqual([
      "heartbeat_late",
      "heartbeat_expired",
      "docker_unreachable",
      "duplicate_agent",
      "clock_skew",
      "publish_errors",
    ]);

    const offset = (h: HostStatus): string => (h.clockOffsetMs === null ? "no heartbeat" : `${String(h.clockOffsetMs)} ms`);
    expect(offset(unknown)).toBe("no heartbeat");
    expect(offset(online)).toBe("-12 ms");
    expect(Date.parse(online.lastSeenAt ?? "")).toBe(Date.UTC(2026, 9, 10, 9, 0, 5, 123));
  });
});
