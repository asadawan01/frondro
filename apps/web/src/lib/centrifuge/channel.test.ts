import { describe, expect, it } from "vitest";

import { logsChannel, statsChannel } from "./channel";

describe("logsChannel", () => {
  // T1 (AC3) — invariant 4's spirit: the channel is built, never quoted (D16), and it must be
  // byte-identical to what `apps/backend/internal/centrifugo/channel.go:33-37` publishes to.
  // The two sides share no source and no cross-language test (R1), so these exact strings are
  // the mitigation. The full 64-hex id must survive untruncated — a truncation here makes the
  // subscribe miss with no error on either side (channel.go:11-13).
  it("T1 — builds logs:<hostId>:<containerId> for every id shape, never truncating", () => {
    const full = "a".repeat(64);
    const rows = [
      { name: "full 64-hex id", hostId: "host_01", containerId: full },
      { name: "short id", hostId: "host_01", containerId: "a82fd3119b4e" },
      { name: "underscores and dashes", hostId: "host-02_b", containerId: "svc_web-1" },
    ];

    for (const row of rows) {
      expect(logsChannel(row.hostId, row.containerId), row.name).toBe(
        `logs:${row.hostId}:${row.containerId}`,
      );
    }

    // Pinned literally, the way channel.go writes it, so a namespace rename cannot pass quietly.
    expect(logsChannel("host_01", full)).toBe(`logs:host_01:${full}`);
    expect(logsChannel("host_01", full)).toContain(full);
    expect(logsChannel("host_01", full).split(":")[0]).toBe("logs");
  });

  // S1 (MVP-M4-W09 T1, AC2) — the stats twin of T1, against `channel.go:39-43`. Invariant 4's
  // house rule: `statsChannel` is the only spelling of a `stats:` channel in `apps/web`, and a
  // wrong namespace or a truncated id subscribes to a channel nobody publishes to, silently.
  it("S1 — builds stats:<hostId>:<containerId> for every id shape, never truncating", () => {
    const full = "c".repeat(64);
    for (const [hostId, containerId] of [["host_01", full], ["host_01", "a82fd3119b4e"], ["host-02_b", "svc_web-1"]] as const) {
      expect(statsChannel(hostId, containerId), containerId).toBe(`stats:${hostId}:${containerId}`);
    }
    expect(statsChannel("host_01", full).split(":")[0]).toBe("stats");
    expect(statsChannel("host_01", full)).toContain(full);
  });
});
