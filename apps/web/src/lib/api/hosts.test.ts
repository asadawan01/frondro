import { describe, expect, it } from "vitest";

import { makeHost } from "@/lib/fleet/fixtures";

import { asHost, hostsFromBody } from "./hosts";
import type { Host } from "./types";

describe("REST host narrowing", () => {
  // W01-N1 (AC3, AC8) — D14 on `GET /api/v1/hosts`: every item becomes exactly the nine wire keys
  // or nothing, the closed status/reason domains degrade rather than throw, and the list is
  // deduped first-wins (D6) — the server layout feeds this straight into the fleet's membership.
  it("W01-N1 — narrows each host to nine keys totally, drops unusable items, dedupes first-wins", () => {
    const valid = makeHost("host_01", { status: "degraded", reasons: ["heartbeat_late", "publish_errors"] });
    const narrowed = asHost({ ...valid, region: "eu" });
    expect(narrowed).toEqual(valid);
    expect(Object.keys(narrowed ?? {}).sort()).toEqual(Object.keys(valid).sort());

    const rows: [string, Record<string, unknown>, Partial<Host>][] = [
      ["an out-of-domain status", { status: "melting", reasons: ["clock_skew"] }, { status: "unknown", reasons: [] }],
      ["no status at all", { status: undefined }, { status: "unknown", reasons: [] }],
      ["an unknown reason, order kept", { reasons: ["publish_errors", "toString", "heartbeat_late"] }, { reasons: ["publish_errors", "heartbeat_late"] }],
      ["reasons not an array", { reasons: "heartbeat_late" }, { reasons: [] }],
      ["wrongly typed record fields", { lastSeenAt: 12, agentId: {}, agentVersion: false }, { lastSeenAt: null, agentId: null, agentVersion: null }],
      ["a non-finite clock offset", { clockOffsetMs: Number.POSITIVE_INFINITY }, { clockOffsetMs: null }],
      ["a string clock offset", { clockOffsetMs: "5" }, { clockOffsetMs: null }],
      ["no name or description", { name: 3, description: null }, { name: "host_01", description: "" }],
    ];
    for (const [why, patch, expected] of rows) {
      expect(asHost({ ...valid, ...patch }), why).toEqual({ ...valid, ...expected });
    }

    const second = makeHost("host_02");
    expect(
      hostsFromBody({ version: 1, hosts: [valid, { ...valid, name: "impostor" }, { name: "no id" }, { ...second, hostId: "" }, second, null] }),
      "items without a hostId are dropped, and a duplicate loses to the first",
    ).toEqual([valid, second]);
    expect(hostsFromBody({ version: 1, hosts: [] })).toEqual([]);
    for (const body of [null, 42, "x", {}, { hosts: "nope" }, { version: 1, containers: [] }]) {
      expect(() => hostsFromBody(body)).not.toThrow();
      expect(hostsFromBody(body), JSON.stringify(body)).toBeNull();
    }
  });
});
