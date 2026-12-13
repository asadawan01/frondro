import { describe, expect, it } from "vitest";

import { endCursor, floorCursor, seamCursor } from "./historyCursor";

const decoded = (cursor: string | null): string => Buffer.from(cursor ?? "", "base64url").toString("utf8");

describe("seamCursor (L1-M9-W18 H1)", () => {
  // H1 (AC2; D2, §6.4) — the backend's decoder re-encodes and compares, so anything but Go's exact
  // bytes is `invalid_cursor`. The golden vector was produced two ways (spec §7 F7).
  it("H1 — encodes the golden vector byte-exact, keeps all 19 digits of t, and refuses t outside int64", () => {
    const cursor = seamCursor(1_763_805_600_123_456_789n);
    expect(cursor).toBe("eyJ0IjoxNzYzODA1NjAwMTIzNDU2Nzg5LCJzIjoic3Rkb3V0IiwibyI6NDI5NDk2NzI5NTk5OSwiYyI6IiJ9");
    const json = decoded(cursor);
    expect(json).toBe('{"t":1763805600123456789,"s":"stdout","o":4294967295999,"c":""}');
    expect(Object.keys(JSON.parse(json) as object)).toEqual(["t", "s", "o", "c"]);
    expect(cursor, "no padding, URL alphabet").toMatch(/^[A-Za-z0-9_-]+$/);

    expect(seamCursor(2n ** 63n - 1n)).not.toBeNull();
    expect(seamCursor(-1n)).toBeNull();
    expect(seamCursor(2n ** 63n)).toBeNull();
  });

  // W19-H1 (AC2, AC5; D11, D13, §6.1) — the floor key `{t, stderr, 0}` is `olderBoundary(t)` and the
  // end key is the maximal key at MaxInt64; both must be Go's bytes or B26 answers `invalid_cursor`.
  it("W19-H1 — floorCursor and endCursor encode their golden vectors byte-exact and floorCursor refuses t outside int64", () => {
    const floor = floorCursor(1_763_805_600_123_456_789n);
    expect(floor).toBe("eyJ0IjoxNzYzODA1NjAwMTIzNDU2Nzg5LCJzIjoic3RkZXJyIiwibyI6MCwiYyI6IiJ9");
    expect(decoded(floor)).toBe('{"t":1763805600123456789,"s":"stderr","o":0,"c":""}');
    expect(endCursor()).toBe("eyJ0Ijo5MjIzMzcyMDM2ODU0Nzc1ODA3LCJzIjoic3Rkb3V0IiwibyI6NDI5NDk2NzI5NTk5OSwiYyI6IiJ9");
    expect(Object.keys(JSON.parse(decoded(endCursor())) as object)).toEqual(["t", "s", "o", "c"]);
    expect(endCursor()).toBe(seamCursor(2n ** 63n - 1n));
    expect(floorCursor(-1n)).toBeNull();
    expect(floorCursor(2n ** 63n)).toBeNull();
  });
});
