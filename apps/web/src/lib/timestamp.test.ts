import { describe, expect, it } from "vitest";

import { FIXTURE_LINKS } from "./api/sreFake";
import { logsAtInstant, parseTimestampNanos } from "./timestamp";

describe("parseTimestampNanos", () => {
  // BF2 (MVP-M5-W13 AC2; D2) — the seam's key. Go's RFC3339Nano trims trailing zeros, so equal
  // instants must parse equal; two lines 1 ns apart must not, where `Date.parse` cannot tell them
  // apart; and only UTC with at most nine fractional digits is an instant, whatever V8 tolerates.
  it("BF2 — keeps the nanoseconds Date.parse loses, equates Go's trimmed spellings, and accepts only UTC RFC 3339", () => {
    const whole = parseTimestampNanos("2027-01-15T08:00:00Z");
    expect(whole, "no fraction is whole seconds").toBe(BigInt(Date.parse("2027-01-15T08:00:00Z")) * 1_000_000n);
    expect(parseTimestampNanos("2027-01-15T08:00:00.5Z")).toBe(parseTimestampNanos("2027-01-15T08:00:00.500000000Z"));
    expect(parseTimestampNanos("2027-01-15T08:00:00.5Z")).toBe((whole ?? 0n) + 500_000_000n);

    const a = "2027-01-15T08:00:00.123456789Z";
    const b = "2027-01-15T08:00:00.12345679Z"; // one nanosecond later, as Go spells it
    expect(Date.parse(a), "milliseconds cannot separate them").toBe(Date.parse(b));
    expect((parseTimestampNanos(b) ?? 0n) - (parseTimestampNanos(a) ?? 0n)).toBe(1n);

    expect(parseTimestampNanos("1970-01-01T00:00:00Z"), "Docker gave no timestamp").toBe(0n);

    for (const bad of ["2027-01-15T08:00:00.1234567890Z", "2027-01-15T10:00:00+02:00", "", "2027-01-15T08:00:00", "2027-13-45T08:00:00Z", "garbage"]) {
      expect(parseTimestampNanos(bad), bad).toBeNull();
    }
  });
});

describe("logsAtInstant", () => {
  // W06-T1 (L2-M3-W06 AC2; D1, G1, G2) — `?logsAt=` hands the viewer only what the backend's `at`
  // accepts, spelt in UTC so the jump can select the line; anything else is absent. Feb 30 and
  // 24:00 are the rows V8 would roll over, so they prove the round-trip guard fires.
  it("W06-T1 — valid instants normalise to their UTC spelling; everything else is null", () => {
    const agentAt = new URLSearchParams(FIXTURE_LINKS.e1.split("?")[1]).get("logsAt");
    const rows: [string | null, string | null][] = [
      [agentAt, "2026-11-27T14:02:11.123456789Z"],
      ["2026-11-27T15:02:11.5+01:00", "2026-11-27T14:02:11.5Z"],
      ["2026-11-27T15:02:11 01:00", "2026-11-27T14:02:11Z"],
      ["2026-01-01T00:30:00+01:00", "2025-12-31T23:30:00Z"],
      ["2026-11-27T14:02:11-00:00", "2026-11-27T14:02:11Z"],
      ["2026-11-27T09:02:11.120-05:00", "2026-11-27T14:02:11.120Z"],
      ["1970-01-01T00:00:00Z", "1970-01-01T00:00:00Z"],
      ["2262-04-11T23:47:16.854775807Z", "2262-04-11T23:47:16.854775807Z"],
      [null, null],
      ["", null],
      ["2026-11-27T14:02:11", null],
      ["2026-11-27t14:02:11Z", null],
      ["2026-11-27T14:02:11z", null],
      ["2026-02-30T00:00:00Z", null],
      ["2026-11-27T24:00:00Z", null],
      ["2026-11-27T23:59:60Z", null],
      ["2026-11-27T14:02:11.1234567890Z", null],
      ["2026-11-27T14:02:11+24:00", null],
      ["2026-11-27T14:02:11+01:60", null],
      ["2026-11-27T14:02:11+0100", null],
      ["1969-12-31T23:59:59.999999999Z", null],
      ["1970-01-01T00:30:00+01:00", null],
      ["2262-04-11T23:47:16.854775808Z", null],
      ["garbage", null],
    ];
    for (const [value, want] of rows) expect(logsAtInstant(value), String(value)).toBe(want);
  });
});
