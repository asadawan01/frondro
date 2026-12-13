import { describe, expect, it } from "vitest";

import { formatBytes, formatBytesIn, formatLogTime, formatRate, logTimeParts, stickyByteUnit, type ClockPrefs } from "./format";

/**
 * `formatLogTime` is the single conversion point between the UTC transport (arch §43) and the
 * viewer's wall clock, and it had no coverage at all before `MVP-M4-W08`.
 *
 * Vitest pins no timezone, so a hard-coded local expectation would pass only in the author's zone
 * (G1). The UTC arms therefore carry fixed strings, and the local arms assert the *conversion
 * rule* instead: a local rendering is the UTC rendering of the same instant shifted by the
 * viewer's own offset.
 */

/** Every field distinct and every one needing a pad, including a three-digit `.042`. */
const INSTANT = Date.parse("2026-09-22T05:07:09.042Z");
const shifted = (iso: string): number => Date.parse(iso);
const offsetMs = (ms: number): number => new Date(ms).getTimezoneOffset() * 60_000;

/** All eight `ClockPrefs` combinations. */
const ALL_MODES: ClockPrefs[] = [false, true].flatMap((hour12) => [false, true].flatMap((utc) => [false, true].map((showDate) => ({ hour12, utc, showDate }))));

describe("formatLogTime", () => {
  // W27 (AC3; dated by L1-M5-W09 AC4, D1, D7) — the format `L1_DESIGN.md` §6.4 names,
  // `YYYY-MM-DD HH:mm:ss.SSS` viewer-local, with 12-hour and date-off as the permitted variants.
  // The 12-hour arm's real risk is the meridiem boundary — midnight and noon both map to 12 — and
  // the padding is what keeps a monospaced gutter from jittering as the clock rolls over.
  it("W27 — renders YYYY-MM-DD HH:mm:ss.SSS in every clock mode, converting to viewer-local from UTC", () => {
    const utc: { prefs: ClockPrefs; ms: number; expected: string; why: string }[] = [
      { prefs: { hour12: false, utc: true, showDate: true }, ms: INSTANT, expected: "2026-09-22 05:07:09.042", why: "24-hour UTC, every field padded" },
      { prefs: { hour12: true, utc: true, showDate: true }, ms: INSTANT, expected: "2026-09-22 05:07:09.042 AM", why: "12-hour UTC carries a meridiem suffix" },
      { prefs: { hour12: true, utc: true, showDate: true }, ms: shifted("2026-09-22T00:07:09.042Z"), expected: "2026-09-22 12:07:09.042 AM", why: "midnight is 12 AM, not 00 AM" },
      { prefs: { hour12: true, utc: true, showDate: true }, ms: shifted("2026-09-22T12:07:09.042Z"), expected: "2026-09-22 12:07:09.042 PM", why: "noon is 12 PM, not 00 PM" },
      { prefs: { hour12: true, utc: true, showDate: true }, ms: shifted("2026-09-22T13:07:09.042Z"), expected: "2026-09-22 01:07:09.042 PM", why: "13 is 01 PM, padded" },
      { prefs: { hour12: false, utc: true, showDate: true }, ms: shifted("2026-09-22T13:07:09.042Z"), expected: "2026-09-22 13:07:09.042", why: "…and stays 13 in 24-hour mode" },
      { prefs: { hour12: false, utc: true, showDate: false }, ms: INSTANT, expected: "05:07:09.042", why: "date off drops the date run" },
      { prefs: { hour12: true, utc: true, showDate: false }, ms: shifted("2026-09-22T12:07:09.042Z"), expected: "12:07:09.042 PM", why: "…in 12-hour mode too" },
    ];
    for (const row of utc) expect(formatLogTime(row.ms, row.prefs), row.why).toBe(row.expected);

    // The conversion rule itself (arch §43 `:2692`): local is the same instant read in the
    // viewer's own offset, date included. Derived, never a literal, so it holds in every zone.
    for (const { hour12, showDate } of ALL_MODES.filter((mode) => !mode.utc)) {
      const local = formatLogTime(INSTANT, { hour12, utc: false, showDate });
      expect(local, "the browser converts UTC to the viewer's local time").toBe(formatLogTime(INSTANT - offsetMs(INSTANT), { hour12, utc: true, showDate }));
      expect(local).toMatch(new RegExp(`^${showDate ? String.raw`\d{4}-\d{2}-\d{2} ` : ""}${String.raw`\d{2}:\d{2}:\d{2}\.\d{3}`}${hour12 ? " (?:AM|PM)" : ""}$`));
      const parts = logTimeParts(INSTANT, { hour12, utc: false, showDate });
      expect(parts.time.slice(9, 12), "milliseconds are three digits, zero-padded").toBe(String(new Date(INSTANT).getMilliseconds()).padStart(3, "0"));
      expect(parts.date === null, "the date run is null exactly when the date is off").toBe(!showDate);
      expect(parts.date === null ? parts.time : `${parts.date} ${parts.time}`, "the row's two runs join to the formatted string").toBe(local);
    }
  });

  // W28 (AC3; re-widened by L1-M5-W09 D8) — the one case that stops a `timestamp_unix_nano = 0`
  // line rendering as a 1970 wall clock (D-33, `envelope.go:322-329`, `MVP-M4-W08` D5). The
  // placeholder is as wide as a real reading under the same prefs, so the gutter never jumps.
  it("W28 — an absent or malformed timestamp renders a same-width placeholder, never a 1970 reading", () => {
    for (const prefs of ALL_MODES) {
      const expected = `${prefs.showDate ? "---------- " : ""}${prefs.hour12 ? "--:--:--.--- --" : "--:--:--.---"}`;
      for (const ms of [0, Number.NaN, Number.POSITIVE_INFINITY]) {
        const rendered = formatLogTime(ms, prefs);
        const why = `${String(ms)} in ${JSON.stringify(prefs)}`;
        expect(rendered, why).toBe(expected);
        expect(rendered, `${why}: the gutter keeps its width`).toHaveLength(formatLogTime(INSTANT, prefs).length);
        expect(rendered, `${why}: no digit, and no meridiem letters`).not.toMatch(/\d|AM|PM/);
        expect(logTimeParts(ms, prefs).date, why).toBe(prefs.showDate ? "----------" : null);
      }
    }
  });

  // W09-F1 (L1-M5-W09 AC4; D14) — the date follows the zone, not the transport. Instants built from
  // local fields have a known local reading in every zone; the year boundary rolls year, month and
  // day at once, and no zone has a DST transition at local midnight on 1 January.
  it("W09-F1 — the date rolls at local midnight, follows UTC when chosen, and the two zones differ where the offset does", () => {
    const after = new Date(2027, 0, 1, 0, 0, 0, 0).getTime();
    const before = after - 1;
    const local = { hour12: false, utc: false, showDate: true };
    expect(formatLogTime(after, local)).toBe("2027-01-01 00:00:00.000");
    expect(formatLogTime(before, local), "one millisecond earlier is the previous year").toBe("2026-12-31 23:59:59.999");
    expect(formatLogTime(after, { ...local, hour12: true }), "local midnight in 12-hour time").toBe("2027-01-01 12:00:00.000 AM");

    const iso = (ms: number): string => new Date(ms).toISOString();
    for (const ms of [before, after]) expect(formatLogTime(ms, { ...local, utc: true }), "UTC reads the transport's own date and time").toBe(`${iso(ms).slice(0, 10)} ${iso(ms).slice(11, 23)}`);
    if (new Date(after).getTimezoneOffset() !== 0) {
      expect(formatLogTime(after, local), "the date follows the zone, not the transport").not.toBe(formatLogTime(after, { ...local, utc: true }));
    }
  });
});

const MiB = 1024 ** 2;
const GiB = 1024 ** 3;

/** What a live tile renders for a sequence: the unit is carried from sample to sample. */
function tile(values: number[], start: number | null = null): string[] {
  let unit = start;
  return values.map((v) => {
    unit = stickyByteUnit(unit, v);
    return formatBytesIn(v, unit);
  });
}

describe("stable byte units", () => {
  // S4 (MVP-M4-W09 T4, AC4) — "units do not jitter between consecutive samples". A reading
  // hovering at 1 GiB must change unit at most once and never flip back; a real fall (below 90 %
  // of the unit's floor) must still step down, or 5 MB/s → 200 B/s would read "0.0 GB". And the
  // per-value `formatBytes`/`formatRate` stay exactly as their Roadmap callers see them (D8).
  it("S4 — a boundary-straddling sequence changes unit once, a real fall steps down, and formatBytes is unchanged", () => {
    const rows: { why: string; start: number | null; values: number[]; expected: string[] }[] = [
      { why: "straddling 1 GiB changes unit once and never flips back", start: null, values: [1023 * MiB, 1025 * MiB, 1023 * MiB, 1025 * MiB], expected: ["1023 MB", "1.0 GB", "1.0 GB", "1.0 GB"] },
      { why: "at or above 90 % of the GB floor holds GB", start: 3, values: [0.93 * GiB], expected: ["0.9 GB"] },
      { why: "below 90 % steps down to the natural unit", start: 3, values: [0.5 * GiB], expected: ["512 MB"] },
      { why: "zero is zero, in any unit", start: 2, values: [0], expected: ["0 B"] },
      { why: "the first sample takes its natural unit", start: null, values: [2048], expected: ["2.0 KB"] },
    ];
    for (const row of rows) expect(tile(row.values, row.start), row.why).toEqual(row.expected);

    expect(formatBytes(1023 * MiB)).toBe("1023 MB");
    expect(formatBytes(1025 * MiB)).toBe("1.0 GB");
    expect(formatRate(2048)).toBe("2.0 KB/s");
  });
});
