/**
 * Wire timestamps at their full precision (`MVP-M5-W13` D2).
 *
 * The backend renders every log timestamp with Go's `RFC3339Nano` (`envelopes.ts:11-13`), which
 * trims trailing fractional zeros, so two spellings of one instant are unequal as strings and
 * must never be string-compared. `Date.parse` is only millisecond-precise, and the backfill seam
 * needs nanoseconds to tell two lines written within one millisecond apart. Hence a `bigint`:
 * never put one on a row or in React state, because `JSON.stringify` throws on it.
 */

/** UTC only, 1–9 fractional digits. V8's `Date.parse` accepts 10 digits and offsets, so the regex is the guard. */
const RFC3339_UTC = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/;

/** UTC RFC3339Nano → epoch nanoseconds, or `null` for anything else. The epoch itself is `0n`. */
export function parseTimestampNanos(value: string): bigint | null {
  const match = RFC3339_UTC.exec(value);
  const whole = match?.[1];
  if (whole === undefined) return null;
  const ms = Date.parse(`${whole}Z`);
  if (!Number.isFinite(ms)) return null;
  return BigInt(ms) * 1_000_000n + BigInt((match?.[2] ?? "").padEnd(9, "0"));
}

/** `L2-M3-W06` D1: upper-case `T`/`Z`, an offset `±HH:MM` (a form-decoded `+` arrives as a space), 1–9 fractional digits. */
const LOGS_AT = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d{1,9})?(Z|[+\- ](?:[01]\d|2[0-3]):[0-5]\d)$/;
/** `time.Unix(0, MaxInt64)`, the backend's upper bound for `at` (`history.go:88`). */
const MAX_NS = 9_223_372_036_854_775_807n;

/** `L2-M3-W06` D1: the first `?logsAt=` value as the UTC RFC3339Nano spelling the history relay accepts, or `null`. */
export function logsAtInstant(value: string | null): string | null {
  const m = value === null ? null : LOGS_AT.exec(value);
  if (m === null) return null;
  const whole = m[1] ?? "";
  const frac = m[2] ?? "";
  const zone = m[3] ?? "Z";
  const base = Date.parse(`${whole}Z`);
  // V8 rolls 2026-02-30 and 24:00 over to the next day (spec §7 F6); the backend refuses both (F7).
  if (!Number.isFinite(base) || new Date(base).toISOString().slice(0, 19) !== whole) return null;
  const sign = zone === "Z" ? 0 : zone.startsWith("-") ? -1 : 1; // " " is a form-decoded "+"
  const offsetMin = sign * (Number(zone.slice(1, 3)) * 60 + Number(zone.slice(4, 6)));
  const utc = `${new Date(base - offsetMin * 60_000).toISOString().slice(0, 19)}${frac}Z`;
  const ns = parseTimestampNanos(utc); // null for a year outside 0000–9999 after the shift
  return ns !== null && ns >= 0n && ns <= MAX_NS ? utc : null;
}
