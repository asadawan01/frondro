/**
 * The history seam's cursor encoder (`L1-M9-W18` D2, D10; W17 D8 left the encoder to W18).
 *
 * B26's cursor is base64url (no padding) over Go's compact `json.Marshal` of `{t, s, o, c}`, and
 * `DecodeCursor` re-encodes and compares (`key.go:104-139`), so only the canonical bytes are
 * accepted: keys in that order, integers in decimal, no spaces. `before` this cursor returns every
 * row at or before `t`, the whole tie group at `t` included (both streams), because `stdout` with
 * `OrdMax` is the largest key at that instant (B26 D1, D-160). `c: ""` names the path container.
 */

/** `key.go:13` `OrdMax`. Below 2^53, so a plain number prints exactly. */
export const ORD_MAX = 4_294_967_295_999;

/** `time.Unix(0, MaxInt64)`: the largest instant a cursor may name. */
export const MAX_T = 9_223_372_036_854_775_807n;

const encode = (json: string): string => btoa(json).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");

/** The maximal key at `t` ns, or `null` when `t` is outside `[0, 2^63 − 1]`. `t` never passes through `Number`. */
export function seamCursor(t: bigint): string | null {
  if (t < 0n || t > MAX_T) return null;
  return encode(`{"t":${t.toString()},"s":"stdout","o":${String(ORD_MAX)},"c":""}`);
}

/** `L1-M9-W19` D11: `before` it is all of C0, newest first. Equals `seamCursor(MAX_T)`. */
export function endCursor(): string {
  return seamCursor(MAX_T) as string;
}

/**
 * `L1-M9-W19` D13: `{t, stderr, 0}`, which is `key.go` `olderBoundary(t)`, the minimum key at `t`:
 * `before` it is every row with a time strictly below `t`. `null` outside `[0, MAX_T]`.
 */
export function floorCursor(t: bigint): string | null {
  if (t < 0n || t > MAX_T) return null;
  return encode(`{"t":${t.toString()},"s":"stderr","o":0,"c":""}`);
}
