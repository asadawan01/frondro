/**
 * Links in a log line (`L1-M5-W10`, 🔶17 (a); `L1_SCOPE.md` §3.5.8; `L1_DESIGN.md` §6.8).
 *
 * Absolute `http://` and `https://` URLs only: no bare domain, no other scheme, and nothing that
 * carries userinfo (D4). A range ends at whitespace, a quote, a backtick, `<`, `>`, a backslash
 * (D12) or a control character, then loses trailing punctuation and unbalanced closers (D11), and
 * must parse as a URL with a host. Pure and total: it never throws. Called per rendered row at
 * render time; nothing is cached (D7, invariant 5). The rule is `specs/spec_L1-M5-W10.md` §6.1.
 */

/** [from, to) in UTF-16 code units of the raw message — the space of Find hits and `ParsedLevel`. */
export type LinkRange = { readonly from: number; readonly to: number; readonly href: string };

/** Candidates examined per message, accepted or not (D3). */
export const MAX_LINK_CANDIDATES = 40;

/** S1: a start right after a letter or digit is part of a word (`xhttps://`, D11). Non-global (G3). */
const WORD_CHAR = /[\p{L}\p{N}]/u;
/** S2: the end set, the backslash included (D12). Tested one code unit at a time; every member is in the BMP. */
const TERMINATOR = /[\s"'`<>\\\p{Cc}]/u;
const TRAILING_PUNCTUATION = ".,;:!?";
/** S3's pairs, matched by position; strings searched, not an object keyed by input. */
const OPENERS = "([{";
const CLOSERS = ")]}";

/** The code point that ends just before `at`, a surrogate pair read whole. */
function codePointBefore(message: string, at: number): string {
  const low = message.charCodeAt(at - 1);
  if (low >= 0xdc00 && low <= 0xdfff && at >= 2) {
    const high = message.charCodeAt(at - 2);
    if (high >= 0xd800 && high <= 0xdbff) return message.slice(at - 2, at);
  }
  return message.charAt(at - 1);
}

/** S1: the scheme's index for the `://` at `k`, or -1 when no start is there. */
function schemeStart(message: string, k: number): number {
  let s = -1;
  if (k >= 5 && message.slice(k - 5, k).toLowerCase() === "https") s = k - 5;
  else if (k >= 4 && message.slice(k - 4, k).toLowerCase() === "http") s = k - 4;
  if (s > 0 && WORD_CHAR.test(codePointBefore(message, s))) return -1;
  return s;
}

/** S3: drop trailing punctuation and unbalanced closers. The bracket counts are taken once (G2). */
function trimmedEnd(message: string, s: number, e: number): number {
  const openers = [0, 0, 0];
  const closers = [0, 0, 0];
  for (let i = s; i < e; i++) {
    const c = message.charAt(i);
    const open = OPENERS.indexOf(c);
    const close = CLOSERS.indexOf(c);
    if (open >= 0) openers[open]! += 1;
    else if (close >= 0) closers[close]! += 1;
  }
  let t = e;
  while (t > s) {
    const c = message.charAt(t - 1);
    const close = CLOSERS.indexOf(c);
    if (TRAILING_PUNCTUATION.includes(c)) t--;
    else if (close >= 0 && closers[close]! > openers[close]!) {
      closers[close]! -= 1;
      t--;
    } else break;
  }
  return t;
}

/** S4: the normalised href, or `null` when the slice is not an http(s) URL with a host and no userinfo. */
function validHref(candidate: string): string | null {
  let u: URL;
  try {
    u = new URL(candidate);
  } catch {
    return null;
  }
  if (u.protocol !== "http:" && u.protocol !== "https:") return null;
  if (u.hostname === "" || u.username !== "" || u.password !== "") return null;
  return u.href;
}

export function findLinks(message: string): LinkRange[] {
  const links: LinkRange[] = [];
  if (!message.includes("://")) return links; // S0
  let examined = 0;
  let k = message.indexOf("://");
  while (k !== -1 && examined < MAX_LINK_CANDIDATES) {
    const s = schemeStart(message, k);
    if (s < 0) {
      k = message.indexOf("://", k + 3); // S5: a rejected start
      continue;
    }
    examined++;
    let e = k + 3; // S2
    while (e < message.length && !TERMINATOR.test(message.charAt(e))) e++;
    const t = trimmedEnd(message, s, e);
    if (t > k + 3) {
      const href = validHref(message.slice(s, t));
      if (href !== null) links.push({ from: s, to: t, href });
    }
    k = message.indexOf("://", e); // S5: resume after the untrimmed end, accepted or not (D4)
  }
  return links;
}
