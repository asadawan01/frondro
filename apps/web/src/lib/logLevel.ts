/**
 * The level of one log line, read from the line itself (`L1-M5-W08`, 🔶16; `L1_SCOPE.md` §3.5.8).
 *
 * A fixed precedence: a JSON level key, then a logfmt level key, then a delimited token in the
 * line's header, else no level. Never the Docker stream — there is no stream parameter — and never
 * a word in the message body. Pure and total: it never throws. `LogStore` calls it once per
 * admitted entry and caches the result on the row, so it leaves the buffer with its row (D1,
 * invariant 5). The grammar is `specs/spec_L1-M5-W08.md` §6.2; the aliases are §6.3.
 */

export type LogLevel = "error" | "warn" | "info" | "debug" | "trace";

/**
 * The level and where its word sits in the raw line, as [from, to), for the tint.
 * from === -1 (and to === -1) when the word cannot be located (JSON only, §6.2 J4).
 */
export type ParsedLevel = { readonly level: LogLevel; readonly from: number; readonly to: number };

const HEADER_WINDOW = 160;
const HEADER_MAX_TOKENS = 8;
const LOGFMT_WINDOW = 1024;
const JSON_MAX = 65_536;

/** §6.3. Info-like words (`log`, `notice`, `success`, …) are deliberately absent: they would only widen false positives (D4). */
const TABLE: Record<LogLevel, readonly string[]> = {
  error: ["error", "err", "eror", "fatal", "ftl", "panic", "dpanic", "crit", "critical", "alert", "emerg", "emergency"],
  warn: ["warn", "warning", "wrn"],
  info: ["info", "inf"],
  debug: ["debug", "dbg", "dbug"],
  trace: ["trace", "trc"],
};
/** A `Map`, not an object: a token such as `[constructor]` must not reach `Object.prototype`. */
const ALIASES = new Map<string, LogLevel>();
for (const level of Object.keys(TABLE) as LogLevel[]) for (const word of TABLE[level]) ALIASES.set(word, level);

const normalise = (word: string): LogLevel | undefined => ALIASES.get(word.toLowerCase());

/** pino and bunyan: 10 trace … 60 fatal; anything below 10 has no level. */
function numericLevel(n: number): LogLevel | undefined {
  if (n >= 50) return "error";
  if (n >= 40) return "warn";
  if (n >= 30) return "info";
  if (n >= 20) return "debug";
  if (n >= 10) return "trace";
  return undefined;
}

const isSpace = (code: number): boolean => code === 32 || (code >= 9 && code <= 13);
const ALPHA_RUN = /^[A-Za-z]+/;

// ---- J — JSON, final once the line opens with `{`
const JSON_KEYS = ["level", "lvl", "severity", "levelname"] as const;
/** Non-global, so no `lastIndex` survives between rows (G3). */
const JSON_KEY_AT: Record<(typeof JSON_KEYS)[number], RegExp> = { level: /"level"\s*:\s*"?/, lvl: /"lvl"\s*:\s*"?/, severity: /"severity"\s*:\s*"?/, levelname: /"levelname"\s*:\s*"?/ };

function fromJson(m: string, last: number): ParsedLevel | null {
  if (m.charCodeAt(last) !== 0x7d || m.length > JSON_MAX) return null;
  let value: unknown;
  try {
    value = JSON.parse(m);
  } catch {
    return null;
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  for (const key of JSON_KEYS) {
    if (!Object.hasOwn(value, key)) continue;
    // The first key present decides, even when its value is not a level (J3).
    const raw = (value as Record<string, unknown>)[key];
    let level: LogLevel | undefined;
    let word = "";
    if (typeof raw === "string") {
      word = ALPHA_RUN.exec(raw)?.[0] ?? "";
      level = word === "" ? undefined : normalise(word);
    } else if (typeof raw === "number" && Number.isFinite(raw)) {
      level = numericLevel(raw);
      word = String(raw);
    }
    if (level === undefined) return null;
    // J4: `JSON.parse` keeps the last duplicate key and the regex finds the first, so the span is
    // trusted only when the raw text there really is the word (G2).
    const at = JSON_KEY_AT[key].exec(m);
    if (at !== null) {
      const from = at.index + at[0].length;
      if (m.startsWith(word, from)) return { level, from, to: from + word.length };
    }
    return { level, from: -1, to: -1 };
  }
  return null;
}

// ---- the header tokenizer (H1), shared by L1 and H
type Token = { text: string; at: number; end: number };
/** Sticky, with `lastIndex` set before every `exec`, so no state crosses rows (G3). */
const TOKEN = /\s*(\[[^\]]*\]|<[^>]*>|\S+)/y;

function nextToken(s: string, from: number): Token | null {
  TOKEN.lastIndex = from;
  const match = TOKEN.exec(s);
  const text = match?.[1];
  if (match === null || text === undefined) return null;
  const end = match.index + match[0].length;
  return { text, at: end - text.length, end };
}

const BRACKET_LEVEL = /^(?:\[\s*([A-Za-z]+)\s*\]|<\s*([A-Za-z]+)\s*>)$/;
const COLON_LEVEL = /^([A-Za-z]+):/;
const ALPHA = /^[A-Za-z]+$/;
const CAPS = /^[A-Z]+$/;
const KLOG = /^[IWEF]\d{4}$/;
const KLOG_TIME = /^\d{2}:\d{2}:\d{2}(?:\.\d+)?$/;
const KLOG_LEVEL: Readonly<Record<string, LogLevel>> = { I: "info", W: "warn", E: "error", F: "error" };
const NUMERIC = /^[+-]?\d[\d:.,/#+\-TZ]*$/;
const SEPARATOR = /^(?:\||-{1,3})$/;
const ZONE = /^[A-Z]{2,5}$/;

const spanOf = (token: Token, word: string, offset: number, level: LogLevel): ParsedLevel => ({ level, from: token.at + offset, to: token.at + offset + word.length });

/** H2 step 1: the five delimited forms, each only with an alias from §6.3. */
function levelToken(token: Token, index: number, prev: Token | null, next: Token | null): ParsedLevel | null {
  const t = token.text;
  const bracket = BRACKET_LEVEL.exec(t);
  const inner = bracket?.[1] ?? bracket?.[2];
  if (inner !== undefined) {
    const level = normalise(inner);
    if (level) return spanOf(token, inner, t.indexOf(inner), level);
  }
  const colon = COLON_LEVEL.exec(t)?.[1];
  if (colon !== undefined) {
    const level = normalise(colon);
    if (level) return spanOf(token, colon, 0, level);
  }
  if (prev?.text === "|" && next?.text === "|" && ALPHA.test(t)) {
    const level = normalise(t);
    if (level) return spanOf(token, t, 0, level);
  }
  if (CAPS.test(t)) {
    const level = normalise(t);
    if (level) return spanOf(token, t, 0, level);
  }
  const letter = t[0];
  if (index === 0 && letter !== undefined && KLOG.test(t) && next !== null && KLOG_TIME.test(next.text)) {
    const level = KLOG_LEVEL[letter];
    if (level) return spanOf(token, letter, 0, level);
  }
  return null;
}

/** H3: what may precede the level in a header — groups, numbers and times, separators, a zone. */
function isStructural(t: string, prev: string | undefined): boolean {
  const first = t[0];
  const last = t[t.length - 1];
  if (t.length >= 2 && ((first === "[" && last === "]") || (first === "<" && last === ">"))) {
    const inner = BRACKET_LEVEL.exec(t);
    const word = inner?.[1] ?? inner?.[2];
    return word === undefined || normalise(word) === undefined;
  }
  if (NUMERIC.test(t) || SEPARATOR.test(t)) return true;
  return prev !== undefined && ZONE.test(t) && NUMERIC.test(prev) && prev.includes(":") && !ALIASES.has(t.toLowerCase());
}

// ---- L — logfmt, only on a logfmt-shaped line
const PAIR_START = /^[A-Za-z_][\w.-]*=/;
const KEY = /[A-Za-z_][\w.-]*=/y;
const LOGFMT_KEYS = new Set(["level", "lvl", "severity"]);

function fromLogfmt(m: string): ParsedLevel | null {
  const s = m.length > LOGFMT_WINDOW ? m.slice(0, LOGFMT_WINDOW) : m;
  // L1: past any leading structural tokens, the first token must be a `key=value` pair.
  let prev: string | undefined;
  let token = nextToken(s, 0);
  while (token !== null && isStructural(token.text, prev)) {
    prev = token.text;
    token = nextToken(s, token.end);
  }
  if (token === null || !PAIR_START.test(token.text)) return null;
  // L2: a quote-aware scan of pairs, left to right.
  let i = token.at;
  while (i < s.length) {
    while (i < s.length && isSpace(s.charCodeAt(i))) i++;
    if (i >= s.length) break;
    KEY.lastIndex = i;
    const key = KEY.exec(s)?.[0];
    if (key === undefined) {
      while (i < s.length && !isSpace(s.charCodeAt(i))) i++;
      continue;
    }
    i += key.length;
    let from = i;
    let to: number;
    if (s.charCodeAt(i) === 0x22) {
      from = i + 1;
      let j = from;
      while (j < s.length && s.charCodeAt(j) !== 0x22) j += s.charCodeAt(j) === 0x5c ? 2 : 1;
      if (j >= s.length) return null; // an unterminated quote ends the scan
      to = j;
      i = j + 1;
    } else {
      while (i < s.length && !isSpace(s.charCodeAt(i))) i++;
      to = i;
    }
    // L3: the first level key decides; an unrecognised value yields nothing.
    if (LOGFMT_KEYS.has(key.slice(0, -1))) {
      const word = ALPHA_RUN.exec(s.slice(from, to))?.[0];
      const level = word === undefined ? undefined : normalise(word);
      return word !== undefined && level !== undefined ? { level, from, to: from + word.length } : null;
    }
  }
  return null;
}

// ---- H — the line's header
function fromHeader(m: string): ParsedLevel | null {
  const s = m.length > HEADER_WINDOW ? m.slice(0, HEADER_WINDOW) : m;
  let prev: Token | null = null;
  let token = nextToken(s, 0);
  for (let index = 0; token !== null && index < HEADER_MAX_TOKENS; index++) {
    // One token of lookahead beyond the walk, for the pipe and klog forms.
    const next = nextToken(s, token.end);
    const hit = levelToken(token, index, prev, next);
    if (hit) return hit;
    if (!isStructural(token.text, prev?.text)) return null;
    prev = token;
    token = next;
  }
  return null;
}

/** The fixed precedence of L1_SCOPE.md §3.5.8 (🔶16). Pure, total, never throws, no stream input. */
export function parseLevel(message: string): ParsedLevel | null {
  // J1: index scans rather than `trim()`, which would allocate per line (G1).
  let first = 0;
  while (first < message.length && isSpace(message.charCodeAt(first))) first++;
  if (message.charCodeAt(first) === 0x7b) {
    let last = message.length - 1;
    while (last > first && isSpace(message.charCodeAt(last))) last--;
    return fromJson(message, last);
  }
  return fromLogfmt(message) ?? fromHeader(message);
}
