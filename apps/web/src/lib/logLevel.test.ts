import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { parseLevel, type LogLevel } from "./logLevel";

// The cases of specs/spec_L1-M5-W08.md §10.1 live in one data file, shared with the Go port's
// test (apps/backend/internal/loglevel/loglevel_test.go), so a change to either grammar without the
// other fails one of the two (specs/spec_L1-M6-B17.md D5, D6). This file is the reference reader:
// a row it fails is wrong data. Read with readFileSync, never a JSON import, which would break
// the web image's `next build` (D6).

type Expected = [level: LogLevel | null, word: string | null];
type Row = { message: string; level: LogLevel | null; word: string | null };
type Group = { id: string; title: string; rows: Row[] };

const here = dirname(fileURLToPath(import.meta.url));
const CASES = join(here, "..", "..", "..", "backend", "internal", "loglevel", "testdata", "loglevel_cases.json");
const LEVELS: readonly string[] = ["error", "warn", "info", "debug", "trace"];

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const hasExactly = (v: Record<string, unknown>, keys: readonly string[]): boolean => Object.keys(v).length === keys.length && keys.every((k) => Object.hasOwn(v, k));
const isLevel = (v: unknown): v is LogLevel => typeof v === "string" && LEVELS.includes(v);

function message(v: unknown, fail: (what: string) => Error): string {
  if (typeof v === "string") return v;
  if (!Array.isArray(v) || v.length === 0) throw fail("message is neither a string nor a non-empty list of parts");
  let out = "";
  for (const part of v as unknown[]) {
    if (!isRecord(part) || !hasExactly(part, ["text", "times"])) throw fail("a part's keys are not exactly text and times");
    const { text, times } = part;
    if (typeof text !== "string" || typeof times !== "number" || !Number.isInteger(times) || times < 1) throw fail("a part is not {text: string, times: integer >= 1}");
    out += text.repeat(times);
  }
  return out;
}

/** §6.2's schema, enforced loudly: a broken file fails collection, and no row is ever skipped. */
function load(): Group[] {
  const doc: unknown = JSON.parse(readFileSync(CASES, "utf8"));
  if (!isRecord(doc) || !hasExactly(doc, ["about", "groups"]) || !Array.isArray(doc.groups)) throw new Error("loglevel_cases.json: top-level keys are not exactly about and groups");
  const seen = new Set<string>();
  return (doc.groups as unknown[]).map((g, gi) => {
    if (!isRecord(g) || !hasExactly(g, ["id", "title", "rows"])) throw new Error(`loglevel_cases.json: group ${String(gi)}: keys are not exactly id, title and rows`);
    const { id, title, rows } = g;
    if (typeof id !== "string" || !/^(W08|B17)-P\d+$/.test(id) || seen.has(id)) throw new Error(`loglevel_cases.json: group ${String(gi)}: id ${JSON.stringify(id)} is malformed or repeated`);
    seen.add(id);
    if (typeof title !== "string" || !Array.isArray(rows) || rows.length === 0) throw new Error(`loglevel_cases.json: ${id}: title or rows is malformed`);
    return {
      id,
      title,
      rows: (rows as unknown[]).map((row, i): Row => {
        const fail = (what: string): Error => new Error(`loglevel_cases.json: ${id} row ${String(i)}: ${what}`);
        if (!Array.isArray(row) || row.length !== 3) throw fail("a row is not [message, level, word]");
        const [m, level, word]: unknown[] = row;
        const text = message(m, fail);
        // D7: Go's decoder turns an outer lone surrogate into U+FFFD, so the two readers would differ.
        if (/\p{Cs}/u.test(text)) throw fail("the message holds a lone surrogate");
        if (level !== null && !isLevel(level)) throw fail("level is neither null nor a level name");
        if (word !== null && typeof word !== "string") throw fail("word is neither null nor a string");
        if (level === null && word !== null) throw fail("a row without a level has a word");
        return { message: text, level, word };
      }),
    };
  });
}

/** The level and the word the tint would colour; `null` word when the span is unknown (J4). */
function read(message: string): Expected {
  const parsed = parseLevel(message);
  if (parsed === null) return [null, null];
  return [parsed.level, parsed.from < 0 ? null : message.slice(parsed.from, parsed.to)];
}

describe("parseLevel (L1-M5-W08; cases shared with L1-M6-B17)", () => {
  // W08-P1…P8 and B17-P1…P3 (W08 AC2; B17 AC1, AC2) — every row of the shared file, level and word.
  for (const g of load()) {
    it(`${g.id} — ${g.title}`, () => {
      g.rows.forEach((row, i) => {
        expect(read(row.message), `${g.id} #${String(i)} ${JSON.stringify(row.message).slice(0, 120)}`).toEqual([row.level, row.word]);
      });
    });
  }

  // W08-P8 (AC2; D3) — there is no stream parameter, so a stderr line without a marker cannot be given a level.
  it("W08-P8 (arity) — the stream can never be consulted", () => expect(parseLevel.length).toBe(1));
});
