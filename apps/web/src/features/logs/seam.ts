/**
 * The backfill seam (`MVP-M5-W13` D1, D2, D14): the overlap index built from one tail reply, which
 * `LogStore.admit` consults for every live entry until the seam closes.
 *
 * The join cannot end when the tail response arrives. The first viewer's `tail=500` replay rides
 * JetStream → Centrifugo asynchronously, can land after the response, and shares no sequence with
 * it (`MVP-M5-A14` D10). So a live entry is dropped while the seam is open if it is a reply twin,
 * or if it is stamped strictly before the reply's oldest line (the horizon). The seam closes on
 * the first live entry stamped more than `SEAM_CLOSE_MARGIN_NS` past `until`; the margin absorbs
 * json-file's microsecond stdout/stderr disorder.
 *
 * Invariant 5: bounded by the reply (≤ 5,000 entries), and discarded at close or by the next
 * backfill for the same source.
 *
 * `TwinIndex` (`L1-M9-W18` D6) applies the same matching rule where a history page meets the
 * window's own rows; `Seam` itself is untouched by it.
 */

import { parseTimestampNanos } from "@/lib/timestamp";
import type { LogEntry, LogStream } from "@/types/envelopes";

import type { EntryRow } from "./logStore";

export const SEAM_CLOSE_MARGIN_NS = 1_000_000_000n;

/** `keep`, `drop`, or the backfill row a cut twin upgrades in place (D14). */
export type SeamVerdict = "keep" | "drop" | EntryRow;

export type SeamEntry = { ns: bigint; stream: LogStream; message: string; row: EntryRow | null };

type Candidate = { message: string; row: EntryRow | null };

export class Seam {
  /** `"<ns>|<stream>"` → unconsumed reply entries. The key is the decimal nanoseconds (D2). */
  private readonly index = new Map<string, Candidate[]>();
  private readonly horizon: bigint | null = null;
  private readonly closeAfter: bigint;
  private remaining = 0;
  private isClosed = false;

  constructor(reply: readonly SeamEntry[], untilNs: bigint) {
    for (const entry of reply) {
      const key = `${entry.ns}|${entry.stream}`;
      const candidates = this.index.get(key);
      if (candidates === undefined) this.index.set(key, [{ message: entry.message, row: entry.row }]);
      else candidates.push({ message: entry.message, row: entry.row });
      this.remaining++;
      if (entry.ns !== 0n && (this.horizon === null || entry.ns < this.horizon)) this.horizon = entry.ns;
    }
    this.closeAfter = untilNs + SEAM_CLOSE_MARGIN_NS;
  }

  judge(entry: LogEntry): SeamVerdict {
    if (this.isClosed) return "keep";
    const ns = parseTimestampNanos(entry.timestamp) ?? 0n;
    if (ns > this.closeAfter) {
      this.isClosed = true;
      this.index.clear();
      this.remaining = 0;
      return "keep";
    }
    const key = `${ns}|${entry.stream}`;
    const candidates = this.index.get(key);
    if (candidates !== undefined) {
      // Exact first, one-for-one: an epoch (ts 0) line merges only this way (D14).
      const exact = candidates.findIndex((candidate) => candidate.message === entry.message);
      if (exact >= 0) {
        this.consume(key, candidates, exact);
        return "drop";
      }
      // A cut or an unflagged EOF partial (A14 R6) is a prefix of its live twin.
      const prefix = ns === 0n ? -1 : candidates.findIndex((candidate) => entry.message.startsWith(candidate.message));
      if (prefix >= 0) {
        const { row } = candidates[prefix] as Candidate;
        this.consume(key, candidates, prefix);
        return row ?? "drop";
      }
    }
    // Older than anything the reply holds: the first viewer's replay reaching back past its window.
    if (ns !== 0n && this.horizon !== null && ns < this.horizon) return "drop";
    return "keep";
  }

  /** Unconsumed candidates. */
  get size(): number {
    return this.remaining;
  }

  get closed(): boolean {
    return this.isClosed;
  }

  private consume(key: string, candidates: Candidate[], at: number): void {
    candidates.splice(at, 1);
    if (candidates.length === 0) this.index.delete(key);
    this.remaining--;
  }
}

type Twin = { message: string; cut: boolean };

/**
 * `L1-M9-W18` D6: the window's own rows, keyed like `Seam` (`ns|stream`), consumed one-for-one, so
 * an archive line the window already shows is dropped where a history page meets it. Built and
 * dropped within one store call; bounded by the rows given (≤ `HISTORY_SEAM_SCAN_ROWS`).
 */
export class TwinIndex {
  private readonly index = new Map<string, Twin[]>();
  private remaining = 0;

  /** Cursorless entries only; an epoch (`ns 0`) or unparsable row is never a twin. */
  constructor(rows: readonly EntryRow[]) {
    for (const row of rows) {
      const ns = parseTimestampNanos(row.at);
      if (ns === null || ns === 0n) continue;
      const key = `${ns}|${row.stream}`;
      const twin = { message: row.message, cut: row.cut === true };
      const twins = this.index.get(key);
      if (twins === undefined) this.index.set(key, [twin]);
      else twins.push(twin);
      this.remaining++;
    }
  }

  /** Exact message first; else a `cut` row whose message prefixes `message`. Consumes the match. */
  take(ns: bigint, stream: LogStream, message: string): boolean {
    const key = `${ns}|${stream}`;
    const twins = this.index.get(key);
    if (twins === undefined) return false;
    let at = twins.findIndex((twin) => twin.message === message);
    if (at < 0) at = twins.findIndex((twin) => twin.cut && message.startsWith(twin.message));
    if (at < 0) return false;
    twins.splice(at, 1);
    if (twins.length === 0) this.index.delete(key);
    this.remaining--;
    return true;
  }

  get size(): number {
    return this.remaining;
  }
}
