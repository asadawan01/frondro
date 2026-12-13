import { describe, expect, it, vi } from "vitest";

import type { BackfillOutcome } from "@/lib/api/logTail";
import type { ArchivedContainer, HistoryEntry, HistoryLine, HistoryStartReason, LogPage, LogTailEntry } from "@/lib/api/types";
import { parseTimestampNanos } from "@/lib/timestamp";
import type { LogBatch, StreamStatus, StreamWarning } from "@/types/envelopes";

import { endCursor, seamCursor } from "./historyCursor";
import { BROWSER_LOG_BUFFER_MAX, LogStore, REORDER_WINDOW_BATCHES, REORDER_WINDOW_ENTRIES, clampBufferMax, historyPageLimit, type EntryRow, type MarkerRow } from "./logStore";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);

function batch(generation: string, sequences: number[], batchId = `b-${generation}-${sequences[0] ?? 0}`): LogBatch {
  return {
    version: 1,
    type: "log_batch",
    batchId,
    hostId: HOST,
    containerId: CONTAINER,
    streamGeneration: generation,
    entries: sequences.map((sequence) => ({
      sequence,
      timestamp: new Date(1_800_000_000_000 + sequence * 1000).toISOString(),
      stream: sequence % 5 === 0 ? ("stderr" as const) : ("stdout" as const),
      message: `line ${String(sequence)}`,
    })),
  };
}

const entries = (store: LogStore): EntryRow[] => store.rows.filter((row): row is EntryRow => row.kind === "entry");
/** Live rows only carry a sequence; a backfill row (`sequence: null`) reads as -1 here. */
const sequences = (store: LogStore): number[] => entries(store).map((row) => row.sequence ?? -1);
const markersOf = (store: LogStore, kind: MarkerRow["marker"]): MarkerRow[] => store.rows.filter((row): row is MarkerRow => row.kind === "marker" && row.marker === kind);
const frame = async (): Promise<void> => {
  await new Promise<void>((resolve) => requestAnimationFrame(() => resolve()));
};

describe("LogStore", () => {
  // C1 (AC8) — the ordering guarantee the *Done when* clause names: chronological order within
  // a `streamGeneration` is never violated. Identity is `generation + sequence` (§40), so the
  // three things that could break it are a redelivery (dropped, never reinserted), a gap (marked
  // in place, never back-filled later) and a generation change (a marker, and the sequence
  // restarts at 0 — which is the one case where a *lower* sequence legitimately follows a
  // higher one). An envelope the store does not handle must leave the rows untouched rather
  // than throw, because a throw in the publication handler kills every line after it.
  it("C1 — ingest preserves per-generation order, marks gaps and restarts, and ignores foreign envelopes", () => {
    const store = new LogStore(1000);

    store.ingest(0, batch("gen_a", [0, 1, 2]));
    // A redelivery of 1 and 2 alongside a genuinely new 3.
    store.ingest(0, batch("gen_a", [1, 2, 3], "redelivered"));
    expect(sequences(store)).toEqual([0, 1, 2, 3]);
    expect(store.counters.duplicates).toBe(2);

    // A jump opens a bounded hold rather than a gap — the missing sequences may still be late
    // (§22: surface gaps *when they cannot be recovered*). Two further batches close it, and
    // only then is the loss marked where the jump happened and counted.
    store.ingest(0, batch("gen_a", [7]));
    expect(store.counters.missing, "a hole is not yet a gap while its window is open").toBe(0);
    expect(sequences(store)).toEqual([0, 1, 2, 3]);
    store.ingest(0, batch("gen_a", [8]));
    store.ingest(0, batch("gen_a", [9]));
    expect(store.counters.missing).toBe(3);
    expect(markersOf(store, "gap")).toHaveLength(1);
    const gapAt = store.rows.findIndex((row) => row.kind === "marker" && row.marker === "gap");
    expect(store.rows[gapAt + 1]).toMatchObject({ kind: "entry", sequence: 7 });
    expect(sequences(store)).toEqual([0, 1, 2, 3, 7, 8, 9]);

    // A gap the agent already announced does not get a second marker.
    const warning: StreamWarning = { version: 1, type: "stream_warning", hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_a", reason: "messages_dropped", count: 2 };
    store.ingest(0, warning);
    store.ingest(0, batch("gen_a", [12]));
    expect(store.counters.missing, "an announced skip is not counted as missing twice").toBe(3);
    expect(store.counters.dropped).toBe(2);

    // A new generation restarts the sequence at 0 behind a marker, and that is the only place a
    // lower sequence may follow a higher one.
    store.ingest(0, batch("gen_b", [0, 1]));
    const markerIndex = store.rows.findIndex((row) => row.kind === "marker" && row.marker === "generation");
    expect(markerIndex).toBeGreaterThan(0);
    const after = store.rows.slice(markerIndex).filter((row): row is EntryRow => row.kind === "entry");
    expect(after.map((row) => row.sequence)).toEqual([0, 1]);
    expect(store.generation).toBe("gen_b");
    for (const [name, rows] of [["gen_a", store.rows.slice(0, markerIndex)], ["gen_b", store.rows.slice(markerIndex)]] as const) {
      const ordered = rows.filter((row): row is EntryRow => row.kind === "entry").map((row) => row.sequence ?? -1);
      expect([...ordered].sort((a, b) => a - b), `${name} is out of order`).toEqual(ordered);
    }

    // An envelope this view has no handler for changes nothing and throws nothing.
    const before = store.rows.length;
    const status: StreamStatus = { version: 1, type: "stream_status", hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_b", status: "connected" };
    store.ingest(0, status);
    store.ingest(0, { version: 1, type: "docker_event", eventId: "e1", hostId: HOST, containerId: CONTAINER, containerName: "web", image: "nginx", action: "start", timestamp: new Date().toISOString() });
    // `host_status` carries no containerId and is not a log-view envelope (`L1-M2-B06` D12): no line, no marker, no notification.
    const notified = vi.fn();
    const stop = store.subscribe(notified);
    store.ingest(0, { version: 1, type: "host_status", hostId: HOST, status: "offline", reasons: ["heartbeat_expired"], lastSeenAt: null, agentId: null, agentVersion: null, clockOffsetMs: null });
    stop();
    expect(notified).not.toHaveBeenCalled();
    expect(store.rows.length).toBe(before);
    expect(store.counters.stderr).toBe(entries(store).filter((row) => row.stream === "stderr").length);
  });

  // C2 (AC8, AC2, invariant 5) — every async boundary is bounded, and the browser buffer is
  // where this task is exposed. Three halves matter now. The bound: `max` is a true **ceiling**
  // (W05 D9), never a target the chunked splice is allowed to overshoot. Drop-oldest (§23),
  // because discarding the newest would silently stop the live view. And the chunk: one splice
  // pays for the next `slack` appends, so a full buffer does not splice on every batch.
  it("C2 — the buffer evicts oldest-first, never rises above max, and one splice pays for the next slack appends", () => {
    const max = 500;
    const slack = 200; // min(max(200, 2% of max), max / 2)
    const target = max - slack; // 300 — where a splice lands
    const store = new LogStore(max);
    let peak = 0;
    const observe = (): number => (peak = Math.max(peak, store.rows.length));

    store.ingest(0, batch("gen_a", Array.from({ length: max }, (_, i) => i)));
    observe();
    expect(store.counters.evicted, "nothing is evicted at the ceiling itself").toBe(0);
    expect(store.rows.length).toBe(max);

    // One entry past it splices back to `max - slack`, taking the oldest rows only.
    store.ingest(0, batch("gen_a", [max]));
    observe();
    expect(store.rows.length).toBe(target);
    expect(store.counters.evicted).toBe(max + 1 - target);
    const surviving = sequences(store);
    expect(surviving[0]).toBe(store.counters.evicted);
    expect(surviving.at(-1)).toBe(max);
    expect(surviving).toEqual([...surviving].sort((a, b) => a - b));

    // The chunk: `slack` more appends, one batch each, and not one of them splices.
    for (let i = 1; i <= slack; i++) {
      store.ingest(0, batch("gen_a", [max + i], `b-${String(i)}`));
      observe();
    }
    expect(store.rows.length).toBe(max);
    expect(store.counters.evicted, "a splice per batch is the regression the chunk exists to avoid").toBe(max + 1 - target);

    store.ingest(0, batch("gen_a", [max + slack + 1]));
    observe();
    expect(store.counters.evicted).toBe(2 * (max + 1 - target));
    expect(peak, "rows.length is never observed above the ceiling").toBe(max);

    // Lowering the bound evicts immediately rather than waiting for the next batch.
    store.setMax(100);
    expect(store.rows.length, "min(max(200, 2), 50) keeps the target positive at a small bound").toBe(50);
    expect(store.counters.evicted).toBe(2 * (max + 1 - target) + target - 50);
  });

  // C3 (AC8) — the mechanism behind "renders smoothly at thousands of lines per second". A
  // frame rate is not assertable in jsdom, but the thing that produces it is: the store
  // coalesces through one animation frame, so a burst of batches costs one notification and one
  // render, not one per batch. Losing that is invisible in every other test here — the rows are
  // identical either way — and is exactly what makes a high-throughput stream drop frames.
  it("C3 — many ingests inside one animation frame produce exactly one version bump", async () => {
    const store = new LogStore(50_000);
    const listener = vi.fn();
    const stop = store.subscribe(listener);
    const before = store.getVersion();

    for (let i = 0; i < 50; i++) store.ingest(0, batch("gen_a", [i]));
    expect(listener, "nothing is published inside the frame").not.toHaveBeenCalled();
    expect(store.getVersion()).toBe(before);

    await frame();
    expect(listener).toHaveBeenCalledTimes(1);
    expect(store.getVersion()).toBe(before + 1);
    expect(entries(store)).toHaveLength(50);

    // The next burst gets its own frame, so the coalescing is not a one-shot latch.
    for (let i = 50; i < 60; i++) store.ingest(0, batch("gen_a", [i]));
    await frame();
    expect(listener).toHaveBeenCalledTimes(2);
    expect(store.getVersion()).toBe(before + 2);

    stop();
    store.ingest(0, batch("gen_a", [60]));
    await frame();
    expect(listener, "an unsubscribed listener stops hearing about it").toHaveBeenCalledTimes(2);
  });

  // W1 (AC3) — the piece the prototype did not have. JetStream redelivers a `Nak`ed message
  // after later batches have already been published (§29.6), so a late entry is normal traffic,
  // not corruption. Inside the window it must be *placed*, not counted: the reader sees one
  // ordered stream and no warning about a loss that never happened. Order is the assertion —
  // `rows` in strict sequence — because an entry appended wherever it landed would satisfy a
  // count-only test while rendering the log out of order.
  it("W1 — out-of-order arrivals inside the window are reordered into rows, with no gap and no counter moving", () => {
    const shapes: { name: string; arrivals: number[][] }[] = [
      { name: "one late entry", arrivals: [[0, 1], [3], [2]] },
      { name: "a whole late batch, reversed", arrivals: [[0, 1], [5, 4, 3, 2]] },
      { name: "two interleaved holes", arrivals: [[0], [3], [6], [1, 2, 4, 5]] },
    ];

    for (const shape of shapes) {
      const store = new LogStore(1000);
      for (const arrival of shape.arrivals) store.ingest(0, batch("gen_a", arrival, `b-${arrival.join("_")}`));

      const distinct = new Set(shape.arrivals.flat());
      const seen = sequences(store);
      expect(seen, `${shape.name}: rows are not in sequence order`).toEqual([...distinct].sort((a, b) => a - b));
      expect(markersOf(store, "gap"), `${shape.name}: a repaired hole is not a gap`).toHaveLength(0);
      expect(store.counters.missing, shape.name).toBe(0);
      expect(store.counters.duplicates, `${shape.name}: a late entry is not a redelivery`).toBe(0);
      expect(store.counters.received, shape.name).toBe(distinct.size);
      expect(store.dedupeFootprint().held, `${shape.name}: nothing is left held`).toBe(0);
    }
  });

  // W2 (AC3, D4, D7) — the two edges of the window, which are where "reordered rather than
  // flagged" stops being true. A jump wider than the window can never be repaired by it, so
  // waiting would only delay the truth; a jump inside it is declared only once further traffic
  // proves nothing is coming. And once declared, it stays declared: a sequence arriving after
  // its window closed is a redelivery, not a repair, because `rows` is append-only and a
  // retracted marker would leave `counters.missing` free to move backwards (D7).
  it("W2 — a jump beyond the window is declared at once, one inside it only when the window closes, and never retracted", () => {
    const wide = new LogStore(1000);
    const overWide = REORDER_WINDOW_ENTRIES + 2;
    wide.ingest(0, batch("gen_a", [0]));
    wide.ingest(0, batch("gen_a", [overWide]));
    expect(wide.counters.missing, "wider than the window is unrecoverable on sight").toBe(REORDER_WINDOW_ENTRIES + 1);
    expect(markersOf(wide, "gap")).toHaveLength(1);
    expect(wide.rows.map((row) => (row.kind === "entry" ? row.sequence : row.marker))).toEqual([0, "gap", overWide]);
    expect(wide.dedupeFootprint().held).toBe(0);

    const held = new LogStore(1000);
    held.ingest(0, batch("gen_a", [0, 1, 2]));
    held.ingest(0, batch("gen_a", [10]));
    expect(held.counters.missing, "the hole may still fill").toBe(0);
    expect(held.dedupeFootprint().held).toBe(1);
    for (let i = 0; i < REORDER_WINDOW_BATCHES; i++) {
      expect(markersOf(held, "gap"), "declared before its window closed").toHaveLength(0);
      held.ingest(0, batch("gen_a", [11 + i]));
    }
    expect(held.counters.missing).toBe(7);
    expect(markersOf(held, "gap")).toHaveLength(1);
    const gapAt = held.rows.findIndex((row) => row.kind === "marker" && row.marker === "gap");
    expect(held.rows[gapAt + 1], "the marker sits where the jump happened").toMatchObject({ kind: "entry", sequence: 10 });
    expect(sequences(held)).toEqual([0, 1, 2, 10, 11, 12]);
    expect(held.dedupeFootprint().held).toBe(0);

    // Too late: the window has closed on 3..9, so 5 is a redelivery and the marker stands.
    const rowsBefore = held.rows.length;
    const duplicatesBefore = held.counters.duplicates;
    held.ingest(0, batch("gen_a", [5], "late"));
    expect(held.counters.duplicates).toBe(duplicatesBefore + 1);
    expect(held.rows.length, "rows are append-only").toBe(rowsBefore);
    expect(held.counters.missing, "counters are monotone").toBe(7);
    expect(markersOf(held, "gap"), "a marker once pushed is never removed").toHaveLength(1);
  });

  // W3 (AC2) — the defect this task exists to fix (D-43). Centrifugo replays publications on
  // resubscribe and JetStream redelivers after a backend restart clears its LRU, so the browser
  // sees the same entries twice on a healthy system. The third leg is the shape the old
  // high-water mark could not judge: a replay landing while a forward jump is still held open.
  it("W3 — a replayed batch adds no rows, a partial overlap adds only what is new, and neither disturbs a held window", () => {
    const store = new LogStore(1000);
    store.ingest(0, batch("gen_a", [0, 1, 2]));
    store.ingest(0, batch("gen_a", [0, 1, 2], "replay"));
    expect(sequences(store)).toEqual([0, 1, 2]);
    expect(store.counters.duplicates).toBe(3);
    expect(store.counters.received).toBe(3);

    store.ingest(0, batch("gen_a", [1, 2, 3], "overlap"));
    expect(sequences(store)).toEqual([0, 1, 2, 3]);
    expect(store.counters.duplicates).toBe(5);

    // The D-43 shape: 4 and 5 are already on screen, 8 and 9 are held on a jump, and the replay
    // of 4 and 5 arrives in between. It must add no row and must not disturb what is held.
    store.ingest(0, batch("gen_a", [4, 5]));
    store.ingest(0, batch("gen_a", [8, 9]));
    expect(store.dedupeFootprint().held).toBe(2);
    store.ingest(0, batch("gen_a", [4, 5], "replay-mid-hold"));
    expect(sequences(store)).toEqual([0, 1, 2, 3, 4, 5]);
    expect(store.counters.duplicates).toBe(7);
    expect(store.dedupeFootprint().held, "the held window is untouched by a replay").toBe(2);
    expect(store.counters.missing).toBe(0);
  });

  // W4 (AC2) — the other two parts of the four-part identity (§40). `ingest` is handed a source
  // index by the caller, so the host and container are checked rather than assumed: a publication
  // that reached the wrong subscription must be ignored outright, not counted as a duplicate and
  // not thrown on, because a throw in the publication handler kills every line after it. And two
  // sources are two sequence spaces — the same sequences on both is not a redelivery.
  it("W4 — a foreign hostId or containerId is ignored entirely, and two sources keep independent sequence spaces", () => {
    const store = new LogStore(1000);
    store.ingest(0, batch("gen_a", [0, 1]));
    const before = { rows: store.rows.length, counters: { ...store.counters } };

    store.ingest(0, { ...batch("gen_a", [2, 3], "foreign-host"), hostId: "host_99" });
    store.ingest(0, { ...batch("gen_a", [2, 3], "foreign-container"), containerId: "b".repeat(64) });
    expect(store.rows.length, "no row, and no counter moved").toBe(before.rows);
    expect(store.counters).toEqual(before.counters);

    store.ingest(1, batch("gen_a", [0, 1]));
    expect(store.counters.duplicates, "another source is not a redelivery").toBe(before.counters.duplicates);
    expect(entries(store).filter((row) => row.src === 1).map((row) => row.sequence)).toEqual([0, 1]);
    expect(store.dedupeFootprint().sources).toBe(2);
  });

  // W5 (AC5, invariant 5) — *"the dedupe structure stays bounded over a long session"*, which is
  // the conjunct a reorder window is most likely to break: "hold everything until the missing
  // sequence arrives" grows without limit the moment a sequence is genuinely lost. The footprint
  // must be a function of the source count and nothing else. The second half is invariant 5's
  // other clause — overflow has an explicit policy and a counter, never a silent discard — so
  // every held entry is still admitted when the window is forced shut.
  it("W5 — the dedupe footprint stays bounded across 20,000 entries, and overflow discards nothing", () => {
    const store = new LogStore(200_000);
    const perSource = 10_000;
    const chunk = 100;
    const samples: number[] = [];
    let replayed = 0;

    for (let from = 0; from < perSource; from += chunk) {
      const run = Array.from({ length: chunk }, (_, i) => from + i);
      // The first batch of a generation seeds the prefix; every later one arrives head-last, so
      // both sources are holding at the same time for part of every round.
      const opening = from === 0 ? run : run.slice(2);
      for (const src of [0, 1]) store.ingest(src, batch("gen_a", opening, `b-${src}-${from}-a`));
      samples.push(store.dedupeFootprint().held);
      if (from > 0) for (const src of [0, 1]) store.ingest(src, batch("gen_a", run.slice(0, 2), `b-${src}-${from}-b`));
      if ((from / chunk) % 3 === 0) {
        for (const src of [0, 1]) {
          store.ingest(src, batch("gen_a", run, `b-${src}-${from}-replay`));
          replayed += run.length;
        }
      }
      samples.push(store.dedupeFootprint().held);
    }

    const footprint = store.dedupeFootprint();
    const half = samples.length / 2;
    expect(footprint.sources).toBe(2);
    expect(Math.max(...samples)).toBeLessThanOrEqual(footprint.sources * REORDER_WINDOW_ENTRIES);
    expect(Math.max(...samples.slice(0, half)), "the footprint grows with the entry count").toBe(Math.max(...samples.slice(half)));
    expect(footprint.held).toBe(0);
    expect(store.counters.received).toBe(2 * perSource);
    expect(store.counters.duplicates).toBe(replayed);
    expect(store.counters.missing, "nothing was lost, so nothing is missing").toBe(0);
    expect(entries(store)).toHaveLength(2 * perSource);

    // Overflow: one source holds a full window, then one more entry forces it shut.
    const over = new LogStore(1000);
    over.ingest(0, batch("gen_a", [0]));
    over.ingest(0, batch("gen_a", Array.from({ length: REORDER_WINDOW_ENTRIES }, (_, i) => i + 2), "fills-the-window"));
    expect(over.dedupeFootprint().held).toBe(REORDER_WINDOW_ENTRIES);
    expect(over.counters.missing, "a full window is not yet a loss").toBe(0);

    over.ingest(0, batch("gen_a", [REORDER_WINDOW_ENTRIES + 2], "overflows"));
    expect(over.counters.missing, "the one unrecoverable hole, counted once").toBe(1);
    expect(markersOf(over, "gap")).toHaveLength(1);
    expect(over.dedupeFootprint().held).toBe(0);
    expect(sequences(over), "every held entry was admitted, none discarded").toEqual([0, ...Array.from({ length: REORDER_WINDOW_ENTRIES + 1 }, (_, i) => i + 2)]);
  });

  // W6 (AC4) — generations are independent sequence spaces (§6.4), so a restart back to 0 is a
  // container restarting, not 500 lines lost; treating it as loss would cry wolf on every
  // restart. Two consequences follow. A window still open when the generation ends is flushed
  // in order *before* the marker, since its entries belong to the old space. And a
  // `stream_warning` is a budget against one space only — credited across a boundary it would
  // silently absorb a real gap in the space being watched (D9).
  it("W6 — a generation change is never a gap on either path, and a foreign-generation warning credits no budget", () => {
    const boundary = new LogStore(1000);
    boundary.ingest(0, batch("gen_a", [0, 1]));
    boundary.ingest(0, batch("gen_a", [4]));
    expect(boundary.dedupeFootprint().held).toBe(1);

    boundary.ingest(0, batch("gen_b", [0, 1]));
    const generationAt = boundary.rows.findIndex((row) => row.kind === "marker" && row.marker === "generation");
    const heldEntryAt = boundary.rows.findIndex((row) => row.kind === "entry" && row.sequence === 4);
    expect(heldEntryAt, "the held entry belongs to the old generation and is admitted first").toBeGreaterThan(-1);
    expect(heldEntryAt).toBeLessThan(generationAt);
    expect(boundary.counters.missing, "the old space's hole is counted once, at the boundary").toBe(2);
    expect(markersOf(boundary, "generation")).toHaveLength(1);
    expect(boundary.dedupeFootprint().held).toBe(0);

    // The restart itself: on both paths, a sequence space beginning again at 0 is not a loss.
    const restart = new LogStore(1000);
    restart.ingest(0, batch("gen_a", [0, 1, 2]));
    restart.ingest(0, batch("gen_b", [0, 1]));
    const changed: StreamStatus = { version: 1, type: "stream_status", hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_c", status: "generation_changed" };
    restart.ingest(0, changed);
    restart.ingest(0, batch("gen_c", [0, 1]));
    expect(markersOf(restart, "gap"), "a restart is not a gap").toHaveLength(0);
    expect(restart.counters.missing).toBe(0);
    expect(markersOf(restart, "generation")).toHaveLength(2);
    expect(restart.generation).toBe("gen_c");

    // A warning for another generation is still reported, but it buys no silence here.
    const guard = new LogStore(1000);
    guard.ingest(0, batch("gen_a", [0, 1]));
    const stale: StreamWarning = { version: 1, type: "stream_warning", hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_old", reason: "messages_dropped", count: 5 };
    guard.ingest(0, stale);
    expect(guard.counters.dropped).toBe(5);
    expect(markersOf(guard, "dropped")).toHaveLength(1);

    const jump = REORDER_WINDOW_ENTRIES + 3;
    guard.ingest(0, batch("gen_a", [jump]));
    expect(guard.counters.missing, "a foreign budget must not absorb a real gap").toBe(jump - 2);
    expect(markersOf(guard, "gap")).toHaveLength(1);

    // The control: for the generation being watched, the budget is credited and absorbs the skip.
    guard.ingest(0, { ...stale, streamGeneration: "gen_a", count: 3 });
    guard.ingest(0, batch("gen_a", [jump + 4]));
    expect(guard.counters.missing, "an announced skip in this generation is absorbed").toBe(jump - 2);
    expect(markersOf(guard, "gap")).toHaveLength(1);
  });

  // W8 (AC2, AC3, invariant 5) — the bound arrives from four places now (env, preference, prop,
  // `setMax`) and `clampBufferMax` is the single seam all four pass through. What it defends is
  // narrow and absolute: no input may leave the buffer ungoverned. A `0` or a `NaN` that reached
  // `this.max` unfiltered would evict everything or nothing, and either way `counters.evicted`
  // stops describing reality — which is invariant 5's counter clause, not just its bound clause.
  it("W8 — every bound is clamped to a usable ceiling, in the constructor and in setMax alike", () => {
    const table: { name: string; given: unknown; resolved: number }[] = [
      { name: "zero", given: 0, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "negative", given: -1, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "NaN", given: Number.NaN, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "Infinity", given: Number.POSITIVE_INFINITY, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "a numeric string", given: "50000", resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "undefined", given: undefined, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "far above the ceiling", given: 1e9, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "one above the ceiling", given: 50_001, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "at the ceiling", given: 50_000, resolved: BROWSER_LOG_BUFFER_MAX },
      { name: "below it", given: 25_000, resolved: 25_000 },
      { name: "fractional", given: 1_000.7, resolved: 1_000 },
      { name: "one — no floor, small bounds stay legal", given: 1, resolved: 1 },
    ];
    for (const row of table) expect(clampBufferMax(row.given), row.name).toBe(row.resolved);

    // The constructor routes through it: a `0` bound is the ceiling, not "evict everything".
    const store = new LogStore(0);
    store.ingest(0, batch("gen_a", Array.from({ length: 1_000 }, (_, i) => i)));
    expect(store.rows.length, "a nonsense bound resolves to the ceiling, well above 1,000 rows").toBe(1_000);
    expect(store.counters.evicted).toBe(0);

    store.setMax(Number.NaN);
    expect(store.rows.length).toBe(1_000);
    expect(store.counters.evicted, "so does setMax").toBe(0);

    // Lowering it evicts at once, to the *resolved* value…
    store.setMax(600);
    expect(store.rows.length).toBe(400); // 600 - min(max(200, 12), 300)
    expect(store.counters.evicted).toBe(600);

    // …and raising it past the ceiling does not un-bound the store.
    store.setMax(1e9);
    expect(store.rows.length).toBe(400);
    expect(store.counters.evicted).toBe(600);
  });

  // W9 (rewritten by MVP-M5-W13, AC3; D6) — the tripwire against restoring W05's rule. Every open
  // now backfills, so only `backfill()` knows whether earlier lines are out of reach: a live first
  // sequence above 0 — a late joiner, or a generation joined mid-way — proves nothing any more.
  it("W9 — live sequence numbers never produce a from-here marker", () => {
    const store = new LogStore(1000);
    store.ingest(0, batch("gen_a", [4_812, 4_813]));
    store.ingest(0, batch("gen_a", [4_814]));
    store.ingest(0, batch("gen_b", [0, 1]));
    store.ingest(0, batch("gen_c", [77, 78]));
    expect(markersOf(store, "from-here"), "a late joiner's first line, a witnessed boundary, a generation joined mid-way").toHaveLength(0);
    expect(sequences(store)).toEqual([4_812, 4_813, 4_814, 0, 1, 77, 78]);
    expect(store.counters.backfillFailed).toBe(0);
  });

  // W10 (AC5) — the *Done when*'s "without breaking dedupe". Dedupe state and `rows` are two
  // different things: `lastSequence`, `pending` and the announced-skip budget judge sequences,
  // while `rows` is only what is on screen. Rebuilding any of them from the surviving rows —
  // the obvious-looking simplification — would make an eviction re-admit everything it just
  // dropped and re-declare gaps that were already resolved.
  it("W10 — a head eviction leaves dedupe exact: the budget survives, a hole still fills, an evicted sequence is still a redelivery", () => {
    const store = new LogStore(500);
    store.ingest(0, batch("gen_a", Array.from({ length: 400 }, (_, i) => i)));

    // The agent announces an upstream drop: a budget of 3, which is dedupe state, not a row.
    const warning: StreamWarning = { version: 1, type: "stream_warning", hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_a", reason: "messages_dropped", count: 3 };
    store.ingest(0, warning);

    // Past the ceiling in one batch, so the head is spliced away.
    store.ingest(0, batch("gen_a", Array.from({ length: 201 }, (_, i) => 400 + i), "fill"));
    expect(store.rows.length).toBe(300);
    expect(store.counters.evicted).toBe(302);
    expect(sequences(store)[0], "oldest-first: the newest 300 rows survive").toBe(302);
    expect(markersOf(store, "dropped"), "a marker inside the surviving window is untouched").toHaveLength(1);

    // The announced skip is still credited after the eviction, so it is not re-declared as loss.
    store.ingest(0, batch("gen_a", [604]));
    expect(store.counters.missing, "the expectedSkip budget survived the splice").toBe(0);
    expect(markersOf(store, "gap")).toHaveLength(0);

    // A hole opened after the eviction is judged against `lastSequence`, not against `rows`,
    // and still fills in order.
    store.ingest(0, batch("gen_a", [608], "jump"));
    expect(store.dedupeFootprint().held, "605..607 may still be late").toBe(1);
    store.ingest(0, batch("gen_a", [606, 605, 607], "fills-the-hole"));
    expect(store.counters.missing, "a hole that filled is not a gap").toBe(0);
    expect(markersOf(store, "gap")).toHaveLength(0);
    expect(sequences(store).slice(-5)).toEqual([604, 605, 606, 607, 608]);
    expect(store.dedupeFootprint().held).toBe(0);

    // A redelivery of a sequence that has been evicted from `rows` is still a redelivery.
    const rowsBefore = store.rows.length;
    store.ingest(0, batch("gen_a", [0, 1, 2, 301], "redelivered-after-eviction"));
    expect(store.counters.duplicates).toBe(4);
    expect(store.rows.length, "an evicted sequence may not come back as a new row").toBe(rowsBefore);
    expect(store.counters.received).toBe(606);
  });

  // W11 (AC2, AC5) — `clear()` used to reset `counters.evicted`, which is the one place D-61's
  // "counters are monotone" was untrue. Nothing renders that counter; its only reader is the
  // viewer's head-eviction scroll compensation, which tracks it as a running total. Reset it and
  // the compensation goes silently dead until the count climbs back past its old value — no
  // error, no symptom, just text sliding under the reader again. Monotone is the fix (D5).
  it("W11 — clear() flushes and empties rows but leaves counters.evicted alone, so the next eviction counts on", () => {
    const store = new LogStore(500);
    store.ingest(0, batch("gen_a", Array.from({ length: 600 }, (_, i) => i)));
    expect(store.counters.evicted).toBe(300);

    // Something held when the view goes away is admitted, not discarded silently (invariant 5).
    store.ingest(0, batch("gen_a", [700], "jump"));
    expect(store.dedupeFootprint().held).toBe(1);

    const before = { ...store.counters };
    store.clear();
    expect(store.rows).toHaveLength(0);
    expect(store.dedupeFootprint().held, "nothing stays held against a view that is gone").toBe(0);
    expect(store.counters.evicted, "every LogCounters field is monotone for the life of the store").toBe(before.evicted);
    expect(store.counters.received, "the held entry was admitted, not dropped").toBe(before.received + 1);
    expect(store.counters.missing).toBe(before.missing + 100);

    // The next eviction counts on from the previous total rather than restarting from zero.
    store.ingest(0, batch("gen_a", Array.from({ length: 600 }, (_, i) => 701 + i), "refill"));
    expect(store.rows.length).toBe(300);
    expect(store.counters.evicted).toBe(before.evicted + 300);
  });

  // T14 (MVP-M4-W10 AC4, D3, D-61) — the SDK's `recovered: false` is the indicator's only driver.
  // It carries no count, so one marker goes in at once and the next in-generation jump supplies the
  // number — admitted immediately, because the SDK already said the hole cannot fill and W04's
  // two-batch hold would hide lines on a quiet stream. The flag is one-shot and per generation.
  it("T14 — recoveryFailed declares held lines first, marks once, and makes only the next in-generation jump count at once", () => {
    const gaps = (store: LogStore): string[] => markersOf(store, "gap").map((row) => row.text);
    let seen = { ...new LogStore(1).counters };
    const monotone = (store: LogStore): void => {
      for (const [key, value] of Object.entries(store.counters)) expect(value, key).toBeGreaterThanOrEqual(seen[key as keyof typeof seen]);
      seen = { ...store.counters };
    };

    // (a) three entries held behind a hole of two: W04's marker and count first, then exactly one recovery marker.
    const store = new LogStore(1000);
    store.ingest(0, batch("gen_a", [0, 1, 2]));
    store.ingest(0, batch("gen_a", [5, 6, 7]));
    store.recoveryFailed(0);
    monotone(store);
    expect(gaps(store)).toEqual(["2 lines may be missing", "Reconnected · lines sent while you were away may be missing"]);
    expect(store.rows.at(-1), "the recovery marker sits where the stream resumes").toMatchObject({ kind: "marker", marker: "gap" });
    expect(sequences(store)).toEqual([0, 1, 2, 5, 6, 7]);
    expect(store.counters).toMatchObject({ missing: 2, unrecovered: 1 });

    // (b) the next batch jumps by 7 in the same generation: visible at once, counted exactly, no second marker.
    store.ingest(0, batch("gen_a", [15, 16]));
    monotone(store);
    expect(sequences(store)).toEqual([0, 1, 2, 5, 6, 7, 15, 16]);
    expect(store.counters.missing).toBe(9);
    expect(gaps(store)).toHaveLength(2);
    expect(store.dedupeFootprint().held).toBe(0);

    // (c) a contiguous first entry consumes the flag and counts nothing; a later jump is held per W04.
    const quiet = new LogStore(1000);
    quiet.ingest(0, batch("gen_a", [0, 1]));
    quiet.recoveryFailed(0);
    quiet.ingest(0, batch("gen_a", [2]));
    quiet.ingest(0, batch("gen_a", [6]));
    expect(quiet.counters.missing).toBe(0);
    expect(quiet.dedupeFootprint().held, "the flag was one-shot").toBe(1);

    // (d) a new generation clears it: no count, and the new generation's first jump is held too.
    const restarted = new LogStore(1000);
    restarted.ingest(0, batch("gen_a", [0, 1]));
    restarted.recoveryFailed(0);
    restarted.ingest(0, batch("gen_b", [4, 5]));
    restarted.ingest(0, batch("gen_b", [9]));
    expect(restarted.counters.missing).toBe(0);
    expect(restarted.dedupeFootprint().held).toBe(1);
    expect(gaps(restarted)).toHaveLength(1);
  });
});

/** `MVP-M5-W13`. Docker line `n` renders identically on both paths: same stamp, stream and text. */
const T0 = 1_800_000_000_000; // 2027-01-15T08:00:00Z
const at = (seconds: number): string => new Date(T0 + seconds * 1000).toISOString();
const EPOCH_TS = "1970-01-01T00:00:00Z";
const line = (n: number, over: Partial<LogTailEntry> = {}): LogTailEntry => ({ timestamp: at(n), stream: "stdout", message: `L${String(n)}`, dataTruncated: false, ...over });
const lines = (from: number, to: number): LogTailEntry[] => Array.from({ length: to - from + 1 }, (_, i) => line(from + i));
/** A successful reply; `until` defaults to its newest line, the tightest instant Docker allows. */
const tailOf = (reply: LogTailEntry[], until = reply.at(-1)?.timestamp ?? at(0), truncated = false): BackfillOutcome => ({ ok: true, entries: reply, truncated, until });
/** The same lines as live output, under consecutive sequences from `first`. */
const liveOf = (generation: string, first: number, reply: LogTailEntry[]): LogBatch => ({
  version: 1,
  type: "log_batch",
  batchId: `live-${generation}-${String(first)}`,
  hostId: HOST,
  containerId: CONTAINER,
  streamGeneration: generation,
  entries: reply.map((entry, i) => ({ sequence: first + i, timestamp: entry.timestamp, stream: entry.stream, message: entry.message })),
});
const messages = (store: LogStore): string[] => entries(store).map((row) => row.message);
const shown = (store: LogStore): string[] => store.rows.map((row) => (row.kind === "marker" ? `[${row.marker}]` : row.message));

describe("LogStore backfill (MVP-M5-W13)", () => {
  // BF5 (AC1, AC2; D1, D2) — the seam both ways a view opens. Already open: live output overlaps the
  // reply's tail. First viewer: the agent's own `tail=500` replay arrives as live output, reaching
  // back past the reply's window. Both show every line once, with no marker, and identically. The
  // close carries a 1 s margin, because json-file can deliver a line past `until` ahead of a twin.
  it("BF5 — the seam drops exactly the overlap, the first viewer's replay included, and closes only past until + 1 s", () => {
    const open = new LogStore(1000);
    open.backfill(0, tailOf(lines(1, 5)));
    open.ingest(0, liveOf("gen_a", 4_811, lines(4, 7)));
    expect(messages(open)).toEqual(["L1", "L2", "L3", "L4", "L5", "L6", "L7"]);
    expect(open.counters.duplicates).toBe(2);

    const first = new LogStore(1000);
    first.backfill(0, tailOf(lines(3, 7)));
    first.ingest(0, liveOf("gen_a", 0, lines(1, 7)));
    first.ingest(0, liveOf("gen_a", 7, [line(8)]));
    expect(messages(first), "L1 and L2 fall outside the horizon; L3–L7 are twins").toEqual(["L3", "L4", "L5", "L6", "L7", "L8"]);
    expect(first.counters.duplicates).toBe(7);
    expect(first.dedupeFootprint().held, "the dropped 0–6 still advanced the prefix, so seq 7 is not held").toBe(0);
    expect(first.counters.missing).toBe(0);
    const late = new LogStore(1000);
    late.backfill(0, tailOf(lines(3, 7)));
    late.ingest(0, liveOf("gen_a", 4_812, lines(6, 8)));
    const shape = (store: LogStore): unknown[] => store.rows.map((row) => (row.kind === "marker" ? row.marker : [row.ts, row.stream, row.message]));
    expect(shape(first), "identical whether the stream was already open or not").toEqual(shape(late));

    // Same text at another stamp, and the same millisecond at another nanosecond: distinct lines.
    const near = new LogStore(1000);
    near.backfill(0, tailOf([line(5), line(6, { timestamp: "2027-01-15T08:00:06.123456789Z", message: "x" })], at(7)));
    near.ingest(0, liveOf("gen_a", 0, [line(5, { timestamp: at(5.5) }), line(6, { timestamp: "2027-01-15T08:00:06.12345679Z", message: "x" })]));
    expect(messages(near)).toEqual(["L5", "x", "L5", "x"]);
    expect(near.counters.duplicates).toBe(0);

    // The close: a line just past `until` arrives ahead of L5's twin, which must still drop.
    const closing = new LogStore(1000);
    closing.backfill(0, tailOf(lines(1, 5)));
    expect(closing.seamFootprint()).toBe(5);
    closing.ingest(0, liveOf("gen_a", 0, [line(5.5, { message: "L5b" }), line(5)]));
    expect(messages(closing)).toEqual(["L1", "L2", "L3", "L4", "L5", "L5b"]);
    closing.ingest(0, liveOf("gen_a", 2, [line(7)]));
    expect(closing.seamFootprint(), "an entry past until + 1 s discards the seam").toBe(0);
    closing.ingest(0, liveOf("gen_a", 3, [line(4)]));
    expect(messages(closing).at(-1), "after the close an exact copy is a new line").toBe("L4");
  });

  // BF6 (AC2; D14) — the two ways a reply line differs from its live twin, and the one way identical
  // lines must not merge by position. A cut or an unflagged EOF partial (A14 R6) is a prefix and
  // upgrades its row in place; epoch lines merge one-for-one, never by prefix or by the horizon.
  it("BF6 — a cut or partial twin upgrades its row in place, and epoch lines merge one-for-one", () => {
    const store = new LogStore(1000);
    store.backfill(0, tailOf([line(1, { message: "abc", dataTruncated: true }), line(2, { message: "par" })], at(3)));
    const [cut, partial] = entries(store);
    expect(cut).toMatchObject({ message: "abc", cut: true, sequence: null });
    expect(partial?.cut).toBeUndefined();

    store.ingest(0, liveOf("gen_a", 0, [line(1, { message: "abcdef" }), line(2, { message: "partial line" })]));
    expect(entries(store), "one row per line").toHaveLength(2);
    expect(entries(store)[0], "upgraded in place, so the row keeps its id and its virtualizer key").toBe(cut);
    expect(cut).toMatchObject({ message: "abcdef" });
    expect(cut !== undefined && "cut" in cut, "the upgrade clears the cut flag").toBe(false);
    expect(partial?.message).toBe("partial line");
    expect(store.counters.duplicates).toBe(2);

    const epoch = new LogStore(1000);
    epoch.backfill(0, tailOf([line(0, { timestamp: EPOCH_TS, message: "x" }), line(1)], at(1)));
    const stamped = (message: string): LogTailEntry => line(0, { timestamp: EPOCH_TS, message });
    epoch.ingest(0, liveOf("gen_a", 0, [stamped("xy"), stamped("x"), stamped("x")]));
    expect(messages(epoch), "xy is no prefix twin; the first x merges; the second is its own line").toEqual(["x", "L1", "xy", "x"]);
    expect(epoch.counters.duplicates).toBe(1);
  });

  // W08-L1 (L1-M5-W08 AC7; D1, invariant 5) — the level is cached on the row, parsed at admission on
  // both paths, and re-parsed only when a cut twin replaces the message: the same row object, cut
  // mid-JSON, gains its level from the twin. Nothing else holds it, so it leaves with its row.
  it("W08-L1 — backfill and live rows carry their level from admission, and a cut twin's upgrade re-parses it on the same row", () => {
    const store = new LogStore(1000);
    store.backfill(0, tailOf([line(1, { message: '{"level":"error","msg":"aaa', dataTruncated: true }), line(2, { message: "[WRN] slow" })], at(3)));
    const [cut, warn] = entries(store);
    expect(cut).toMatchObject({ cut: true, level: null });
    expect(warn?.level).toEqual({ level: "warn", from: 1, to: 4 });

    store.ingest(0, liveOf("gen_a", 0, [line(1, { message: '{"level":"error","msg":"aaaa"}' }), line(2, { message: "[WRN] slow" }), line(4, { message: "level=info x" })]));
    expect(entries(store)[0], "upgraded in place").toBe(cut);
    expect(cut?.level?.level, "the twin's message is re-parsed on the same row").toBe("error");
    expect(entries(store).map((row) => row.level?.level ?? null)).toEqual(["error", "warn", "info"]);
  });

  // BF7 (AC3; D6, D15, invariant 5) — the marker belongs to the backfill's outcome and nowhere else:
  // a failure or a truncated first open. Backfill rows sit outside the sequence space and still pass
  // through the buffer's bound.
  it("BF7 — from-here appears only for a failed or truncated backfill, and backfill rows carry no sequence", () => {
    const failed = new LogStore(1000);
    failed.backfill(0, { ok: false, reason: "unavailable" });
    failed.ingest(0, batch("gen_a", [4_812]));
    expect(shown(failed)).toEqual(["[from-here]", "line 4812"]);
    expect((failed.rows[0] as MarkerRow).text).toBe("Earlier lines could not be loaded · new output appears as it arrives");
    expect(failed.counters.backfillFailed).toBe(1);

    const truncated = new LogStore(1000);
    truncated.backfill(0, tailOf(lines(1, 3), at(3), true));
    expect(shown(truncated), "directly above the backfill rows").toEqual(["[from-here]", "L1", "L2", "L3"]);
    expect((truncated.rows[0] as MarkerRow).text).toBe("Showing from here · older lines did not fit in one load");
    expect(entries(truncated).map((row) => row.sequence)).toEqual([null, null, null]);
    expect(truncated.counters.backfillFailed).toBe(0);

    const whole = new LogStore(1000);
    whole.backfill(0, tailOf(lines(1, 3)));
    whole.ingest(0, batch("gen_a", [900, 901]));
    expect(shown(whole)).toEqual(["L1", "L2", "L3", "line 900", "line 901"]);

    const empty = new LogStore(1000);
    empty.backfill(0, tailOf([]));
    expect(empty.rows).toEqual([]);

    const bounded = new LogStore(200);
    bounded.backfill(0, tailOf(lines(1, 300)));
    expect(bounded.counters.evicted, "300 rows against 200 splice back to 200 - 100").toBe(200);
    expect(messages(bounded)[0]).toBe("L201");
  });

  // BF8 (AC5; D3) — Start Receiving and a `running` flip reopen into the same store. A Docker tail
  // has no sequence, so W04 cannot absorb a re-append: only lines newer than the last one shown are
  // appended, the whole reply still seeds the seam, and a reply that no longer reaches back says so.
  it("BF8 — a re-open appends only what is newer than the last line shown, and marks a reply that does not reach back", () => {
    const store = new LogStore(1000);
    store.backfill(0, tailOf(lines(1, 5)));
    store.backfill(0, tailOf(lines(3, 9)));
    expect(shown(store)).toEqual(["L1", "L2", "L3", "L4", "L5", "L6", "L7", "L8", "L9"]);

    // The container restarted meanwhile: its new generation replays L1–L9 into the new seam.
    store.ingest(0, liveOf("gen_b", 0, lines(1, 9)));
    expect(shown(store)).toEqual(["L1", "L2", "L3", "L4", "L5", "L6", "L7", "L8", "L9"]);
    expect(store.counters.duplicates).toBe(9);

    store.backfill(0, tailOf([line(0, { timestamp: EPOCH_TS, message: "no stamp" }), ...lines(20, 24)]));
    expect(shown(store).slice(9), "a hole marker, and no epoch line re-appended").toEqual(["[gap]", "L20", "L21", "L22", "L23", "L24"]);
    expect(markersOf(store, "gap")[0]?.text).toBe("Lines written while this view was not receiving may be missing");
  });
});

// ---- `L1-M9-W18`: scroll-back. B26-shaped fixtures (`types.ts:168-221`).
const record = (id: string, over: Partial<ArchivedContainer> = {}): ArchivedContainer => ({ id, name: "web-1", image: "nginx:1", composeProject: "p", composeService: "web", composeNumber: 1, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: null, ...over });
const hline = (timestamp: string, message: string, over: Partial<HistoryLine> = {}): HistoryLine => ({ kind: "line", timestamp, stream: "stdout", message, dataTruncated: false, level: null, cursor: `cur:${timestamp}:${message}`, containerId: CONTAINER, ...over });
/** Archive copies of Docker line `n` (`line(n)`'s stamp and text). */
const hlines = (from: number, to: number): HistoryLine[] => Array.from({ length: to - from + 1 }, (_, i) => hline(at(from + i), `L${String(from + i)}`));
const pageOf = (entries: HistoryEntry[], over: Partial<LogPage> = {}): LogPage => ({ version: 1, entries, older: "older-next", newer: null, reachedStart: false, startReason: null, candidates: [], scannedTo: null, archiveHorizon: null, container: record(CONTAINER), ...over });
const ns = (timestamp: string): bigint => parseTimestampNanos(timestamp) ?? -1n;
const parity = (id: number): number => Math.abs(id % 2);
/** Every request must exist; a `null` here is the failure. */
function olderOf(store: LogStore): NonNullable<ReturnType<LogStore["olderRequest"]>> {
  const req = store.olderRequest();
  if (req === null) throw new Error("no older request");
  return req;
}

describe("LogStore scroll-back (L1-M9-W18)", () => {
  // S1 (AC2; D2, D6, D9, D23) — the seam page. The tie group at T (both streams), a cut row's
  // prefix twin and a µs-disordered row below the top all come back from `before seamCursor(T)`
  // and must drop one-for-one; a new same-ns line must not. The epoch row at the top is skipped.
  it("S1 — a seam page asks before seamCursor(T), drops exactly the twins, and its ids stripe across the junction", () => {
    const T = "2027-01-15T08:00:10.000000001Z";
    const tie = (message: string, over: Partial<LogTailEntry> = {}): LogTailEntry => ({ timestamp: T, stream: "stdout", message, dataTruncated: false, ...over });
    const store = new LogStore(1000);
    store.marker(0, "ingest-paused", "x"); // id 1 consumed, so the tail starts at id 2 and the block must skip one
    store.clear();
    store.backfill(0, tailOf([line(0, { timestamp: EPOCH_TS, message: "E" }), tie("A"), tie("B", { stream: "stderr" }), tie("cut", { dataTruncated: true }), line(9.999, { timestamp: "2027-01-15T08:00:09.999999Z", message: "D" }), line(11)]));

    const req = olderOf(store);
    expect(req.cursor).toBe(seamCursor(ns(T)));
    expect(req.seamNs).toBe(ns(T));

    const page = pageOf([hline(at(5), "P5"), hline(at(6), "P6"), hline("2027-01-15T08:00:09.999999Z", "D"), hline(T, "A2"), hline(T, "A"), hline(T, "B", { stream: "stderr" }), hline(T, "cut and more")], { archiveHorizon: T });
    expect(store.prepend(page, req)).toBe(true);
    expect(shown(store)).toEqual(["P5", "P6", "A2", "E", "A", "B", "cut", "D", "L11"]);
    expect(store.counters.duplicates, "D, A, B and the cut prefix").toBe(4);
    expect(store.counters.received, "history is not new lines").toBe(6);
    expect(markersOf(store, "archive-behind"), "a twin proves the archive reached T").toHaveLength(0);

    const ids = store.rows.map((row) => row.id);
    expect(ids.slice(0, 3)).toEqual([-3, -2, -1]);
    expect(parity(ids[2] as number)).not.toBe(parity(ids[3] as number));
    expect(entries(store).slice(0, 3).every((row) => row.sequence === null && row.cursor !== undefined)).toBe(true);
    expect(store.historyLoaded).toBe(true);
  });

  // S2 (AC2, AC5; D9, D14, D21) — where the next page starts, and when a page is stale.
  it("S2 — the edge follows older, stops at each start reason, re-derives from a divider after head eviction, and a stale page changes nothing", () => {
    // Each reason: a stop marker on top with its reason and candidates, then no further request.
    const texts: string[] = [];
    for (const reason of ["container-start", "retention", "archive-start", "ambiguous-predecessor"] as HistoryStartReason[]) {
      const store = new LogStore(1000);
      store.backfill(0, tailOf(lines(100, 110)));
      const candidates = reason === "ambiguous-predecessor" ? [record("c".repeat(64)), record("d".repeat(64))] : [];
      store.prepend(pageOf(hlines(90, 95), { older: null, reachedStart: true, startReason: reason, candidates }), olderOf(store));
      const top = store.rows[0] as MarkerRow;
      expect(top.marker, reason).toBe("history-start");
      expect(top.start, reason).toEqual({ reason, candidates });
      expect(store.olderRequest(), reason).toBeNull();
      texts.push(top.text);
    }
    expect(new Set(texts).size, "four distinct stop texts").toBe(4);

    // `older` is the next cursor; a divider on top after head eviction gives its own.
    const store = new LogStore(1000);
    store.backfill(0, tailOf(lines(1000, 1699)));
    store.prepend(pageOf([...hlines(500, 700), { kind: "divider", olderCursor: "div-older", newerCursor: "div-newer", container: record("e".repeat(64)) }, ...hlines(701, 710)], { older: "o1" }), olderOf(store));
    const req = olderOf(store);
    expect(req).toMatchObject({ cursor: "o1", seamNs: null });
    const before = store.rows.length; // 912
    store.ingest(0, liveOf("gen_a", 0, lines(2000, 2000 + (1001 - before) - 1)));
    expect(store.counters.evicted, "one splice of 201: the 201 rows above the divider").toBe(201);
    expect((store.rows[0] as MarkerRow).marker).toBe("divider");
    const after = store.rows.map((row) => row.id);
    expect(store.prepend(pageOf(hlines(400, 499)), req), "asked before the head moved").toBe(false);
    expect(store.rows.map((row) => row.id)).toEqual(after);
    expect(store.olderRequest()).toMatchObject({ cursor: "div-older", seamNs: null });

    store.historyStale();
    expect(store.olderRequest()).toBeNull();
    const off = new LogStore(1000);
    off.backfill(0, tailOf(lines(1, 3)));
    off.historyOff();
    expect(shown(off)[0]).toBe("[history-off]");
    expect(off.olderRequest()).toBeNull();
  });

  // S3 (AC4, AC8; D1, D21, invariant 5) — the bound at both ends. Before any page nothing differs
  // (C5's oldest-first); after one, the end farther from the reader goes, and the newest end detaches.
  it("S3 — eviction is oldest-first before history and far-end after it, and the bound holds after every call", () => {
    const bounded = (store: LogStore): void => expect(store.rows.length).toBeLessThanOrEqual(store.bound);

    const plain = new LogStore(1000);
    plain.backfill(0, tailOf(lines(1, 1000)));
    plain.setFocus(plain.rows[0]?.id ?? null);
    plain.ingest(0, liveOf("gen_a", 0, [line(1001)]));
    expect(plain.counters.evicted, "no history: the focus is ignored").toBe(201);
    expect(plain.detached).toBe(false);
    bounded(plain);

    expect(historyPageLimit(300)).toBe(75);
    const top = new LogStore(300);
    top.backfill(0, tailOf(lines(1, 300)));
    const oldTop = top.rows[0]?.id;
    top.setFocus(top.rows[10]?.id ?? null);
    top.prepend(pageOf(hlines(-75, -1), { archiveHorizon: at(1000) }), olderOf(top));
    bounded(top);
    expect(top.counters.evictedNewest, "375 rows splice back to 150 from the newest end").toBe(225);
    expect(top.counters.evicted).toBe(0);
    expect(top.detached).toBe(true);
    expect(top.rows[75]?.id, "a full page plus the slack never reaches the old top row").toBe(oldTop);

    const low = new LogStore(300);
    low.backfill(0, tailOf(lines(1, 200)));
    low.prepend(pageOf(hlines(-10, -1), { older: "o1", archiveHorizon: at(1000) }), olderOf(low));
    low.setFocus(low.rows[180]?.id ?? null);
    low.ingest(0, liveOf("gen_a", 0, lines(201, 300)));
    bounded(low);
    expect(low.counters.evicted, "focus in the lower half: the oldest end").toBe(160);
    expect(low.detached).toBe(false);
    const topRow = low.rows[0] as EntryRow;
    expect(low.olderRequest(), "the edge is derived again from the new top").toMatchObject({ cursor: seamCursor(ns(topRow.at)), seamNs: ns(topRow.at) });
    low.setFocus(null);
    low.ingest(0, liveOf("gen_a", 100, lines(301, 460)));
    bounded(low);
    expect(low.counters.evicted, "following: the oldest end").toBe(320);
    expect(low.counters.evictedNewest).toBe(0);
  });

  // S4 (AC4, AC8; D12, D20) — detached, every arrival is counted in one integer and kept nowhere;
  // dedupe still advances, so a redelivery stays a duplicate. Clear View ends it.
  it("S4 — a detached store appends nothing yet keeps counting and deduping, and clear() ends detach", () => {
    const store = new LogStore(300);
    store.backfill(0, tailOf(lines(1, 300)));
    store.setFocus(store.rows[10]?.id ?? null);
    store.prepend(pageOf(hlines(-75, -1), { archiveHorizon: at(1000) }), olderOf(store));
    expect(store.detached).toBe(true);
    const rows = store.rows.slice();
    const { received, evictedNewest, evicted } = store.counters;

    store.ingest(0, liveOf("gen_a", 0, lines(400, 404)));
    store.ingest(0, { version: 1, type: "stream_status", hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_a", status: "container_stopped" });
    store.backfill(0, tailOf(lines(500, 502)));
    expect(store.rows).toEqual(rows);
    expect(store.counters.received - received, "five live lines and three tail lines").toBe(8);
    expect(store.counters.evictedNewest - evictedNewest, "…plus the stopped and re-open hole markers").toBe(10);
    expect(store.isStopped(), "a suppressed marker's own state still moves").toBe(true);
    store.ingest(0, liveOf("gen_a", 0, lines(400, 404)));
    expect(store.counters.duplicates, "a redelivery is still a duplicate").toBe(5);

    store.clear();
    expect(store.detached).toBe(false);
    expect(store.historyLoaded).toBe(false);
    expect(store.counters.evicted, "evicted survives (D-62)").toBe(evicted);
    // `lastAt` never passed L300: a re-open's lines after it are appended, behind the hole marker.
    store.backfill(0, tailOf(lines(350, 352)));
    expect(shown(store)).toEqual(["[gap]", "L350", "L351", "L352"]);
    expect(store.olderRequest(), "the edge is derived from what is shown").toMatchObject({ seamNs: ns(at(350)) });
  });

  // S5 (AC5; D25) — the behind marker: only on a seam page, only when no twin proves the archive
  // reached T, and always the block's last row, between the archive and the tail.
  it("S5 — the behind marker follows the horizon and the twins, and sits at the bottom of a seam page only", () => {
    const T = at(100);
    const table: { horizon: string | null; twin: boolean; text: string | null }[] = [
      { horizon: "2027-01-15T08:01:37.5Z", twin: false, text: "The archive is 3 s behind · lines from just before here are not archived yet" },
      { horizon: "2027-01-15T08:01:37.5Z", twin: true, text: null },
      { horizon: T, twin: false, text: null },
      { horizon: null, twin: false, text: "This container's newest lines are not archived yet" },
    ];
    for (const { horizon, twin, text } of table) {
      const store = new LogStore(1000);
      store.backfill(0, tailOf(lines(100, 110)));
      const page = pageOf([...hlines(90, 95), ...(twin ? [hline(T, "L100")] : [])], { archiveHorizon: horizon });
      store.prepend(page, olderOf(store));
      const behind = markersOf(store, "archive-behind");
      expect(behind.map((row) => row.text), JSON.stringify({ horizon, twin })).toEqual(text === null ? [] : [text]);
      if (text !== null) expect(shown(store).slice(6, 8)).toEqual(["[archive-behind]", "L100"]);
      store.prepend(pageOf(hlines(80, 85), { archiveHorizon: null }), olderOf(store));
      expect(markersOf(store, "archive-behind"), "a cursor page never adds one").toHaveLength(behind.length);
    }
  });

  // S6 (AC7; D13) — Fill from archive: [A, B] brackets the recovery gap, twins at both edges drop,
  // a short page continues from `newer`, and the marker itself never changes.
  it("S6 — a fill asks after seamCursor(A − 1n), inserts A..B before the marker without twins, continues a partial, and never edits the marker", () => {
    const store = new LogStore(1000);
    store.ingest(0, liveOf("gen_a", 0, lines(0, 9)));
    store.recoveryFailed(0);
    store.ingest(0, liveOf("gen_a", 20, lines(20, 29)));
    const marker = markersOf(store, "gap")[0] as MarkerRow;
    const { text } = marker;
    const { missing, unrecovered } = store.counters;

    const first = store.fillRequest(marker.id);
    expect(first).toEqual({ markerId: marker.id, cursor: seamCursor(ns(at(9)) - 1n), fromNs: ns(at(9)), toNs: ns(at(20)) });
    if (first === null) return;
    expect(store.fill(pageOf(hlines(9, 12), { newer: "n1" }), first)).toBe(true);
    expect(marker.fill).toEqual({ state: "partial", filled: 3, newer: "n1" });
    const next = store.fillRequest(marker.id);
    expect(next?.cursor, "a partial fill continues from newer").toBe("n1");
    if (next === null) return;
    expect(store.fill(pageOf(hlines(13, 21), { newer: null }), next)).toBe(true);
    expect(shown(store)).toEqual([...Array.from({ length: 20 }, (_, i) => `L${String(i)}`), "[gap]", ...Array.from({ length: 10 }, (_, i) => `L${String(20 + i)}`)]);
    expect(marker.fill).toEqual({ state: "done", filled: 10, newer: null });
    expect(store.fillRequest(marker.id), "done").toBeNull();
    expect(marker.text).toBe(text);
    expect(store.counters).toMatchObject({ missing, unrecovered });
    expect(store.historyLoaded).toBe(true);

    const edge = new LogStore(1000);
    edge.ingest(0, liveOf("gen_a", 0, lines(0, 3)));
    edge.recoveryFailed(0);
    const lone = markersOf(edge, "gap")[0] as MarkerRow;
    expect(edge.fillRequest(lone.id), "no entry below the marker").toBeNull();
    edge.ingest(0, liveOf("gen_a", 10, [line(10)]));
    const req = edge.fillRequest(lone.id);
    expect(req).not.toBeNull();
    edge.clear();
    if (req !== null) expect(edge.fill(pageOf(hlines(4, 9)), req), "the marker is gone").toBe(false);
  });
});

// ---- `L1-M9-W19`: filter and context windows (§6.2).
const keep = (row: EntryRow): boolean => row.message.startsWith("keep");
const status = (generation: string, value: StreamStatus["status"]): StreamStatus => ({ version: 1, type: "stream_status", hostId: HOST, containerId: CONTAINER, streamGeneration: generation, status: value });
const divider = (older: string, newer: string): HistoryEntry => ({ kind: "divider", olderCursor: older, newerCursor: newer, container: record("e".repeat(64)) });
function newerOf(store: LogStore): NonNullable<ReturnType<LogStore["newerRequest"]>> {
  const req = store.newerRequest();
  if (req === null) throw new Error("no newer request");
  return req;
}

describe("LogStore windows over history (L1-M9-W19)", () => {
  // W19-S1 (AC2, AC3; D10, D24, D-65(c), invariant 5) — a filter window is main's own rows, the same
  // objects, and main's one tap feeds it every later row that matches, plus markers, from all three
  // append paths; nothing else reaches it or is counted. Its own prepends number below every id.
  it("W19-S1 — derive shares main's row objects, the tap feeds it matches and markers only, a second derive replaces the tap, and its prepends number below every seeded id", () => {
    const main = new LogStore(1000);
    main.backfill(0, tailOf([line(10, { message: "keep a" }), line(11, { message: "drop b" }), line(12, { message: "keep c" })]));
    main.prepend(pageOf([hline(at(5), "keep old"), hline(at(6), "drop old")]), olderOf(main));
    main.marker(0, "ingest-paused", "x");
    const seeded = main.rows.filter((row) => row.kind === "marker" || keep(row));
    const d = main.derive({ match: keep, endWhenEmpty: false });
    expect(d.kind).toBe("filter");
    expect(d.rows).toHaveLength(seeded.length);
    d.rows.forEach((row, i) => expect(row, `row ${String(i)}: the same object`).toBe(seeded[i]));

    main.ingest(0, liveOf("gen_a", 0, [line(13, { message: "keep d" }), line(14, { message: "drop e" })]));
    main.backfill(0, tailOf([line(13, { message: "keep d" }), line(14, { message: "drop e" }), line(15, { message: "keep f" }), line(16, { message: "drop g" })]));
    main.ingest(0, status("gen_a", "container_stopped"));
    expect(shown(d)).toEqual(["keep old", "[archive-behind]", "keep a", "keep c", "[ingest-paused]", "keep d", "keep f", "[stopped]"]);
    expect(d.rows.at(-3), "a tapped row is main's object").toBe(main.rows.find((row) => row.kind === "entry" && row.message === "keep d"));
    expect(d.counters, "matches only; a non-match is dropped uncounted").toMatchObject({ received: 2, stderr: 0, duplicates: 0, evicted: 0, evictedNewest: 0 });
    main.recoveryFailed(0);
    const gap = d.rows.at(-1) as MarkerRow;
    expect([gap.marker, d.fillRequest(gap.id)], "a filter window offers no Fill").toEqual(["gap", null]);

    const low = Math.min(...d.rows.map((row) => row.id));
    expect(d.prepend(pageOf([hline(at(1), "keep oldest")]), olderOf(d))).toBe(true);
    expect((d.rows[0] as EntryRow).message).toBe("keep oldest");
    expect(d.rows[0]?.id, "below every seeded id").toBeLessThan(low);

    const d2 = main.derive({ match: keep, endWhenEmpty: false });
    main.ingest(0, liveOf("gen_a", 2, [line(17, { message: "keep h" })]));
    expect([messages(d).includes("keep h"), messages(d2).includes("keep h")], "the second derive took the tap").toEqual([false, true]);
    main.underive(d2);
    main.ingest(0, liveOf("gen_a", 3, [line(18, { message: "keep i" })]));
    expect(messages(d2), "underive stops it").not.toContain("keep i");

    const full = new LogStore(300);
    full.backfill(0, tailOf(lines(1, 300)));
    full.setFocus(full.rows[10]?.id ?? null);
    full.prepend(pageOf(hlines(-75, -1), { archiveHorizon: at(1000) }), olderOf(full));
    expect(full.detached).toBe(true);
    const detached = full.derive({ match: () => true, endWhenEmpty: false });
    const held = detached.rows.length;
    full.ingest(0, liveOf("gen_a", 0, [line(400)]));
    expect([detached.rows.length, detached.counters.received, detached.counters.evictedNewest], "detached: counted, not kept").toEqual([held, 1, 1]);
  });

  // W19-S2 (AC2; D11, D21, D22, D24) — where a filter window's first page starts, and what its own
  // pages record. Each row is main's state; the expected request is the filter window's.
  it("W19-S2 — the seed edge follows main's top, a stop or an empty main, a filtered seam page always marks a lagging archive, and scannedTo, reachedStart and ownPages follow the applied page", () => {
    const T = at(100);
    const table: { name: string; build: (main: LogStore) => void; endWhenEmpty: boolean; expected: { cursor: string; seamNs: bigint | null } | null }[] = [
      { name: "a tail row at T", build: (m) => m.backfill(0, tailOf([line(100, { message: "drop x" }), line(101, { message: "keep y" })])), endWhenEmpty: false, expected: { cursor: seamCursor(ns(T)) as string, seamNs: ns(T) } },
      { name: "main's archive edge", build: (m) => (m.backfill(0, tailOf(lines(100, 101))), m.prepend(pageOf(hlines(90, 95), { older: "o1" }), olderOf(m))), endWhenEmpty: false, expected: { cursor: "o1", seamNs: null } },
      { name: "history-start", build: (m) => (m.backfill(0, tailOf(lines(100, 101))), m.prepend(pageOf(hlines(90, 95), { older: null, reachedStart: true, startReason: "container-start" }), olderOf(m))), endWhenEmpty: true, expected: null },
      { name: "history-off", build: (m) => (m.backfill(0, tailOf(lines(100, 101))), m.historyOff()), endWhenEmpty: true, expected: null },
      { name: "empty, end allowed", build: () => undefined, endWhenEmpty: true, expected: { cursor: endCursor(), seamNs: null } },
      { name: "empty, stream still opening", build: () => undefined, endWhenEmpty: false, expected: null },
    ];
    for (const { name, build, endWhenEmpty, expected } of table) {
      const main = new LogStore(1000);
      build(main);
      const req = main.derive({ match: keep, endWhenEmpty }).olderRequest();
      expect(req === null ? null : { cursor: req.cursor, seamNs: req.seamNs }, name).toEqual(expected);
    }

    const main = new LogStore(1000);
    main.backfill(0, tailOf([line(100, { message: "keep at T" }), line(100, { message: "drop at T", stream: "stderr" }), line(101, { message: "keep after" })]));
    const d = main.derive({ match: keep, endWhenEmpty: false });
    expect([d.ownPages, d.scannedTo, d.reachedStart]).toEqual([false, null, false]);
    d.prepend(pageOf([hline(at(50), "keep older"), hline(T, "keep at T")], { archiveHorizon: at(99), scannedTo: at(40) }), olderOf(d));
    expect(shown(d), "the matching twin at T drops; D22 marks the lag even so").toEqual(["keep older", "[archive-behind]", "keep at T", "keep after"]);
    expect([d.ownPages, d.scannedTo, d.reachedStart]).toEqual([true, at(40), false]);
    d.prepend(pageOf([hline(at(20), "keep first")], { older: null, reachedStart: true, startReason: "retention" }), olderOf(d));
    expect([d.reachedStart, d.olderRequest(), (d.rows[0] as MarkerRow).marker]).toEqual([true, null, "history-start"]);
    expect(main.rows.map((row) => row.id), "main is untouched").toEqual([1, 2, 3]);
  });

  // W19-S3 (AC6; D13, D14, D15) — a context window from one page: both stops, both divider cursors,
  // the landing lookups, the newer edge and `append` in order.
  it("W19-S3 — fromPage builds a detached context window with its stops and divider cursors, finds landings by cursor and time, and appends newer pages in order", () => {
    const ctx = LogStore.fromPage(1000, pageOf([...hlines(10, 12), divider("d-old", "d-new"), ...hlines(13, 15)], { older: null, reachedStart: true, startReason: "container-start", newer: null, scannedTo: at(9) }), false);
    expect(shown(ctx)).toEqual(["[history-start]", "L10", "L11", "L12", "[divider]", "L13", "L14", "L15", "[history-end]"]);
    expect((ctx.rows[4] as MarkerRow).divider).toMatchObject({ olderCursor: "d-old", newerCursor: "d-new" });
    expect([ctx.kind, ctx.detached, ctx.historyLoaded, ctx.ownPages, ctx.scannedTo, ctx.reachedStart]).toEqual(["context", true, true, true, at(9), true]);
    const idOf = (message: string): number | undefined => ctx.rows.find((row) => row.kind === "entry" && row.message === message)?.id;
    expect([ctx.idForCursor(`cur:${at(12)}:L12`), ctx.idForCursor("nope")]).toEqual([idOf("L12"), null]);
    expect([ctx.idAtOrAfter(ns(at(12))), ctx.idAtOrAfter(ns(at(12)) + 1n), ctx.idAtOrAfter(ns(at(99)))], "exact, between, after the last").toEqual([idOf("L12"), idOf("L13"), idOf("L15")]);
    expect([ctx.newerRequest(), ctx.olderRequest()], "past history-end and history-start").toEqual([null, null]);

    const open = LogStore.fromPage(1000, pageOf(hlines(10, 12), { older: "o0", newer: "n0" }), false);
    expect(newerOf(open).cursor).toBe("n0");
    expect(open.append(pageOf([hline(at(13), "L13"), divider("d2-old", "d2-new"), { ...hline(at(14), "lost"), kind: "gap" }, hline(at(15), "L15")], { newer: "n1" }), newerOf(open))).toBe(true);
    expect(shown(open)).toEqual(["L10", "L11", "L12", "L13", "[divider]", "[gap]", "L15"]);
    expect(newerOf(open).cursor).toBe("n1");
    open.append(pageOf([hline(at(16), "L16")], { newer: null }), newerOf(open));
    expect([shown(open).at(-1), open.newerRequest()]).toEqual(["[history-end]", null]);
    const ids = open.rows.map((row) => row.id);
    expect(ids, "ids ascend in order").toEqual([...ids].sort((a, b) => a - b));
  });

  // W19-S4 (AC3, AC6; D10, D14, invariant 5) — the bound in every kind. A context window of 300:
  // reading high, an overflowing append drops the newest end and `newer` re-derives from the new
  // bottom (here a divider), so an `after` taken before is stale; reading low, an overflowing
  // prepend drops the oldest end and `older` re-derives. A filter window's overflowing tap evicts.
  it("W19-S4 — every window kind stays within its bound; context eviction re-derives the edge it cut and discards a stale append", () => {
    const bounded = (store: LogStore): void => expect(store.rows.length).toBeLessThanOrEqual(300);
    const ctx = LogStore.fromPage(300, pageOf([...hlines(0, 148), divider("d-old", "d-new"), hline(at(149.5), "L149.5")], { older: "o0", newer: "n0" }), false);
    ctx.setFocus(ctx.rows[10]?.id ?? null);
    const inFlight = newerOf(ctx);
    expect(ctx.append(pageOf(hlines(200, 399), { newer: "n1" }), newerOf(ctx))).toBe(true);
    bounded(ctx);
    expect(ctx.counters.evictedNewest, "351 rows splice back to 150 from the newest end").toBe(201);
    expect(newerOf(ctx).cursor, "newer derives from the new bottom").toBe("d-new");
    expect(ctx.append(pageOf(hlines(400, 401)), inFlight), "an append asked before the bottom moved").toBe(false);
    bounded(ctx);

    ctx.setFocus(ctx.rows[140]?.id ?? null);
    expect(ctx.prepend(pageOf(hlines(-200, -1), { older: "o-next" }), olderOf(ctx))).toBe(true);
    bounded(ctx);
    expect(ctx.counters.evicted, "350 rows splice back to 150 from the oldest end").toBe(200);
    expect(olderOf(ctx), "older derives from the new top").toMatchObject({ cursor: `cur:${at(0)}:L0`, seamNs: null });

    const main = new LogStore(300);
    main.backfill(0, tailOf(lines(1, 250)));
    const d = main.derive({ match: () => true, endWhenEmpty: false });
    main.ingest(0, liveOf("gen_a", 0, lines(251, 400)));
    bounded(main);
    bounded(d);
    expect(d.counters.evicted, "the filter window evicted on its own").toBeGreaterThan(0);
  });
});

const REMOVED_END = "Newest archived line · this container was removed";
const ARCHIVE_OFF = "This container's history is not in the archive";

describe("LogStore archive mode (L1-M9-W20)", () => {
  // W20-S1 (AC5; D5, D16, W18 H2) — the seeded live window: one removed end marker, a first request
  // `before endCursor()` with no seam, pages above the marker with ids ≤ 0 and no twin dropped, and
  // the archive-only wording of history-off, carried into a derived filter window.
  it("W20-S1 — seedOlder asks before endCursor() with no seam over the removed end marker, prepends above it, and words history-off for the archive, derived windows included", () => {
    const store = new LogStore(1000);
    store.seedOlder(endCursor());
    expect(shown(store)).toEqual(["[history-end]"]);
    expect([markersOf(store, "history-end")[0]?.text, store.archiveOnly]).toEqual([REMOVED_END, true]);
    const req = olderOf(store);
    expect([req.cursor, req.seamNs]).toEqual([endCursor(), null]);

    expect(store.prepend(pageOf(hlines(1, 3), { older: "o1" }), req)).toBe(true);
    expect(shown(store)).toEqual(["L1", "L2", "L3", "[history-end]"]);
    expect(entries(store).every((row) => row.id <= 0)).toBe(true);
    expect([store.counters.duplicates, markersOf(store, "archive-behind").length, store.historyLoaded, olderOf(store).cursor]).toEqual([0, 0, true, "o1"]);
    store.seedOlder("ignored");
    expect(olderOf(store).cursor, "a loaded window is never re-seeded").toBe("o1");

    const off = new LogStore(1000);
    off.seedOlder(endCursor());
    off.historyOff();
    expect(off.rows.map((row) => (row.kind === "marker" ? row.text : row.message))).toEqual([ARCHIVE_OFF, REMOVED_END]);
    expect(off.olderRequest()).toBeNull();

    const main = new LogStore(1000);
    main.seedOlder(endCursor());
    const filter = main.derive({ match: () => true, endWhenEmpty: true });
    expect([filter.archiveOnly, olderOf(filter).cursor, olderOf(filter).seamNs]).toEqual([true, endCursor(), null]);
    filter.historyOff();
    expect(markersOf(filter, "history-off")[0]?.text).toBe(ARCHIVE_OFF);

    // D11: a window that already shows lines (a stopped-but-present container's tail) is never seeded.
    const tailed = new LogStore(1000);
    tailed.backfill(0, tailOf(lines(1, 2)));
    tailed.seedOlder(endCursor());
    expect([tailed.archiveOnly, olderOf(tailed).seamNs]).toEqual([false, ns(at(1))]);
  });

  // W20-S2 (AC5; D16, R11) — a context window's bottom names a removal only when its page's container was removed.
  it("W20-S2 — fromPage's history-end marker reads removed only for a removed container's page", () => {
    for (const row of [
      { removedAt: at(99), text: REMOVED_END },
      { removedAt: null, text: "Newest archived line · newer lines are in the live view" },
    ]) {
      const context = LogStore.fromPage(1000, pageOf(hlines(1, 2), { newer: null, container: record(CONTAINER, { removedAt: row.removedAt }) }), false);
      expect([markersOf(context, "history-end").map((marker) => marker.text), context.archiveOnly], String(row.removedAt)).toEqual([[row.text], row.removedAt !== null]);
    }
  });
});
