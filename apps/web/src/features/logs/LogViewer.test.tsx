import { readFileSync } from "node:fs";
import { dirname, join as joinPath } from "node:path";
import { fileURLToPath } from "node:url";

import { act, fireEvent, render } from "@testing-library/react";
import { StrictMode } from "react";
import { hydrateRoot, type Root } from "react-dom/client";
import { renderToString } from "react-dom/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The copied viewer navigates with the App Router, which has no provider in jsdom.
vi.mock("next/navigation", () => ({ useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import { exportUrl, type HistoryFailure, type HistoryOutcome, type LogExportQuery } from "@/lib/api/logHistory";
import type { BackfillOutcome } from "@/lib/api/logTail";
import type { ArchivedContainer, HistoryEntry, HistoryLine, LogHistogram, LogPage, LogTailEntry } from "@/lib/api/types";
import { logsChannel } from "@/lib/centrifuge/channel";
import type { FakeCentrifuge } from "@/lib/centrifuge/fake";
import { fakeClientFactory, fakeHistograms, fakePages, fakeTail } from "@/lib/centrifuge/fake";
import { connection } from "@/lib/connection";
import { formatLogTime } from "@/lib/format";
import { prefs } from "@/lib/store";
import { parseTimestampNanos } from "@/lib/timestamp";
import { Toasts } from "@/ui/feedback";
import type { LogBatch, LogEntry } from "@/types/envelopes";

import { endCursor, floorCursor, seamCursor } from "./historyCursor";
import { LogViewer, ROW_HEIGHT as PITCH } from "./LogViewer";
import { FILTER_DEBOUNCE_MS, FIND_SCAN_PAGES } from "./useHistoryView";
import { HISTORY_AUTO_PAGES } from "./useScrollBack";

const HOST = "host_01";
const CONTAINER = "a".repeat(64);
const OTHER = "b".repeat(64);
const URL = "ws://127.0.0.1:8000/connection/websocket";
const VIEWPORT = 400;
const ROW_HEIGHT = 21; // ROW_HEIGHT.regular, the default density — the pitch with the hairline since L1-M5-W09 D3
const OVERSCAN = 16; // LogViewer.tsx:358
/** `makeBatch`'s clock: sequence *n* is this plus *n* seconds, so a row's `ts` is known exactly. */
const EPOCH = 1_800_000_000_000;

/**
 * Per-entry overrides (`MVP-M4-W08` D1d). The defaults are unchanged — `stdout`, `line <n>` and a
 * timestamp derived from the sequence — so every case written before W08 is untouched; W08 needs
 * stderr entries, literal message text and the absent-timestamp sentinel from the same fixture.
 */
type EntryOverride = Partial<Pick<LogEntry, "stream" | "message" | "timestamp">>;

function makeBatch(generation: string, from: number, count: number, batchId = `b-${from}`, per?: (sequence: number) => EntryOverride): LogBatch {
  return {
    version: 1,
    type: "log_batch",
    batchId,
    hostId: HOST,
    containerId: CONTAINER,
    streamGeneration: generation,
    entries: Array.from({ length: count }, (_, i) => {
      const sequence = from + i;
      const override = per?.(sequence) ?? {};
      return {
        sequence,
        timestamp: override.timestamp ?? new Date(EPOCH + sequence * 1000).toISOString(),
        stream: override.stream ?? "stdout",
        message: override.message ?? `line ${String(sequence)}`,
      };
    }),
  };
}

/** One tail line shaped like `makeBatch`'s entry for `sequence`, so a reply and live output overlap exactly. */
function tailLine(sequence: number, override: Partial<LogTailEntry> = {}): LogTailEntry {
  return { timestamp: new Date(EPOCH + sequence * 1000).toISOString(), stream: "stdout", message: `line ${String(sequence)}`, dataTruncated: false, ...override };
}

/** A successful tail; `until` is its newest line, or the clock's origin when it is empty. */
const reply = (entries: LogTailEntry[], truncated = false): BackfillOutcome => ({ ok: true, entries, truncated, until: entries.at(-1)?.timestamp ?? new Date(EPOCH).toISOString() });

let hosts: HTMLDivElement[] = [];
/** The `fetchTail` seam every mount shares (`MVP-M5-W13` D19); fresh per case. */
let tail = fakeTail();
/** The `fetchPage` seam every mount shares (`L1-M9-W18` D26); fresh per case, so no view test reaches `fetchLogPage`. */
let pages = fakePages();
/** The `fetchHistogram` seam every mount shares (`L1-M9-W19` D19); fresh per case, so no view test reaches `fetchLogHistogram`. */
let histograms = fakeHistograms();

/** A container that opts this subtree into the jsdom layout stub; everything else keeps zero. */
function mount(options: { sources?: { hostId: string; containerId: string; name: string; hostName: string }[]; strict?: boolean; bufferMax?: number; combined?: boolean; running?: boolean; archiveMode?: boolean } = {}): {
  host: HTMLDivElement;
  clients: FakeCentrifuge[];
  unmount: () => void;
} {
  const factory = fakeClientFactory();
  const host = document.createElement("div");
  host.setAttribute("data-test-height", String(VIEWPORT));
  document.body.appendChild(host);
  hosts.push(host);
  const sources = options.sources ?? [{ hostId: HOST, containerId: CONTAINER, name: "web", hostName: "local" }];
  const viewer = <LogViewer sources={sources} combined={options.combined} running={options.running} archiveMode={options.archiveMode} centrifugoUrl={URL} bufferMax={options.bufferMax} createClient={factory.createClient} fetchTail={tail.fetchTail} fetchPage={pages.fetchPage} fetchHistogram={histograms.fetchHistogram} />;
  const { unmount } = render(options.strict === true ? <StrictMode>{viewer}</StrictMode> : viewer, { container: host });
  return { host, clients: factory.clients, unmount };
}

/** The client's subscription joins, and the tail it fetched settles — an empty success by default. */
async function join(client: FakeCentrifuge, channel = logsChannel(HOST, CONTAINER), outcome: BackfillOutcome = reply([])): Promise<void> {
  await act(async () => {
    client.sub.emit("subscribed", { channel, wasRecovering: false });
    tail.resolve(outcome);
  });
}

const frame = async (): Promise<void> => {
  await act(async () => {
    await new Promise<void>((resolve) => requestAnimationFrame(() => resolve()));
  });
};

const rows = (host: HTMLElement): HTMLElement[] => [...host.querySelectorAll<HTMLElement>(".lrow")];
const markers = (host: HTMLElement): HTMLElement[] => [...host.querySelectorAll<HTMLElement>(".lmark")];
const scroller = (host: HTMLElement): HTMLElement => host.querySelector<HTMLElement>(".logscroll") as HTMLElement;
const spacerHeight = (host: HTMLElement): number => Number.parseFloat((scroller(host).firstElementChild as HTMLElement).style.height);
const statusOf = (host: HTMLElement): HTMLElement => host.querySelector<HTMLElement>('[data-testid="connection-status"]') as HTMLElement;
const bufferTitle = (host: HTMLElement): string => host.querySelector(".logstatus__buffer")?.getAttribute("title") ?? "";
/** Markers and entries in the order the pane draws them — the marker's anchoring is positional. */
const paneOrder = (host: HTMLElement): HTMLElement[] => [...scroller(host).querySelectorAll<HTMLElement>(".lmark, .lrow")];
/** Follow state, read off the toolbar: `IconButton` maps `pressed` → `aria-pressed` (MVP-M4-W06 D6). */
const followPressed = (host: HTMLElement): string | null => host.querySelector('[aria-label="Follow latest (End)"]')?.getAttribute("aria-pressed") ?? null;
/** The jump-to-latest pill. Its accessible name is constant while its visible text counts (D4). */
const jumpPill = (host: HTMLElement): HTMLElement | null => host.querySelector<HTMLElement>('[aria-label="Jump to latest"]');
/** "At the tail", as LogViewer.tsx:232 defines it — true under jsdom's unclamped scrollTop and a real browser's clamp alike (D6). */
const atTail = (el: HTMLElement): boolean => el.scrollHeight - el.scrollTop - el.clientHeight < ROW_HEIGHT * 2;
/** Away from the tail. For 500 rows the band starts at scrollTop 9560, so 1000 is unambiguously away. */
const AWAY = 1000;

// ---- MVP-M4-W08's handles: the stream word, the clock cell, the Stream toggle and the status readout.
/** The fixed gutter every row renders; since `L1-M5-W08` (🔶16, D6) its `stderr` word is the stream's only cue. */
const tagText = (row: HTMLElement): string => row.querySelector(".lrow__tag")?.textContent ?? "";
const stderrRows = (host: HTMLElement): HTMLElement[] => rows(host).filter((row) => tagText(row) === "stderr");
const timeCells = (host: HTMLElement): HTMLElement[] => [...host.querySelectorAll<HTMLElement>(".lrow__time")];
const streamGroup = (host: HTMLElement): HTMLElement => host.querySelector<HTMLElement>('[role="radiogroup"][aria-label="Stream"]') as HTMLElement;
const streamRadio = (host: HTMLElement, label: "All" | "stdout" | "stderr"): HTMLElement =>
  [...streamGroup(host).querySelectorAll<HTMLElement>('[role="radio"]')].find((radio) => (radio.textContent ?? "").startsWith(label)) as HTMLElement;
/** The badge inside the stderr segment. After W08 D6 it counts the loaded buffer, not the session. */
const streamCount = (host: HTMLElement): string | null => streamGroup(host).querySelector(".segmented__count")?.textContent ?? null;
/** `L1-M5-W08`'s Level control. Scoped by group name: both groups hold an "All" radio (G6). */
const levelGroup = (host: HTMLElement): HTMLElement => host.querySelector<HTMLElement>('[role="radiogroup"][aria-label="Level"]') as HTMLElement;
const levelRadio = (host: HTMLElement, label: "All" | "Warnings and errors" | "Errors"): HTMLElement =>
  [...levelGroup(host).querySelectorAll<HTMLElement>('[role="radio"]')].find((radio) => (radio.textContent ?? "").startsWith(label)) as HTMLElement;
const levelCount = (host: HTMLElement): string | null => levelGroup(host).querySelector(".segmented__count")?.textContent ?? null;
/** The "N of M lines" readout — a direct child, so the buffer meter's own `.t-num` cannot shadow it. */
const statusLine = (host: HTMLElement): string => host.querySelector<HTMLElement>(".logstatus > .t-num")?.textContent ?? "";
const filterField = (host: HTMLElement): HTMLInputElement => host.querySelector<HTMLInputElement>('[aria-label="Filter lines"]') as HTMLInputElement;
const typeFilter = (host: HTMLElement, value: string): void => {
  fireEvent.change(filterField(host), { target: { value } });
};
const emptyText = (host: HTMLElement): string => host.querySelector('[data-testid="log-empty"]')?.textContent ?? "";
/** jsdom implements no Clipboard API, and what `visibleText()` wrote is the only witness to W37. */
function captureClipboard(): () => string {
  let written = "";
  Object.defineProperty(navigator, "clipboard", {
    configurable: true,
    value: {
      writeText: (text: string): Promise<void> => {
        written = text;
        return Promise.resolve();
      },
    },
  });
  return () => written;
}

// ---- `L1-M9-W18`: B26-shaped history fixtures (`types.ts:168-221`), on `makeBatch`'s clock.
const stamp = (sequence: number): string => new Date(EPOCH + sequence * 1000).toISOString();
const archived = (id: string, over: Partial<ArchivedContainer> = {}): ArchivedContainer => ({ id, name: "web-1", image: "nginx:1.27", composeProject: "shop", composeService: "web", composeNumber: 1, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: null, ...over });
/** The archive's copy of line `sequence`: same stamp, stream and text as `makeBatch` and `tailLine`. */
const hline = (sequence: number, over: Partial<HistoryLine> = {}): HistoryLine => ({ kind: "line", timestamp: stamp(sequence), stream: "stdout", message: `line ${String(sequence)}`, dataTruncated: false, level: null, cursor: `cur-${String(sequence)}`, containerId: CONTAINER, ...over });
const hlines = (from: number, to: number, per?: (sequence: number) => Partial<HistoryLine>): HistoryLine[] => Array.from({ length: to - from + 1 }, (_, i) => hline(from + i, per?.(from + i)));
const tailLines = (from: number, count: number, per?: (sequence: number) => Partial<LogTailEntry>): LogTailEntry[] => Array.from({ length: count }, (_, i) => tailLine(from + i, per?.(from + i)));
/** A page; its horizon is far ahead unless a case is about the behind marker. */
const page = (entries: HistoryEntry[], over: Partial<LogPage> = {}): HistoryOutcome<LogPage> => ({ ok: true, value: { version: 1, entries, older: "older-next", newer: null, reachedStart: false, startReason: null, candidates: [], scannedTo: null, archiveHorizon: stamp(1_000_000), container: archived(CONTAINER), ...over } });
const failure = (reason: HistoryFailure): HistoryOutcome<LogPage> => ({ ok: false, reason, code: null });
const nanos = (timestamp: string): bigint => parseTimestampNanos(timestamp) ?? -1n;
const cursorOf = (index: number): string | null => {
  const anchor = pages.calls[index]?.query.anchor;
  return anchor === undefined || anchor.mode === "at" ? null : anchor.cursor;
};

/** G1 (spec §7 F3): jsdom's scroller has no `scrollTo`, so the virtualizer's anchor would write nowhere. Mirror the browser. */
function stubScrollTo(el: HTMLElement): void {
  Object.assign(el, {
    scrollTo: (options: ScrollToOptions): void => {
      if (options.top !== undefined) el.scrollTop = options.top;
    },
  });
}

/** The reader moves to the very top: an upward scroll inside the band (D24). */
function toTop(el: HTMLElement): void {
  el.scrollTop = 0;
  fireEvent.scroll(el);
}

/** A page lands and renders, then the scroll event the anchor's write raises in a browser (G2). */
async function land(outcome: HistoryOutcome<LogPage>, el: HTMLElement): Promise<void> {
  await act(async () => {
    pages.resolve(outcome);
  });
  await frame();
  fireEvent.scroll(el);
}

/** AC3's measure: the entry showing `message`, as `translateY − scrollTop`. */
function offsetOf(host: HTMLElement, message: string): number {
  const row = rows(host).find((candidate) => candidate.querySelector(".lrow__msg")?.textContent === message);
  if (row === undefined) throw new Error(`${message} is not rendered`);
  return Number(/translateY\((-?[\d.]+)px\)/.exec(row.style.transform)?.[1]) - scroller(host).scrollTop;
}

const messageOf = (row: HTMLElement): string => row.querySelector(".lrow__msg")?.textContent ?? "";

// ---- `L1-M9-W19`: server search. Debounces are crossed in real time (G9, D-63: no fake timers).
const settle = async (): Promise<void> => {
  await act(() => new Promise<void>((resolve) => setTimeout(resolve, FILTER_DEBOUNCE_MS + 50)));
};
/** A one-bucket histogram (B26 §6.6); all stdout unless the case says otherwise. */
const histogram = (total: number, over: Partial<LogHistogram> = {}): HistoryOutcome<LogHistogram> => ({ ok: true, value: { version: 1, from: stamp(0), to: stamp(1_000_000), stepSeconds: 1_000_000, buckets: [{ start: stamp(0), stdout: total, stderr: 0 }], total, scannedTo: null, ...over } });
const DAY = 86_400; // seconds, on `makeBatch`'s clock
const dated = { hour12: false, utc: false, showDate: true };
const adornment = (host: HTMLElement): HTMLElement | null => host.querySelector<HTMLElement>(".search__adornment .t-num");
const searchLine = (host: HTMLElement): string | null => host.querySelector('[data-testid="history-search"]')?.textContent ?? null;
const findField = (host: HTMLElement): HTMLInputElement => host.querySelector<HTMLInputElement>('[aria-label="Find in lines"]') as HTMLInputElement;
const segment = (root: ParentNode, group: string, label: string): HTMLElement => [...root.querySelectorAll<HTMLElement>(`[role="radiogroup"][aria-label="${group}"] [role="radio"]`)].find((radio) => (radio.textContent ?? "").startsWith(label)) as HTMLElement;
const badgeTitle = (host: HTMLElement, group: "Stream" | "Level"): string | null => host.querySelector(`[role="radiogroup"][aria-label="${group}"] .segmented__count`)?.getAttribute("title") ?? null;
/** One Find press: Return is Next (newer), Shift+Return is Previous (older), D13. */
const press = (host: HTMLElement, older: boolean): void => {
  fireEvent.keyDown(findField(host), { key: "Enter", shiftKey: older });
};
const settleHistogram = async (outcome: HistoryOutcome<LogHistogram>, index?: number): Promise<void> => {
  await act(async () => histograms.resolve(outcome, index));
};
const settlePage = async (outcome: HistoryOutcome<LogPage>): Promise<void> => {
  await act(async () => pages.resolve(outcome));
  await frame();
};
const urlOf = (query: LogExportQuery): string => {
  const out = exportUrl(HOST, CONTAINER, query);
  if (!out.ok) throw new Error(out.code);
  return out.url;
};

beforeEach(() => {
  tail = fakeTail();
  pages = fakePages();
  histograms = fakeHistograms();
  connection.reset();
  // `hour12` and `utc` join the reset so a clock case cannot leak into the next one; both values
  // are the shipped defaults (`store.ts:79-80`), so nothing written before W08 changes behaviour.
  // `tailLines` (MVP-M6-W14) is reset to its default so IT3's choice cannot leak into W12, and
  // `colorizeLevels` (MVP-M6-W16 D14, default `store.ts:84`) so W47's colour-off leg cannot either.
  // `showDate` (L1-M5-W09, default `true`) joins for W09-V3's date-off leg.
  prefs.set({ bufferMax: 50_000, wrapLines: false, logDensity: "regular", showTimestamps: true, showDate: true, hour12: false, utc: false, tailLines: 500, colorizeLevels: true });
});

afterEach(() => {
  for (const host of hosts) host.remove();
  hosts = [];
});

describe("LogViewer on the real channel", () => {
  // B9 (ported from LogView.test.tsx T5) — one row per entry, appended rather than replaced,
  // with the entry's `sequence` and the batch's `streamGeneration` legible. The narrowing must
  // be total: a `stats` envelope and a malformed `{}` arrive on the same socket in later
  // milestones and have to be ignored without throwing, because a throw in the publication
  // handler kills every line after it.
  it("B9 — appends one row per entry with a visible sequence and streamGeneration, ignoring foreign payloads", async () => {
    const { host, clients } = mount();
    await join(clients[0] as FakeCentrifuge);

    await act(async () => {
      (clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_ab12cd34", 0, 2) });
    });
    await frame();
    expect(rows(host)).toHaveLength(2);
    expect(rows(host)[0]?.textContent).toContain("line 0");
    expect(rows(host)[1]?.textContent).toContain("line 1");
    expect(host.textContent, "the stream generation is on screen").toContain("gen ab12cd34");

    // A second batch appends; the first is still there.
    await act(async () => {
      (clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_ab12cd34", 2, 1, "b-2") });
    });
    await frame();
    expect(rows(host)).toHaveLength(3);
    expect(rows(host)[0]?.textContent).toContain("line 0");

    // Selecting a row is where the per-entry sequence is read off the screen.
    fireEvent.click(rows(host)[2] as HTMLElement);
    expect(host.querySelector(".logstatus")?.textContent).toContain("#2");

    // Neither a foreign envelope nor a malformed one adds a row or throws.
    await act(async () => {
      const sub = (clients[0] as FakeCentrifuge).sub;
      sub.emit("publication", { data: { version: 1, type: "stats", hostId: HOST, containerId: CONTAINER, cpuPercent: 1 } });
      sub.emit("publication", { data: {} });
      sub.emit("publication", { data: null });
    });
    await frame();
    expect(rows(host)).toHaveLength(3);
  });

  // B10 (ported from T6; rewritten by MVP-M5-W13, AC1, AC2) — the same contract on the new path.
  // While the tail is in flight live publications keep arriving, and the screen must show the
  // tail first and then the live lines with nothing rendered twice. Duplicated lines are exactly
  // what the exit gate is looking for, on the one artifact whose job is to look right.
  it("B10 — renders the tail oldest-first ahead of buffered live output, drops the overlap, and never blanks on an empty tail", async () => {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await act(async () => {
      client.sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: false });
    });

    // Mid-fetch live traffic: one line the tail also carries, one genuinely new.
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 2, 1, "h3") });
      client.sub.emit("publication", { data: makeBatch("gen_a", 3, 1, "live1") });
    });
    await frame();
    expect(rows(host), "nothing renders until the backfill settles").toHaveLength(0);

    await act(async () => {
      tail.resolve(reply([tailLine(0), tailLine(1), tailLine(2)]));
    });
    await frame();
    const text = rows(host).map((row) => row.textContent ?? "");
    expect(text).toHaveLength(4);
    expect(text[0]).toContain("line 0");
    expect(text[1]).toContain("line 1");
    expect(text[2]).toContain("line 2");
    expect(text[3]).toContain("line 3");
    expect(text.filter((row) => row.includes("line 2"))).toHaveLength(1);
    expect(client.sub.historyRequests, "no Centrifugo history read").toEqual([]);

    // The other edge: an empty tail is an explicit region, not a blank pane.
    const second = mount();
    await join(second.clients[0] as FakeCentrifuge);
    await frame();
    expect(emptyText(second.host)).toMatch(/no output from this container yet/i);
  });

  // B11 (ported from T7; adjusted by MVP-M4-W10 D1, D3) — the status line the gate reads, and the
  // drop-and-resume it reads it during. `centrifuge@5.7.4` emits `connecting` for both a first
  // attempt and a reconnect, and since W10 Live needs a joined subscription, so each row drives the
  // subscription events the SDK emits with it (G1). The raw SDK state is carried verbatim beside
  // the derived label, because neither may stand in for the other. When the SDK reports continuity
  // lost the view has to say so rather than leave a silent gap, while live output keeps flowing.
  it("B11 — shows the raw state beside the derived label across a reconnect, and surfaces a recovery gap", async () => {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    const channel = logsChannel(HOST, CONTAINER);

    const script: { raw: string; sub: [string, unknown][]; label: string }[] = [
      { raw: "connecting", sub: [], label: "Connecting…" },
      { raw: "connected", sub: [["subscribed", { channel, wasRecovering: false }]], label: "Live" },
      { raw: "connecting", sub: [["subscribing", { channel, code: 1 }]], label: "Reconnecting…" },
      { raw: "connected", sub: [["subscribed", { channel, wasRecovering: true, recovered: true }]], label: "Live" },
    ];
    for (const row of script) {
      await act(async () => {
        client.emit("state", { newState: row.raw });
        for (const [event, ctx] of row.sub) client.sub.emit(event, ctx);
      });
      expect(statusOf(host).getAttribute("data-state"), row.raw).toBe(row.raw);
      expect(statusOf(host).textContent, row.raw).toContain(row.label);
    }

    // Continuity lost: wasRecovering && !recovered.
    expect(markers(host)).toHaveLength(0);
    await act(async () => {
      client.sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: true, recovered: false });
      tail.resolve(reply([]));
    });
    await frame();
    expect(markers(host).map((marker) => marker.textContent ?? "").join(" ")).toMatch(/may be missing/i);

    // Live output continues after the gap rather than stalling.
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 9, 1) });
    });
    await frame();
    expect(rows(host)).toHaveLength(1);
    expect(rows(host)[0]?.textContent).toContain("line 9");
  });

  // C4 (AC8) — the `ARCHITECTURE.md` §22 bound, which is the whole reason the viewer is
  // virtualized: *"do not render tens of thousands of rows directly into the DOM"*. The claim
  // that matters is not "few rows" but "a number set by the viewport, not by the buffer" — so
  // the store is doubled and the DOM must not move. The second half is the cost control behind
  // it: measuring every row on every frame is what makes a fast stream stutter, so the
  // virtualizer measures only in wrap mode, where a row's height is genuinely unknown.
  it("C4 — the rendered row count is bounded by the viewport and does not grow with the store", async () => {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client);

    const bound = Math.ceil(VIEWPORT / ROW_HEIGHT) + 2 * OVERSCAN + 1;
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 0, 25_000) });
    });
    await frame();
    const atHalf = rows(host).length;
    expect(atHalf).toBeGreaterThan(0);
    expect(atHalf, `rendered ${String(atHalf)} rows for 25,000 entries`).toBeLessThanOrEqual(bound);
    expect(spacerHeight(host), "the scroll height still describes the whole buffer").toBe(25_000 * ROW_HEIGHT);

    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 25_000, 25_000, "b-second") });
    });
    await frame();
    expect(rows(host).length, "the DOM follows the viewport, not the buffer").toBe(atHalf);
    expect(spacerHeight(host)).toBe(50_000 * ROW_HEIGHT);

    // …and the rows were never measured: the total is exactly the estimate. Turn wrap mode on
    // and the same rows are measured (the stub reports the viewport height for each), which is
    // the observable difference `measureElement` makes.
    prefs.set({ wrapLines: true });
    const wrapped = mount();
    await join(wrapped.clients[0] as FakeCentrifuge);
    await act(async () => {
      (wrapped.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, 200) });
    });
    await frame();
    expect(spacerHeight(wrapped.host), "wrap mode measures; fixed-height mode estimates").toBeGreaterThan(200 * ROW_HEIGHT);
  });

  // C5 (AC8, AC5) — when the buffer is full and the viewer has scrolled up, eviction slides the
  // text under the reader. The correction has to be exact — `evicted × rowHeight` — because an
  // approximation is a drift that compounds on every eviction. It must not fire while follow-tail
  // is on, where the viewer is pinned to the newest line and a shift would push it off the bottom.
  // And the third leg: the correction survives a Clear View. Since `MVP-M6-W15` D6 the clear
  // re-follows and re-baselines in the same commit, so a reset counter is no longer observable
  // here; `counters.evicted` staying a running total (W05 D5) is proven by logStore W11.
  it("C5 — head eviction shifts scrollTop by exactly evicted × rowHeight, leaves it alone while following, and survives a Clear View", async () => {
    const max = 1_000;
    const evicted = 201; // one past the ceiling, spliced back to max - min(max(200, 2%), max/2)
    prefs.set({ bufferMax: max });

    // --- follow-tail off: the reader's position is preserved
    const away = mount();
    await join(away.clients[0] as FakeCentrifuge);
    await act(async () => {
      (away.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, max) });
    });
    await frame();
    const el = scroller(away.host);
    el.scrollTop = 10_000;
    fireEvent.scroll(el);
    expect(el.scrollTop).toBe(10_000);
    expect(followPressed(away.host)).toBe("false");
    expect(jumpPill(away.host)).not.toBeNull();

    await act(async () => {
      (away.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", max, 1, "b-evict") });
    });
    await frame();
    expect(spacerHeight(away.host), "the ceiling held").toBe((max - evicted + 1) * ROW_HEIGHT);
    expect(el.scrollTop).toBe(10_000 - evicted * ROW_HEIGHT);
    // `MVP-M4-W06` AC5: losing the head is not a reason to re-follow. A reader who scrolled up
    // keeps both the state and the way back.
    expect(followPressed(away.host), "an eviction must not silently re-follow").toBe("false");
    expect(jumpPill(away.host), "…nor take the way back away").not.toBeNull();

    // --- Clear View and an evicting refill inside one notification frame (the store coalesces
    // through one rAF). Clear View re-follows (`MVP-M6-W15`), so the refill's eviction is absorbed
    // at the tail; scrolled up again, the next eviction is corrected exactly and nothing absorbed
    // while following is replayed.
    await act(async () => {
      fireEvent.click(away.host.querySelector<HTMLElement>('[aria-label="More"]') as HTMLElement);
    });
    const clearItem = [...document.querySelectorAll<HTMLElement>('[role="menu"] .menu__item')].find((item) => (item.textContent ?? "").includes("Clear View"));
    await act(async () => {
      fireEvent.click(clearItem as HTMLElement);
      (away.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", max + 1, max + 1, "b-refill") });
    });
    await frame();
    expect(spacerHeight(away.host), "the refill evicted again").toBe((max - evicted + 1) * ROW_HEIGHT);
    expect(followPressed(away.host), "Clear View resumes follow-tail").toBe("true");
    expect(atTail(el), "…so the refill's eviction is not compensated").toBe(true);

    el.scrollTop = 10_000;
    fireEvent.scroll(el);
    expect(followPressed(away.host)).toBe("false");
    await act(async () => {
      (away.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 2 * max + 2, evicted, "b-evict-2") });
    });
    await frame();
    expect(el.scrollTop, "the correction survives the clear and replays nothing").toBe(10_000 - evicted * ROW_HEIGHT);

    // --- follow-tail on: the viewer stays pinned to the newest line
    const following = mount();
    await join(following.clients[0] as FakeCentrifuge);
    await act(async () => {
      (following.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, max) });
    });
    await frame();
    await act(async () => {
      (following.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", max, 1, "b-evict") });
    });
    await frame();
    const tail = scroller(following.host);
    expect(tail.scrollTop).toBe((max - evicted + 1) * ROW_HEIGHT);
  });

  // C6 (AC8) — the other half of the same promise: reading older output while new lines arrive
  // must not move the page under the reader, and sitting at the bottom must keep following.
  // Both are the *Done when* clause "scroll position is preserved across appends".
  it("C6 — appending leaves scrollTop alone with follow-tail off and pins to the bottom with it on", async () => {
    const away = mount();
    await join(away.clients[0] as FakeCentrifuge);
    await act(async () => {
      (away.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, 500) });
    });
    await frame();
    const el = scroller(away.host);
    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    expect(followPressed(away.host), "leaving the bottom band drops follow").toBe("false");

    await act(async () => {
      (away.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 500, 100, "b-more") });
    });
    await frame();
    expect(el.scrollTop, "an append above the viewport must not move the reader").toBe(AWAY);
    expect(followPressed(away.host), "…and an incoming batch never re-follows on its own (W06 AC5)").toBe("false");

    const following = mount();
    await join(following.clients[0] as FakeCentrifuge);
    await act(async () => {
      (following.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, 500) });
    });
    await frame();
    const tail = scroller(following.host);
    // `500 * ROW_HEIGHT` is a **jsdom-only** number (W06 D6/R5): the effect writes
    // `scrollTop = scrollHeight` and jsdom never clamps it, where a browser would land on
    // `scrollHeight - clientHeight`. It is W03's assertion and stays; new cases use `atTail`.
    expect(tail.scrollTop).toBe(500 * ROW_HEIGHT);
    expect(followPressed(following.host), "sitting at the bottom keeps following").toBe("true");
  });

  // C7 (AC7) — the wiring itself, at the `createClient` seam, because jsdom cannot open a
  // socket and Playwright is out of scope in this phase (R3/R4). Four claims: the channel is
  // the one `logsChannel` builds, one subscription per source and no more, `newSubscription`
  // still takes **no options** (D-56/D-57 made every subscribe a server-side decision on the
  // proxy hook — a client-supplied subscription token would make Centrifugo skip the proxy
  // entirely), and teardown leaves the channel before dropping the socket so the next mount's
  // `newSubscription` does not throw "already subscribed".
  it("C7 — mounts createLogStream per source on logsChannel, with no options, and tears down in order", async () => {
    const two = mount({
      sources: [
        { hostId: HOST, containerId: CONTAINER, name: "web", hostName: "local" },
        { hostId: HOST, containerId: OTHER, name: "api", hostName: "local" },
      ],
    });
    expect(two.clients).toHaveLength(2);
    expect(two.clients.map((client) => client.sub.channel)).toEqual([logsChannel(HOST, CONTAINER), logsChannel(HOST, OTHER)]);
    for (const client of two.clients) {
      expect(client.subscriptions, "one subscription per source, never two").toHaveLength(1);
      expect(client.subscriptionOptions, "newSubscription takes no options (D-56/D-57)").toEqual([[]]);
      expect(client.url).toBe(URL);
      expect(client.options.getToken, "the token comes from the same-origin relay, never a literal").toBeTypeOf("function");
    }

    two.unmount();
    for (const client of two.clients) {
      expect(client.trace).toEqual(["subscribe", "connect", "unsubscribe", "removeSubscription", "disconnect"]);
    }

    // StrictMode double-invokes every effect in dev; the cleanup is what keeps that at one live
    // socket per source rather than two, and duplicated lines on screen.
    const strict = mount({ strict: true });
    expect(strict.clients.length, "effects ran twice under StrictMode").toBe(2);
    expect(strict.clients.filter((client) => client.connectCalls > client.disconnectCalls)).toHaveLength(1);
    strict.unmount();
    expect(strict.clients.filter((client) => client.connectCalls > client.disconnectCalls)).toHaveLength(0);
  });

  // W7 (AC3) — the gap *indicator*, as the card defines it: the inline marker row plus the
  // status-bar count, and deliberately not a banner, because "a persistent banner that cries
  // wolf on every reconnect is worse than none". The two halves have to agree on the number —
  // a marker saying one thing while the status bar says another is worse than either alone.
  it("W7 — an unrecoverable gap renders one inline marker and the status-bar count, and adds no banner", async () => {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client);
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 0, 2) });
    });
    await frame();
    const bannersBefore = host.querySelectorAll(".banner").length;
    expect(markers(host), "nothing lost, nothing to indicate").toHaveLength(0);
    expect(host.querySelector(".logstatus")?.textContent ?? "").not.toContain("missing");

    // A jump wider than the reorder window can never be repaired by it, so it is declared at once.
    const lost = 300;
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 2 + lost, 1, "b-after-gap") });
    });
    await frame();

    const warned = [...host.querySelectorAll<HTMLElement>(".lmark--warn")];
    expect(warned, "exactly one inline marker, at the jump").toHaveLength(1);
    expect(warned[0]?.textContent ?? "").toMatch(/may be missing/i);
    expect(Number((warned[0]?.textContent ?? "").replace(/\D/g, "")), "the marker and the count disagree").toBe(lost);
    expect(host.querySelector(".logstatus__warn")?.textContent ?? "").toContain(`${String(lost)} missing`);
    expect(host.querySelectorAll(".banner"), "the indicator is inline plus status bar, never a banner").toHaveLength(bannersBefore);
    expect(rows(host)).toHaveLength(3);
  });

  // W12 (rewritten by MVP-M5-W13, AC1, AC4; D4, D6) — the late joiner, which W05 marked "from
  // here" and now simply sees the container's recent lines above its first live one: no marker,
  // no banner. The egress half stays behavioural: exactly one tail fetch through the injected
  // seam, for this host and container, and nothing else — no Centrifugo history, no global fetch.
  it("W12 — a late joiner sees the tail above its first live line, with no marker, no banner, and one tail fetch as its only egress", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(() => Promise.reject(new Error("no network egress is in scope")));
    try {
      const { host, clients } = mount();
      const client = clients[0] as FakeCentrifuge;
      const bannersBefore = host.querySelectorAll(".banner").length;
      await join(client, logsChannel(HOST, CONTAINER), reply([tailLine(4_809), tailLine(4_810), tailLine(4_811)]));
      await act(async () => {
        client.sub.emit("publication", { data: makeBatch("gen_a", 4_812, 3) });
      });
      await frame();

      expect(markers(host), "a successful tail leaves nothing to mark").toHaveLength(0);
      expect(host.querySelectorAll(".banner").length, "and raises nothing").toBeLessThanOrEqual(bannersBefore);
      expect(rows(host).map((row) => /line (\d+)/.exec(row.textContent ?? "")?.[1])).toEqual(["4809", "4810", "4811", "4812", "4813", "4814"]);

      expect(tail.calls.map((call) => [call.hostId, call.containerId, call.signal instanceof AbortSignal, call.lines]), "with the default Initial tail (MVP-M6-W14)").toEqual([[HOST, CONTAINER, true, 500]]);
      expect(client.sub.historyRequests, "no Centrifugo history read").toEqual([]);
      expect(pages.calls, "and no history page: the open path is unchanged (L1-M9-W18 D27)").toEqual([]);
      expect(fetchSpy, "the seam is the only way out").not.toHaveBeenCalled();
    } finally {
      fetchSpy.mockRestore();
    }
  });

  // W13 (M4-W05's ID, kept per MVP-M5-W13 D16; rewritten, AC1, D14) — the quiet container whose
  // Centrifugo history expired, which showed an empty pane before this task. The tail comes from
  // Docker, so all its lines show; an empty success says the container has written nothing — never
  // "retained" — and a line the tail cut says so without altering its text.
  it("W13 — a quiet container shows its whole tail regardless of Centrifugo history, an empty tail says so, and a cut line is marked", async () => {
    const quiet = mount();
    const lines = Array.from({ length: 33 }, (_, i) => tailLine(i, i === 32 ? { message: "cut here", dataTruncated: true } : {}));
    await join(quiet.clients[0] as FakeCentrifuge, logsChannel(HOST, CONTAINER), reply(lines));
    await frame();
    expect(rows(quiet.host)).toHaveLength(33);
    expect(statusLine(quiet.host)).toBe("33 lines");
    expect(markers(quiet.host)).toHaveLength(0);
    expect((quiet.clients[0] as FakeCentrifuge).sub.historyRequests).toEqual([]);
    const cut = rows(quiet.host).at(-1)?.querySelector(".lrow__msg [title]");
    expect(cut?.textContent).toBe("…");
    expect(cut?.getAttribute("title")).toBe("Cut to 16 KiB when recent lines were loaded");
    expect(rows(quiet.host)[0]?.querySelector(".lrow__msg [title]"), "only the cut line").toBeNull();

    const empty = mount();
    await join(empty.clients[0] as FakeCentrifuge);
    await frame();
    expect(emptyText(empty.host)).toBe("No output from this container yet. New output appears here as it arrives.");
  });

  // W14 (AC2, AC3) — the one seam where the env, the preference and the ceiling meet. The cap is
  // configuration, not a compiled constant, but it arrives as a server-read prop rather than a
  // browser-exposed key (D1) — so the prop has to be the bound a viewer with no stored preference
  // actually gets. A stored preference outranks it, and 50,000 outranks both: a pre-W05 profile
  // holding 100,000 is clamped on use (D2, R6), never honoured and never rewritten.
  it("W14 — the configured prop is the default bound, a stored preference overrides it, and 50,000 is the ceiling over both", async () => {
    // (a) no stored preference: the server-configured prop is the bound.
    prefs.set({ bufferMax: null });
    const configured = mount({ bufferMax: 400 });
    await join(configured.clients[0] as FakeCentrifuge);
    await act(async () => {
      (configured.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, 401) });
    });
    await frame();
    expect(bufferTitle(configured.host)).toContain("400");
    expect(spacerHeight(configured.host), "401 rows against a 400 bound splices back to 400 - 200").toBe(200 * ROW_HEIGHT);
    configured.unmount();

    // (b) a stored preference outranks the configured default.
    prefs.set({ bufferMax: 300 });
    const stored = mount({ bufferMax: 400 });
    await join(stored.clients[0] as FakeCentrifuge);
    await act(async () => {
      (stored.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, 301) });
    });
    await frame();
    expect(bufferTitle(stored.host)).toContain("300");
    expect(spacerHeight(stored.host), "301 rows against a 300 bound splices back to 300 - 150").toBe(150 * ROW_HEIGHT);
    stored.unmount();

    // (c) a pre-W05 profile above the contracted cap is clamped on use, not honoured.
    prefs.set({ bufferMax: 100_000 });
    const overCap = mount({ bufferMax: 400 });
    await join(overCap.clients[0] as FakeCentrifuge);
    await act(async () => {
      (overCap.clients[0] as FakeCentrifuge).sub.emit("publication", { data: makeBatch("gen_a", 0, 401) });
    });
    await frame();
    expect(bufferTitle(overCap.host), "the ceiling wins over a stored 100,000").toContain("50,000");
    expect(spacerHeight(overCap.host), "…and it is the preference, not the prop, that was clamped").toBe(401 * ROW_HEIGHT);
  });

  /** 500 rows, joined and settled, with follow-tail still on — the start of every W06 case. */
  async function followingAtTail(): Promise<{ host: HTMLDivElement; client: FakeCentrifuge; el: HTMLElement }> {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client);
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 0, 500) });
    });
    await frame();
    return { host, client, el: scroller(host) };
  }

  // W15 (AC2, AC6) — the whole of "reveals 'jump to latest' with a live count". The reader who
  // scrolled up to read history is the one the clause protects, so the control has to appear the
  // moment follow drops and then say how much they are behind. Its *accessible* name is asserted
  // apart from its visible text because only the name is constant: a control whose identity
  // changes with a number cannot be found by anyone who needs it, and every later case here
  // selects it by that name (D4).
  it("W15 — scrolling out of the bottom band drops follow and reveals the jump control, whose count rises while its accessible name does not", async () => {
    const { host, client, el } = await followingAtTail();
    expect(followPressed(host), "follow-tail is on by default").toBe("true");
    expect(jumpPill(host), "…so there is nothing to jump to").toBeNull();

    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    expect(followPressed(host), "leaving the band pauses follow").toBe("false");
    // G5: `onScroll` takes `unfollowedAt` in the same tick, so the count starts at zero and the
    // pill reads the clause's own words before any batch lands.
    expect(jumpPill(host)?.textContent).toContain("Jump to latest");

    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 500, 7, "b-1") });
    });
    await frame();
    expect(jumpPill(host)?.textContent, "the count is live").toContain("7 new lines");

    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 507, 1, "b-2") });
    });
    await frame();
    // Found by accessible name in all three states — the count changed the label, not the control.
    expect(jumpPill(host)?.textContent).toContain("8 new lines");
    expect(followPressed(host), "an arriving batch never re-follows (AC5)").toBe("false");
  });

  // W16 (AC2) — "reaching the bottom by scrolling re-enables follow without needing the control".
  // The middle leg is the one that bites: the predicate is **position**, not direction (D1), so a
  // downward scroll that still leaves the reader above the band must keep follow off. A
  // `prevScrollTop` direction term would pass the last leg and fail that one — and would yank a
  // reader back down, which is exactly what the card forbids.
  it("W16 — scrolling back into the bottom band restores follow and removes the control, with nothing activated", async () => {
    const { host, el } = await followingAtTail();

    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    expect(followPressed(host)).toBe("false");
    expect(jumpPill(host)).not.toBeNull();

    el.scrollTop = 4000; // downward, but still far above the band
    fireEvent.scroll(el);
    expect(followPressed(host), "position decides, not direction (D1)").toBe("false");

    // Browser-honest bottom: the clamp a real browser applies, never a jsdom-only tail number (D6).
    el.scrollTop = el.scrollHeight - el.clientHeight;
    fireEvent.scroll(el);
    expect(followPressed(host), "reaching the bottom re-follows on its own").toBe("true");
    expect(jumpPill(host), "…and the control goes away without being used").toBeNull();
  });

  // W17 (AC3) — "activating it resumes follow at the bottom". Two things are easy to get wrong
  // and invisible if untested: the control can hide itself without actually re-following, and the
  // count can be hidden rather than reset. The last leg separates them — leaving the band again
  // must start a fresh delta, not resume the old one.
  it("W17 — clicking the control resumes follow at the tail and resets the count rather than hiding it", async () => {
    const { host, client, el } = await followingAtTail();

    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 500, 12, "b-1") });
    });
    await frame();
    expect(jumpPill(host)?.textContent).toContain("12 new lines");

    fireEvent.click(jumpPill(host) as HTMLElement);
    expect(followPressed(host)).toBe("true");
    expect(jumpPill(host), "the control retires itself").toBeNull();
    expect(atTail(el), "…at the bottom, not merely following from where it stood").toBe(true);

    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 512, 3, "b-2") });
    });
    await frame();
    expect(jumpPill(host), "a later batch does not bring it back").toBeNull();

    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    expect(jumpPill(host)?.textContent, "the count was reset, not hidden").toContain("Jump to latest");
  });

  // W18 (AC3, AC6) — the other way to activate it. The toolbar names the shortcut in its
  // accessible name ("Follow latest (End)"), and `.logpane` is `tabIndex={-1}` with nothing in the
  // tree focusing it, so a pane-level handler left the advertised key unreachable until the reader
  // happened to click the pane (D3). Its only branch is the `INPUT` guard: inside a text field
  // `End` belongs to the caret, and stealing it would be a worse defect than the one being fixed.
  it("W18 — End resumes follow from anywhere in the window, and is ignored while the caret is in a text field", async () => {
    const { host, el } = await followingAtTail();

    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    expect(followPressed(host)).toBe("false");

    fireEvent.keyDown(window, { key: "End" });
    expect(followPressed(host), "no focus anywhere in the pane, and the key still lands").toBe("true");
    expect(jumpPill(host)).toBeNull();

    el.scrollTop = AWAY;
    fireEvent.scroll(el);
    expect(followPressed(host)).toBe("false");
    const search = host.querySelector<HTMLElement>('[aria-label="Filter lines"]') as HTMLElement;
    fireEvent.keyDown(search, { key: "End" });
    expect(followPressed(host), "End in a text field moves the caret, not the log").toBe("false");
    expect(jumpPill(host)).not.toBeNull();
  });

  // W19 (AC4) — "follow state survives a reconnect", the one *Done when* clause with no coverage
  // at all before this task. It holds by construction rather than by a guard: a reconnect happens
  // inside the SDK, the subscription effect's deps exclude it, and the only reset of `following`
  // hangs off `[store]` (D11). That is precisely the kind of truth a later task erases by widening
  // a dep array, with no test to notice. Both directions matter — being dragged to the tail is as
  // wrong as being stranded away from it. No fake timers, and since `MVP-M4-W10` D3 no notice timer
  // is left on this path.
  it("W19 — a full connecting → connected → re-subscribed cycle leaves follow state untouched in both directions", async () => {
    const reconnect = async (client: FakeCentrifuge): Promise<void> => {
      await act(async () => {
        client.emit("state", { newState: "connecting" });
        client.emit("state", { newState: "connected" });
        client.sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: true, recovered: false });
      });
      await frame();
    };

    // (a) following at the tail stays following, and the next batch still lands at the tail.
    const live = await followingAtTail();
    expect(followPressed(live.host)).toBe("true");
    await reconnect(live.client);
    expect(followPressed(live.host)).toBe("true");
    await act(async () => {
      live.client.sub.emit("publication", { data: makeBatch("gen_a", 500, 4, "b-after") });
    });
    await frame();
    expect(atTail(live.el), "a post-reconnect batch still arrives at the tail").toBe(true);
    expect(jumpPill(live.host)).toBeNull();

    // (b) scrolled away with a live count stays away, and the count continues rather than restarting.
    const away = await followingAtTail();
    away.el.scrollTop = AWAY;
    fireEvent.scroll(away.el);
    await act(async () => {
      away.client.sub.emit("publication", { data: makeBatch("gen_a", 500, 6, "b-count") });
    });
    await frame();
    expect(jumpPill(away.host)?.textContent).toContain("6 new lines");

    await reconnect(away.client);
    expect(followPressed(away.host), "a reconnect must not yank a reader back down").toBe("false");
    expect(jumpPill(away.host)?.textContent, "and the delta continues from where it was").toContain("6 new lines");

    await act(async () => {
      away.client.sub.emit("publication", { data: makeBatch("gen_a", 506, 2, "b-more") });
    });
    await frame();
    expect(jumpPill(away.host)?.textContent).toContain("8 new lines");
  });

  /** The toolbar's pause control, found by whichever of its two accessible names is current. */
  const pauseControl = (host: HTMLElement): HTMLElement => host.querySelector<HTMLElement>('[aria-label="Pause (Space)"], [aria-label="Resume (Space)"]') as HTMLElement;
  const pauseLabel = (host: HTMLElement): string | null => pauseControl(host).getAttribute("aria-label");
  const bannerText = (host: HTMLElement): string => [...host.querySelectorAll(".banner")].map((banner) => banner.textContent ?? "").join(" ");
  const markerText = (host: HTMLElement): string => markers(host).map((marker) => marker.textContent ?? "").join(" ");

  /** The `Menu` popover portals into `document.body` and closes on select, so it is re-opened per read. */
  async function openMoreMenu(host: HTMLElement): Promise<HTMLElement[]> {
    await act(async () => {
      fireEvent.click(host.querySelector<HTMLElement>('[aria-label="More"]') as HTMLElement);
    });
    return [...document.querySelectorAll<HTMLElement>('[role="menu"] .menu__item')];
  }

  async function chooseFromMoreMenu(host: HTMLElement, label: string): Promise<void> {
    const item = (await openMoreMenu(host)).find((candidate) => (candidate.textContent ?? "").includes(label));
    await act(async () => {
      fireEvent.click(item as HTMLElement);
    });
  }

  /** 5 entries, joined and settled — enough that every row is in the DOM and identity is assertable. */
  async function smallPane(count = 5): Promise<{ host: HTMLDivElement; client: FakeCentrifuge; clients: FakeCentrifuge[] }> {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client);
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 0, count) });
    });
    await frame();
    return { host, client, clients };
  }

  // W20 (AC1) — the first two *Done when* clauses, which no case touched before this task: pausing
  // stops **rendering** and auto-scroll while entries keep accumulating. The rendered set and the
  // scroll position are the "stopped" half; the banner's count is the "keeps accumulating" half,
  // and it is the only evidence available — a frozen pane deliberately shows nothing of what
  // arrived. The count is also the invariant-5 enforcement point: one integer delta, not a buffer.
  it("W20 — pause freezes the rendered rows and stops auto-scroll while the store keeps admitting", async () => {
    const { host, client, el } = await followingAtTail();
    expect(followPressed(host), "follow-tail is on before the pause").toBe("true");
    const frozenHeight = spacerHeight(host);
    const frozenRows = rows(host).length;
    const frozenTop = el.scrollTop;

    fireEvent.click(pauseControl(host));
    expect(pauseLabel(host)).toBe("Resume (Space)");

    for (const batch of [makeBatch("gen_a", 500, 3, "b-1"), makeBatch("gen_a", 503, 4, "b-2")]) {
      await act(async () => {
        client.sub.emit("publication", { data: batch });
      });
      await frame();
    }

    expect(spacerHeight(host), "the snapshot is what the pane describes, not the buffer").toBe(frozenHeight);
    expect(rows(host).length, "…and nothing new was rendered into it").toBe(frozenRows);
    expect(el.scrollTop, "auto-scroll stopped").toBe(frozenTop);
    expect(bannerText(host), "the lines still arrived — the banner counts them").toContain("7 new lines are waiting");
  });

  // W21 (AC1) — the third clause. "Resuming shows the current buffer including entries that arrived
  // while paused" is satisfied by rendering the live buffer, not by replaying anything: the store
  // never knew about the pause. So the sharp claims are that the rows are present **exactly once**
  // and in sequence order (a replay would duplicate them), and that resume inserts no marker —
  // nothing was missed, so nothing may be announced as missed.
  it("W21 — resuming renders the live buffer, with the lines that arrived while paused present exactly once and no marker", async () => {
    const { host, client } = await smallPane(3);
    expect(rows(host)).toHaveLength(3);

    fireEvent.click(pauseControl(host));
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 3, 2, "b-2") });
    });
    await frame();
    expect(rows(host), "still frozen on the snapshot").toHaveLength(3);

    fireEvent.click(pauseControl(host));
    await frame();
    expect(rows(host).map((row) => /line (\d+)/.exec(row.textContent ?? "")?.[1])).toEqual(["0", "1", "2", "3", "4"]);
    expect(markerText(host), "nothing was missed, so nothing is announced").toBe("");
    expect(bannerText(host)).not.toContain("Paused.");
    expect(pauseLabel(host)).toBe("Pause (Space)");
  });

  // W22 (AC2) — the defect `MVP-M4-W06` handed forward (its H1): resume used to call
  // `setFollowing(true)` unconditionally, yanking a reader who had deliberately scrolled up back
  // to the tail. Both directions have to hold, because "always follow" and "never follow" each
  // pass one leg. Leg (b) is the half that is invisible without eviction: the compensation is
  // skipped while the snapshot is on screen, so it is owed **once, on resume** — otherwise the
  // same scrollTop points at different lines the moment the live buffer comes back.
  it("W22 — a pause→resume cycle preserves follow in both directions and compensates eviction that happened while paused", async () => {
    // (a) at the tail: resume leaves the reader following, at the tail.
    const live = await followingAtTail();
    fireEvent.click(pauseControl(live.host));
    expect(followPressed(live.host), "a frozen pane follows nothing").toBe("false");
    await act(async () => {
      live.client.sub.emit("publication", { data: makeBatch("gen_a", 500, 5, "b-a") });
    });
    await frame();
    fireEvent.click(pauseControl(live.host));
    await frame();
    expect(followPressed(live.host), "resume restores the follow state the pause began with").toBe("true");
    expect(atTail(live.el), "…and the tail it was pinned to").toBe(true);

    // (b) scrolled away, with the buffer full enough to evict while paused.
    const max = 1_000;
    const evicted = 201; // C5's arithmetic: one past the ceiling splices back to max - 200.
    prefs.set({ bufferMax: max });
    const away = mount();
    const client = away.clients[0] as FakeCentrifuge;
    await join(client);
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 0, max) });
    });
    await frame();
    const el = scroller(away.host);
    el.scrollTop = 10_000;
    fireEvent.scroll(el);
    expect(followPressed(away.host)).toBe("false");

    fireEvent.click(pauseControl(away.host));
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", max, 1, "b-evict") });
    });
    await frame();
    expect(el.scrollTop, "a frozen snapshot is not scrolled under the reader").toBe(10_000);
    expect(followPressed(away.host)).toBe("false");

    fireEvent.click(pauseControl(away.host));
    await frame();
    expect(followPressed(away.host), "a reader who scrolled up must not be yanked back down by resuming").toBe("false");
    expect(el.scrollTop, "the eviction that happened while paused is compensated once, on resume").toBe(10_000 - evicted * ROW_HEIGHT);
  });

  // W23 (AC1, AC3) — the clause that separates the two controls: "the channel subscription is never
  // dropped by Pause, only by the separately labelled Stop Receiving". Asserted at the lifecycle
  // seam rather than by inspection, because a later refactor can unsubscribe on pause and leave
  // every visible thing unchanged. The `trace` pins the teardown order Stop Receiving relies on —
  // `removeSubscription` is what keeps the next `newSubscription` from throwing — and the final leg
  // is D6: starting again opens a fresh stream that backfills, so the copy may not say otherwise.
  it("W23 — pause never touches the stream, Stop Receiving does the whole teardown and Start Receiving opens a fresh one", async () => {
    const { host, client, clients } = await smallPane(3);

    fireEvent.click(pauseControl(host));
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 3, 2, "b-2") });
    });
    await frame();
    fireEvent.click(pauseControl(host));
    await frame();

    expect(client.sub.unsubscribeCalls, "Pause never leaves the channel").toBe(0);
    expect(client.removeSubscriptionCalls).toBe(0);
    expect(client.disconnectCalls).toBe(0);
    expect(client.trace).toEqual(["subscribe", "connect"]);

    await chooseFromMoreMenu(host, "Stop Receiving…");
    await frame();
    expect(client.trace, "the separately labelled control is the one that tears down").toEqual(["subscribe", "connect", "unsubscribe", "removeSubscription", "disconnect"]);
    expect(clients).toHaveLength(1);

    await chooseFromMoreMenu(host, "Start Receiving");
    await frame();
    expect(clients, "starting again opens a fresh client").toHaveLength(2);
    await act(async () => {
      (clients[1] as FakeCentrifuge).sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: false });
    });
    expect(tail.calls, "…which fetches a fresh tail (MVP-M5-W13 D3)").toHaveLength(2);
    expect(markerText(host), "so the marker may not claim those lines are gone").toMatch(/loaded back in/i);
    expect(markerText(host)).not.toMatch(/not shown|will not appear/i);
  });

  // IT3 (MVP-M6-W14 AC3; D4, 🔶10) — Initial tail is read once per stream open: a change while the
  // view is open fetches and re-subscribes nothing, and the next open (Start Receiving) sends it.
  it("IT3 — Initial tail applies at the next open, never to the open view", async () => {
    prefs.set({ tailLines: 100 });
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client);
    expect(tail.calls.map((call) => call.lines), "the first open sends the choice").toEqual([100]);

    act(() => {
      prefs.set({ tailLines: 5000 });
    });
    await frame();
    expect(tail.calls, "a change while open fetches nothing").toHaveLength(1);
    expect(clients, "…and opens nothing").toHaveLength(1);
    expect(client.sub.unsubscribeCalls, "…and leaves nothing").toBe(0);

    await chooseFromMoreMenu(host, "Stop Receiving…");
    await chooseFromMoreMenu(host, "Start Receiving");
    await act(async () => {
      (clients[1] as FakeCentrifuge).sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: false });
    });
    expect(tail.calls.map((call) => call.lines), "the next open sends the new value").toEqual([100, 5000]);
  });

  // W24 (AC3) — the fourth clause, "the controls' labels distinguish rendering from ingestion",
  // which was half-true as copied: "Not receiving" was unreachable because Stop Receiving resets
  // the connection state and the connection arm outranked it, so the viewer reported the user's own
  // action as a fault and pushed a "Connecting…" banner behind it. This case is also the tripwire
  // for `MVP-M4-W10`, which owns this ternary next and must not restore the old precedence (R1).
  it("W24 — the labels distinguish rendering from ingestion, and a deliberate stop is never reported as a fault", async () => {
    const { host, client } = await smallPane(3);
    await act(async () => {
      client.emit("state", { newState: "connected" });
    });
    expect(statusOf(host).textContent).toContain("Live");

    fireEvent.click(pauseControl(host));
    expect(pauseLabel(host)).toBe("Resume (Space)");
    expect(pauseControl(host).getAttribute("aria-pressed")).toBe("true");
    expect(statusOf(host).textContent, "rendering is paused; ingestion is not").toContain("Paused");
    expect(bannerText(host)).toContain("Paused.");

    fireEvent.click(pauseControl(host));
    expect(pauseLabel(host)).toBe("Pause (Space)");
    expect(pauseControl(host).getAttribute("aria-pressed")).toBe("false");

    await chooseFromMoreMenu(host, "Stop Receiving…");
    await frame();
    expect(statusOf(host).textContent, "the ingestion pause outranks the connection state it caused").toContain("Not receiving");
    expect(statusOf(host).textContent).not.toContain("Not connected");
    expect(bannerText(host)).toContain("You stopped receiving this stream");
    expect(bannerText(host), "nothing is reconnecting — the user stopped it").not.toMatch(/connecting to the log stream|connection lost/i);
    expect((await openMoreMenu(host)).map((item) => item.textContent ?? "").join(" ")).toContain("Start Receiving");
  });

  // W25 (AC3) — the key the status bar and the toolbar both advertise. It sat on the `.logpane`
  // `onKeyDown` while `.logpane` is `tabIndex={-1}` with nothing focusing it, so it was dead on
  // arrival — the `End` defect D3 fixed, left here on purpose. The guard is the interesting half:
  // a native control takes `Space` on key **up**, so a window handler would toggle twice on the
  // Pause button itself. jsdom synthesises no click from keyboard activation, so the assertion is
  // that the hotkey is **suppressed** on an activatable target, not that the toggle count is one.
  it("W25 — Space toggles the rendering pause from anywhere in the window, and is inert in a text field or on a control", async () => {
    const { host } = await smallPane(3);
    expect(pauseLabel(host)).toBe("Pause (Space)");

    fireEvent.keyDown(document.body, { key: " " });
    expect(pauseLabel(host), "no focus anywhere in the pane, and the advertised key still lands").toBe("Resume (Space)");
    fireEvent.keyDown(document.body, { key: " " });
    expect(pauseLabel(host), "…and toggles back").toBe("Pause (Space)");

    fireEvent.keyDown(host.querySelector<HTMLElement>('[aria-label="Filter lines"]') as HTMLElement, { key: " " });
    expect(pauseLabel(host), "Space in a text field types a space").toBe("Pause (Space)");

    fireEvent.keyDown(pauseControl(host), { key: " " });
    expect(pauseLabel(host), "a focused control activates itself on key up; the hotkey must not toggle as well").toBe("Pause (Space)");
  });

  // W26 (AC1) — Clear View while paused. `clear()` empties the buffer, but the frozen snapshot is a
  // separate array: without dropping it the cleared rows stay on screen **and alive in memory**, so
  // the command looks like a no-op and a snapshot of a buffer that no longer exists holds the
  // bounded-buffer invariant open for as long as the pause lasts.
  it("W26 — Clear View while paused empties the pane and drops the freeze", async () => {
    const { host } = await smallPane(4);
    fireEvent.click(pauseControl(host));
    expect(rows(host)).toHaveLength(4);

    await chooseFromMoreMenu(host, "Clear View");
    await frame();
    expect(rows(host), "a snapshot must not outlive the buffer it was taken from").toHaveLength(0);
    expect(host.querySelector('[data-testid="log-empty"]')).not.toBeNull();
    expect(bannerText(host)).not.toContain("Paused.");
    expect(pauseLabel(host), "the freeze went with it").toBe("Pause (Space)");
  });

  // W40/W41 (`MVP-M6-W15` AC1, D1, D10) — Clear View while scrolled up. An emptied list is at the
  // bottom, so the clear re-follows: otherwise the pill stays behind counting lines that are gone,
  // and the next lines arrive under a reader who is no longer reading anything.
  it.each<[string, string, number]>([
    ["W40", "part-way up", AWAY],
    ["W41", "at the very top", 0],
  ])("%s — Clear View while scrolled %s resumes follow-tail: Follow is pressed, the pill is gone, and the next lines stay pinned", async (_id, _where, top) => {
    const { host, client, el } = await followingAtTail();
    el.scrollTop = top;
    fireEvent.scroll(el);
    expect(followPressed(host)).toBe("false");
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 500, 7) });
    });
    await frame();
    expect(jumpPill(host)?.textContent, "the stale count the defect left behind").toContain("7 new lines");

    await chooseFromMoreMenu(host, "Clear View");
    await frame();
    expect(followPressed(host), "Clear View resumes follow-tail").toBe("true");
    expect(jumpPill(host), "…so no pill is left behind").toBeNull();

    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", 507, 100) });
    });
    await frame();
    expect(spacerHeight(host), "lines arrived, so the tail check below is not vacuous").toBe(100 * ROW_HEIGHT);
    expect(atTail(el), "the next lines stay pinned to the newest").toBe(true);
    expect(followPressed(host)).toBe("true");
    expect(jumpPill(host)).toBeNull();
  });

  /**
   * `MVP-M4-W08`. Every clause of this task's *Done when* already had code and none of it had a
   * case: the pane's reading surface — the stream cue, the clock, the filter — was entirely
   * uncovered. These eleven are that safety net, plus the four corrections D5, D6, D7b and D9.
   */

  /** Join, emit one batch with W08's per-entry overrides, settle. The start of every W08 case. */
  async function pane(count: number, per?: (sequence: number) => EntryOverride, from = 0, outcome: BackfillOutcome = reply([])): Promise<{ host: HTMLDivElement; client: FakeCentrifuge }> {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client, logsChannel(HOST, CONTAINER), outcome);
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", from, count, `b-${String(from)}`, per) });
    });
    await frame();
    return { host, client };
  }

  async function emitBatch(client: FakeCentrifuge, from: number, count: number, batchId: string, per?: (sequence: number) => EntryOverride): Promise<void> {
    await act(async () => {
      client.sub.emit("publication", { data: makeBatch("gen_a", from, count, batchId, per) });
    });
    await frame();
  }

  const stderrOnly = (): EntryOverride => ({ stream: "stderr" });

  // W29 (AC2; re-pointed by L1-M5-W08 AC4, D6) — stdout and stderr stay distinguishable (arch §22),
  // now by the word alone: 🔶16 took the bar and wash off the stream, so no class or attribute on
  // the row may be derived from it. stdout still renders the gutter — an omitted tag would collapse
  // the columns, which is why the empty span exists at all.
  it("W29 — a mixed batch marks every stderr row with the word alone, and leaves stdout's gutter in place", async () => {
    const { host } = await pane(6, (sequence) => (sequence % 2 === 1 ? { stream: "stderr" } : {}));

    const all = rows(host);
    expect(all).toHaveLength(6);
    expect(stderrRows(host), "one marked row per stderr entry, no more").toHaveLength(3);
    for (const row of all) expect(row.className, "no stream-derived class on the row").not.toMatch(/stderr|stdout/);

    const plain = all.filter((row) => tagText(row) !== "stderr");
    expect(plain).toHaveLength(3);
    for (const row of plain) {
      expect(row.querySelector(".lrow__tag"), "stdout still renders the gutter, so the columns line up").not.toBeNull();
      expect(tagText(row), "…but carries no word").toBe("");
    }
  });

  // W30 (AC2, AC5; re-pointed by L1-M5-W08 AC1, AC4, D6) — the shape `NOTES.md:197` measured against
  // the live stack: all four real containers write 100 % stderr, so All / stderr are the same view,
  // which is the predicate behaving on single-stream data (D1a), and D6's badge shows it. Under 🔶16
  // (superseding 🔶11) that buffer must read calmly: with no parsable level, no row has a level cue
  // or a glyph and the Level badge is absent — the word `stderr` is all that marks them.
  it("W30 — an all-stderr buffer with no levels reads calmly, and narrowing by stream changes nothing", async () => {
    const { host } = await pane(20, stderrOnly);

    expect(stderrRows(host), "every line carries the word").toHaveLength(20);
    for (const row of rows(host)) {
      expect(row.hasAttribute("data-level"), "no level, no cue").toBe(false);
      expect(row.querySelector('[role="img"]'), "no glyph").toBeNull();
    }
    expect(streamCount(host), "the badge describes the buffer the toggle can narrow").toBe("20");
    expect(levelCount(host), "no warning or error is buffered").toBeNull();
    const before = rows(host).map((row) => row.textContent ?? "");
    expect(statusLine(host)).toBe("20 lines");

    fireEvent.click(streamRadio(host, "stderr"));
    expect(streamRadio(host, "stderr").getAttribute("aria-checked")).toBe("true");
    expect(rows(host).map((row) => row.textContent ?? ""), "All and stderr are the same view on this data").toEqual(before);
    expect(statusLine(host), "nothing was excluded — the denominator equals the numerator").toBe("20 of 20 lines");
    expect([...streamGroup(host).querySelectorAll('[role="radio"]')], "still three stream options, no fourth").toHaveLength(3);
  });

  // W31 (AC3) — the clause "timestamps render in viewer-local time from UTC", plus D4's rule that
  // every *absolute* rendering stays ISO, plus D5. Leg (c) is the correction: `logStore.ts` parses
  // the backend's epoch encoding of "Docker gave no timestamp" straight back to `0`, so before D5
  // the row showed a 1970 wall clock as if it were a reading.
  it("W31 — the row clock is viewer-local with the UTC ISO on hover, follows both preferences, and never shows an absent timestamp as 1970", async () => {
    const { host, client } = await pane(3);

    // (a) local text, UTC title, one instant.
    const first = timeCells(host)[0] as HTMLElement;
    expect(first.textContent, "the wall clock is the viewer's own").toBe(formatLogTime(EPOCH, { hour12: false, utc: false, showDate: true }));
    expect(first.getAttribute("title"), "hover stays the unambiguous UTC value (D4, NOTES.md:88)").toBe(new Date(EPOCH).toISOString());

    // (b) both Settings preferences reach the row, and the toolbar toggle removes the cell.
    await act(async () => {
      prefs.set({ utc: true });
    });
    expect((timeCells(host)[0] as HTMLElement).textContent).toBe(formatLogTime(EPOCH, { hour12: false, utc: true, showDate: true }));
    await act(async () => {
      prefs.set({ showTimestamps: false });
    });
    expect(timeCells(host), "the timestamp toggle removes the element, not just its text").toHaveLength(0);
    await act(async () => {
      prefs.set({ showTimestamps: true, utc: false });
    });

    // (c) `timestamp_unix_nano = 0` reaches the browser as the epoch string (`envelope.go:322-329`).
    await emitBatch(client, 3, 1, "b-notime", () => ({ timestamp: "1970-01-01T00:00:00.000Z" }));
    const absent = timeCells(host)[3] as HTMLElement;
    // The dated placeholder (`L1-M5-W09` D8).
    expect(absent.textContent, "a placeholder, never an invented reading").toBe("---------- --:--:--.---");
    expect(absent.getAttribute("title")).toBe("Docker reported no timestamp for this line");
    expect(host.textContent).not.toContain("1970");
  });

  // W32 (AC4, AC5) — the substring filter as a narrowing view, and the structural proof that no
  // regex search exists: the needle goes through `escapeRegExp`, so `.*` is two characters. A live
  // regex would match all 31 lines; a literal substring matches the one line that contains them.
  it("W32 — the substring filter narrows the view, and a regex metacharacter query matches only itself", async () => {
    const { host, client } = await pane(30);
    expect(rows(host)).toHaveLength(30);

    typeFilter(host, "line 1"); // "line 1" plus "line 10".."line 19"
    expect(rows(host)).toHaveLength(11);
    expect(spacerHeight(host), "the spacer describes the filtered view, not the buffer").toBe(11 * ROW_HEIGHT);
    expect(statusLine(host)).toBe("11 of 30 lines");

    await emitBatch(client, 30, 1, "b-meta", () => ({ message: "wildcard .* literal" }));
    typeFilter(host, ".*");
    expect(rows(host), "a regex would have matched every line here").toHaveLength(1);
    expect(rows(host)[0]?.textContent).toContain("wildcard .* literal");
    expect(statusLine(host)).toBe("1 of 31 lines");
  });

  // W33 (AC4) — the stderr-only toggle the *Done when* names, shipped as the superset All / stdout
  // / stderr control. It is a predicate over the Docker stream tag and nothing else (D1), so the
  // claim is exactly that each option leaves one stream and All puts the buffer back.
  it("W33 — the Stream toggle narrows to one stream over the loaded buffer, and All restores it", async () => {
    const { host } = await pane(12, (sequence) => (sequence % 2 === 1 ? { stream: "stderr" } : {}));
    expect(rows(host)).toHaveLength(12);

    fireEvent.click(streamRadio(host, "stderr"));
    expect(rows(host)).toHaveLength(6);
    expect(stderrRows(host), "…and they are the stderr ones").toHaveLength(6);
    expect(streamRadio(host, "stderr").getAttribute("aria-checked")).toBe("true");
    expect(streamRadio(host, "All").getAttribute("aria-checked"), "the selection moved rather than accumulating").toBe("false");
    expect(statusLine(host)).toBe("6 of 12 lines");

    fireEvent.click(streamRadio(host, "stdout"));
    expect(rows(host)).toHaveLength(6);
    expect(stderrRows(host), "the other stream, with none of the first").toHaveLength(0);

    fireEvent.click(streamRadio(host, "All"));
    expect(rows(host), "clearing the stream filter restores every buffered entry").toHaveLength(12);
    expect(statusLine(host)).toBe("12 lines");
  });

  // W34 (AC4) — "filtering must not break virtualization". C4 proves the unfiltered bound; this is
  // the same bound with a filter active, which is the case that would regress if `visible` were
  // ever materialised into the DOM instead of fed to the virtualizer. The match count is derived
  // from an independent literal-substring pass, so the assertion does not borrow the viewer's memo.
  it("W34 — a filter matching thousands of lines keeps the DOM viewport-bounded while the spacer tracks the matches", async () => {
    const total = 5_000;
    const { host } = await pane(total);
    const bound = Math.ceil(VIEWPORT / ROW_HEIGHT) + 2 * OVERSCAN + 1;
    expect(rows(host).length).toBeLessThanOrEqual(bound);

    const expected = Array.from({ length: total }, (_, i) => `line ${String(i)}`).filter((message) => message.includes("1")).length;
    expect(expected, "a filter that still matches thousands of lines is the interesting one").toBeGreaterThan(2_000);

    typeFilter(host, "1");
    const rendered = rows(host).length;
    expect(rendered).toBeGreaterThan(0);
    expect(rendered, `rendered ${String(rendered)} rows for ${String(expected)} matches`).toBeLessThanOrEqual(bound);
    expect(spacerHeight(host), "the scroll height describes the filtered view").toBe(expected * ROW_HEIGHT);
    expect(statusLine(host)).toBe(`${expected.toLocaleString("en-US")} of ${total.toLocaleString("en-US")} lines`);
  });

  // W35 (AC4) — the *Done when*'s "filtering is a view, not a mutation" in both directions:
  // entries that arrive under an active filter are buffered normally even though they never
  // appear, and clearing restores every buffered entry in sequence order. Both exits are asserted
  // because they are separate code paths — the Clear button and `Escape` in `ui/controls.tsx`.
  it("W35 — entries arriving under an active filter are buffered, and clearing restores every one in sequence order", async () => {
    const { host, client } = await pane(20);
    typeFilter(host, "line 1");
    expect(rows(host)).toHaveLength(11);

    await emitBatch(client, 20, 5, "b-quiet", (sequence) => ({ message: `quiet ${String(sequence)}` }));
    expect(rows(host), "a filter hides arrivals; it does not refuse them").toHaveLength(11);
    expect(statusLine(host), "…and the buffer they went into is bigger for it").toBe("11 of 25 lines");

    fireEvent.click(host.querySelector('[aria-label="Clear"]') as HTMLElement);
    expect(rows(host).map((row) => /(?:line|quiet) (\d+)/.exec(row.textContent ?? "")?.[1]), "every buffered entry is back, in order").toEqual(Array.from({ length: 25 }, (_, i) => String(i)));
    expect(statusLine(host)).toBe("25 lines");

    typeFilter(host, "line 1");
    expect(rows(host)).toHaveLength(11);
    fireEvent.keyDown(filterField(host), { key: "Escape" });
    expect(rows(host), "Escape is the other way back").toHaveLength(25);
    expect(statusLine(host)).toBe("25 lines");
  });

  // W36 (AC5) — D9 at the empty state. Marker rows always pass the filter by design, so counting
  // rows rather than entries left a filter that matches nothing looking like a filter that
  // matched a separator: no "No lines match this filter.", and a status bar reading "1 of 4".
  it("W36 — a filter matching zero entries says so, even when a marker row survives it", async () => {
    // A failed backfill leaves a `from-here` marker above the live lines (MVP-M5-W13 D6).
    const { host } = await pane(3, undefined, 5, { ok: false, reason: "unavailable" });
    expect(markers(host)).toHaveLength(1);
    expect(rows(host)).toHaveLength(3);

    typeFilter(host, "zzz-no-such-line");
    expect(rows(host)).toHaveLength(0);
    expect(markers(host), "the marker still passes — which is exactly why the count may not be the row count").toHaveLength(1);
    expect(emptyText(host)).toBe("No lines match this filter.");
    expect(statusLine(host), "entries on both sides of the `of`").toBe("0 of 3 lines");
  });

  // W37 (AC5) — the other half of D9. "Copied N lines" has to be the number of lines that were
  // actually written, and `visibleText()` narrows to entries while the count did not — so the
  // toast over-reported by one per marker. Asserted against the clipboard payload rather than by
  // inspection, because the two numbers can only disagree at the seam between them.
  it("W37 — the status bar and the copy toast count entries, not marker rows", async () => {
    const written = captureClipboard();
    render(<Toasts />);
    const { host } = await pane(4, undefined, 5, { ok: false, reason: "unavailable" });
    expect(markers(host), "one separator plus four entries").toHaveLength(1);
    expect(rows(host)).toHaveLength(4);
    expect(statusLine(host), "a separator is not a line").toBe("4 lines");

    await chooseFromMoreMenu(host, "Copy Loaded Lines");
    await frame();
    expect(document.querySelector(".toasts")?.textContent).toContain("Copied 4 lines");
    expect(written().split("\n"), "the toast's number is the number of lines that were written").toHaveLength(4);
  });

  // W38 (AC5) — D6. `counters.stderr` is a lifetime total and monotone by design (`MVP-M4-W05`
  // D5), so on a buffer that has evicted it promises rows the toggle cannot show. The case is
  // built so the old source would fail it: far more stderr entries are emitted than the bound
  // holds, and the badge must read what survived.
  it("W38 — the stderr badge counts the stderr entries still in the buffer, not the ones this session received", async () => {
    const emitted = 100;
    const remaining = 20; // 100 rows against a 40 bound splice back to 40 - min(max(200, 0), 20).
    prefs.set({ bufferMax: 40 });
    const { host } = await pane(emitted, stderrOnly);

    expect(spacerHeight(host), "eviction fired").toBe(remaining * ROW_HEIGHT);
    expect(streamCount(host), "the lifetime counter would still read 100 here").toBe(String(remaining));
    expect(Number(streamCount(host)), "strictly fewer than were received").toBeLessThan(emitted);

    fireEvent.click(streamRadio(host, "stderr"));
    expect(statusLine(host), "the badge and the denominator describe the same buffer").toBe(`${String(remaining)} of ${String(remaining)} lines`);
  });

  // W39 (AC5; extended by L1-M5-W08 AC5, D9; inverted by L1-M9-W19 AC3, AC8) — the cut list still
  // holds on the rendered surface: no regex, saved-filter or preset control. 🔶22 put text, stream
  // and level on the server (arch §25's 🔶22 note), so the wire leg is inverted: they travel only as
  // a history query, the newest one alone survives, and the open path (subscribe, tail) is untouched.
  it("W39 — the pane offers nothing scope cut, and its filters reach the server only as one history query, never through the open path", async () => {
    const { host, client } = await pane(5);

    expect(host.querySelectorAll('input[aria-label="Filter lines"]'), "one search field, in Filter mode by default").toHaveLength(1);
    expect([...streamGroup(host).querySelectorAll('[role="radio"]')].map((radio) => (radio.textContent ?? "").trim())).toEqual(["All", "stdout", "stderr"]);
    expect([...levelGroup(host).querySelectorAll('[role="radio"]')].map((radio) => (radio.textContent ?? "").trim())).toEqual(["All", "Warnings and errors", "Errors"]);

    const trace = [...client.trace];
    const tailCalls = tail.calls.length;
    typeFilter(host, "line 2");
    fireEvent.click(streamRadio(host, "stderr"));
    fireEvent.click(levelRadio(host, "Errors"));
    expect(client.trace, "no subscribe and no round trip on the open path").toEqual(trace);
    expect(tail.calls).toHaveLength(tailCalls);
    expect(pages.calls.at(-1)?.query, "the last change is the one query").toMatchObject({ q: "line 2", stream: "stderr", level: "error" });
    expect(pages.calls.slice(0, -1).map((call) => call.signal.aborted), "every earlier one was aborted").toEqual(pages.calls.slice(0, -1).map(() => true));

    const items = (await openMoreMenu(host)).map((item) => item.textContent ?? "");
    expect(items).toEqual(expect.arrayContaining(["Save Loaded Lines…", "Copy Loaded Lines", "Jump to Time…", "Download Range…"]));
    const cut = /regex|saved|preset/i;
    const names = [...host.querySelectorAll<HTMLElement>("[aria-label]")].map((el) => el.getAttribute("aria-label") ?? "");
    for (const name of [...names, ...items]) expect(name, name).not.toMatch(cut);
  });

  /** `MVP-M6-W16`. The severity slot; `+` proves D4's placement directly after the stream tag. */
  const sevSlot = (row: HTMLElement): HTMLElement | null => row.querySelector<HTMLElement>(".lrow__tag + .lrow__sev");
  type Severity = { tint: string; word: RegExp; glyph: { label: string; icon: string } | null } | null;
  /** `[7] <date> <time>`: the stack's own NATS header, before its `[LVL]` label (spec §7 F1). */
  const NATS = "[7] 2026/10/01 12:00:00.000000";

  // W42–W46 (`MVP-M6-W16` AC1, AC2; re-pointed by `L1-M5-W08` AC2, AC3, D6) — an all-stderr buffer,
  // one pane per parsed level plus no level, each message paired with the `data-level` the parser
  // must give it. The glyph follows the parsed level: two distinct named shapes for error and warn,
  // an empty slot otherwise; the tint marks the level word; a body word or column 81 gives nothing.
  it.each<[string, string, [message: string, level: string | null][], Severity]>([
    ["W42", "error", [['level=error msg="db down"', "error"], ["FATAL boot failed", "error"], ["panic: runtime error", "error"], [`${NATS} [ERR] auth`, "error"], [`${NATS} [FTL] down`, "error"], ['{"level":"error","msg":"x"}', "error"]], { tint: "lv-error", word: /^(error|err|fatal|ftl|panic)$/i, glyph: { label: "Error", icon: "lucide-octagon-alert" } }],
    ["W43", "warn", [["level=warn slow", "warn"], ["WARNING: disk 91%", "warn"], [`${NATS} [WRN] slow consumer`, "warn"]], { tint: "lv-warn", word: /^(warn|warning|wrn)$/i, glyph: { label: "Warning", icon: "lucide-triangle-alert" } }],
    ["W44", "info", [["level=info started", "info"], [`${NATS} [INF] listening`, "info"]], { tint: "lv-info", word: /^(info|inf)$/i, glyph: null }],
    ["W45", "debug and trace", [["level=debug a", "debug"], ["DBG b", "debug"], [`${NATS} [TRC] c`, "trace"]], { tint: "lv-debug", word: /^(debug|dbg|trc)$/i, glyph: null }],
    ["W46", "no-level", [["line 0", null], [`${"x".repeat(81)} error`, null], ["connection error: refused", null], ["info about the cache", null]], null],
  ])("%s — an all-stderr %s pane takes its cue, glyph and tint from each line's parsed level, with only the word for the stream", async (_id, _cls, cases, expected) => {
    const { host } = await pane(cases.length, (sequence) => ({ stream: "stderr", message: cases[sequence]?.[0] ?? "" }));
    const all = rows(host);
    expect(all).toHaveLength(cases.length);
    all.forEach((row, i) => {
      const [message, level] = cases[i] ?? ["", null];
      expect(row.getAttribute("data-level"), message).toBe(level);
      expect(tagText(row), message).toBe("stderr");

      const slot = sevSlot(row) as HTMLElement;
      expect(slot, `${message}: every entry row has the slot, after the tag`).not.toBeNull();
      const glyph = expected?.glyph;
      if (glyph) {
        expect([slot.getAttribute("role"), slot.getAttribute("aria-label"), slot.getAttribute("title")], message).toEqual(["img", glyph.label, glyph.label]);
        const svgs = [...slot.querySelectorAll("svg")];
        expect(svgs, message).toHaveLength(1);
        expect(svgs[0]?.classList.contains(glyph.icon), `${message}: error and warn differ in shape`).toBe(true);
        expect(svgs[0]?.getAttribute("aria-hidden"), "the slot carries the name; the drawing is decorative").toBe("true");
      } else {
        expect([slot.getAttribute("role"), slot.getAttribute("aria-label"), slot.childElementCount], `${message}: an empty slot`).toEqual([null, null, 0]);
      }

      const msg = row.querySelector(".lrow__msg") as HTMLElement;
      if (expected) expect(msg.querySelector(`.${expected.tint}`)?.textContent ?? "", `${message}: the tint is unchanged`).toMatch(expected.word);
      else expect(row.querySelector('[class^="lv-"]'), `${message}: no tint`).toBeNull();
      expect(msg.textContent, "the glyph adds no text to the line").toBe(message);
    });
  });

  // W47 (`MVP-M6-W16` AC3; re-pointed by `L1-M5-W08` AC3, D6) — the glyph and the level cue are
  // severity's, so they survive everything that removes the tint: Colour log levels off, a Filter
  // hit over the level word, and a stdout row. The tint itself behaves exactly as before.
  it("W47 — the glyph and data-level ignore Colour log levels, an overlapping Filter hit and the stream, while the tint behaves as before", async () => {
    const mixed: EntryOverride[] = [
      { stream: "stdout", message: "level=error a" },
      { stream: "stderr", message: "[WRN] b" },
      { stream: "stderr", message: "INFO c" },
      { stream: "stdout", message: "line 3" },
      { stream: "stderr", message: "DEBUG d" },
    ];
    const { host } = await pane(mixed.length, (sequence) => mixed[sequence] ?? {});
    const labels = (): (string | null)[] => rows(host).map((row) => sevSlot(row)?.getAttribute("aria-label") ?? null);
    const levels = (): (string | null)[] => rows(host).map((row) => row.getAttribute("data-level"));
    expect(host.querySelector(".lv-error"), "with colour on, the stdout error row is tinted").not.toBeNull();

    // (i) Colour log levels off: the tint goes everywhere; the glyph, the bar and the dimming stay.
    await act(async () => {
      prefs.set({ colorizeLevels: false });
    });
    await frame();
    expect(host.querySelector('[class^="lv-"]'), "colour off removes every tint").toBeNull();
    expect(tagText(rows(host)[0] as HTMLElement), "row 0 is a stdout row").toBe("");
    expect(labels()).toEqual(["Error", "Warning", null, null, null]);
    expect(levels(), "the bar and the dimming are not optional").toEqual(["error", "warn", "info", null, "debug"]);
    for (const row of rows(host).slice(2)) expect(sevSlot(row)?.childElementCount).toBe(0);

    // (ii) Colour back on, then a Filter hit over the level word: the hit replaces the tint, as before.
    await act(async () => {
      prefs.set({ colorizeLevels: true });
    });
    typeFilter(host, "error");
    await frame();
    expect(rows(host)).toHaveLength(1);
    const row = rows(host)[0] as HTMLElement;
    expect(row.querySelector(".hit")?.textContent).toBe("error");
    expect(row.querySelector(".lv-error"), "an overlapping hit replaces the tint").toBeNull();
    expect(labels(), "…and the glyph stays").toEqual(["Error"]);
  });

  /** `L1-M5-W08`. The message cell's text, which is the entry's message exactly. */
  const messagesShown = (host: HTMLElement): string[] => rows(host).map((row) => row.querySelector(".lrow__msg")?.textContent ?? "");

  // W08-V1 (L1-M5-W08 AC1, AC3, AC4; D6) — the *Done when* buffer: stderr lines in logrus, zap/Caddy
  // JSON, loguru's `| LEVEL |`, klog and plain text. Each row's cue is its parsed level and nothing
  // else; a line with no level gets none although it is stderr, and the stream is only the word.
  it("W08-V1 — in an all-stderr buffer of five formats, each row's level cue and glyph follow its parsed level, and stderr is only the word", async () => {
    const LOGRUS = 'time="2026-10-17T12:00:00Z"';
    const LOGURU = "2026-10-17 12:00:00.000 +00:00";
    const buffer: [message: string, level: "error" | "warn" | "info" | null][] = [
      [`${LOGRUS} level=error msg="db down"`, "error"],
      [`${LOGRUS} level=warning msg="disk 91%"`, "warn"],
      [`${LOGRUS} level=info msg="started"`, "info"],
      ['{"level":"error","ts":1760702400.1,"logger":"http.log","msg":"dial tcp: i/o timeout"}', "error"],
      ['{"level":"warn","ts":1760702400.2,"msg":"slow upstream"}', "warn"],
      ['{"level":"info","ts":1760702400.3,"msg":"served"}', "info"],
      [`${LOGURU} | ERROR    | app:main:1 - boom`, "error"],
      [`${LOGURU} | WARNING  | app:main:2 - slow`, "warn"],
      ["E1017 12:00:00.000000       1 controller.go:123] sync failed", "error"],
      ["W1017 12:00:00.000000       1 controller.go:124] retrying", "warn"],
      ["I1017 12:00:00.000000       1 controller.go:125] synced", "info"],
      ["listening on :8080", null],
      ["connection error: refused", null],
    ];
    const glyphs = { error: ["Error", "lucide-octagon-alert"], warn: ["Warning", "lucide-triangle-alert"] } as const;
    const { host } = await pane(buffer.length, (sequence) => ({ stream: "stderr", message: buffer[sequence]?.[0] ?? "" }));
    const all = rows(host);
    expect(all).toHaveLength(buffer.length);
    all.forEach((row, i) => {
      const [message, level] = buffer[i] ?? ["", null];
      expect(row.getAttribute("data-level"), message).toBe(level);
      const slot = sevSlot(row) as HTMLElement;
      const glyph = level === "error" || level === "warn" ? glyphs[level] : null;
      if (glyph) {
        expect([slot.getAttribute("role"), slot.getAttribute("aria-label")], message).toEqual(["img", glyph[0]]);
        expect(slot.querySelector("svg")?.classList.contains(glyph[1]), message).toBe(true);
      } else {
        expect([slot.getAttribute("role"), slot.childElementCount], `${message}: an empty slot`).toEqual([null, 0]);
      }
      expect(tagText(row), message).toBe("stderr");
      expect(row.className, `${message}: no stream-derived class`).not.toMatch(/stderr/);
      expect(row.hasAttribute("data-stream"), message).toBe(false);
    });
  });

  // W08-V2 (L1-M5-W08 AC1, AC5; D9) — the Level filter narrows the loaded buffer and intersects with
  // the Stream and text filters; the failed backfill's marker passes every one of them, and the
  // status line, the empty state and Copy follow the narrowed view.
  it("W08-V2 — the Level filter narrows to warnings and errors and to errors, composing with the Stream and text filters", async () => {
    const written = captureClipboard();
    const mixed: EntryOverride[] = [
      { stream: "stdout", message: "level=error a" },
      { stream: "stderr", message: "[ERR] b" },
      { stream: "stdout", message: "WARN c" },
      { stream: "stderr", message: '{"level":"warn","msg":"d"}' },
      { stream: "stdout", message: "level=info e" },
      { stream: "stderr", message: "line f" },
      { stream: "stderr", message: "DEBUG g" },
      { stream: "stdout", message: "error in body h" },
    ];
    const text = mixed.map((entry) => entry.message ?? "");
    const { host } = await pane(mixed.length, (sequence) => mixed[sequence] ?? {}, 0, { ok: false, reason: "unavailable" });
    expect(markers(host)).toHaveLength(1);
    expect(statusLine(host)).toBe("8 lines");

    fireEvent.click(levelRadio(host, "Warnings and errors"));
    expect(messagesShown(host)).toEqual(text.slice(0, 4));
    expect(statusLine(host)).toBe("4 of 8 lines");
    expect(markers(host), "a marker passes the Level filter").toHaveLength(1);
    expect([levelRadio(host, "All"), levelRadio(host, "Warnings and errors")].map((radio) => radio.getAttribute("aria-checked"))).toEqual(["false", "true"]);
    expect(streamRadio(host, "All").getAttribute("aria-checked"), "the selection moved within the Level group only").toBe("true");

    fireEvent.click(levelRadio(host, "Errors"));
    expect(messagesShown(host)).toEqual(text.slice(0, 2));
    expect(statusLine(host)).toBe("2 of 8 lines");
    await chooseFromMoreMenu(host, "Copy Loaded Lines");
    expect(written().split("\n").map((line) => line.split(" ").slice(2).join(" ")), "Copy carries exactly the narrowed entries").toEqual(text.slice(0, 2));

    fireEvent.click(streamRadio(host, "stderr"));
    expect(messagesShown(host), "Level and Stream intersect").toEqual([text[1]]);
    expect(statusLine(host)).toBe("1 of 8 lines");

    typeFilter(host, "zzz");
    expect(rows(host)).toHaveLength(0);
    expect(markers(host)).toHaveLength(1);
    expect(emptyText(host)).toBe("No lines match this filter.");
    expect(statusLine(host)).toBe("0 of 8 lines");

    typeFilter(host, "");
    fireEvent.click(streamRadio(host, "All"));
    fireEvent.click(levelRadio(host, "All"));
    expect(rows(host)).toHaveLength(8);
    expect(statusLine(host)).toBe("8 lines");
  });

  // W08-V3 (L1-M5-W08 AC6; D10) — the badge on "Warnings and errors" counts the loaded buffer, from
  // the same pass as the stderr badge: after eviction it is what survived, not the session total,
  // and no active filter — Stream, text or Level — narrows it.
  it("W08-V3 — the Warnings and errors badge counts the loaded buffer's error and warn entries, whatever filter is active", async () => {
    prefs.set({ bufferMax: 40 });
    const { host } = await pane(100, (sequence) => (sequence % 4 === 0 ? { message: `level=error n${String(sequence)}` } : sequence % 4 === 1 ? { message: `level=warn n${String(sequence)}` } : {}));
    expect(statusLine(host), "100 rows against a 40 bound splice back to 20 (W38)").toBe("20 lines");
    expect(levelCount(host), "the session received 50; the buffer holds 10").toBe("10");

    fireEvent.click(streamRadio(host, "stderr"));
    expect(rows(host), "every entry is stdout").toHaveLength(0);
    expect(levelCount(host), "not narrowed by the Stream filter").toBe("10");
    fireEvent.click(streamRadio(host, "All"));
    typeFilter(host, "n81");
    expect(rows(host)).toHaveLength(1);
    expect(levelCount(host), "nor by the text filter").toBe("10");
    typeFilter(host, "");

    fireEvent.click(levelRadio(host, "Warnings and errors"));
    expect(statusLine(host), "the badge is exactly what the option shows").toBe("10 of 20 lines");
    expect(levelCount(host)).toBe("10");

    const plain = await pane(3);
    expect(levelCount(plain.host), "no warning or error, no badge").toBeNull();
  });

  /** `MVP-M4-W10`. SDK events in the SDK's own order (G1): client first, then the subscription. */
  type SdkEvent = ["client" | "sub", string, unknown];
  const CHANNEL = logsChannel(HOST, CONTAINER);
  const FIRST_JOIN: SdkEvent[] = [["client", "state", { newState: "connected" }], ["sub", "subscribed", { channel: CHANNEL, wasRecovering: false }]];
  const DROP: SdkEvent[] = [["client", "state", { newState: "connecting" }], ["sub", "subscribing", { channel: CHANNEL, code: 1 }], ["client", "state", { newState: "connected" }]];
  const SUBSCRIBE_ERROR: SdkEvent = ["sub", "error", { channel: CHANNEL, type: "subscribe", error: { code: 100, message: "internal server error", temporary: true } }];
  async function drive(client: FakeCentrifuge, events: SdkEvent[]): Promise<void> {
    await act(async () => {
      for (const [target, event, ctx] of events) (target === "client" ? client : client.sub).emit(event, ctx);
    });
    await frame();
  }
  const control = (fields: Record<string, unknown>): Record<string, unknown> => ({ version: 1, hostId: HOST, containerId: CONTAINER, streamGeneration: "gen_a", ...fields });

  // V1 (MVP-M4-W10 AC1, AC2, D1, D2, D11) — "all four connection states render and are
  // distinguishable", plus the two bookends. jsdom applies no stylesheet (G5), so distinguishable
  // means a distinct (text, class, dot) triple; the raw state stays in `data-state` beside the
  // label, the shell reads the same label, and a refused subscribe is `degraded`, not a notice.
  it("V1 — each connection state renders its own word, class, dot and banner, and the shell sees the same label", async () => {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    const rows: { events: SdkEvent[]; label: string; raw: string; text: string; cls: string; dot: string; banner: [string, string] | null }[] = [
      { events: [], label: "connecting", raw: "connecting", text: "Connecting…", cls: "conn conn--warn", dot: "dot dot--orange dot--pulse", banner: ["banner--warn", "Connecting to the log stream"] },
      { events: FIRST_JOIN, label: "connected", raw: "connected", text: "Live", cls: "conn", dot: "dot dot--green dot--pulse", banner: null },
      { events: DROP.slice(0, 2), label: "reconnecting", raw: "connecting", text: "Reconnecting…", cls: "conn conn--warn", dot: "dot dot--orange dot--pulse", banner: ["banner--warn", "Connection lost. Reconnecting"] },
      { events: DROP.slice(2), label: "recovering", raw: "connected", text: "Recovering…", cls: "conn conn--warn", dot: "dot dot--orange", banner: ["banner--warn", "Recovering the lines sent while you were away"] },
      { events: [SUBSCRIBE_ERROR], label: "degraded", raw: "connected", text: "Degraded", cls: "conn conn--error", dot: "dot dot--hollow", banner: ["banner--error", "can't reach this container's log stream"] },
      { events: [["client", "state", { newState: "disconnected" }]], label: "disconnected", raw: "disconnected", text: "Not connected", cls: "conn conn--error", dot: "dot dot--red", banner: ["banner--error", "Reload the page"] },
    ];
    const triples = new Set<string>();
    for (const row of rows) {
      await drive(client, row.events);
      const status = statusOf(host);
      expect(status.getAttribute("data-connection"), row.label).toBe(row.label);
      expect(connection.get(), "the pill reads the pane's label").toBe(row.label);
      expect(status.getAttribute("data-state"), row.label).toBe(row.raw);
      expect(status.textContent, row.label).toBe(row.text);
      expect(status.className.trim(), row.label).toBe(row.cls);
      expect(status.querySelector("i")?.className, row.label).toBe(row.dot);
      const banners = [...host.querySelectorAll<HTMLElement>(".banner")];
      expect(banners, `${row.label}: one connection banner at most, and no notice`).toHaveLength(row.banner === null ? 0 : 1);
      if (row.banner !== null) {
        expect(banners[0]?.classList.contains(row.banner[0]), row.label).toBe(true);
        expect(banners[0]?.textContent, row.label).toContain(row.banner[1]);
      }
      triples.add(`${row.text}|${row.cls}|${row.dot}`);
    }
    expect(triples.size, "six states, six distinguishable renderings").toBe(6);
    expect(bannerText(host)).not.toContain("internal server error");
  });

  // V2 (MVP-M4-W10 AC1, AC3, D4, D5) — the two control envelopes on the real path, which died at
  // `asLogBatch` before this task. A warning's count is shown three ways; a stopped container reads
  // "Ended", and Ended outranks every connection arm, so a refused resubscribe after the stop is
  // not reported as a connection fault.
  it("V2 — a live stream_warning shows its count, and a live container_stopped reads Ended even through a degraded reconnect", async () => {
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await drive(client, FIRST_JOIN);
    await act(async () => {
      tail.resolve(reply([]));
    });
    await emitBatch(client, 0, 3, "b-0");

    await drive(client, [["sub", "publication", { data: control({ type: "stream_warning", reason: "messages_dropped", count: 250 }) }]]);
    expect(markers(host).find((marker) => marker.textContent?.includes("250 lines")), "a dropped marker with the count").toBeDefined();
    expect(host.querySelector(".logstatus__warn")?.textContent).toContain("250 missing");
    expect(bannerText(host)).toContain("250 lines were dropped upstream");
    expect([...host.querySelectorAll(".banner button")].map((button) => button.textContent)).toContain("Show Where");

    await drive(client, [["sub", "publication", { data: control({ type: "stream_status", status: "container_stopped" }) }]]);
    expect(statusOf(host).textContent).toBe("Ended");
    expect(markerText(host)).toContain("Container stopped");

    await drive(client, [...DROP, SUBSCRIBE_ERROR]);
    expect(statusOf(host).getAttribute("data-connection"), "the label is still tracked").toBe("degraded");
    expect(statusOf(host).textContent, "…but Ended outranks it").toBe("Ended");
    expect(host.querySelector(".banner--error"), "no degraded banner for an ended stream").toBeNull();
  });

  // V3 (MVP-M4-W10 AC1, AC4, D3, D-61) — the SDK's own `recovered: false` drives the indicator, not
  // an inferred diff: one marker and the chip at once, never a banner, and the next jump is counted
  // into the chip with no second marker. The last leg is C-g(ii): the deleted 900 ms diff used to
  // announce "recovered" after a first connect, so it waits past that in real time (D-63).
  it("V3 — a failed recovery shows one marker and the chip at once, the next jump fills in the count, and nothing claims a recovery", async () => {
    const recovery = (recovered: boolean): SdkEvent[] => [...DROP, ["sub", "subscribed", { channel: CHANNEL, wasRecovering: true, recovered }]];
    const chip = (host: HTMLElement): string | null => host.querySelector(".logstatus__warn")?.textContent ?? null;
    const gapMarkers = (host: HTMLElement): HTMLElement[] => markers(host).filter((marker) => /may be missing/i.test(marker.textContent ?? ""));

    const { host, client } = await pane(5);
    await drive(client, FIRST_JOIN);
    await drive(client, recovery(false));
    expect(gapMarkers(host), "exactly one marker").toHaveLength(1);
    expect(chip(host)).toBe("Lines may be missing");
    expect(bannerText(host)).not.toMatch(/recover/i);

    await emitBatch(client, 12, 1, "b-12");
    expect(chip(host), "sequences 5–11 are counted").toBe("7 missing");
    expect(gapMarkers(host), "…under the same marker").toHaveLength(1);
    expect(rows(host).at(-1)?.textContent).toContain("line 12");

    const clean = await pane(5);
    await drive(clean.client, [...FIRST_JOIN, ...recovery(true)]);
    expect(markers(clean.host)).toHaveLength(0);
    expect(chip(clean.host)).toBeNull();

    const fresh = mount();
    await drive(fresh.clients[0] as FakeCentrifuge, FIRST_JOIN);
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 1_000));
    });
    expect(fresh.host.querySelectorAll(".banner"), "no notice at all after a first connect").toHaveLength(0);
  });

  // BF9 (MVP-M5-W13 AC1, AC3; D6) — "a failed backfill shows an explicit marker and live output
  // continues". Whatever the cause, the pane opens on one neutral inline marker that names none,
  // never a banner or a notice, and live lines render below it with the status reading Live.
  it("BF9 — a failed backfill opens the pane on the from-here marker, raises no banner, and live output continues below it", async () => {
    for (const reason of ["unavailable", "busy", "overflow"] as const) {
      const { host, clients, unmount } = mount();
      const client = clients[0] as FakeCentrifuge;
      await drive(client, [["client", "state", { newState: "connected" }]]);
      await join(client, CHANNEL, { ok: false, reason });
      await emitBatch(client, 4_812, 2, "b-live");

      const order = paneOrder(host);
      expect(order[0]?.className, reason).toContain("lmark--neutral");
      expect(order[0]?.textContent, reason).toBe("Earlier lines could not be loaded · new output appears as it arrives");
      expect(order.slice(1).map((el) => /line (\d+)/.exec(el.textContent ?? "")?.[1]), reason).toEqual(["4812", "4813"]);
      expect(markers(host), `${reason}: one marker, and none from the live sequence`).toHaveLength(1);
      expect(host.querySelectorAll(".banner"), `${reason}: never a banner`).toHaveLength(0);
      expect(statusOf(host).textContent, reason).toBe("Live");
      unmount();
    }
  });

  /** `L1-M5-W09`. Each rendered entry's shade, by message — the row's identity on screen. */
  const shadeByMessage = (host: HTMLElement): Map<string, boolean> => new Map(rows(host).map((row) => [row.querySelector(".lrow__msg")?.textContent ?? "", row.classList.contains("is-shaded")]));
  /** Rendered entries at consecutive `data-index` alternate (G4: "adjacent" is n and n + 1, both `.lrow`); at least one pair. */
  const alternates = (host: HTMLElement): boolean => {
    const all = rows(host);
    let pairs = 0;
    for (let i = 1; i < all.length; i++) {
      const [a, b] = [all[i - 1] as HTMLElement, all[i] as HTMLElement];
      if (Number(b.dataset.index) !== Number(a.dataset.index) + 1) continue;
      pairs++;
      if (a.classList.contains("is-shaded") === b.classList.contains("is-shaded")) return false;
    }
    return pairs > 0;
  };

  // W09-V1 (L1-M5-W09 AC2; D2, invariant 5) — the shade is keyed on the row, so a full buffer's odd
  // head eviction, an eviction behind a paused view and the resume all leave every surviving line
  // with the shade it had, and nothing is kept beside the buffer to achieve it.
  it("W09-V1 — stripes alternate, and every surviving line keeps its shade across an odd eviction, a paused eviction and the resume", async () => {
    const max = 1_000;
    const evicted = 201; // C5's arithmetic: one past the ceiling splices back to max - 200.
    prefs.set({ bufferMax: max });
    const { host, clients } = mount();
    const client = clients[0] as FakeCentrifuge;
    await join(client);
    await emitBatch(client, 0, max, "b-fill");
    const el = scroller(host);
    el.scrollTop = 10_000;
    fireEvent.scroll(el);
    await frame();

    // (a) the reading position, recorded.
    const recorded = shadeByMessage(host);
    expect(alternates(host), "adjacent entries alternate").toBe(true);
    const keeps = (label: string): void => {
      const now = shadeByMessage(host);
      const shared = [...now.keys()].filter((message) => recorded.has(message));
      expect(shared.length, `${label}: the same lines are on screen`).toBeGreaterThan(20);
      for (const message of shared) expect(now.get(message), `${label}: ${message}`).toBe(recorded.get(message));
      expect(alternates(host), `${label}: adjacent entries still alternate`).toBe(true);
    };

    // (b) an odd eviction — an index-keyed stripe flips every row here.
    await emitBatch(client, max, 1, "b-evict");
    expect(el.scrollTop, "C5's correction holds the reader's lines").toBe(10_000 - evicted * ROW_HEIGHT);
    fireEvent.scroll(el);
    await frame();
    keeps("after an odd eviction");

    // (c) the store evicts again behind the frozen view; the resume settles the owed correction.
    fireEvent.click(pauseControl(host));
    await emitBatch(client, max + 1, evicted, "b-paused");
    keeps("frozen while the store evicts");
    fireEvent.click(pauseControl(host));
    await frame();
    expect(el.scrollTop, "W22's correction, owed once on resume").toBe(10_000 - 2 * evicted * ROW_HEIGHT);
    fireEvent.scroll(el);
    await frame();
    keeps("after the resume");

    // (d) a marker takes a position but carries no shade.
    const flagged = await pane(4, undefined, 0, { ok: false, reason: "unavailable" });
    expect(markers(flagged.host)).toHaveLength(1);
    expect(markers(flagged.host)[0]?.classList.contains("is-shaded"), "markers are unshaded").toBe(false);
    expect(alternates(flagged.host)).toBe(true);
  });

  // W09-V2 (L1-M5-W09 AC2; D2, R1) — the shade belongs to the row, not to its visible index: under a
  // filter each row keeps its own shade, so adjacent visible rows can match and the hairline separates them.
  it("W09-V2 — under a filter each visible row keeps its unfiltered shade, even where adjacent rows then match", async () => {
    const { host } = await pane(10, (n) => ({ message: n % 2 === 0 ? `keep ${String(n)}` : `drop ${String(n)}` }));
    expect(alternates(host), "unfiltered, adjacent entries alternate").toBe(true);
    const unfiltered = shadeByMessage(host);

    typeFilter(host, "keep");
    const kept = shadeByMessage(host);
    expect([...kept.keys()]).toEqual(["keep 0", "keep 2", "keep 4", "keep 6", "keep 8"]);
    expect(new Set(kept.values()).size, "a visible-index key would alternate these").toBe(1);
    for (const [message, shaded] of kept) expect(shaded, message).toBe(unfiltered.get(message));
  });

  // W09-V3 (L1-M5-W09 AC4, AC5; D1, D7, D8) — the dated gutter on the row: the date is its own run,
  // Show date off removes it, and a line with no timestamp keeps the gutter's width in every mode.
  it("W09-V3 — the row reads YYYY-MM-DD HH:mm:ss.SSS with the date as its own run, drops it with Show date off, and the placeholder keeps the width", async () => {
    const { host, client } = await pane(3);
    await emitBatch(client, 3, 1, "b-notime", () => ({ timestamp: "1970-01-01T00:00:00.000Z" }));
    const cell = (i: number): HTMLElement => timeCells(host)[i] as HTMLElement;

    // (a) the default reading.
    const dated = formatLogTime(EPOCH, { hour12: false, utc: false, showDate: true });
    expect(dated).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$/);
    expect(cell(0).textContent).toBe(dated);
    expect(cell(0).querySelector(".lrow__date")?.textContent, "the date is its own run, with its space").toBe(dated.slice(0, 11));
    expect(cell(0).getAttribute("title"), "hover stays UTC ISO").toBe(new Date(EPOCH).toISOString());

    // (b) Show date off.
    await act(async () => {
      prefs.set({ showDate: false });
    });
    expect(host.querySelector(".lrow__date"), "date off removes the run").toBeNull();
    expect(cell(0).textContent).toBe(formatLogTime(EPOCH, { hour12: false, utc: false, showDate: false }));

    // (c) the placeholder is as wide as a reading, in every mode.
    for (const hour12 of [false, true]) {
      for (const showDate of [false, true]) {
        await act(async () => {
          prefs.set({ hour12, showDate });
        });
        const placeholder = cell(3).textContent ?? "";
        expect(placeholder, JSON.stringify({ hour12, showDate })).toHaveLength((cell(0).textContent ?? "").length);
        expect(placeholder, "no digit and no meridiem letters").not.toMatch(/\d|AM|PM/);
      }
    }
  });

  // W09-V4 (L1-M5-W09 AC3; D3) — `ROW_HEIGHT` mirrors `--log-row-h`, and nothing else guards the
  // mirror: jsdom applies no stylesheet, so the tokens are read as text (W07-R1's approach).
  it("W09-V4 — ROW_HEIGHT equals --log-row-h in :root and both density overrides", () => {
    const tokens = readFileSync(joinPath(dirname(fileURLToPath(import.meta.url)), "..", "..", "styles", "tokens.css"), "utf8");
    const rowH = (selector: RegExp): string | undefined => /--log-row-h:\s*([^;]+);/.exec(selector.exec(tokens)?.[1] ?? "")?.[1]?.trim();
    expect({ regular: rowH(/^:root \{([^}]*)\}/m), compact: rowH(/:root\[data-log-density="compact"\] \{([^}]*)\}/), roomy: rowH(/:root\[data-log-density="roomy"\] \{([^}]*)\}/) }).toEqual({
      regular: `${String(PITCH.regular)}px`,
      compact: `${String(PITCH.compact)}px`,
      roomy: `${String(PITCH.roomy)}px`,
    });
    expect(PITCH, "the pitch includes the 1 px hairline").toEqual({ compact: 19, regular: 21, roomy: 25 });
  });

  // W09-V5 (L1-M5-W09 AC3; D3, D4) — the eviction correction is exact at every density's pitch, and
  // entries and markers both render at it; regular is C5.
  it("W09-V5 — in compact and roomy, rows and markers render at the pitch and a head eviction shifts scrollTop by exactly evicted × pitch", async () => {
    const max = 1_000;
    const evicted = 201;
    for (const density of ["compact", "roomy"] as const) {
      const pitch = PITCH[density];
      prefs.set({ logDensity: density, bufferMax: max });
      const { host, clients } = mount();
      const client = clients[0] as FakeCentrifuge;
      await join(client);
      await emitBatch(client, 0, max, `b-${density}`);
      expect(rows(host).every((row) => row.style.minHeight === `${String(pitch)}px`), density).toBe(true);
      expect(spacerHeight(host), density).toBe(max * pitch);

      const el = scroller(host);
      el.scrollTop = 10_000;
      fireEvent.scroll(el);
      await emitBatch(client, max, 1, `b-${density}-evict`);
      expect(spacerHeight(host), density).toBe((max - evicted + 1) * pitch);
      expect(el.scrollTop, `${density}: exactly evicted × pitch`).toBe(10_000 - evicted * pitch);

      const flagged = await pane(2, undefined, 0, { ok: false, reason: "unavailable" });
      expect(markers(flagged.host)[0]?.style.minHeight, `${density}: a marker shares the pitch`).toBe(`${String(pitch)}px`);
    }
  });

  /** `L1-M5-W10`. The issue's evidence line with its redacted host replaced by a reserved one (D1); hrefs are literals (G1). */
  const EVIDENCE = '[api/sources/:id/ingest] ingest of "dogs" failed: Error [UpstreamError]: Upstream https://upstream.example/download_channels?portal=dogs returned HTTP 404';
  const EVIDENCE_URL = "https://upstream.example/download_channels?portal=dogs";
  const linkOf = (row: HTMLElement): HTMLAnchorElement => row.querySelector<HTMLAnchorElement>("a.lrow__link") as HTMLAnchorElement;
  const selection = (host: HTMLElement): boolean[] => rows(host).map((row) => row.classList.contains("is-selected"));

  // W10-V1 (L1-M5-W10 AC1, AC3; D1, D4, D10, D13) — the *Done when* buffer: each http(s) URL is one
  // new-tab, noopener link covering exactly its text; frames, paths, versions, credentials and other
  // schemes stay text; the row's text is the message; a tint beside a link stays outside it.
  it("W10-V1 — in the evidence buffer each http(s) URL is one new-tab link covering its own text, and everything else stays text", async () => {
    const buffer: [message: string, links: [text: string, href: string][]][] = [
      [EVIDENCE, [[EVIDENCE_URL, EVIDENCE_URL]]],
      ["at async l (.next/server/chunks/_05u.wp6._.js:1:5624)", []],
      ["at <unknown> (.next/server/chunks/[root-of-the-server]__0_ug598._.js:68:2267)", []],
      ["loaded config.yaml from /etc/app (node.js v1.2.3, main.go:42)", []],
      ["retry https://user:pass@db.example/ and https://deploy@git.example/r.git", []],
      ["javascript:alert(1) data:text/html,x file:///etc/hosts ftp://files.example/", []],
      ['upstream url="https://a.example/v1/items?id=7", next (see https://b.example/docs).', [["https://a.example/v1/items?id=7", "https://a.example/v1/items?id=7"], ["https://b.example/docs", "https://b.example/docs"]]],
      ['{"level":"info","msg":"proxy","target":"http://backend:8080/healthz"}', [["http://backend:8080/healthz", "http://backend:8080/healthz"]]],
    ];
    const { host } = await pane(buffer.length, (n) => ({ message: buffer[n]?.[0] ?? "" }));
    const all = rows(host);
    expect(all).toHaveLength(buffer.length);
    all.forEach((row, i) => {
      const [message, expected] = buffer[i] ?? ["", []];
      const anchors = [...row.querySelectorAll("a")];
      expect(anchors.map((a) => [a.textContent, a.getAttribute("href")]), message).toEqual(expected);
      for (const a of anchors) {
        const attrs = [a.className, a.getAttribute("target"), a.getAttribute("rel"), a.getAttribute("tabindex"), a.getAttribute("draggable"), a.getAttribute("title")];
        expect(attrs, message).toEqual(["lrow__link", "_blank", "noopener noreferrer", "-1", "false", a.getAttribute("href")]);
      }
    });
    expect(messagesShown(host), "linking changes no row's text").toEqual(buffer.map(([message]) => message));
    const tint = all[7]?.querySelector(".lv-info");
    expect(tint?.textContent).toBe("info");
    expect(tint?.closest("a"), "the tint beside a link is not inside it").toBeNull();
  });

  // W10-V2 (L1-M5-W10 AC1, AC4; D5, D6) — a link click never reaches the row's selection toggle, for
  // any button or modifier, and keeps the browser's default unless it ends a drag-select inside the
  // link (G5: `fireEvent` returns `false` exactly when the default was prevented). Space still pauses
  // with a row link focused; under the old `a[href]` guard it stayed `Pause (Space)`.
  it("W10-V2 — plain, modified and middle link clicks keep the default and leave the selection alone, a drag-select opens nothing, and Space still pauses", async () => {
    const written = captureClipboard();
    const { host } = await pane(2, (n) => ({ message: n === 0 ? EVIDENCE : "see https://b.example/x" }));
    fireEvent.click(rows(host)[0] as HTMLElement);
    expect(selection(host)).toEqual([true, false]);
    const readout = statusLine(host);
    expect(readout).toMatch(/^#0 · stdout · /);

    expect(fireEvent.click(linkOf(rows(host)[0] as HTMLElement)), "a plain click opens the new tab").toBe(true);
    for (const init of [{}, { ctrlKey: true }, { metaKey: true }, { shiftKey: true }, { altKey: true }, { button: 1 }]) {
      expect(fireEvent.click(linkOf(rows(host)[1] as HTMLElement), init), JSON.stringify(init)).toBe(true);
      expect(selection(host), JSON.stringify(init)).toEqual([true, false]);
    }
    expect(statusLine(host)).toBe(readout);

    const a0 = linkOf(rows(host)[0] as HTMLElement);
    // `setBaseAndExtent` replaces whatever an earlier case left selected; `addRange` would not (G6).
    document.getSelection()?.setBaseAndExtent(a0.firstChild as Text, 2, a0.firstChild as Text, 6);
    expect(fireEvent.click(a0), "the click that ends a drag-select inside the link does not navigate").toBe(false);
    expect(fireEvent.click(a0, { ctrlKey: true }), "a modified click keeps its default").toBe(true);
    document.getSelection()?.removeAllRanges();
    expect(selection(host)).toEqual([true, false]);

    await act(async () => {
      fireEvent.click([...host.querySelectorAll("button")].find((b) => b.textContent === "Copy Line") as HTMLElement);
    });
    expect(written()).toBe(EVIDENCE);

    a0.focus();
    expect(document.activeElement).toBe(a0);
    fireEvent.keyDown(a0, { key: " " });
    expect(pauseLabel(host), "a focused row link does not take Space").toBe("Resume (Space)");
  });

  // W10-V3 (L1-M5-W10 AC1, AC3; D3, D13) — Find hits are clipped at a link's edges: a hit inside a
  // URL renders inside the anchor, one across an edge splits into pieces that still read the hit,
  // and hits stay capped at 40 per row whatever the links.
  it("W10-V3 — a Find hit inside a URL renders inside the link, a hit across its edge splits, and hits stay capped at 40", async () => {
    const long = `https://a.example/${"x".repeat(50)}`;
    const { host } = await pane(2, (n) => ({ message: n === 0 ? EVIDENCE : long }));
    const modes = host.querySelector<HTMLElement>('[role="radiogroup"][aria-label="Search mode"]') as HTMLElement;
    fireEvent.click([...modes.querySelectorAll<HTMLElement>('[role="radio"]')].find((radio) => radio.textContent === "Find") as HTMLElement);
    const find = async (value: string): Promise<{ row0: HTMLElement; row1: HTMLElement }> => {
      fireEvent.change(host.querySelector('[aria-label="Find in lines"]') as HTMLInputElement, { target: { value } });
      await frame();
      expect(messagesShown(host), value).toEqual([EVIDENCE, long]);
      const [row0, row1] = rows(host) as [HTMLElement, HTMLElement];
      return { row0, row1 };
    };
    const hits = (row: HTMLElement): [text: string | null, inLink: boolean][] => [...row.querySelectorAll(".hit")].map((hit) => [hit.textContent, hit.closest("a") !== null]);

    let { row0, row1 } = await find("download");
    expect(hits(row0)).toEqual([["download", true]]);
    expect(row0.querySelector(".hit")?.classList.contains("hit--active")).toBe(true);
    expect(linkOf(row0).textContent).toBe(EVIDENCE_URL);

    ({ row0 } = await find("dogs returned"));
    expect(hits(row0), "split at the link's end").toEqual([["dogs", true], [" returned", false]]);
    ({ row0 } = await find("Upstream https"));
    expect(hits(row0), "split at the link's start").toEqual([["Upstream ", false], ["https", true]]);

    ({ row1 } = await find("x"));
    expect(hits(row1), "the 40-hit cap holds inside a link").toEqual(Array.from({ length: 40 }, () => ["x", true]));
    expect(row1.querySelectorAll("a")).toHaveLength(1);
    expect(linkOf(row1).textContent).toBe(long);
  });

  // W10-V4 (L1-M5-W10 AC5; D2, D8, G8) — jsdom has no layout, so this guards the cause: the link
  // rules touch no font, size, weight or box metric, so `ROW_HEIGHT` holds; W10-M1 (e) measures it.
  it("W10-V4 — every .lrow__link rule declares only colour, cursor and underline properties, with the accent on hover and no raw colour", () => {
    const css = readFileSync(joinPath(dirname(fileURLToPath(import.meta.url)), "..", "..", "styles", "screens.css"), "utf8").replace(/\/\*[\s\S]*?\*\//g, "");
    const rules = [...css.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
      .filter((m) => (m[1] ?? "").includes(".lrow__link"))
      .map((m) => ({ selector: (m[1] ?? "").trim(), decls: new Map((m[2] ?? "").split(";").filter((d) => d.trim() !== "").map((d) => [d.slice(0, d.indexOf(":")).trim(), d.slice(d.indexOf(":") + 1).trim()])) }));
    expect(rules.length).toBeGreaterThanOrEqual(2);
    const allowed = ["color", "cursor", "text-decoration", "text-decoration-line", "text-decoration-style", "text-decoration-color", "text-decoration-thickness", "text-underline-offset"];
    for (const { selector, decls } of rules) {
      for (const [property, value] of decls) {
        expect(allowed, `${selector} { ${property} }`).toContain(property);
        expect(value, `${selector} { ${property} }`).not.toMatch(/#[0-9a-f]{3,8}\b|rgba?\(|hsla?\(/i);
      }
    }
    const base = rules.find((r) => r.selector === ".lrow__link");
    const hover = rules.find((r) => r.selector === ".lrow__link:hover");
    expect(base?.decls.get("text-decoration")).toContain("underline");
    expect(base?.decls.has("color"), "the resting link keeps the message's ink").toBe(false);
    expect(hover?.decls.get("color")).toBe("var(--accent-text)");
  });

  // ---- `L1-M9-W18`: scroll-back. Pages come only from `fakePages`; history cases stub `scrollTo` (G1).

  /** A pane whose tail is joined and settled, with the bottom position recorded, as a browser's scroll event would (G2). */
  async function historyPane(tailEntries: LogTailEntry[], options: { combined?: boolean } = {}): Promise<{ host: HTMLDivElement; clients: FakeCentrifuge[]; client: FakeCentrifuge; el: HTMLElement; unmount: () => void }> {
    const { host, clients, unmount } = mount(options);
    const client = clients[0] as FakeCentrifuge;
    await join(client, logsChannel(HOST, CONTAINER), reply(tailEntries));
    await frame();
    const el = scroller(host);
    stubScrollTo(el);
    fireEvent.scroll(el);
    return { host, clients, client, el, unmount };
  }

  /** `L1-M9-W19`: a sheet from the More menu. It portals into `document.body` (G8). */
  async function openSheetFor(host: HTMLElement, label: string): Promise<HTMLElement> {
    await chooseFromMoreMenu(host, label);
    return document.querySelector<HTMLElement>('[role="dialog"]') as HTMLElement;
  }

  // V1 (AC1, AC2, AC3; D2, D6, D9, D22) — card test 1. Three trips to the top: the seam page with
  // the tie group's twins, a page that follows `older`, and one that crosses a divider into the
  // previous container and stops. The window must equal the source exactly, and after every page
  // the line being read keeps its place.
  it("V1 — three scroll-ups cross the seam, a page edge and a divider with no duplicate or missing line, and the row being read never moves", async () => {
    const written = captureClipboard();
    const T = "2027-01-15T08:01:40.0000005Z"; // a tie group at T on both streams heads the tail
    const { host, el } = await historyPane([tailLine(100, { timestamp: T, message: "tie out" }), tailLine(100, { timestamp: T, stream: "stderr", message: "tie err" }), ...tailLines(101, 58)]);
    expect(pages.calls, "opening asks for nothing").toHaveLength(0);

    const prev = archived("f".repeat(64), { name: "web-old" });
    const steps: { reading: string; outcome: HistoryOutcome<LogPage> }[] = [
      { reading: "tie out", outcome: page([...hlines(70, 99), hline(100, { timestamp: T, message: "tie out" }), hline(100, { timestamp: T, stream: "stderr", message: "tie err" })], { older: "cur-p2", archiveHorizon: T }) },
      { reading: "line 70", outcome: page(hlines(40, 69), { older: "cur-p3" }) },
      { reading: "line 40", outcome: page([...hlines(20, 29, (n) => ({ message: `prev ${String(n)}`, containerId: prev.id })), { kind: "divider", olderCursor: "div-older", newerCursor: "div-newer", container: prev }, ...hlines(30, 39)], { older: null, reachedStart: true, startReason: "container-start" }) },
    ];
    for (const [i, step] of steps.entries()) {
      toTop(el);
      expect(pages.calls, `trip ${String(i + 1)} asks once`).toHaveLength(i + 1);
      const before = offsetOf(host, step.reading);
      await land(step.outcome, el);
      expect(offsetOf(host, step.reading), `page ${String(i + 1)}: the row being read did not move`).toBe(before);
    }
    expect([0, 1, 2].map(cursorOf), "the seam's bytes, then each older").toEqual([seamCursor(nanos(T)), "cur-p2", "cur-p3"]);
    expect(pages.calls.map((call) => [call.hostId, call.containerId, call.query.anchor.mode, call.query.limit])).toEqual(Array.from({ length: 3 }, () => [HOST, CONTAINER, "before", 500]));

    toTop(el);
    expect(pages.calls, "the stop marker ends paging").toHaveLength(3);
    const top = paneOrder(host).slice(0, 13).map((node) => (node.classList.contains("lmark") ? `[${(node.textContent ?? "").slice(0, 25)}]` : messageOf(node)));
    expect(top).toEqual(["[Start of this service's h]", ...Array.from({ length: 10 }, (_, i) => `prev ${String(20 + i)}`), "[Earlier container web-old]", "line 30"]);
    expect(host.textContent).toContain("2 duplicates ignored");

    await chooseFromMoreMenu(host, "Copy Loaded Lines");
    const source = [...Array.from({ length: 10 }, (_, i) => `prev ${String(20 + i)}`), ...Array.from({ length: 70 }, (_, i) => `line ${String(30 + i)}`), "tie out", "tie err", ...Array.from({ length: 58 }, (_, i) => `line ${String(101 + i)}`)];
    expect(written().split("\n").map((text) => text.split(" ").slice(2).join(" ")), "the window is the source, exactly").toEqual(source);
  });

  // V2 (AC3; D7, D22; filtered leg rewritten by L1-M9-W19 D10, D11, G10) — the anchor is by key, so
  // it holds in a filter window and where rows are measured; and pause owns the request slot: it
  // aborts and blocks. The Stream click itself asks for the filtered page, which is stdout-only.
  it("V2 — the anchor holds in a stream filter window and in wrap mode, and pausing aborts the page in flight and asks nothing more", async () => {
    const mixed = (n: number): { stream: "stdout" | "stderr" } => ({ stream: n % 2 === 0 ? "stdout" : "stderr" });
    const filtered = await historyPane(tailLines(100, 80, mixed));
    fireEvent.click(streamRadio(filtered.host, "stdout"));
    expect(pages.calls.map((call) => call.query), "the click kicks before main's edge, with the stream").toEqual([{ anchor: { mode: "before", cursor: seamCursor(nanos(stamp(100))) }, limit: 500, stream: "stdout" }]);
    await frame();
    fireEvent.scroll(filtered.el);
    toTop(filtered.el);
    const before = offsetOf(filtered.host, "line 100");
    await land(page(hlines(40, 99, mixed).filter((line) => line.stream === "stdout")), filtered.el);
    expect(offsetOf(filtered.host, "line 100"), "filtered: anchored by key").toBe(before);

    prefs.set({ wrapLines: true });
    const wrapped = await historyPane(tailLines(100, 40));
    await frame();
    toTop(wrapped.el);
    await frame();
    const wrappedBefore = offsetOf(wrapped.host, "line 100");
    await land(page(hlines(60, 99)), wrapped.el);
    await frame();
    expect(offsetOf(wrapped.host, "line 100"), "measured rows: first measurements above the fold are corrected").toBe(wrappedBefore);

    prefs.set({ wrapLines: false });
    const held = await historyPane(tailLines(100, 40));
    toTop(held.el);
    const asked = pages.calls.length;
    const call = pages.calls.at(-1);
    fireEvent.click(pauseControl(held.host));
    expect(call?.signal.aborted, "pause aborts the page in flight").toBe(true);
    held.el.scrollTop = 300;
    fireEvent.scroll(held.el);
    toTop(held.el);
    fireEvent.wheel(held.el, { deltaY: -120 });
    expect(pages.calls, "nothing is asked while paused").toHaveLength(asked);
  });

  // V3 (AC4, AC8; D1, D12, D21) — card test 2: detach and reattach. A reader at the top of a full
  // window loads a page; the newest end goes, live arrivals are counted and not kept, the bottom
  // is not the tail, and Jump to latest reloads tail and live in a new store.
  it("V3 — a prepend into a full window evicts the newest end and detaches, and Jump to latest reloads the tail and live", async () => {
    prefs.set({ bufferMax: 1000 });
    const { host, clients, client, el } = await historyPane(tailLines(0, 1000));
    const shownRows = (): number => spacerHeight(host) / ROW_HEIGHT;
    toTop(el);
    expect(pages.calls[0]?.query.limit, "historyPageLimit(1000)").toBe(250);
    await land(page(hlines(-250, -1)), el);
    expect(shownRows(), "1,250 rows splice back to 800 from the newest end").toBe(800);
    expect(offsetOf(host, "line 0"), "and the row being read stays").toBe(0);

    await emitBatch(client, 1000, 5, "b-live");
    expect(shownRows(), "detached: an arrival is counted, not kept").toBe(800);
    expect(jumpPill(host)?.textContent).toContain("5 new lines");
    el.scrollTop = el.scrollHeight;
    fireEvent.scroll(el);
    expect(followPressed(host), "a detached bottom is not the live tail").toBe("false");
    expect(jumpPill(host)).not.toBeNull();

    fireEvent.click(jumpPill(host) as HTMLElement);
    expect(clients, "a second client").toHaveLength(2);
    await join(clients[1] as FakeCentrifuge, logsChannel(HOST, CONTAINER), reply(tailLines(2000, 3)));
    await frame();
    expect(tail.calls, "…which fetched a second tail on joining").toHaveLength(2);
    expect(rows(host).map(messageOf), "the fresh tail only").toEqual(["line 2000", "line 2001", "line 2002"]);
    expect(markers(host)).toHaveLength(0);
    expect(followPressed(host)).toBe("true");
    expect(jumpPill(host)).toBeNull();
  });

  // V4a (AC6; D14, D24) — card test 3: with the store down the viewer is what it was, plus one
  // notice with a way forward; the trigger stays disarmed until the reader asks.
  it("V4a — with the archive unavailable, the window and live are untouched, the notice offers Try Again, and only Try Again asks again", async () => {
    const { host, client, el } = await historyPane(tailLines(100, 40));
    toTop(el);
    const shown = paneOrder(host).map((node) => node.textContent);
    await land(failure("archive_unavailable"), el);
    expect(bannerText(host)).toContain("The log archive is unavailable, so older lines can't be loaded. Live lines are unaffected.");
    expect(host.querySelector(".banner__action")?.textContent).toBe("Try Again");
    expect(paneOrder(host).map((node) => node.textContent), "the window is untouched").toEqual(shown);
    const height = spacerHeight(host);
    await emitBatch(client, 140, 1, "b-live");
    expect(spacerHeight(host), "live still appends").toBe(height + ROW_HEIGHT);

    el.scrollTop = 300;
    fireEvent.scroll(el);
    toTop(el);
    fireEvent.wheel(el, { deltaY: -120 });
    expect(pages.calls, "disarmed: a failure is not retried at wheel rate").toHaveLength(1);
    fireEvent.click(host.querySelector(".banner__action") as HTMLElement);
    expect(pages.calls, "Try Again asks exactly once").toHaveLength(2);
    expect(cursorOf(1)).toBe(cursorOf(0));
  });

  // V4b (AC6; D14) — an archive that is off for this container is said by a marker, not a notice.
  it("V4b — an archive that is off leaves a history-off marker at the top, raises no notice, and asks nothing more", async () => {
    const { host, el } = await historyPane(tailLines(100, 40));
    toTop(el);
    await land(failure("archive_disabled"), el);
    toTop(el);
    expect(paneOrder(host)[0]?.textContent).toBe("Earlier lines are not archived for this container · showing what Docker still holds");
    expect(bannerText(host)).not.toMatch(/archive|Older lines/);
    el.scrollTop = 300;
    fireEvent.scroll(el);
    toTop(el);
    fireEvent.wheel(el, { deltaY: -120 });
    expect(pages.calls).toHaveLength(1);
  });

  // V4c (AC6; D12, D14) — a cursor the chain no longer accepts is restarted by the reader, never by a yank.
  it("V4c — invalid_cursor says so, and Start Again reloads the tail and live in a new store with no archive rows", async () => {
    const { host, clients, el } = await historyPane(tailLines(100, 40));
    toTop(el);
    await land(page(hlines(60, 99), { older: "cur-p2" }), el);
    toTop(el);
    await land(failure("invalid_cursor"), el);
    expect(bannerText(host)).toContain("This container's history changed while you were reading. Start again from the latest lines.");
    const action = host.querySelector(".banner__action");
    expect(action?.textContent).toBe("Start Again");
    fireEvent.click(action as HTMLElement);
    expect(clients).toHaveLength(2);
    await join(clients[1] as FakeCentrifuge, logsChannel(HOST, CONTAINER), reply(tailLines(200, 2)));
    await frame();
    expect(tail.calls).toHaveLength(2);
    expect(rows(host).map(messageOf)).toEqual(["line 200", "line 201"]);
    expect(bannerText(host)).not.toContain("history changed");
  });

  // V5 (AC7; D13) — Fill from archive on the recovery gap marker: one `after` request from A − 1 ns,
  // the archived lines between A and B inserted above the marker, the twins at A and B absent.
  it("V5 — a recovery gap with lines on both sides offers Fill from archive, which fills A..B above the marker and says so", async () => {
    const written = captureClipboard();
    const { host, client } = await pane(10);
    await act(async () => {
      client.sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: true, recovered: false });
    });
    await emitBatch(client, 20, 10, "b-after");
    const gap = (): HTMLElement => markers(host).find((node) => (node.textContent ?? "").startsWith("Reconnected")) as HTMLElement;
    const button = gap().querySelector("button");
    expect(button?.textContent).toBe("Fill from archive");
    fireEvent.click(button as HTMLElement);
    expect(pages.calls.map((call) => call.query)).toEqual([{ anchor: { mode: "after", cursor: seamCursor(nanos(stamp(9)) - 1n) }, limit: 500 }]);
    await frame();
    expect(gap().querySelector("button")?.textContent).toBe("Filling…");

    await land(page(hlines(9, 21), { newer: null }), scroller(host));
    expect(gap().textContent).toBe("Reconnected · lines sent while you were away may be missing · filled from the archive (10 lines)");
    const order = paneOrder(host);
    const at = order.indexOf(gap());
    expect([messageOf(order[at - 1] as HTMLElement), messageOf(order[at + 1] as HTMLElement)], "filled above the marker").toEqual(["line 19", "line 20"]);
    await chooseFromMoreMenu(host, "Copy Loaded Lines");
    expect(written().split("\n").map((text) => text.split(" ").slice(2).join(" ")), "in order, twins absent").toEqual(Array.from({ length: 30 }, (_, i) => `line ${String(i)}`));
  });

  // V6 (AC2, AC8; D19, D24, invariant 5) — request discipline: nothing on open, one at a time, a
  // bounded run of automatic pages per user event, and no paging from the combined view.
  it("V6 — opening asks nothing, one page is in flight at a time, empty pages continue HISTORY_AUTO_PAGES times then wait, and the combined view never asks", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(() => Promise.reject(new Error("no network egress is in scope")));
    try {
      const { client, el } = await historyPane(tailLines(100, 40));
      await emitBatch(client, 140, 3, "b-live");
      expect(pages.calls, "open + live").toHaveLength(0);

      toTop(el);
      el.scrollTop = 100;
      fireEvent.scroll(el);
      toTop(el);
      fireEvent.wheel(el, { deltaY: -120 });
      expect(pages.calls, "one request at a time").toHaveLength(1);
      for (let i = 0; i <= HISTORY_AUTO_PAGES; i++) await land(page([], { older: `o${String(i)}` }), el);
      expect(pages.calls, "the view stayed in the band: HISTORY_AUTO_PAGES more, then a wait").toHaveLength(1 + HISTORY_AUTO_PAGES);
      expect(Array.from({ length: HISTORY_AUTO_PAGES }, (_, i) => cursorOf(i + 1))).toEqual(Array.from({ length: HISTORY_AUTO_PAGES }, (_, i) => `o${String(i)}`));
      fireEvent.wheel(el, { deltaY: -120 });
      expect(pages.calls, "one upward wheel resumes").toHaveLength(2 + HISTORY_AUTO_PAGES);
      expect(fetchSpy, "every page went through the seam").not.toHaveBeenCalled();
    } finally {
      fetchSpy.mockRestore();
    }

    const asked = pages.calls.length;
    const combined = await historyPane(tailLines(100, 40), { combined: true });
    toTop(combined.el);
    fireEvent.wheel(combined.el, { deltaY: -120 });
    expect(pages.calls, "the combined view never pages").toHaveLength(asked);
  });

  // V7 (AC5; D3, D4, D5, D16, D25) — how history's rows read: the divider names the earlier
  // container through the one formatter, the four stops are distinct (`archive-start` only from a
  // fixture), a split piece says so, and the behind marker carries the warn tone.
  it("V7 — a divider, the four stop reasons, a split piece and the behind marker render as specified", async () => {
    const dated = { hour12: false, utc: false, showDate: true };
    const prev = archived("f".repeat(64), { name: "web-old", image: "shop/web:1.4", startedAt: "2027-01-14T10:00:00Z", lastArchivedAt: "2027-01-14T18:30:00.25Z", removedAt: "2027-01-15T07:00:00Z" });
    const seven = Array.from({ length: 7 }, (_, k) => archived(String(k).repeat(64), { name: `c${String(k)}` }));
    const stops: [LogPage["startReason"], ArchivedContainer[], string][] = [
      ["container-start", [], "Start of this service's history"],
      ["retention", [], "Start of retained history · older lines have passed the archive's retention"],
      ["archive-start", [], "Start of the archive · older lines were never archived"],
      ["ambiguous-predecessor", seven, `History stops here · more than one earlier container could come before this one: ${[0, 1, 2, 3, 4].map((k) => `c${String(k)} (${String(k).repeat(12)})`).join(", ")} and 2 more`],
    ];
    for (const [i, [startReason, candidates, text]] of stops.entries()) {
      const { host, el, unmount } = await historyPane(tailLines(100, 40));
      toTop(el);
      const entries: HistoryEntry[] = i > 0 ? [] : [hline(10, { message: "old" }), { kind: "divider", olderCursor: "d-older", newerCursor: "d-newer", container: prev }, hline(50, { message: "split piece", dataTruncated: true })];
      await land(page(entries, { older: null, reachedStart: true, startReason, candidates, archiveHorizon: i > 0 ? stamp(1_000_000) : stamp(97.5) }), el);
      toTop(el);
      expect(markers(host)[0]?.textContent, String(startReason)).toBe(text);
      if (i === 0) {
        const divider = markers(host).find((node) => (node.textContent ?? "").startsWith("Earlier container")) as HTMLElement;
        expect(divider.textContent).toBe(`Earlier container web-old · ffffffffffff · shop/web:1.4 · ${formatLogTime(Date.parse("2027-01-14T10:00:00Z"), dated)} → ${formatLogTime(Date.parse("2027-01-14T18:30:00.25Z"), dated)} · removed`);
        expect(divider.querySelector(`[title="${prev.id}"]`)?.textContent).toBe("ffffffffffff");
        const split = rows(host).find((row) => messageOf(row).startsWith("split piece"));
        expect(split?.querySelector('[title="Part of a line longer than 256 KiB, archived in pieces"]')).not.toBeNull();
        const behind = markers(host).find((node) => (node.textContent ?? "").startsWith("The archive is 3 s behind"));
        expect(behind?.classList.contains("lmark--warn")).toBe(true);
      }
      unmount();
    }
    expect(pages.calls, "a stop asks nothing more").toHaveLength(stops.length);
  });

  // ---- `L1-M9-W19`: search, find, jump and download over all history. Page fixtures already match
  // the query (G10): the fake filters nothing, so a mismatched fixture would prove nothing.

  // W19-V1 (AC1, AC2, AC8; D10, D11, D21, D22) — card test 1. The narrowing is immediate and asks
  // nothing; after the debounce one page asks before main's own edge with the text, matches days
  // older land above the tail's twin, live matches append, and clearing restores main untouched.
  it("W19-V1 — a filter narrows at once, then finds matches days older than the tail, appends live matches only, and clearing restores the live window", async () => {
    const written = captureClipboard();
    const T = stamp(130);
    const { host, client, el } = await historyPane(tailLines(130, 60, (n) => (n === 130 ? { message: "needle in the tail" } : {})));
    typeFilter(host, "needle");
    expect(rows(host).map(messageOf), "the seed: main's own match, at once").toEqual(["needle in the tail"]);
    expect(statusLine(host)).toBe("1 of 60 lines");
    expect([pages.calls.length, histograms.calls.length], "nothing before the debounce").toEqual([0, 0]);

    await settle();
    expect(pages.calls.map((call) => call.query)).toEqual([{ anchor: { mode: "before", cursor: seamCursor(nanos(T)) }, limit: 500, q: "needle" }]);
    expect(histograms.calls.map((call) => call.query)).toEqual([{ q: "needle", buckets: 1 }]);
    await settleHistogram(histogram(3), 0);
    expect(adornment(host)?.textContent).toBe("3 in all history");

    await land(page([hline(130 - 3 * DAY, { message: "needle three days back" }), hline(130 - 2 * DAY, { message: "needle two days back" }), hline(130, { message: "needle in the tail" })]), el);
    expect(rows(host).map(messageOf), "older matches above, the twin at T dropped").toEqual(["needle three days back", "needle two days back", "needle in the tail"]);
    expect(statusLine(host)).toBe("3 matching lines loaded");

    await emitBatch(client, 190, 2, "b-live", (n) => ({ message: n === 190 ? "needle live" : "plain live" }));
    expect(rows(host).map(messageOf), "only the live match appends").toEqual(["needle three days back", "needle two days back", "needle in the tail", "needle live"]);
    await chooseFromMoreMenu(host, "Copy Loaded Lines");
    expect(written().split("\n").map((text) => text.split(" ").slice(2).join(" "))).toEqual(["needle three days back", "needle two days back", "needle in the tail", "needle live"]);

    fireEvent.click(host.querySelector('[aria-label="Clear"]') as HTMLElement);
    expect(statusLine(host)).toBe("62 lines");
    expect(spacerHeight(host), "main's 60 tail lines and 2 live ones, and no archive row").toBe(62 * ROW_HEIGHT);
    expect(markers(host)).toHaveLength(0);
  });

  // W19-V2 (AC3; D8, D9, D12, invariant 5) — request discipline: nothing on open or live, one page
  // and one histogram per settled change, a newer change aborts both, clicks ask at once, B only
  // after A and never under Level warn, and an over-long q asks nothing and says why.
  it("W19-V2 — open and live ask nothing, text waits for the debounce, a newer change aborts both slots, clicks ask at once, histograms run one at a time, and an over-long q asks nothing", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(() => Promise.reject(new Error("no network egress is in scope")));
    try {
      const { host, client } = await historyPane(tailLines(100, 40));
      await emitBatch(client, 140, 3, "b-live");
      expect([pages.calls.length, histograms.calls.length], "open + live").toEqual([0, 0]);

      for (const value of ["l", "li", "lin", "line", "line 1"]) typeFilter(host, value);
      expect([pages.calls.length, histograms.calls.length], "five keystrokes, nothing yet").toEqual([0, 0]);
      await settle();
      expect([pages.calls.map((call) => call.query.q), histograms.calls.map((call) => call.query)]).toEqual([["line 1"], [{ q: "line 1", buckets: 1 }]]);

      typeFilter(host, "line 12");
      expect([pages.calls[0]?.signal.aborted, histograms.calls[0]?.signal.aborted], "a keystroke aborts both").toEqual([true, true]);
      fireEvent.click(streamRadio(host, "stderr"));
      expect(pages.calls.at(-1)?.query, "a click asks at once, with the pending text").toEqual({ anchor: { mode: "before", cursor: seamCursor(nanos(stamp(100))) }, limit: 500, q: "line 12", stream: "stderr" });
      expect(histograms.calls.at(-1)?.query, "A carries no stream").toEqual({ q: "line 12", buckets: 1 });
      const afterA = histograms.calls.length;
      await settleHistogram(histogram(5, { buckets: [{ start: stamp(0), stdout: 2, stderr: 3 }] }));
      expect(histograms.calls, "B only once A has landed").toHaveLength(afterA + 1);
      expect(histograms.calls.at(-1)?.query).toEqual({ q: "line 12", stream: "stderr", level: "warn", buckets: 1 });

      fireEvent.click(levelRadio(host, "Warnings and errors"));
      expect(pages.calls.at(-1)?.query).toMatchObject({ q: "line 12", stream: "stderr", level: "warn" });
      expect(histograms.calls.at(-1)?.query).toEqual({ q: "line 12", level: "warn", buckets: 1 });
      const underWarn = histograms.calls.length;
      await settleHistogram(histogram(1));
      expect(histograms.calls, "no B under Level warn: A's stream sum serves").toHaveLength(underWarn);
      fireEvent.click(levelRadio(host, "Errors"));
      expect(pages.calls.at(-1)?.query.level).toBe("error");
      expect(pages.calls.filter((call) => !call.signal.aborted), "one page in flight per view").toHaveLength(1);

      const asked = [pages.calls.length, histograms.calls.length];
      typeFilter(host, "x".repeat(257));
      await settle();
      expect([pages.calls.length, histograms.calls.length], "257 code points: never sent, never truncated").toEqual(asked);
      expect(adornment(host)?.textContent).toBe("Loaded lines only · over 256 characters");
      expect(fetchSpy, "every request went through a seam").not.toHaveBeenCalled();
    } finally {
      fetchSpy.mockRestore();
    }
  });

  // W19-V3 (AC2, AC4; D6, D11, D21, D24) — a sparse filter keeps searching within the per-event
  // allowance, the search line follows each page's scannedTo, and a partial count says so.
  it("W19-V3 — a sparse filter auto-continues HISTORY_AUTO_PAGES pages, the search line follows scannedTo to the start, and a partial count reads +", async () => {
    const { host, el } = await historyPane(tailLines(100, 40));
    typeFilter(host, "needle");
    await settle();
    const reached = (i: number): string => stamp(100 - (i + 1) * 3600);
    for (let i = 0; i <= HISTORY_AUTO_PAGES; i++) {
      await land(page([], { older: `o${String(i)}`, scannedTo: reached(i) }), el);
      expect(searchLine(host), `page ${String(i)}`).toBe(`Searched back to ${formatLogTime(Date.parse(reached(i)), dated)} · scroll up to search further`);
    }
    expect(pages.calls, "the kick, then HISTORY_AUTO_PAGES more, then a wait").toHaveLength(1 + HISTORY_AUTO_PAGES);
    fireEvent.wheel(el, { deltaY: -120 });
    expect(pages.calls, "an upward wheel resumes").toHaveLength(2 + HISTORY_AUTO_PAGES);
    expect(cursorOf(1 + HISTORY_AUTO_PAGES)).toBe(`o${String(HISTORY_AUTO_PAGES)}`);
    await land(page([hline(10, { message: "needle at the start" })], { older: null, reachedStart: true, startReason: "container-start" }), el);
    expect(searchLine(host)).toBe("Searched all history");

    await settleHistogram(histogram(3, { scannedTo: stamp(-DAY) }), 0);
    expect(adornment(host)?.textContent).toBe("3+ in all history");
    expect(adornment(host)?.getAttribute("title")).toBe(`Counted back to ${formatLogTime(Date.parse(stamp(-DAY)), dated)}`);
  });

  // W19-V4 (AC4; D2, D6) — the badges: the loaded buffer's counts until a query's histogram lands,
  // then A's stderr sum and B's total over all history, and the buffer's again on failure or no query.
  it("W19-V4 — under a query the badges show histogram counts titled In all history, and the loaded lines' counts otherwise", async () => {
    const { host } = await historyPane(tailLines(100, 40, (n) => (n % 2 === 0 ? { stream: "stderr", message: `level=error ${String(n)}` } : {})));
    const shown = (): [string | null, string | null, string | null, string | null] => [streamCount(host), badgeTitle(host, "Stream"), levelCount(host), badgeTitle(host, "Level")];
    const loaded: ReturnType<typeof shown> = ["20", "In the loaded lines", "20", "In the loaded lines"];
    expect(shown()).toEqual(loaded);
    expect(histograms.calls, "no query, no histogram").toHaveLength(0);

    fireEvent.click(streamRadio(host, "stderr"));
    expect(shown(), "pending: still the loaded lines").toEqual(loaded);
    await settleHistogram(histogram(2234, { buckets: [{ start: stamp(0), stdout: 1000, stderr: 1234 }] }));
    await settleHistogram(histogram(56));
    expect(shown()).toEqual(["1,234", "In all history", "56", "In all history"]);

    fireEvent.click(levelRadio(host, "Errors"));
    await settleHistogram({ ok: false, reason: "busy", code: "busy" });
    expect(shown(), "a busy count falls back to the loaded lines").toEqual(loaded);
    expect(host.querySelector(".banner__action"), "and raises no notice (every notice has an action)").toBeNull();
    fireEvent.click(streamRadio(host, "All"));
    const asked = histograms.calls.length;
    fireEvent.click(levelRadio(host, "All"));
    expect(histograms.calls, "All and All with no text: no histogram").toHaveLength(asked);
    expect(shown()).toEqual(loaded);
  });

  // W19-V5 (AC1, AC5; D6, D13) — card test 2. Previous past the loaded match asks strictly below
  // the seam (floor cursor), opens the match two days back in context with no q, centred and
  // active, and N counts from the oldest; the next press crosses an empty scan cut to four days
  // back; the third reaches the start and says so.
  it("W19-V5 — Find steps past the loaded match to matches days older, each opened in context and counted N of M, and says so at the start", async () => {
    const T = stamp(100);
    const { host } = await historyPane(tailLines(100, 40, (n) => (n === 120 ? { message: "needle now" } : {})));
    fireEvent.click(segment(host, "Search mode", "Find"));
    fireEvent.change(findField(host), { target: { value: "needle" } });
    await settle();
    expect(pages.calls, "Find asks no page by itself").toHaveLength(0);
    expect(histograms.calls.map((call) => call.query)).toEqual([{ q: "needle", buckets: 1 }]);
    await settleHistogram(histogram(3), 0);
    await settleHistogram(histogram(0), 1);
    expect(adornment(host)?.textContent).toBe("3 of 3");

    const opened = async (found: HistoryLine, older: string): Promise<void> => {
      await settlePage(page([found], { older: "unused" }));
      expect(pages.calls.at(-1)?.query, "context around F, with no q").toEqual({ anchor: { mode: "around", cursor: found.cursor }, limit: 500 });
      const base = (Date.parse(found.timestamp) - EPOCH) / 1000;
      await settlePage(page([...hlines(base - 30, base - 1), found, ...hlines(base + 1, base + 30)], { older, newer: `${older}-newer` }));
    };
    press(host, true);
    expect(pages.calls[0]?.query).toEqual({ anchor: { mode: "before", cursor: floorCursor(nanos(T)) }, limit: 1, q: "needle" });
    const F1 = hline(100 - 2 * DAY, { message: "needle two days back", cursor: "f1" });
    await opened(F1, "ctx1");
    const active = rows(host).find((row) => messageOf(row) === "needle two days back") as HTMLElement;
    expect(active.querySelector(".hit--active"), "the found line is the active match").not.toBeNull();
    expect(rows(host).map(messageOf)).toEqual(expect.arrayContaining([`line ${String(100 - 2 * DAY - 1)}`, `line ${String(100 - 2 * DAY + 1)}`]));
    expect(offsetOf(host, "needle two days back"), "centred").toBeCloseTo((VIEWPORT - ROW_HEIGHT) / 2, 0);
    expect(histograms.calls[2]?.query, "N: the matches from F to A's end").toEqual({ q: "needle", from: F1.timestamp, to: stamp(1_000_000), buckets: 1 });
    await settleHistogram(histogram(2), 2);
    expect(adornment(host)?.textContent).toBe("2 of 3");

    press(host, true);
    expect(pages.calls[2]?.query).toEqual({ anchor: { mode: "before", cursor: "ctx1" }, limit: 1, q: "needle" });
    await settlePage(page([], { older: "cut-1", scannedTo: stamp(100 - 3 * DAY) }));
    expect(pages.calls[3]?.query, "an empty scan cut continues from its older").toEqual({ anchor: { mode: "before", cursor: "cut-1" }, limit: 1, q: "needle" });
    await opened(hline(100 - 4 * DAY, { message: "needle four days back", cursor: "f2" }), "ctx2");
    await settleHistogram(histogram(3), 3);
    expect(adornment(host)?.textContent).toBe("1 of 3");

    press(host, true);
    expect(pages.calls[5]?.query.anchor).toEqual({ mode: "before", cursor: "ctx2" });
    await settlePage(page([], { older: null, reachedStart: true, startReason: "container-start" }));
    expect(adornment(host)?.textContent).toBe("No older match");
  });

  // W19-V6 (AC5, AC6; D13, D14) — find's other legs: local steps ask nothing, Next pages after in a
  // context window, the newest end and an exhausted scan say so, the next press resumes, and the
  // pill drops the context window back onto the live one.
  it("W19-V6 — Find steps locally first, steps newer in context, stops at the newest archived match and after FIND_SCAN_PAGES cuts, and the pill returns to live", async () => {
    const { host } = await historyPane(tailLines(100, 40, (n) => (n === 110 || n === 120 ? { message: `needle ${String(n)}` } : {})));
    fireEvent.click(segment(host, "Search mode", "Find"));
    fireEvent.change(findField(host), { target: { value: "needle" } });
    expect(adornment(host)?.textContent, "typing selects the newest loaded match").toBe("2 of 2");
    press(host, true);
    expect(adornment(host)?.textContent).toBe("1 of 2");
    expect(pages.calls, "a loaded match is a local step").toHaveLength(0);

    press(host, true);
    await settlePage(page([hline(50, { message: "needle 50", cursor: "f50" })]));
    await settlePage(page([...hlines(20, 49), hline(50, { message: "needle 50", cursor: "f50" }), ...hlines(51, 80)], { older: "ctx-older", newer: "ctx-newer" }));
    press(host, false);
    expect(pages.calls.at(-1)?.query, "Next past the context's bottom").toEqual({ anchor: { mode: "after", cursor: "ctx-newer" }, limit: 1, q: "needle" });
    await settlePage(page([hline(90, { message: "needle 90", cursor: "f90" })], { newer: "x" }));
    expect(pages.calls.at(-1)?.query.anchor).toEqual({ mode: "around", cursor: "f90" });
    await settlePage(page([...hlines(60, 89), hline(90, { message: "needle 90", cursor: "f90" }), ...hlines(91, 95)], { older: "ctx2-older", newer: "ctx2-newer" }));
    press(host, false);
    await settlePage(page([], { newer: null }));
    expect(adornment(host)?.textContent).toBe("No newer archived match");

    const cuts = (i: number): string => stamp(60 - (i + 1) * DAY);
    press(host, true);
    for (let i = 0; i <= FIND_SCAN_PAGES; i++) await settlePage(page([], { older: `s${String(i)}`, scannedTo: cuts(i) }));
    expect(pages.calls.slice(-(FIND_SCAN_PAGES + 1)).map((call) => call.query.anchor), "one press: the edge, then FIND_SCAN_PAGES continuations").toEqual(["ctx2-older", ...Array.from({ length: FIND_SCAN_PAGES }, (_, i) => `s${String(i)}`)].map((cursor) => ({ mode: "before", cursor })));
    expect(adornment(host)?.textContent).toBe(`Searched back to ${formatLogTime(Date.parse(cuts(FIND_SCAN_PAGES)), dated)}`);
    press(host, true);
    expect(pages.calls.at(-1)?.query.anchor, "the next press resumes from the saved cursor").toEqual({ mode: "before", cursor: `s${String(FIND_SCAN_PAGES)}` });

    const asked = pages.calls.length;
    fireEvent.click(jumpPill(host) as HTMLElement);
    expect(statusLine(host), "the live window").toBe("40 lines");
    expect(followPressed(host)).toBe("true");
    expect(pages.calls, "no request").toHaveLength(asked);
  });

  // W19-V7 (AC1, AC6; D14, D15) — card test 3. The picker reads the viewer's clock, the at page
  // lands on the first line at or after T, centred and selected; the context window pages after
  // in the bottom band to history-end; UTC changes the label and the instant; the pill goes home.
  it("W19-V7 — Jump to Time sends the viewer's instant as at, lands on the first line at or after it centred and selected, pages after to history-end, and the pill returns to live", async () => {
    const { host, el } = await historyPane(tailLines(100, 40));
    let sheet = await openSheetFor(host, "Jump to Time…");
    const jumpButton = (): HTMLButtonElement => [...sheet.querySelectorAll<HTMLButtonElement>("button")].find((button) => button.textContent === "Jump") as HTMLButtonElement;
    const input = (): HTMLInputElement => sheet.querySelector<HTMLInputElement>('input[type="datetime-local"]') as HTMLInputElement;
    expect(sheet.textContent).toContain("Date and time (local time)");
    expect(jumpButton().disabled, "nothing entered").toBe(true);
    fireEvent.change(input(), { target: { value: "2027-01-15T08:01:40.500" } });
    expect(input().value, "G6: the normalized form").toBe("2027-01-15T08:01:40.5");
    fireEvent.click(jumpButton());
    const at = new Date(2027, 0, 15, 8, 1, 40, 500).toISOString();
    expect(pages.calls[0]?.query).toEqual({ anchor: { mode: "at", at }, limit: 500 });

    const T = Date.parse(at);
    const lines = Array.from({ length: 100 }, (_, i) => hline(0, { timestamp: new Date(T + (i - 50) * 1000 + 250).toISOString(), message: `jumped ${String(i)}`, cursor: `j-${String(i)}` }));
    await settlePage(page(lines, { older: "j-older", newer: "j-newer" }));
    expect(rows(host).find((row) => messageOf(row) === "jumped 50")?.classList.contains("is-selected"), "the first line at or after T").toBe(true);
    expect(host.querySelector(".logstatus > .t-num")?.textContent).toBe(`stdout · ${new Date(T + 250).toISOString()}`);
    expect(offsetOf(host, "jumped 50"), "centred").toBeCloseTo((VIEWPORT - ROW_HEIGHT) / 2, 0);

    fireEvent.scroll(el);
    el.scrollTop = 100 * ROW_HEIGHT - VIEWPORT;
    fireEvent.scroll(el);
    expect(pages.calls.at(-1)?.query, "the bottom band pages after").toEqual({ anchor: { mode: "after", cursor: "j-newer" }, limit: 500 });
    await land(page([hline(0, { timestamp: new Date(T + 60_000).toISOString(), message: "jumped newer", cursor: "j-100" })], { newer: null }), el);
    expect(rows(host).map(messageOf)).toContain("jumped newer");
    expect(markerText(host)).toContain("Newest archived line · newer lines are in the live view");

    await act(async () => {
      prefs.set({ utc: true });
    });
    sheet = await openSheetFor(host, "Jump to Time…");
    expect(sheet.textContent).toContain("Date and time (UTC)");
    fireEvent.change(input(), { target: { value: "" } });
    expect(jumpButton().disabled, "an empty value").toBe(true);
    fireEvent.change(input(), { target: { value: "2027-01-15T08:01:40.500" } });
    fireEvent.click(jumpButton());
    expect(pages.calls.at(-1)?.query.anchor).toEqual({ mode: "at", at: new Date(Date.UTC(2027, 0, 15, 8, 1, 40, 500)).toISOString() });

    fireEvent.click(jumpPill(host) as HTMLElement);
    expect(statusLine(host)).toBe("40 lines");
    expect(followPressed(host)).toBe("true");
  });

  // W19-V8 (AC1, AC7; D5, D17) — card test 4, the browser half: the anchor is exactly the export
  // URL for the range, format and server filter (B26 T17–T25 own the file), an invalid range has
  // no anchor, the bound is stated, Find's text is not a filter, and a known-off archive disables it.
  it("W19-V8 — Download Range links the export for the range, format and server filter, refuses an invalid range, states the bound, and is disabled once the archive is off", async () => {
    const { host } = await historyPane(tailLines(100, 40));
    typeFilter(host, "needle");
    fireEvent.click(streamRadio(host, "stderr"));
    fireEvent.click(levelRadio(host, "Warnings and errors"));
    let sheet = await openSheetFor(host, "Download Range…");
    const anchor = (): HTMLAnchorElement | null => sheet.querySelector<HTMLAnchorElement>("a.btn--primary");
    const [from, to] = [...sheet.querySelectorAll<HTMLInputElement>('input[type="datetime-local"]')] as [HTMLInputElement, HTMLInputElement];
    expect(anchor()?.getAttribute("href")).toBe(urlOf({ q: "needle", stream: "stderr", level: "warn" }));
    expect(anchor()?.getAttribute("download")).toBe("");
    expect(sheet.textContent).toContain('Lines matching: "needle" · stderr · warnings and errors');
    expect(sheet.textContent).toContain(`Downloads stop at the server's line limit or after 15 minutes. A cut file ends with a "--- export truncated ---" line.`);

    fireEvent.change(from, { target: { value: "2027-01-15T08:00" } });
    fireEvent.change(to, { target: { value: "2027-01-15T09:00" } });
    fireEvent.click(segment(sheet, "Format", "NDJSON"));
    expect(anchor()?.getAttribute("href")).toBe(urlOf({ q: "needle", stream: "stderr", level: "warn", from: new Date(2027, 0, 15, 8, 0).toISOString(), to: new Date(2027, 0, 15, 9, 0).toISOString(), format: "ndjson" }));
    expect(sheet.textContent).toContain('A cut file ends with a {"kind":"truncated"} line.');
    fireEvent.change(to, { target: { value: "2027-01-15T07:00" } });
    expect(anchor(), "no anchor for an invalid range").toBeNull();
    expect(sheet.textContent).toContain("From must be earlier than To");

    fireEvent.change(from, { target: { value: "" } });
    fireEvent.change(to, { target: { value: "" } });
    fireEvent.click(segment(sheet, "Format", "Text"));
    fireEvent.click([...sheet.querySelectorAll("button")].find((button) => button.textContent === "Cancel") as HTMLElement);
    fireEvent.click(segment(host, "Search mode", "Find"));
    sheet = await openSheetFor(host, "Download Range…");
    expect(anchor()?.getAttribute("href"), "Find's text is not a filter").toBe(urlOf({ stream: "stderr", level: "warn" }));
    fireEvent.click([...sheet.querySelectorAll("button")].find((button) => button.textContent === "Cancel") as HTMLElement);

    await settlePage(failure("archive_disabled"));
    const item = (await openMoreMenu(host)).find((candidate) => (candidate.textContent ?? "") === "Download Range…") as HTMLButtonElement;
    expect([item.disabled, item.querySelector("[title]")?.getAttribute("title")]).toEqual([true, "This container's lines are not archived"]);
  });

  // W19-V9 (AC8; D7, D11, D19, §6.7) — saying so: with the store down the filter window is the
  // client seed plus live matches and Notice A′; an archive that is off is a marker and asks no
  // more; a find failure is its notice; a stopped container searches the archive from its end;
  // and the combined view narrows without asking.
  it("W19-V9 — store down keeps the seed with Notice A′, archive off marks and stops, a find failure says so, a stopped container searches from the end, and the combined view asks nothing", async () => {
    const pane1 = await historyPane(tailLines(100, 40, (n) => (n % 10 === 0 ? { message: `needle ${String(n)}` } : {})));
    typeFilter(pane1.host, "needle");
    await settle();
    const seed = rows(pane1.host).map(messageOf);
    expect(seed).toEqual(["needle 100", "needle 110", "needle 120", "needle 130"]);
    await land(failure("archive_unavailable"), pane1.el);
    expect(bannerText(pane1.host)).toContain("The log archive is unavailable, so the filter covers only the loaded lines. Live lines are unaffected.");
    expect(rows(pane1.host).map(messageOf), "the window is the seed").toEqual(seed);
    await emitBatch(pane1.client, 140, 2, "b-live", (n) => ({ message: n === 140 ? "needle live" : "plain live" }));
    expect(rows(pane1.host).map(messageOf)).toEqual([...seed, "needle live"]);
    fireEvent.click(pane1.host.querySelector(".banner__action") as HTMLElement);
    expect(pages.calls, "Try Again asks once").toHaveLength(2);
    await land(failure("archive_disabled"), pane1.el);
    expect(paneOrder(pane1.host)[0]?.textContent).toBe("Earlier lines are not archived for this container · showing what Docker still holds");
    expect(bannerText(pane1.host)).not.toMatch(/archive/);
    toTop(pane1.el);
    fireEvent.wheel(pane1.el, { deltaY: -120 });
    expect(pages.calls, "archive off: no further request").toHaveLength(2);
    pane1.unmount();

    const pane2 = await historyPane(tailLines(100, 40, (n) => (n === 120 ? { message: "needle" } : {})));
    fireEvent.click(segment(pane2.host, "Search mode", "Find"));
    fireEvent.change(findField(pane2.host), { target: { value: "needle" } });
    press(pane2.host, true);
    await settlePage(failure("archive_unavailable"));
    expect(bannerText(pane2.host)).toContain("The log archive is unavailable, so Find covers only the loaded lines.");
    expect(pane2.host.querySelector(".banner__action")?.textContent).toBe("Try Again");
    pane2.unmount();

    const stoppedPane = mount({ running: false });
    const el = scroller(stoppedPane.host);
    stubScrollTo(el);
    typeFilter(stoppedPane.host, "needle");
    await settle();
    expect(pages.calls.at(-1)?.query, "no tail: from the end of the archive").toEqual({ anchor: { mode: "before", cursor: endCursor() }, limit: 500, q: "needle" });
    await land(page([hline(5, { message: "needle archived" })]), el);
    expect(rows(stoppedPane.host).map(messageOf)).toEqual(["needle archived"]);
    stoppedPane.unmount();

    const [pageCalls, histogramCalls] = [pages.calls.length, histograms.calls.length];
    const combined = await historyPane(tailLines(100, 40), { combined: true });
    typeFilter(combined.host, "line 10");
    await settle();
    expect(rows(combined.host)).toHaveLength(10);
    expect([pages.calls.length, histograms.calls.length], "the combined view asks nothing").toEqual([pageCalls, histogramCalls]);
  });

  // W19-V10 (AC3; D10, D12, D20) — lifecycle: a window change ends a pause, pause aborts and blocks
  // the filter's page, Filter → Find with the same text keeps the counts key, and Clear View
  // rebuilds the filter window without asking until the reader moves up.
  it("W19-V10 — typing ends a pause, pause aborts the filter page and blocks paging, Filter to Find asks nothing new, and Clear View asks nothing until an upward event", async () => {
    const { host, el } = await historyPane(tailLines(100, 40));
    fireEvent.click(pauseControl(host));
    expect(pauseLabel(host)).toBe("Resume (Space)");
    typeFilter(host, "line 1");
    expect(pauseLabel(host), "a filter change ends the pause").toBe("Pause (Space)");

    await settle();
    const inFlight = pages.calls.at(-1);
    fireEvent.click(pauseControl(host));
    expect(inFlight?.signal.aborted, "pause aborts the filter page").toBe(true);
    toTop(el);
    fireEvent.wheel(el, { deltaY: -120 });
    expect(pages.calls, "nothing while paused").toHaveLength(1);
    fireEvent.click(pauseControl(host));

    const histogramCalls = histograms.calls.length;
    fireEvent.click(segment(host, "Search mode", "Find"));
    expect(statusLine(host), "Find shows main").toBe("40 lines");
    expect([pages.calls.length, histograms.calls.length], "same counts key, no window to page").toEqual([1, histogramCalls]);
    fireEvent.click(segment(host, "Search mode", "Filter"));
    expect(pages.calls, "a mode switch asks at once").toHaveLength(2);

    await chooseFromMoreMenu(host, "Clear View");
    expect(rows(host)).toHaveLength(0);
    await settle();
    expect(pages.calls, "Clear View asks nothing").toHaveLength(2);
    fireEvent.wheel(el, { deltaY: -120 });
    expect(pages.calls, "until an upward event").toHaveLength(3);
    expect(cursorOf(2)).toBe(endCursor());
  });

  // ---- `L1-M9-W20`: archive mode. Every live seam is wired (`mount`), so a stream or a tail would
  // show; pages are found by cursor, because jsdom may auto-continue after a landing (§7 G11).

  const REMOVED_END = "Newest archived line · this container was removed";
  const SEED_QUERY = { anchor: { mode: "before", cursor: endCursor() }, limit: 500 };

  /** An archive-mode pane with `scrollTo` stubbed (G1); its first page is already asked for. */
  function archivePane(): { host: HTMLDivElement; clients: FakeCentrifuge[]; el: HTMLElement; unmount: () => void } {
    const { host, clients, unmount } = mount({ archiveMode: true });
    const el = scroller(host);
    stubScrollTo(el);
    return { host, clients, el, unmount };
  }

  // W20-V1 (AC4, AC5; D5, D6, D9, D10; invariants 1/3) — the open: no stream and no tail even with a
  // Centrifugo URL, the removed end marker, exactly one unfiltered page `before endCursor()`, the
  // Archived status, and no control that acts on arrivals — while Jump and Download stay.
  it("W20-V1 — archive mode opens no stream or tail, asks one unfiltered page before endCursor() over the removed end marker, reads Archived, and offers nothing that acts on arrivals", async () => {
    const { host, clients } = archivePane();
    expect([clients.length, tail.calls.length], "no client, no tail").toEqual([0, 0]);
    expect(paneOrder(host).map((node) => node.textContent)).toEqual([REMOVED_END]);
    expect(pages.calls.map((call) => [call.hostId, call.containerId, call.query])).toEqual([[HOST, CONTAINER, SEED_QUERY]]);
    expect(statusOf(host).textContent).toBe("Archived");
    expect(host.querySelector('[aria-label="Pause (Space)"]'), "no Pause button").toBeNull();
    expect(host.querySelector(".logstatus__keys")?.textContent).not.toContain("pause");
    await frame();
    const items = (await openMoreMenu(host)).map((item) => item.textContent ?? "");
    expect(items).toEqual(expect.arrayContaining(["Jump to Time…", "Download Range…"]));
    expect(items.filter((text) => /Clear View|Receiving/.test(text)), "no Clear View, no Stop Receiving").toEqual([]);
    fireEvent.keyDown(document.body, { key: " " });
    expect(bannerText(host), "Space does not pause").not.toContain("Paused");
  });

  // W20-V2 (AC1, AC5; D5, D13; exit-gate leg :34) — scroll-back from a removed container flows through
  // the redeploy's divider into the previous container and stops at the start of the service's history.
  it("W20-V2 — scroll-back crosses the redeploy's divider into the previous container and stops at the start of the service's history", async () => {
    const { host, el } = archivePane();
    await land(page(hlines(60, 62), { older: "o1" }), el);
    toTop(el);
    const next = pages.calls.findIndex((_, i) => cursorOf(i) === "o1");
    expect(next, "the next page follows older").toBeGreaterThan(0);
    const prev = archived("f".repeat(64), { name: "web-old", removedAt: stamp(50) });
    const older = page([...hlines(10, 11, (n) => ({ message: `prev ${String(n)}`, containerId: prev.id })), { kind: "divider", olderCursor: "div-older", newerCursor: "div-newer", container: prev }, ...hlines(58, 59)], { older: null, reachedStart: true, startReason: "container-start" });
    await act(async () => pages.resolve(older, next));
    await frame();
    const order = paneOrder(host).map((node) => (node.classList.contains("lmark") ? `[${node.textContent ?? ""}]` : messageOf(node)));
    expect(order.slice(0, 3)).toEqual(["[Start of this service's history]", "prev 10", "prev 11"]);
    expect(order[3]).toMatch(/^\[Earlier container web-old · .* · removed\]$/);
    expect(order.slice(4)).toEqual(["line 58", "line 59", "line 60", "line 61", "line 62", `[${REMOVED_END}]`]);
    const asked = pages.calls.length;
    toTop(el);
    fireEvent.wheel(el, { deltaY: -120 });
    expect(pages.calls, "the stop marker ends paging").toHaveLength(asked);
  });

  // W20-V3 (AC1, AC5; D5, D6; W19 D10, D11) — W19's filter over a seeded main asks from the archive's
  // end with q and counts it; clearing the filter returns to a main with nothing loaded, which asks again.
  it("W20-V3 — Filter searches the archive from its end over the seeded main, and clearing it returns to main, which asks its first page again", async () => {
    const { host, el } = archivePane();
    const first = pages.calls[0];
    typeFilter(host, "needle");
    expect(first?.signal.aborted, "the filter window takes the slot").toBe(true);
    await settle();
    expect(pages.calls.at(-1)?.query).toEqual({ ...SEED_QUERY, q: "needle" });
    expect(histograms.calls.at(-1)?.query.q).toBe("needle");
    await land(page([hline(5, { message: "needle archived" })], { older: null, reachedStart: true, startReason: "container-start" }), el);
    expect([rows(host).map(messageOf), statusLine(host)]).toEqual([["needle archived"], "1 matching lines loaded"]);

    typeFilter(host, "");
    expect(pages.calls.map((call) => call.query.q ?? null), "main is kicked again, unfiltered").toEqual([null, "needle", null]);
    expect(cursorOf(2)).toBe(endCursor());
  });

  // W20-V4 (AC5; D8, D9, D16; DoD :47) — each failure in archive words, a fresh pane per row: the store
  // down is a notice with Try Again and no "live"; an archive that is off is a marker; a stale chain
  // offers Start Again, whose new main is seeded and kicked. Download follows what was learned.
  it("W20-V4 — failures are said in archive words, Try Again repeats the seed, and Start Again builds a seeded main that asks again", async () => {
    const downloadItem = async (host: HTMLElement): Promise<[boolean, string | null]> => {
      const item = (await openMoreMenu(host)).find((candidate) => (candidate.textContent ?? "") === "Download Range…") as HTMLButtonElement;
      return [item.disabled, item.querySelector("[title]")?.getAttribute("title") ?? null];
    };

    const down = archivePane();
    await land(failure("archive_unavailable"), down.el);
    expect(bannerText(down.host)).toContain("The log archive is unavailable, so this container's history can't be loaded.");
    expect(bannerText(down.host)).not.toMatch(/live/i);
    expect(down.host.querySelector(".banner__action")?.textContent).toBe("Try Again");
    fireEvent.click(down.host.querySelector(".banner__action") as HTMLElement);
    expect([pages.calls.length, cursorOf(1)], "Try Again repeats the seed once").toEqual([2, endCursor()]);
    expect(await downloadItem(down.host)).toEqual([true, "The log archive is unavailable"]);
    down.unmount();

    const off = archivePane();
    await land(failure("archive_disabled"), off.el);
    expect(paneOrder(off.host).map((node) => node.textContent)).toEqual(["This container's history is not in the archive", REMOVED_END]);
    expect(bannerText(off.host), "a marker, not a notice").toBe("");
    expect(await downloadItem(off.host)).toEqual([true, "This container's lines are not archived"]);
    off.unmount();

    const stale = archivePane();
    await land(failure("invalid_cursor"), stale.el);
    expect(bannerText(stale.host)).toContain("This container's history changed while you were reading.");
    const asked = pages.calls.length;
    fireEvent.click(stale.host.querySelector(".banner__action") as HTMLElement);
    expect(paneOrder(stale.host).map((node) => node.textContent), "a new main, seeded").toEqual([REMOVED_END]);
    expect([pages.calls.length, pages.calls.at(-1)?.query, stale.clients.length], "and kicked, with no stream").toEqual([asked + 1, SEED_QUERY, 0]);
  });
});

describe("L2-M3-W11 states", () => {
  // W11-V3 (L2-M3-W11 AC2; D1, §6.1 G8) — the two empty-pane sentences no case pinned: a joined
  // stream whose tail is still in flight waits, and a refused subscribe with nothing buffered says so.
  it("W11-V3 — the empty pane waits while the tail is pending, and reads No lines received when degraded", async () => {
    const waiting = mount();
    await act(async () => {
      (waiting.clients[0] as FakeCentrifuge).sub.emit("subscribed", { channel: logsChannel(HOST, CONTAINER), wasRecovering: false });
    });
    expect([emptyText(waiting.host), rows(waiting.host).length, tail.calls.length], "waiting").toEqual(["Waiting for the first lines…", 0, 1]);
    expect(statusOf(waiting.host).getAttribute("data-connection")).not.toBe("degraded");
    waiting.unmount();

    const degraded = mount();
    const client = degraded.clients[0] as FakeCentrifuge;
    await act(async () => {
      client.emit("state", { newState: "connected" });
      client.sub.emit("error", { channel: logsChannel(HOST, CONTAINER), type: "subscribe", error: { code: 100, message: "internal server error", temporary: true } });
    });
    await frame();
    const banner = degraded.host.querySelector(".banner");
    expect([emptyText(degraded.host), rows(degraded.host).length], "degraded").toEqual(["No lines received.", 0]);
    expect([banner?.classList.contains("banner--error"), banner?.querySelector("svg") !== null, banner?.textContent]).toEqual([true, true, "Your connection is fine, but the server can't reach this container's log stream: its host or agent may be down, or the container may have stopped. Retrying…"]);
    expect([statusOf(degraded.host).getAttribute("data-connection"), statusOf(degraded.host).querySelector("i")?.classList.contains("dot--hollow")]).toEqual(["degraded", true]);
  });
});

describe("owner hotfix 2026-11-29: the wrap preference on a hard load", () => {
  // HOTFIX-wrap — long lines wrap by default. The server has no browser storage, so it renders the
  // defaults (`createStore`'s catch); the browser then hydrates with its stored choice. Hydration
  // must log no mismatch and show that choice, and one press of the toggle flips it. Before the
  // hotfix `useStore(prefs)` hydrated from the stored value, React 19 kept the server's
  // `.logscroll` class ("This won't be patched up"), and the pane kept the server's wrap until the
  // toggle was pressed twice.
  it("HOTFIX-wrap — wrap is the default; a pane rendered on the server hydrates cleanly and then shows the stored choice; one press flips it", async () => {
    expect(prefs.defaults.wrapLines, "wrap is the default").toBe(true);
    const wrapButton = (host: HTMLElement): HTMLElement => host.querySelector<HTMLElement>('[aria-label="Wrap long lines"]') as HTMLElement;
    const sources = [{ hostId: HOST, containerId: CONTAINER, name: "web", hostName: "local" }];
    for (const stored of [false, true]) {
      const factory = fakeClientFactory();
      const viewer = <LogViewer sources={sources} centrifugoUrl={URL} createClient={factory.createClient} fetchTail={tail.fetchTail} fetchPage={pages.fetchPage} fetchHistogram={histograms.fetchHistogram} />;

      // The server's store: the defaults.
      prefs.set({ wrapLines: prefs.defaults.wrapLines });
      const host = document.createElement("div");
      host.setAttribute("data-test-height", String(VIEWPORT));
      host.innerHTML = renderToString(viewer);
      document.body.appendChild(host);
      hosts.push(host);
      expect([scroller(host).classList.contains("is-wrap"), wrapButton(host).getAttribute("aria-pressed")], `stored ${String(stored)}: the server render`).toEqual([true, "true"]);

      // The browser's store: what this viewer last chose.
      prefs.set({ wrapLines: stored });
      const errors = vi.spyOn(console, "error");
      let root: Root | undefined;
      await act(async () => {
        root = hydrateRoot(host, viewer);
        await Promise.resolve();
      });
      expect(errors, `stored ${String(stored)}: no hydration mismatch`).not.toHaveBeenCalled();
      errors.mockRestore();
      expect([scroller(host).classList.contains("is-wrap"), wrapButton(host).getAttribute("aria-pressed")], `stored ${String(stored)}: hydrated`).toEqual([stored, String(stored)]);

      fireEvent.click(wrapButton(host));
      expect([scroller(host).classList.contains("is-wrap"), wrapButton(host).getAttribute("aria-pressed"), prefs.get().wrapLines], `stored ${String(stored)}: one press`).toEqual([!stored, String(!stored), !stored]);
      act(() => root?.unmount());
    }
  });
});
