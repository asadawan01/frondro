import { act, fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/history", useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import type { HistoryOutcome, LogSearchHistogramQuery, LogSearchQuery } from "@/lib/api/logHistory";
import type { LogSearchHistogram, LogSearchPage, SearchContainer, SearchLine } from "@/lib/api/types";

import { HISTOGRAM_BUCKETS, HistoryPage, type FetchSearch, type FetchSearchHistogram } from "./HistoryPage";

const NOW = Date.UTC(2027, 0, 15, 9, 0, 0);
/** "Last hour", the default range, frozen at submit. */
const WINDOW = { from: "2027-01-15T08:00:00.000Z", to: "2027-01-15T09:00:00.000Z" };

const line = (n: number, hostId: string, containerId: string): SearchLine => ({
  kind: "line",
  timestamp: `2027-01-15T08:${String(50 - n).padStart(2, "0")}:00Z`,
  stream: "stdout",
  message: `row ${String(n)} boom`,
  dataTruncated: false,
  level: null,
  cursor: `cur-${String(n)}`,
  containerId,
  hostId,
});
const record = (hostId: string, id: string, name: string, removed: boolean): SearchContainer => ({
  id,
  name,
  image: "img",
  composeProject: "",
  composeService: "",
  composeNumber: 0,
  composeOneoff: false,
  createdAt: null,
  startedAt: null,
  firstArchivedAt: null,
  lastArchivedAt: null,
  removedAt: removed ? "2027-01-15T08:40:00Z" : null,
  hostId,
});
const LIVE = record("host_01", "a".repeat(64), "web", false);
const GONE = record("host_02", "b".repeat(64), "old-web", true);
const page = (entries: SearchLine[], extra: Partial<LogSearchPage> = {}): HistoryOutcome<LogSearchPage> => ({
  ok: true,
  value: { version: 1, entries, older: null, reachedStart: true, scannedTo: null, containers: [LIVE, GONE], searched: 2, notSearched: 0, unsearched: [], ...extra },
});
const counts = (buckets: LogSearchHistogram["buckets"], stepSeconds = 75): HistoryOutcome<LogSearchHistogram> => ({
  ok: true,
  value: { version: 1, ...WINDOW, stepSeconds, buckets, total: 10, scannedTo: null, searched: 2, notSearched: 0, unsearched: [] },
});

/** The two seams (W20 D17): every query recorded, each answered with the next scripted outcome. */
function fakes(searches: HistoryOutcome<LogSearchPage>[], histograms: HistoryOutcome<LogSearchHistogram>[]) {
  const seen = { search: [] as LogSearchQuery[], histogram: [] as LogSearchHistogramQuery[] };
  const search: FetchSearch = (query) => {
    seen.search.push(query);
    return Promise.resolve(searches[Math.min(seen.search.length, searches.length) - 1] as HistoryOutcome<LogSearchPage>);
  };
  const histogram: FetchSearchHistogram = (query) => {
    seen.histogram.push(query);
    return Promise.resolve(histograms[Math.min(seen.histogram.length, histograms.length) - 1] as HistoryOutcome<LogSearchHistogram>);
  };
  return { seen, search, histogram };
}

const settle = (): Promise<void> => act(async () => new Promise((resolve) => setTimeout(resolve, 0)));
const noArchive = (): Promise<HistoryOutcome<never[]>> => Promise.resolve({ ok: true, value: [] });

function mount(bufferMax: number, f: ReturnType<typeof fakes>): HTMLElement {
  return render(<HistoryPage bufferMax={bufferMax} search={f.search} histogram={f.histogram} archived={noArchive} now={() => NOW} />).container;
}
const button = (host: HTMLElement, text: string): HTMLButtonElement | undefined => [...host.querySelectorAll<HTMLButtonElement>("button")].find((b) => b.textContent === text);
const links = (host: HTMLElement): string[] => [...host.querySelectorAll(".ins-hit__open")].map((a) => a.textContent);

beforeEach(() => {
  vi.stubGlobal("ResizeObserver", class { observe(): void {} unobserve(): void {} disconnect(): void {} });
});

afterEach(() => {
  vi.unstubAllGlobals();
  Reflect.deleteProperty(HTMLElement.prototype, "clientWidth");
});

describe("HistoryPage", () => {
  // P1 (AC5, AC4; D9, D10, D12, D14, invariant 5) — the first search asks for at most bufferMax rows
  // in the frozen window; Load More sends older as before in the same window for the rows left; at
  // bufferMax it stops with the bound note. Rows link live or archive; unsearched hosts and a budget
  // cut are worded; the footnote names the real limits.
  it("P1 — pages by cursor in the frozen window up to bufferMax, words partial results, and states the real limit", async () => {
    const f = fakes(
      [
        page([line(1, LIVE.hostId, LIVE.id), line(2, GONE.hostId, GONE.id)], { older: "c1", reachedStart: false, scannedTo: "2027-01-15T08:30:00Z", unsearched: [{ hostId: "host_03", error: "archive_unavailable" }] }),
        page([line(3, LIVE.hostId, LIVE.id)], { older: "c2", reachedStart: false, containers: [LIVE] }),
      ],
      [counts([])],
    );
    const host = mount(3, f);
    await settle();
    expect(f.seen.search).toEqual([{ ...WINDOW, limit: 3 }]);
    expect(links(host)).toEqual(["Open live", "Open archive"]);
    expect(host.textContent).toContain("Not searched: host_03 (the log store did not answer).");
    expect(host.textContent).toContain("Searched back to");

    fireEvent.click(button(host, "Load More") as HTMLButtonElement);
    await settle();
    expect(f.seen.search[1]).toEqual({ ...WINDOW, before: "c1", limit: 1 });
    expect(host.querySelectorAll(".ins-hit")).toHaveLength(3);
    expect(button(host, "Load More")).toBeUndefined();
    expect(host.textContent).toContain("Showing the newest 3 lines, the most this page holds.");

    const footnote = host.querySelector(".ins-footnote")?.textContent ?? "";
    expect(footnote).toContain("LOGSTORE_MAX_DISK");
    expect(footnote).toContain("LOGSTORE_RETENTION");
    expect(footnote).not.toContain("30 days");
  });

  // P2 (AC5; D11, D12) — a bar sets an absolute range clamped to the searched window, re-runs both
  // reads over it, and the range control reads Custom.
  it("P2 — clicking a bar zooms both reads to its clamped window", async () => {
    Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 480 });
    const start = Date.parse(WINDOW.from) - 30_000;
    const buckets = Array.from({ length: HISTOGRAM_BUCKETS }, (_, k) => ({ start: new Date(start + k * 60_000).toISOString(), stdout: k, stderr: 1 }));
    const f = fakes([page([line(1, LIVE.hostId, LIVE.id)])], [counts(buckets, 60)]);
    const host = mount(100, f);
    await settle();
    const rects = host.querySelectorAll(".chart rect");
    expect(rects).toHaveLength(HISTOGRAM_BUCKETS);
    fireEvent.click(rects[0] as Element);
    await settle();
    const zoomed = { from: WINDOW.from, to: "2027-01-15T08:00:30.000Z" };
    expect(f.seen.search[1]).toEqual({ ...zoomed, limit: 100 });
    expect(f.seen.histogram[1]).toEqual({ ...zoomed, buckets: HISTOGRAM_BUCKETS });
    expect(host.querySelector(".ins-range")?.textContent).toBe("Custom");
  });

  // P3a (AC4; D9) — an archive that is off on every host is its own worded state, with no results.
  it("P3a — archive_disabled reads as history being off, live views unaffected", async () => {
    const host = mount(100, fakes([{ ok: false, reason: "archive_disabled", code: "archive_disabled" }], [counts([])]));
    await settle();
    expect(host.textContent).toContain("Log history is off");
    expect(host.textContent).toContain("Live views are not affected");
    expect([host.querySelector(".ins-results"), button(host, "Load More")]).toEqual([null, undefined]);
  });

  // P3b (AC4; D9) — a store outage is an error banner with Try Again, which re-runs both reads.
  it("P3b — archive_unavailable offers Try Again, which re-runs both reads", async () => {
    const f = fakes([{ ok: false, reason: "archive_unavailable", code: "archive_unavailable" }, page([line(1, LIVE.hostId, LIVE.id)])], [counts([])]);
    const host = mount(100, f);
    await settle();
    expect(host.querySelector('[role="status"]')?.textContent).toContain("The log store didn’t answer. Live views are not affected.");
    fireEvent.click(button(host, "Try Again") as HTMLButtonElement);
    await settle();
    expect([f.seen.search.length, f.seen.histogram.length]).toEqual([2, 2]);
    expect(host.querySelectorAll(".ins-hit")).toHaveLength(1);
  });

  // W12-R5 (L2-M3-W12 AC2; D1, D15) — the page-level states keep their primitives, words and icons:
  // loading, no matches, the busy warn tone with Try Again, and the final failures without it.
  it("W12-R5 — loading, no matches, busy and the final failures render their primitives and words", async () => {
    const never = (): Promise<HistoryOutcome<LogSearchPage>> => new Promise(() => undefined);
    const loading = mount(100, { ...fakes([], [counts([])]), search: never });
    await settle();
    expect(loading.querySelector('.card [aria-busy="true"][aria-label="Loading"]')).not.toBeNull();
    expect([loading.querySelector(".ins-results"), loading.querySelector(".empty"), loading.querySelector(".banner")]).toEqual([null, null, null]);

    const none = mount(100, fakes([page([])], [counts([])]));
    await settle();
    expect(none.querySelector(".empty .empty__title")?.textContent).toBe("No matching lines");
    expect(none.querySelector(".empty > svg")).not.toBeNull();
    expect(none.querySelector(".empty__body")?.textContent).toBe("Nothing in last hour matches these filters. Widen the time range or remove a filter.");
    expect(none.querySelector(".ins-results")).toBeNull();

    const busy = mount(100, fakes([{ ok: false, reason: "busy", code: "busy" }], [counts([])]));
    await settle();
    const warn = busy.querySelectorAll(".banner.banner--warn");
    expect(warn).toHaveLength(1);
    expect([warn[0]?.querySelector("svg") !== null, warn[0]?.textContent?.includes("The log store is busy with your other searches. Try again in a moment."), button(busy, "Try Again") !== undefined]).toEqual([true, true, true]);

    const finals: [HistoryOutcome<LogSearchPage>, string][] = [
      [{ ok: false, reason: "denied", code: "denied" }, "Your session can’t search history. Sign in again."],
      [{ ok: false, reason: "host_not_found", code: "host_not_found" }, "That host is no longer registered."],
      [{ ok: false, reason: "invalid_request", code: "invalid_q" }, "Search text is limited to 256 characters."],
    ];
    for (const [outcome, words] of finals) {
      const host = mount(100, fakes([outcome], [counts([])]));
      await settle();
      const error = host.querySelectorAll(".banner.banner--error");
      expect([error.length, error[0]?.querySelector("svg") !== null, error[0]?.textContent, button(host, "Try Again")], words).toEqual([1, true, words, undefined]);
    }
  });

  // W12-R6 (L2-M3-W12 AC2, AC4; D7, D16) — result rows keep their tags, stderr hook, highlight and
  // time; the volume bars and legend draw exactly --series-stdout and --log-stderr-bar.
  it("W12-R6 — result rows keep their tags, highlights and times, and the bars and legend draw the two stream roles", async () => {
    Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => 480 });
    const buckets = Array.from({ length: 4 }, (_, k) => ({ start: new Date(Date.parse(WINDOW.from) + k * 900_000).toISOString(), stdout: k + 2, stderr: 1 }));
    const rows = page([line(1, LIVE.hostId, LIVE.id), { ...line(2, GONE.hostId, GONE.id), stream: "stderr" }, { ...line(3, LIVE.hostId, LIVE.id), kind: "gap" }]);
    const host = mount(100, fakes([rows], [counts(buckets, 900)]));
    await settle();
    fireEvent.change(host.querySelector(".ins-query input") as HTMLInputElement, { target: { value: "boom" } });
    fireEvent.submit(host.querySelector("form.ins-query") as HTMLFormElement);
    await settle();

    const hits = [...host.querySelectorAll(".ins-hit")];
    expect(hits.map((h) => h.querySelector(".ins-hit__tag")?.textContent)).toEqual(["", "ERR", "GAP"]);
    expect(hits.map((h) => h.classList.contains("ins-hit--stderr"))).toEqual([false, true, false]);
    for (const h of hits) {
      expect(h.querySelector(".ins-hit__msg mark")?.textContent).toBe("boom");
      const time = h.querySelector(".ins-hit__time");
      expect([time?.tagName, (time?.getAttribute("datetime") ?? "") !== ""]).toEqual(["TIME", true]);
    }
    expect([...new Set([...host.querySelectorAll(".ins-volume .chart path")].map((p) => p.getAttribute("fill")))].sort()).toEqual(["var(--log-stderr-bar)", "var(--series-stdout)"]);
    expect([...host.querySelectorAll<HTMLElement>(".ins-volume .legend .chart__key")].map((k) => k.style.background)).toEqual(["var(--series-stdout)", "var(--log-stderr-bar)"]);
    expect([...host.querySelectorAll(".ins-volume .legend > span")].map((s) => s.textContent)).toEqual(["stdout", "stderr"]);
    expect(host.innerHTML).not.toContain("--series-1");
  });

  // W12-R7 (L2-M3-W12 AC2; D1) — the volume card's pending and failed states, "none yet", the
  // not-searched banner, and a failing Load More (Try Again, except for invalid_cursor).
  it("W12-R7 — the volume, none-yet, not-searched and Load More failure states render their words", async () => {
    const one = page([line(1, LIVE.hostId, LIVE.id)]);
    const pending = mount(100, { ...fakes([one], []), histogram: () => new Promise(() => undefined) });
    await settle();
    expect([pending.querySelector('.ins-volume [aria-busy="true"]') !== null, pending.querySelector(".ins-volume .chart")]).toEqual([true, null]);

    const failed = mount(100, fakes([one], [{ ok: false, reason: "archive_unavailable", code: "archive_unavailable" }]));
    await settle();
    expect([failed.querySelector(".ins-volume")?.textContent?.includes("Volume over time is unavailable right now."), failed.querySelector(".ins-volume .chart")]).toEqual([true, null]);

    const yet = mount(100, fakes([page([], { older: "c1", reachedStart: false })], [counts([])]));
    await settle();
    expect(yet.querySelector(".ins-results p")?.textContent).toBe("No matches yet. Searched back to the window’s start.");
    expect(button(yet, "Load More")).toBeDefined();

    const partial = mount(100, fakes([page([line(1, LIVE.hostId, LIVE.id)], { searched: 2, notSearched: 3 })], [counts([])]));
    await settle();
    expect([...partial.querySelectorAll(".banner--warn")].map((b) => b.textContent)).toEqual([
      "Searched the 2 containers with the newest lines; 3 older ones were not searched. Pick a host or container to narrow the search.",
    ]);

    const more: [HistoryOutcome<LogSearchPage>, string, boolean][] = [
      [{ ok: false, reason: "busy", code: "busy" }, "The log store is busy with your other searches. Try again in a moment.", true],
      [{ ok: false, reason: "invalid_cursor", code: "invalid_cursor" }, "Couldn’t load older results. Search again.", false],
    ];
    for (const [outcome, words, retry] of more) {
      const host = mount(100, fakes([page([line(1, LIVE.hostId, LIVE.id)], { older: "c1", reachedStart: false }), outcome], [counts([])]));
      await settle();
      fireEvent.click(button(host, "Load More") as HTMLButtonElement);
      await settle();
      const foot = host.querySelector(".ins-results__foot");
      expect([foot?.querySelector(".t-secondary")?.textContent, [...(foot?.querySelectorAll("button") ?? [])].map((b) => b.textContent)], words).toEqual([words, retry ? ["Try Again"] : []]);
    }
  });
});
