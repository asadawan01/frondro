import { act, fireEvent, render } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/hosts/host_01", useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import type { HistoryOutcome } from "@/lib/api/logHistory";
import type { ArchivedContainer } from "@/lib/api/types";
import { formatDateTime, shortId } from "@/lib/format";

import { RemovedContainers, type FetchArchived } from "./RemovedContainers";

const HOST = "host_01";
const record = (n: number, removed: boolean): ArchivedContainer => ({ id: n.toString(16).padStart(64, "0"), name: `svc-${String(n)}`, image: `img:${String(n)}`, composeProject: "", composeService: "", composeNumber: 0, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: removed ? new Date(Date.UTC(2027, 0, 1, 0, n)).toISOString() : null });

/** The `fetchArchived` seam (D17): every call recorded, pending until a case settles it. */
function fakeArchived(): { fetchArchived: FetchArchived; calls: { hostId: string; signal: AbortSignal }[]; resolve: (outcome: HistoryOutcome<ArchivedContainer[]>, index?: number) => Promise<void> } {
  const calls: { hostId: string; signal: AbortSignal }[] = [];
  const settles: ((outcome: HistoryOutcome<ArchivedContainer[]>) => void)[] = [];
  return {
    fetchArchived: (hostId, signal) =>
      new Promise((resolve) => {
        calls.push({ hostId, signal });
        settles.push(resolve);
      }),
    calls,
    resolve: async (outcome, index = settles.length - 1) => {
      await act(async () => settles[index]?.(outcome));
    },
  };
}

const state = (host: HTMLElement): string | null => host.querySelector('[data-testid="removed-containers"]')?.getAttribute("data-state") ?? null;
const button = (host: HTMLElement, label: string): HTMLElement | undefined => [...host.querySelectorAll<HTMLElement>("button")].find((b) => b.textContent === label);

describe("RemovedContainers", () => {
  // W20-H1 (AC2, AC1; D4, D15) — exactly the removed records, in the server's order, as links to the
  // container URL; at most REMOVED_ROWS_STEP at a time, with the count and Show More until all are shown.
  it("W20-H1 — lists only the removed records in server order as container links, 50 at a time with Show More", async () => {
    const all = Array.from({ length: 55 }, (_, i) => record(i + 1, i !== 3 && i !== 20));
    const removed = all.filter((r) => r.removedAt !== null);
    const fake = fakeArchived();
    const view = render(<RemovedContainers hostId={HOST} fetchArchived={fake.fetchArchived} />);
    await fake.resolve({ ok: true, value: all });
    expect(fake.calls.map((call) => call.hostId)).toEqual([HOST]);

    const rows = (): HTMLAnchorElement[] => [...view.container.querySelectorAll<HTMLAnchorElement>('[data-testid="removed-row"]')];
    expect(rows().map((row) => row.getAttribute("href"))).toEqual(removed.slice(0, 50).map((r) => `/hosts/${HOST}/containers/${r.id}`));
    const first = removed[0] as ArchivedContainer;
    for (const part of [first.name, first.image, shortId(first.id), `removed ${formatDateTime(first.removedAt)}`]) expect(rows()[0]?.textContent).toContain(part);
    expect(view.container.textContent).toContain("50 of 53");

    fireEvent.click(button(view.container, "Show More") as HTMLElement);
    expect(rows()).toHaveLength(53);
    expect([button(view.container, "Show More"), view.container.textContent?.includes(" of 53")]).toEqual([undefined, false]);
  });

  // W20-H2 (AC2; D8, D15; invariant 5) — every outcome is worded: loading is busy, an archive that is
  // off says so with no retry, any other failure offers Try Again, which asks once more; no removed
  // record reads empty; and unmounting aborts the request in flight.
  it("W20-H2 — loading, off, failed with Try Again, and empty are each worded, and unmount aborts the request", async () => {
    const pending = fakeArchived();
    const loading = render(<RemovedContainers hostId={HOST} fetchArchived={pending.fetchArchived} />);
    expect([state(loading.container), loading.container.querySelector('[aria-busy="true"]') !== null]).toEqual(["loading", true]);
    loading.unmount();
    expect(pending.calls[0]?.signal.aborted, "unmount aborts").toBe(true);

    const off = fakeArchived();
    const offView = render(<RemovedContainers hostId={HOST} fetchArchived={off.fetchArchived} />);
    await off.resolve({ ok: false, reason: "archive_disabled", code: "archive_disabled" });
    expect([state(offView.container), offView.container.textContent?.includes("This host has no archived log history, so removed containers aren’t kept."), button(offView.container, "Try Again")]).toEqual(["off", true, undefined]);
    offView.unmount();

    for (const reason of ["archive_unavailable", "timeout"] as const) {
      const failing = fakeArchived();
      const failed = render(<RemovedContainers hostId={HOST} fetchArchived={failing.fetchArchived} />);
      await failing.resolve({ ok: false, reason, code: null });
      expect([state(failed.container), failed.container.textContent?.includes("Removed containers can’t be listed right now.")], reason).toEqual(["failed", true]);
      if (reason === "archive_unavailable") {
        fireEvent.click(button(failed.container, "Try Again") as HTMLElement);
        expect([failing.calls.length, state(failed.container)], "Try Again asks once more").toEqual([2, "loading"]);
        await failing.resolve({ ok: true, value: [record(1, false), record(2, false)] });
        expect([state(failed.container), failed.container.textContent?.includes("Containers removed from this host appear here while their history is kept.")], "only live records").toEqual(["empty", true]);
      }
      failed.unmount();
    }
  });
});
