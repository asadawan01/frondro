import { render, waitFor, type RenderResult } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/settings", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import type { ArchiveStatus } from "@/lib/api/types";
import { SessionProvider } from "@/lib/session";

import { ArchiveStatusCard } from "./ArchiveStatusCard";

const GIB = 2 ** 30;
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

/** A full §6.2 body: one registered host backfilling, one store-only host. */
const STATUS: ArchiveStatus = {
  version: 1,
  generatedAt: "2026-11-22T10:00:00Z",
  store: {
    status: "ok",
    sizeBytes: 4.6 * GIB,
    limit: { mode: "bytes", percent: 0, bytes: 5 * GIB },
    filesystem: { totalBytes: 100 * GIB, freeBytes: 50 * GIB, readOnly: true },
    settings: { retention: "100y", memoryPercent: 10, memoryAllowedBytes: GIB, memoryLimitBytes: 10 * GIB },
  },
  contents: { status: "ok", oldestLine: "2026-11-01T00:00:00Z", rows: 1000, rowsLast24h: 100 },
  transport: { status: "ok", bytes: 1024, messages: 3, maxBytes: GIB, maxAgeSeconds: 0 },
  projection: { bytesPerDay: 2 * GIB, diskDays: 2.5, retentionDays: 36500, reachDays: 2.5, limitedBy: "disk", belowTwoDays: false },
  hosts: [
    {
      hostId: "host_a", name: "Alpha", registered: true, stateStatus: "ok", containers: 2, horizon: "2026-11-22T09:59:00Z", oldestLine: "2026-11-01T00:00:00Z",
      rowsLast24h: 100, storedBytesPerDay: 2 * GIB,
      collector: { status: "reported", reportedAt: "2026-11-22T10:00:00Z", maxContainers: 64, following: 3, backfilling: 1, drained: 2, overCap: 5 },
    },
    {
      hostId: "host_b", name: "", registered: false, stateStatus: "not_read", containers: 0, horizon: null, oldestLine: "2026-11-01T00:00:00Z",
      rowsLast24h: 0, storedBytesPerDay: 0, collector: { status: "no_heartbeat", reportedAt: null, maxContainers: 0, following: 0, backfilling: 0, drained: 0, overCap: 0 },
    },
  ],
  warnings: ["filesystem_full", "near_limit"],
};

function serve(reply: () => Response): string[] {
  const urls: string[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => {
      urls.push(url);
      return reply();
    }),
  );
  return urls;
}

async function mount(): Promise<RenderResult> {
  const view = render(
    <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "admin" }}>
      <ArchiveStatusCard />
    </SessionProvider>,
  );
  await waitFor(() => expect(view.queryByText("Loading…")).toBeNull());
  return view;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("ArchiveStatusCard", () => {
  // W1a (AC6, AC1; D10, D23, §6.8) — one fetch on mount; the figures, each warning as a Banner
  // (icon and lead word, never colour alone) and the mandated .env / make up sentence.
  it("W1a — renders the figures, each warning as icon plus words, the backfill text and the settings sentence, from one request", async () => {
    const urls = serve(() => json(200, STATUS));
    const view = await mount();
    const text = view.container.textContent ?? "";
    expect(urls).toEqual(["/api/admin/archive/status"]);
    expect(view.getByRole("heading", { name: "ARCHIVE STATUS" })).toBeTruthy();
    expect(text).toContain("4.6 GB of 5.0 GB");
    expect(text).toContain("≈ 2.5 days at the last 24 h’s rate (2.0 GB/day)");
    expect(text).toContain("Backfilling 1 · 5 waiting for a slot (cap 64) · 3 following.");
    expect(text).toContain("No heartbeat yet.");
    expect(view.getByText("not registered")).toBeTruthy();
    const banners = view.getAllByRole("status");
    expect(banners.map((b) => b.textContent?.split(".")[0])).toEqual(["Filesystem full", "Near the limit"]);
    for (const banner of banners) expect(banner.querySelector("svg"), "an icon beside the words").not.toBeNull();
    expect(text).toContain("Settings change in .env and apply on make up.");
    expect(view.container.querySelectorAll('[role="meter"]').length).toBeGreaterThanOrEqual(2);
  });

  // W1b (AC6; D23, §6.7) — a 403 collapses the card to its one line and shows no figure.
  it("W1b — a 403 collapses the card to one line with no figures", async () => {
    serve(() => json(403, { version: 1, error: "forbidden" }));
    const view = await mount();
    expect(view.getByRole("alert").textContent).toBe("Only an administrator can see the archive status.");
    expect(view.container.querySelector('[role="meter"]')).toBeNull();
    expect(view.container.querySelectorAll(".group__row")).toHaveLength(1);
    expect(view.container.textContent).not.toContain("make up");
  });

  // W12-R9 (L2-M3-W12 AC2; D1, D15) — loading is one quiet row; a 401 and a failure are the error row
  // (an alert .group__label directly in a .group__row, the :has() edge's hook); down sections are words.
  it("W12-R9 — loading, 401, a failure and down sections each render as words, the error row on its hook", async () => {
    vi.stubGlobal("fetch", vi.fn((_url: string, init: RequestInit = {}) => new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))))));
    const loading = render(
      <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "admin" }}>
        <ArchiveStatusCard />
      </SessionProvider>,
    );
    const rows = [...loading.container.querySelectorAll(".group__row")];
    expect([rows.map((r) => r.textContent), rows[0]?.querySelector(".group__label")?.classList.contains("t-secondary"), loading.queryByRole("alert")]).toEqual([["Loading…"], true, null]);
    loading.unmount();

    const failures = [
      { status: 401, error: "unauthenticated", alert: "Your session has ended. Sign in again to see the archive status.", signIn: true, footer: false },
      { status: 500, error: "internal_error", alert: "The archive status could not be loaded.", signIn: false, footer: true },
    ];
    for (const f of failures) {
      serve(() => json(f.status, { version: 1, error: f.error }));
      const view = await mount();
      const alert = view.getByRole("alert");
      expect([alert.textContent, alert.classList.contains("group__label"), alert.parentElement?.classList.contains("group__row")], f.error).toEqual([f.alert, true, true]);
      expect([view.queryByRole("button", { name: "Sign in" }) !== null, (view.container.textContent ?? "").includes("make up"), view.container.querySelectorAll(".group__row").length], f.error).toEqual([f.signIn, f.footer, 1]);
      view.unmount();
    }

    serve(() =>
      json(200, { ...STATUS, store: { ...STATUS.store, status: "unavailable" }, contents: { ...STATUS.contents, status: "busy" }, transport: { ...STATUS.transport, status: "unavailable" }, projection: null, warnings: [] }),
    );
    const down = await mount();
    const text = down.container.textContent ?? "";
    for (const words of ["The log store did not answer.", "The log store is busy; reload in a moment.", "OBS_ARCHIVE’s state could not be read.", "make up"]) expect(text, words).toContain(words);
    expect(down.container.querySelector('[role="meter"]')).toBeNull();
  });
});
