import { render, waitFor, type RenderResult } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/settings", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import type { MetricsHostRow, MetricsStatus, MetricsTier } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
import { SessionProvider } from "@/lib/session";

import { MetricsStatusCard } from "./MetricsStatusCard";

const GIB = 2 ** 30;
const MIB = 2 ** 20;
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const HOST: MetricsHostRow = {
  hostId: "host_01", name: "Local", state: "ok", resolutionMs: 1000, newestSampleAt: "2026-11-25T09:59:56Z", newestSampleAgeSeconds: 4,
  rollupWatermark: "2026-11-24T09:00:00Z", rollupLagSeconds: 90000, containers: 12, gapWindows: 0,
  publisher: { status: "on", reportedAt: "2026-11-25T09:59:50Z", resolutionMs: 1000, batchesPublished: 10, batchesDropped: 0, bufferedBytes: 0 },
};
/** B05 §6.11's healthy body (`metricsstatus_test.go:57-84`'s shape). */
const HEALTHY: MetricsStatus = {
  version: 1,
  generatedAt: "2026-11-25T10:00:00Z",
  tiers: {
    raw: { status: "ok", dataBytes: 2 * GIB, freeBytes: 40 * GIB, floorBytes: GIB, readOnly: false, retention: "30d", startedAt: "2026-11-25T08:00:00Z" },
    rollup: { status: "ok", dataBytes: GIB, freeBytes: 40 * GIB, floorBytes: GIB, readOnly: false, retention: "100y", startedAt: "2026-11-25T08:00:00Z" },
  },
  budget: { limitBytes: 6 * GIB, usedBytes: GIB, overBudget: false },
  writer: { status: "ok", rollupBudgetExceeded: false },
  transport: { status: "ok", bytes: MIB, messages: 3, maxBytes: 256 * MIB, maxAgeSeconds: 43200 },
  client: { authRetries: 2, deleteAuthRetries: 0 },
  hosts: [HOST],
  warnings: [],
};
/** A stopped store's tier, as B05's "b raw down" row (`metricsstatus_test.go:117`). */
const DOWN: MetricsTier = { status: "unavailable", dataBytes: 0, freeBytes: 0, floorBytes: 0, readOnly: false, retention: null, startedAt: null };

function serve(reply: (url: string, init: RequestInit) => Promise<Response>): string[] {
  const urls: string[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, init: RequestInit) => {
      urls.push(url);
      return reply(url, init);
    }),
  );
  return urls;
}
const answer = (status: number, body: unknown) => (): Promise<Response> => Promise.resolve(json(status, body));

function renderCard(): RenderResult {
  return render(
    <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "admin" }}>
      <MetricsStatusCard />
    </SessionProvider>,
  );
}
async function mount(): Promise<RenderResult> {
  const view = renderCard();
  await waitFor(() => expect(view.queryByText("Loading…")).toBeNull());
  return view;
}

/** A section's words: its row's `<small>`. */
const detail = (view: RenderResult, id: string): string => view.container.querySelector(`[data-testid="${id}"] small`)?.textContent ?? `(no ${id})`;
const meters = (view: RenderResult): string[] => [...view.container.querySelectorAll('[role="meter"]')].map((m) => m.getAttribute("aria-label") ?? "");
/** Each host row: its label and its two lines. */
const hosts = (view: RenderResult): [string, string, string][] =>
  [...view.container.querySelectorAll('[data-testid="metrics-host"]')].map((row) => {
    const label = row.querySelector(".group__label");
    const [one, two] = [...(label?.querySelectorAll("small") ?? [])].map((s) => s.textContent ?? "");
    return [label?.firstChild?.textContent ?? "", one ?? "", two ?? ""];
  });

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("MetricsStatusCard", () => {
  // MS2 (L2-M2-W03 AC2, AC1; D5, D13–D16) — one request on mount; every section of a healthy body in
  // words, the server's ages through formatDuration, the host's two lines, and the footer.
  it("MS2 — renders a healthy body's sections, the host's lines and the footer, from one request", async () => {
    const urls = serve(answer(200, HEALTHY));
    const view = await mount();
    expect(urls).toEqual(["/api/admin/metrics/status"]);
    expect(view.getByRole("heading", { name: "METRICS STATUS" })).toBeTruthy();
    expect(detail(view, "metrics-raw")).toContain("2.0 GB stored · 40.0 GB free, floor 1.0 GB · retention 30d");
    expect(detail(view, "metrics-budget")).toBe("1.0 GB of 6.0 GB");
    expect(detail(view, "metrics-transport")).toContain("3 batches waiting · kept up to 12h 0m");
    expect(detail(view, "metrics-client")).toContain("2 on reads · 0 on deletes");
    expect(detail(view, "metrics-asof")).toContain(formatDateTime(HEALTHY.generatedAt));
    const [host] = hosts(view);
    expect(host?.[1]).toBe("Resolution 1 s · newest sample 4s ago · rollup lag 25h 0m · 12 containers · 0 gap windows since the writer started");
    expect(host?.[2]).toMatch(/^Publishing every 1 s/);
    expect(view.queryAllByRole("status"), "no warning banner").toEqual([]);
    expect(meters(view)).toHaveLength(2);
    const note = view.container.querySelector(".group-note")?.textContent ?? "";
    expect(note).toContain("Settings change in .env and apply on make up");
    expect(note).toContain("METRICS_ROLLUP_DELAY");
  });

  // MS3 (AC1 "including a stopped store", AC2; D4, D14; D-169's per-section rule) — each degraded
  // section, the stopped tiers among them, says so on its own line while an untouched one still renders.
  it("MS3 — a stopped tier, writer or transport says so on its own line and the other sections still render", async () => {
    const gapless = HEALTHY.hosts.map((h) => ({ ...h, gapWindows: null }));
    const rows: { why: string; body: MetricsStatus; check: (view: RenderResult) => void }[] = [
      {
        why: "raw tier stopped",
        body: { ...HEALTHY, tiers: { ...HEALTHY.tiers, raw: DOWN } },
        check: (view) => {
          expect(detail(view, "metrics-raw")).toBe("The raw tier did not answer.");
          expect(detail(view, "metrics-rollup")).toContain("stored");
        },
      },
      {
        why: "rollup tier stopped",
        body: { ...HEALTHY, tiers: { ...HEALTHY.tiers, rollup: DOWN }, budget: { ...HEALTHY.budget, usedBytes: null, overBudget: null } },
        check: (view) => {
          expect(detail(view, "metrics-rollup")).toBe("The rollup tier did not answer.");
          expect(detail(view, "metrics-budget")).toContain("its use is unknown while the rollup tier is down");
          expect(meters(view)).not.toContain("Rollup tier against its budget");
          expect(detail(view, "metrics-raw")).toContain("stored");
        },
      },
      {
        why: "writer stopped",
        body: { ...HEALTHY, writer: { status: "unavailable", rollupBudgetExceeded: false }, hosts: gapless },
        check: (view) => {
          expect(detail(view, "metrics-writer")).toContain("did not answer");
          expect(hosts(view)[0]?.[1]).toMatch(/ · gaps unknown$/);
          expect(detail(view, "metrics-raw")).toContain("stored");
        },
      },
      {
        why: "transport unreadable",
        body: { ...HEALTHY, transport: { ...HEALTHY.transport, status: "unavailable" } },
        check: (view) => {
          expect(detail(view, "metrics-transport")).toBe("OBS_METRICS’s state could not be read.");
          expect(detail(view, "metrics-raw")).toContain("stored");
        },
      },
      {
        why: "all four down",
        body: {
          ...HEALTHY,
          tiers: { raw: DOWN, rollup: DOWN },
          budget: { ...HEALTHY.budget, usedBytes: null, overBudget: null },
          writer: { status: "unavailable", rollupBudgetExceeded: false },
          transport: { ...HEALTHY.transport, status: "unavailable" },
          hosts: gapless,
        },
        check: (view) => {
          expect([detail(view, "metrics-raw"), detail(view, "metrics-rollup"), detail(view, "metrics-transport")]).toEqual(["The raw tier did not answer.", "The rollup tier did not answer.", "OBS_METRICS’s state could not be read."]);
          expect(detail(view, "metrics-writer")).toContain("did not answer");
          expect(hosts(view)).toHaveLength(1);
          expect(detail(view, "metrics-client")).toContain("on reads");
          expect(detail(view, "metrics-asof")).toContain(formatDateTime(HEALTHY.generatedAt));
          expect(meters(view)).toEqual([]);
        },
      },
      {
        why: "no budget",
        body: { ...HEALTHY, budget: { limitBytes: 0, usedBytes: GIB, overBudget: false } },
        check: (view) => {
          expect(detail(view, "metrics-budget")).toBe("No budget: METRICS_ROLLUP_MAX_DISK is 0.");
          expect(meters(view)).toEqual(["OBS_METRICS fill"]);
        },
      },
    ];
    for (const row of rows) {
      serve(answer(200, row.body));
      const view = await mount();
      try {
        row.check(view);
      } catch (err) {
        throw new Error(`${row.why}: ${String(err)}`);
      }
      view.unmount();
    }
  });

  // MS4 (AC2; D3, D6, D12, D15; design §6.8) — the server's warnings as icon-plus-words banners in
  // body order (an unknown one dropped), read-only as a badge with an icon, an over budget, and
  // every host state and publisher state in words, a negative age as clock skew.
  it("MS4 — the warnings, a read-only tier, an over budget and every host and publisher state in words", async () => {
    const off = { status: "off", reportedAt: "2026-11-25T09:59:50Z", resolutionMs: 0, batchesPublished: 0, batchesDropped: 0, bufferedBytes: 0 } as const;
    const nulls = { resolutionMs: null, newestSampleAt: null, newestSampleAgeSeconds: null, rollupWatermark: null, rollupLagSeconds: null, containers: 0 };
    serve(
      answer(200, {
        ...HEALTHY,
        tiers: { ...HEALTHY.tiers, raw: { ...HEALTHY.tiers.raw, readOnly: true } },
        budget: { limitBytes: 6 * GIB, usedBytes: 7 * GIB, overBudget: true },
        writer: { status: "ok", rollupBudgetExceeded: true },
        hosts: [
          { ...HOST, newestSampleAgeSeconds: -5, gapWindows: 3 },
          { ...HOST, ...nulls, hostId: "host_02", name: "Edge", state: "none", publisher: off },
          { ...HOST, ...nulls, hostId: "host_03", name: "Far", state: "unavailable", publisher: { ...off, status: "not_reported", reportedAt: null } },
          { ...HOST, hostId: "host_04", name: "", newestSampleAgeSeconds: null, rollupLagSeconds: null, publisher: { ...off, status: "no_heartbeat", reportedAt: null } },
        ],
        warnings: ["read_only", "near_floor", "over_budget", "budget_exceeded", "rollup_gaps", "a_future_warning"],
      }),
    );
    const view = await mount();
    const banners = view.getAllByRole("status");
    expect(banners.map((b) => b.textContent?.split(".")[0])).toEqual(["Read-only", "Near the floor", "Over budget", "Budget can’t be met", "Rollup gaps"]);
    for (const banner of banners) expect(banner.querySelector("svg"), "an icon beside the words").not.toBeNull();
    const badge = view.container.querySelector('[data-testid="metrics-raw"] .badge');
    expect([badge?.querySelector("svg") !== null, badge?.textContent]).toEqual([true, "read-only"]);
    expect(detail(view, "metrics-budget")).toContain("7.0 GB of 6.0 GB · over budget");
    const [skewed, none, unread, silent] = hosts(view);
    expect(skewed?.[1]).toContain("newest sample 5s ahead of the server’s clock");
    expect(skewed?.[1]).toContain("3 gap windows since the writer started");
    expect(none?.[1]).toMatch(/^Nothing recorded yet/);
    expect(none?.[2]).toBe("Publisher off: METRICS_RESOLUTION is 0 on this host.");
    expect(unread?.[1]).toMatch(/^Its metrics state could not be read/);
    expect(unread?.[2]).toBe("Not reported: this host’s agent predates the metrics publisher.");
    expect(silent?.[0]).toBe("host_04");
    expect(silent?.[1]).toContain("no sample yet · no rollup yet");
    expect(silent?.[2]).toBe("No heartbeat yet.");
  });

  // MS5 (AC3; invariant 11) — loading is one row; 401 and 403 collapse the card to one line with no
  // footer (401 adds Sign in); any other failure is one line plus the footer.
  it("MS5 — loading, a lost session, a refusal and a failure each render as words", async () => {
    serve((_url, init) => new Promise((_, reject) => init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")))));
    const loading = renderCard();
    expect([...loading.container.querySelectorAll(".group__row")].map((r) => r.textContent)).toEqual(["Loading…"]);
    expect([loading.queryByRole("alert"), meters(loading)]).toEqual([null, []]);
    loading.unmount();

    const rows: { why: string; status: number; error: string; alert: string; footer: boolean; signIn: boolean }[] = [
      { why: "401", status: 401, error: "unauthenticated", alert: "Your session has ended. Sign in again to see the metrics status.", footer: false, signIn: true },
      { why: "403", status: 403, error: "forbidden", alert: "Only an administrator can see the metrics status.", footer: false, signIn: false },
      { why: "500", status: 500, error: "internal_error", alert: "The metrics status could not be loaded.", footer: true, signIn: false },
    ];
    for (const row of rows) {
      serve(answer(row.status, { version: 1, error: row.error }));
      const view = await mount();
      expect(view.getByRole("alert").textContent, row.why).toBe(row.alert);
      expect(view.queryByRole("button", { name: "Sign in" }) !== null, row.why).toBe(row.signIn);
      expect((view.container.textContent ?? "").includes("make up"), row.why).toBe(row.footer);
      expect([view.container.querySelectorAll(".group__row").length, meters(view).length], row.why).toEqual([1, 0]);
      view.unmount();
    }
  });
});
