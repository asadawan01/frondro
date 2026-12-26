import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { afterEach, describe, expect, it, vi } from "vitest";

import { ROADMAP_SEGMENTS, isRoadmapEnabled } from "./roadmap";

const appRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "app", "(app)");

/**
 * The real route modules, imported by their real paths. A dynamic specifier would not be
 * statically analysable, and the point of the case is that these files — not a stand-in — refuse
 * to resolve with the switch off.
 */
const ROADMAP_ROUTES: Record<string, () => Promise<{ default: () => unknown }>> = {
  "/combined": () => import("../../app/(app)/combined/page"),
  "/events": () => import("../../app/(app)/events/page"),
  "/admin/users": () => import("../../app/(app)/admin/users/page"),
  "/admin/audit": () => import("../../app/(app)/admin/audit/page"),
  "/admin/health": () => import("../../app/(app)/admin/health/page"),
};

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("roadmap switch", () => {
  // A2 (AC4) — the switch is an allow-list, not a deny-list. An unset key is not defined at all
  // at build time, so `!== "off"` would default the whole deferred surface *on* in exactly the
  // deployment that never configured it. The casing and truthiness rows are the ones a future
  // edit is most likely to get wrong.
  it("A2 — only the exact value \"on\" enables the roadmap surfaces", () => {
    for (const row of [
      { value: undefined, want: false },
      { value: "", want: false },
      { value: "off", want: false },
      { value: "0", want: false },
      { value: "false", want: false },
      { value: "OFF", want: false },
      { value: "On", want: false },
      { value: "ON", want: false },
      { value: "1", want: false },
      { value: "true", want: false },
      { value: " on", want: false },
      { value: "on", want: true },
    ]) {
      vi.unstubAllEnvs();
      if (row.value !== undefined) vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", row.value);
      expect(isRoadmapEnabled(), `value ${JSON.stringify(row.value)}`).toBe(row.want);
    }
  });

  // A4 (AC4) — the exit-gate item itself: with the switch off a roadmap URL does not resolve.
  // Hiding the nav entry is not enough, because a bookmark, a shared link or a typed address
  // bypasses every link in the app. `requireRoadmap()` is called before anything renders, so
  // invoking the default export is the whole check — nothing needs to be mounted.
  it("A4 — every roadmap segment answers not-found with the switch off and resolves with it on", async () => {
    expect(Object.keys(ROADMAP_ROUTES).sort()).toEqual([...ROADMAP_SEGMENTS].sort());

    for (const [segment, load] of Object.entries(ROADMAP_ROUTES)) {
      const { default: Route } = await load();

      vi.unstubAllEnvs();
      expect(() => Route(), `${segment} with the switch off`).toThrow();

      vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "on");
      expect(Route(), `${segment} with the switch on`).toBeTruthy();
    }

    // …and each of those files really calls the guard, rather than happening to throw for some
    // other reason, while the wired segments deliberately do not.
    for (const segment of ROADMAP_SEGMENTS) {
      const source = readFileSync(join(appRoot, segment, "page.tsx"), "utf8");
      expect(source, segment).toMatch(/requireRoadmap\(\)/);
    }
    for (const wired of ["page.tsx", join("settings", "page.tsx"), join("hosts", "[hostId]", "page.tsx"), join("overview", "page.tsx"), join("history", "page.tsx"), join("admin", "hosts", "page.tsx")]) {
      expect(readFileSync(join(appRoot, wired), "utf8"), wired).not.toMatch(/requireRoadmap/);
    }

    // `/overview` was promoted in L1 (🔶7, `L1-M4-W03`): it resolves with the switch off.
    vi.unstubAllEnvs();
    const { default: Overview } = await import("../../app/(app)/overview/page");
    expect(Overview(), "/overview with the switch off").toBeTruthy();
    // `/history` too (🔶22, `L1-M9-W22`).
    const { default: History } = await import("../../app/(app)/history/page");
    expect(History(), "/history with the switch off").toBeTruthy();
    // `/admin/hosts` in L2 (🔶19, `L2-M5-W23`).
    const { default: Hosts } = await import("../../app/(app)/admin/hosts/page");
    expect(Hosts(), "/admin/hosts with the switch off").toBeTruthy();
  });
});
