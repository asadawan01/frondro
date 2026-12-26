import { readdirSync, statSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { DISPOSITION, type DispositionKind } from "./disposition";
import { ROADMAP_SEGMENTS } from "./roadmap";

const srcRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
const KINDS: DispositionKind[] = ["wired", "client-only", "roadmap"];
const OWNER = /^(MVP|L1|L2)-M\d-[A-Z]\d{2}$/;

function modulesUnder(folder: string): string[] {
  const root = join(srcRoot, folder);
  const walk = (dir: string): string[] =>
    readdirSync(dir).flatMap((entry) => {
      const full = join(dir, entry);
      if (statSync(full).isDirectory()) return walk(full);
      if (!/\.tsx?$/.test(entry) || /\.test\.tsx?$/.test(entry)) return [];
      return [`${folder}/${relative(root, full).split("\\").join("/")}`];
    });
  return walk(root);
}

describe("DISPOSITION", () => {
  // A3 (AC3) — §4.0 :104-122 says *every* copied surface ends up in one of three dispositions,
  // and the exit gate depends on that being exhaustive rather than approximately right: a module
  // nobody assigned is one nobody checked for a mock edge either. So the coverage claim is made
  // against the real tree, not a list. The `owner` field is what keeps the roadmap set auditable
  // (spec R6): a surface gated today because its wiring task has not landed names that task, and
  // one gated because MVP_SCOPE.md §4 defers the feature outright names nobody. Without that,
  // "no mock-backed surface is reachable" passes just as cleanly when an owned surface has been
  // quietly left invisible.
  it("A3 — every route segment and copied module has a disposition, and the roadmap set is explicit", () => {
    const modules = [...modulesUnder("features"), ...modulesUnder("shell"), ...modulesUnder("ui")];
    expect(modules.length).toBeGreaterThan(20);

    const unassigned = modules.filter((module) => !(module in DISPOSITION));
    expect(unassigned, "copied modules with no disposition").toEqual([]);

    const moduleKeys = Object.keys(DISPOSITION).filter((key) => !key.startsWith("/"));
    const phantom = moduleKeys.filter((key) => !modules.includes(key));
    expect(phantom, "dispositions for modules that are not on disk").toEqual([]);

    for (const [key, value] of Object.entries(DISPOSITION)) {
      expect(KINDS, `${key} has an unknown kind`).toContain(value.kind);
      if (value.owner !== null) expect(value.owner, `${key} names a malformed owner`).toMatch(OWNER);
      // A wired or client-only surface is reachable by default, so someone owns it.
      if (value.kind !== "roadmap") expect(value.owner, `${key} is reachable but ownerless`).not.toBeNull();
    }

    // The roadmap route set and the switch's own segment list are one fact, written twice.
    const roadmapRoutes = Object.entries(DISPOSITION)
      .filter(([key, value]) => key.startsWith("/") && value.kind === "roadmap")
      .map(([key]) => key);
    expect(roadmapRoutes.sort()).toEqual([...ROADMAP_SEGMENTS].sort());

    // D8's not-yet-owned set: gated by this task, flipped by the task named here. `MVP-M4-W09`
    // has flipped the stats surfaces (its D14), so `stats.tsx` has left the set.
    expect(DISPOSITION["features/stats/stats.tsx"]).toEqual({ kind: "wired", owner: "MVP-M4-W09" });
    expect(DISPOSITION["features/events/EventsPage.tsx"]).toEqual({ kind: "roadmap", owner: "MVP-M4-W11" });
    expect(DISPOSITION["/events"]).toEqual({ kind: "roadmap", owner: "MVP-M4-W11" });
    // 🔶7: L1 promoted the Overview, route and module together, credited to `L1-M4-W03` — not the
    // MVP task the `W03` constant names.
    expect(DISPOSITION["/overview"]).toEqual({ kind: "wired", owner: "L1-M4-W03" });
    expect(DISPOSITION["features/overview/OverviewPage.tsx"]).toEqual({ kind: "wired", owner: "L1-M4-W03" });
    // 🔶22 choice 6c: L1 promoted `/history` too (`L1-M9-W22`).
    expect(DISPOSITION["/history"]).toEqual({ kind: "wired", owner: "L1-M9-W22" });
    // L2 🔶19 promoted `/admin/hosts`, route and module together (`L2-M5-W23`).
    expect(DISPOSITION["/admin/hosts"]).toEqual({ kind: "wired", owner: "L2-M5-W23" });
    expect(DISPOSITION["features/admin/AgentsPage.tsx"]).toEqual({ kind: "wired", owner: "L2-M5-W23" });
    // …and the permanently deferred ones name nobody (MVP_SCOPE.md §4.1).
    for (const deferred of ["/combined", "/admin/users", "features/containers/TerminalTab.tsx"]) {
      expect(DISPOSITION[deferred]?.owner, deferred).toBeNull();
    }
  });
});
