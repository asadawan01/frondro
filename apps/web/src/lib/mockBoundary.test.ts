import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, posix } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { DISPOSITION, wiredModules } from "./disposition";
import { ROADMAP_SEGMENTS } from "./roadmap";

const webRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

/** Every route file reachable with the switch off — the roots of the wired tree. */
const WIRED_ROUTE_FILES = [
  "app/layout.tsx",
  "app/not-found.tsx",
  // The app-wide error boundary (owner hotfix 2026-11-30): wraps the shell, so walked too.
  "app/error.tsx",
  "app/login/page.tsx",
  "app/(app)/layout.tsx",
  "app/(app)/page.tsx",
  "app/(app)/not-found.tsx",
  "app/(app)/overview/page.tsx",
  "app/(app)/history/page.tsx",
  "app/(app)/settings/page.tsx",
  "app/(app)/admin/hosts/page.tsx",
  "app/(app)/hosts/[hostId]/layout.tsx",
  "app/(app)/hosts/[hostId]/loading.tsx",
  "app/(app)/hosts/[hostId]/error.tsx",
  "app/(app)/hosts/[hostId]/page.tsx",
  "app/(app)/hosts/[hostId]/containers/[containerId]/page.tsx",
  // The two SRE agent pages (`L2-M3-W05`): not found while `SRE_AGENT_ADDR` is blank, so walked too.
  "app/(app)/sre/page.tsx",
  "app/(app)/sre/[conversationId]/page.tsx",
  // The twenty-seven relays, twenty-six same-origin for the browser plus the bearer-only `mcp` (`L1_DESIGN.md` §5;
  // `L1-M5-W13` added `stats/window`, `L1-M6-W14` `mcp`, `L1-M7-W15` the two admin relays, `L1-M9-W17` the three
  // `…/logs` history relays and `archived-containers`, `L1-M9-W21` `admin/archive/status`, `L1-M9-W22`
  // `logs/search` and `logs/histogram`, `L1-M9-B28` `admin/hosts/[hostId]/containers/[containerId]/logs`,
  // `L2-M2-W01` `…/stats/history`, `L2-M2-W03` `admin/metrics/status`,
  // the five of `admin/hosts` in `L2-M5-W23` and `L2-M5-W24`): reachable, so walked too.
  "app/api/auth/login/route.ts",
  "app/api/auth/logout/route.ts",
  "app/api/me/route.ts",
  "app/api/realtime/token/route.ts",
  "app/api/hosts/route.ts",
  "app/api/hosts/[hostId]/route.ts",
  "app/api/hosts/[hostId]/containers/route.ts",
  "app/api/hosts/[hostId]/containers/[containerId]/logs/tail/route.ts",
  "app/api/hosts/[hostId]/containers/[containerId]/stats/window/route.ts",
  "app/api/hosts/[hostId]/containers/[containerId]/stats/history/route.ts",
  "app/api/hosts/[hostId]/containers/[containerId]/logs/route.ts",
  "app/api/hosts/[hostId]/containers/[containerId]/logs/histogram/route.ts",
  "app/api/hosts/[hostId]/containers/[containerId]/logs/export/route.ts",
  "app/api/hosts/[hostId]/archived-containers/route.ts",
  "app/api/mcp/route.ts",
  "app/api/admin/mcp-tokens/route.ts",
  "app/api/admin/mcp-tokens/[tokenId]/route.ts",
  "app/api/admin/archive/status/route.ts",
  "app/api/admin/metrics/status/route.ts",
  "app/api/admin/hosts/[hostId]/containers/[containerId]/logs/route.ts",
  "app/api/admin/hosts/route.ts",
  "app/api/admin/hosts/[hostId]/route.ts",
  "app/api/admin/hosts/[hostId]/token/route.ts",
  "app/api/admin/hosts/[hostId]/cancel/route.ts",
  "app/api/admin/hosts/[hostId]/finish/route.ts",
  "app/api/logs/search/route.ts",
  "app/api/logs/histogram/route.ts",
  // The eight SRE agent routes (`L2-M3-W04`): session-checked gRPC and SSE routes, not backend relays (D19).
  "app/api/sre/conversations/route.ts",
  "app/api/sre/conversations/[id]/route.ts",
  "app/api/sre/conversations/[id]/messages/route.ts",
  "app/api/sre/conversations/[id]/events/route.ts",
  "app/api/sre/conversations/[id]/cancel/route.ts",
  "app/api/sre/conversations/[id]/resume/route.ts",
  "app/api/sre/graph/route.ts",
  "app/api/sre/provider/route.ts",
];

/** Next.js 16 App Router special files (`spec_L1-M4-W03.md` §7 F2). A `*.test.ts` never matches. */
const SPECIAL = /^(page|layout|template|default|error|global-error|loading|not-found|global-not-found|forbidden|unauthorized|route)\.(tsx?|jsx?)$/;

/** Every special file under `app/`, as "app/…" with "/" separators. */
function routeFilesOnDisk(dir = "app"): string[] {
  return readdirSync(join(webRoot, dir)).flatMap((entry) => {
    const path = `${dir}/${entry}`;
    if (statSync(join(webRoot, path)).isDirectory()) return routeFilesOnDisk(path);
    return SPECIAL.test(entry) ? [path] : [];
  });
}

/** The special files that are neither wired-listed (walked by A5) nor inside a roadmap segment (guarded by A4). */
function unaccounted(files: readonly string[], wired: readonly string[], roadmap: readonly string[]): string[] {
  return files.filter((file) => !wired.includes(file) && !roadmap.some((segment) => file.startsWith(`app/(app)${segment}/`)));
}

const SPECIFIER = /(?:\bfrom\s*|\bimport\s*\(\s*|\bimport\s+)["']([^"']+)["']/g;

/** A file tree the walker reads: source text by path, or `null` where there is no such module. */
type Tree = (path: string) => string | null;

const diskTree: Tree = (path) => {
  const full = join(webRoot, path);
  return existsSync(full) && !full.endsWith("/") ? readFileSync(full, "utf8") : null;
};

/**
 * Resolve one specifier against `tree`, or `null` for a package, a stylesheet or a path with no
 * module behind it. `@/x` is the `src/*` alias `tsconfig.json:30-34` declares.
 */
function resolve(fromFile: string, specifier: string, tree: Tree): string | null {
  if (specifier.endsWith(".css")) return null;
  let candidate: string;
  if (specifier.startsWith("@/")) candidate = `src/${specifier.slice(2)}`;
  else if (specifier.startsWith(".")) candidate = posix.normalize(posix.join(posix.dirname(fromFile), specifier));
  else return null;
  for (const suffix of ["", ".ts", ".tsx", "/index.ts", "/index.tsx"]) {
    const full = `${candidate}${suffix}`;
    if ((full.endsWith(".ts") || full.endsWith(".tsx")) && tree(full) !== null) return full;
  }
  return null;
}

/**
 * A transitive walk from `entries`: every module it reaches (never descending into `src/mock/**`),
 * and every edge into `src/mock/**`.
 */
function walk(entries: string[], tree: Tree): { reached: string[]; mockEdges: string[] } {
  const seen = new Set<string>();
  const reached: string[] = [];
  const found: string[] = [];
  const queue = [...entries];
  while (queue.length > 0) {
    const file = queue.shift() as string;
    if (seen.has(file)) continue;
    seen.add(file);
    const source = tree(file);
    if (source === null) continue;
    reached.push(file);
    for (const match of source.matchAll(SPECIFIER)) {
      const target = resolve(file, match[1] ?? "", tree);
      if (target === null) continue;
      if (target.startsWith("src/mock/")) found.push(`${file} -> ${target}`);
      else queue.push(target);
    }
  }
  return { reached, mockEdges: found };
}

/** Every `src/mock/**` module a transitive walk from `entries` reaches, and the edge that got there. */
const mockEdges = (entries: string[], tree: Tree): string[] => walk(entries, tree).mockEdges;

/** A named import or re-export, in value or type position: the binding list and the specifier. */
const NAMED = /\b(?:import|export)\s+(?:type\s+)?\{([^}]*)\}\s*from\s*["']([^"']+)["']/g;

/** `file: name` for every reached module importing the mock `Host` or `HostStatus` from `src/types/api.ts`. */
function mockHostImports(entries: string[], tree: Tree): string[] {
  const found: string[] = [];
  for (const file of walk(entries, tree).reached) {
    for (const match of (tree(file) ?? "").matchAll(NAMED)) {
      if (resolve(file, match[2] ?? "", tree) !== "src/types/api.ts") continue;
      for (const binding of (match[1] ?? "").split(",")) {
        const name = binding.trim().replace(/^type\s+/, "").split(/\s+as\s+/)[0];
        if (name === "Host" || name === "HostStatus") found.push(`${file}: ${name}`);
      }
    }
  }
  return found;
}

describe("the wired/mock boundary", () => {
  // A5 (AC5, AC7) — the Milestone 4 exit-gate item, as a source-dependency claim rather than a
  // bundle one: with the switch off, no screen, control or number backed by mock data is
  // reachable. It is transitive on purpose — the prototype's `lib/hooks.ts` and `lib/session.tsx`
  // reached `@/mock` while every wired surface reached *them*, which is the shape the rule
  // exists to catch and which is invisible one import at a time. `import type` counts (D2):
  // `verbatimModuleSyntax` erases it at runtime, but a permissive rule invites a value import
  // behind a `type` keyword, and no automated case in this phase can inspect the real bundle.
  it("A5 — no wired entry point reaches src/mock, transitively, in value or type position", () => {
    const entries = [...WIRED_ROUTE_FILES, ...wiredModules().map((module) => `src/${module}`)];
    for (const entry of entries) {
      expect(diskTree(entry), `${entry} is a declared wired entry point but is not on disk`).not.toBeNull();
    }
    expect(mockEdges(entries, diskTree)).toEqual([]);

    // Roadmap modules are unconstrained, and the mock layer is still expected to be reached from
    // them — otherwise the walker would be passing by finding nothing anywhere.
    const roadmapEntries = Object.entries(DISPOSITION)
      .filter(([key, value]) => !key.startsWith("/") && value.kind === "roadmap")
      .map(([key]) => `src/${key}`);
    expect(mockEdges(roadmapEntries, diskTree).length).toBeGreaterThan(0);
    // It reads the whole wired import graph from disk: about 1-2 s alone, but over vitest's 5 s
    // default when `make gates` runs all 91 files in parallel (HOTFIX mock-boundary-a5-timeout).
  }, 30_000);

  // A6 (AC5) — the negative control for the guard A5 builds, written once, here, because this
  // task builds the walker. Both plants matter: a direct value import is the obvious violation,
  // and the two-hop type-only one is the case D2 rules on and the one a reviewer would most
  // easily talk themselves out of.
  it("A6 — a planted wired→mock edge is detected, including a type-only one two hops away", () => {
    const planted: Record<string, string> = {
      "src/planted/direct.tsx": 'import { world } from "@/mock/world";\nexport const x = world;\n',
      "src/planted/entry.tsx": 'import { helper } from "./helper";\nexport const y = helper;\n',
      "src/planted/helper.ts": 'import type { WorldContainer } from "@/mock/world";\nexport const helper = (c: WorldContainer) => c;\n',
    };
    const tree: Tree = (path) => planted[path] ?? diskTree(path);

    expect(mockEdges(["src/planted/direct.tsx"], tree)).toEqual(["src/planted/direct.tsx -> src/mock/world.ts"]);
    expect(mockEdges(["src/planted/entry.tsx"], tree)).toEqual(["src/planted/helper.ts -> src/mock/world.ts"]);
  });

  // W01-A7 (AC8) — one wired `Host` type (`L1-M4-W01` D17): the mock `Host` and `HostStatus` stay
  // for roadmap screens, and the names clash with the wired `Host` and the envelope `HostStatus`,
  // so provenance is the rule. Nothing A5's walk reaches from a wired entry may import either name
  // from `@/types/api`, as a value or a type. The negative control is a planted wired file doing it.
  it("W01-A7 — no wired module imports the mock Host or HostStatus from @/types/api", () => {
    const entries = [...WIRED_ROUTE_FILES, ...wiredModules().map((module) => `src/${module}`)];
    expect(mockHostImports(entries, diskTree)).toEqual([]);

    const planted: Record<string, string> = {
      "src/planted/wired.tsx": 'import type { Me, HostStatus } from "@/types/api";\nexport type X = [Me, HostStatus];\n',
    };
    const tree: Tree = (path) => planted[path] ?? diskTree(path);
    expect(mockHostImports(["src/planted/wired.tsx"], tree)).toEqual(["src/planted/wired.tsx: HostStatus"]);
  });

  // W03-P1 (L1-M4-W03 AC8, AC7; D8) — P1's "nothing mock-backed is reachable anywhere" is only as
  // complete as A5's entry list: a route file missing from it is walked by nobody. So every App
  // Router special file must be wired-listed or sit inside a roadmap segment. The plants are the
  // negative control for this guard: an unlisted page and an unlisted relay are reported, and a
  // file inside a roadmap segment is not.
  it("W03-P1 — every App Router special file is wired-listed or roadmap-gated, and a planted unlisted file is reported", () => {
    const onDisk = routeFilesOnDisk();
    expect(onDisk).toContain("app/(app)/overview/page.tsx");
    expect(onDisk).toContain("app/api/hosts/[hostId]/route.ts");
    expect(unaccounted(onDisk, WIRED_ROUTE_FILES, ROADMAP_SEGMENTS)).toEqual([]);

    const planted = ["app/(app)/planted/page.tsx", "app/api/planted/route.ts", "app/(app)/combined/page.tsx"];
    expect(unaccounted(planted, WIRED_ROUTE_FILES, ROADMAP_SEGMENTS)).toEqual(["app/(app)/planted/page.tsx", "app/api/planted/route.ts"]);
  });
});

/** Every non-test `.ts`/`.tsx` module under `dir`, as "dir/…" with "/" separators. */
function modulesOnDisk(dir: string): string[] {
  return readdirSync(join(webRoot, dir)).flatMap((entry) => {
    const path = `${dir}/${entry}`;
    if (statSync(join(webRoot, path)).isDirectory()) return modulesOnDisk(path);
    return /\.tsx?$/.test(entry) && !/\.test\.tsx?$/.test(entry) ? [path] : [];
  });
}

/** A `"use client"` directive, after any leading comments. */
const USE_CLIENT = /^(?:\s*(?:\/\/[^\n]*\n|\/\*[\s\S]*?\*\/))*\s*["']use client["']/;

/** `L2-M3-W04`'s server-only SRE modules: they read `SRE_AGENT_ADDR` and the shared secret. */
const SERVER_ONLY_SRE = ["src/lib/sre/agent.ts", "src/lib/sre/sse.ts", "src/lib/sre/transport.ts"];
const serverOnlyReached = (entries: string[], tree: Tree): string[] => walk(entries, tree).reached.filter((file) => SERVER_ONLY_SRE.includes(file));

/** `L2-M3-W14` D15: static edges only — `from`, `export … from` and a side-effect `import "x"`. */
const STATIC_SPECIFIER = /(?:\bfrom\s*|\bimport\s+)["']([^"']+)["']/g;
const DYNAMIC_SPECIFIER = /\bimport\s*\(\s*["']([^"']+)["']/g;
const SRE_CSS = /\bimport\s+["']@\/styles\/sre\.css["']/;

/** A transitive walk over static edges only; each dynamic `import()` is recorded, resolved, never followed. */
function staticWalk(entries: string[], tree: Tree): { reached: string[]; dynamicEdges: string[] } {
  const seen = new Set<string>();
  const reached: string[] = [];
  const dynamicEdges: string[] = [];
  const queue = [...entries];
  while (queue.length > 0) {
    const file = queue.shift() as string;
    if (seen.has(file)) continue;
    seen.add(file);
    const source = tree(file);
    if (source === null) continue;
    reached.push(file);
    for (const match of source.matchAll(STATIC_SPECIFIER)) {
      const target = resolve(file, match[1] ?? "", tree);
      if (target !== null) queue.push(target);
    }
    for (const match of source.matchAll(DYNAMIC_SPECIFIER)) dynamicEdges.push(`${file} -> ${resolve(file, match[1] ?? "", tree) ?? match[1] ?? ""}`);
  }
  return { reached, dynamicEdges };
}

/** D15's claims over the static graph from `entries`: (a) the contract and client reached, (b) `sre.css` importers reached, (c) the dynamic edges. */
function t24(entries: string[], tree: Tree): { reached: string[]; contract: string[]; cssImporters: string[]; dynamicEdges: string[] } {
  const { reached, dynamicEdges } = staticWalk(entries, tree);
  return {
    reached,
    contract: reached.filter((file) => file.startsWith("src/gen/") || file === "src/lib/api/sre.ts"),
    cssImporters: reached.filter((file) => SRE_CSS.test(tree(file) ?? "")),
    dynamicEdges,
  };
}

describe("the SRE client boundary", () => {
  // W05-B1 (`L2-M3-W05` T24; D34, invariant 2) — no Client Component may reach the server-only SRE
  // modules, transitively, in value or type position: no gate runs `next build`, the one place such an
  // import would fail. The planted client module is the negative control. Its second half (D26, R11,
  // the Investigate button's graph) moved to W14-B2, on the static graph (`L2-M3-W14` D15).
  it("W05-B1 — no client module reaches src/lib/sre/{agent,sse,transport}, and Investigate's graph holds no generated contract", () => {
    const clients = [...modulesOnDisk("src"), ...modulesOnDisk("app")].filter((file) => USE_CLIENT.test(diskTree(file) ?? ""));
    expect(clients).toContain("src/features/sre/ChatPage.tsx");
    expect(serverOnlyReached(clients, diskTree)).toEqual([]);

    const planted: Record<string, string> = { "src/planted/client.tsx": '"use client";\nimport { sreEnabled } from "@/lib/sre/agent";\nexport const on = sreEnabled;\n' };
    const tree: Tree = (path) => planted[path] ?? diskTree(path);
    expect(serverOnlyReached(["src/planted/client.tsx"], tree)).toContain("src/lib/sre/agent.ts");
  });

  // W14-B2 (`L2-M3-W14` D15, T24 amended; R11, invariant 2) — the container page's first load: its
  // static graph reaches neither the generated contract, the browser client nor `sre.css`, and its one
  // dynamic import is the panel's body, which alone among `src/` joins the two SRE pages as `sre.css`'s
  // importers. The planted tree is the negative control: each claim fires, and a dynamic target is not walked.
  it("W14-B2 — the container page's static graph holds no contract, client or sre.css, and SrePanel is its one dynamic import", () => {
    const real = t24(["src/features/containers/ContainerPage.tsx", "src/features/sre/InvestigateButton.tsx", "src/features/sre/switch.ts"], diskTree);
    expect(real.reached).toEqual(expect.arrayContaining(["src/features/sre/context.ts", "src/ui/overlay.tsx"]));
    expect([real.contract, real.cssImporters, real.dynamicEdges]).toEqual([[], [], ["src/features/sre/InvestigateButton.tsx -> src/features/sre/SrePanel.tsx"]]);
    const importers = [...modulesOnDisk("src"), ...modulesOnDisk("app")].filter((file) => SRE_CSS.test(diskTree(file) ?? "")).sort();
    expect(importers).toEqual(["app/(app)/sre/[conversationId]/page.tsx", "app/(app)/sre/page.tsx", "src/features/sre/SrePanel.tsx"]);

    const planted: Record<string, string> = {
      "src/planted/button.tsx": 'import { x } from "./static";\nconst panel = () => import("@/features/sre/SrePanel");\nconst other = () => import("./other");\nexport const y = [x, panel, other];\n',
      "src/planted/static.ts": 'import { listConversations } from "@/lib/api/sre";\nimport "@/styles/sre.css";\nexport const x = listConversations;\n',
      "src/planted/other.ts": "export const z = 1;\n",
    };
    const tree: Tree = (path) => planted[path] ?? diskTree(path);
    const plant = t24(["src/planted/button.tsx"], tree);
    expect([plant.contract.includes("src/lib/api/sre.ts"), plant.cssImporters, plant.dynamicEdges, plant.reached.includes("src/features/sre/SrePanel.tsx")]).toEqual([
      true,
      ["src/planted/static.ts"],
      ["src/planted/button.tsx -> src/features/sre/SrePanel.tsx", "src/planted/button.tsx -> src/planted/other.ts"],
      false,
    ]);
  });
});

