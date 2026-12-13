import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, posix, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

const webRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

/** Every non-test `.ts(x)` under `src/` and `app/`, keyed by its web-root-relative posix path. */
function sources(): Record<string, string> {
  const out: Record<string, string> = {};
  const visit = (dir: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const full = join(dir, entry.name);
      if (entry.isDirectory()) visit(full);
      else if (/\.tsx?$/.test(entry.name) && !/\.test\.tsx?$/.test(entry.name)) out[relative(webRoot, full).split(sep).join(posix.sep)] = readFileSync(full, "utf8");
    }
  };
  visit(join(webRoot, "src"));
  visit(join(webRoot, "app"));
  return out;
}

const MOUNTS = /<FleetProvider\b/;
const IMPORTS_STREAM = /\bimport\s+(?:type\s+)?\{[^}]*\bcreateEventsStream\b[^}]*\}\s*from|\bimport\s*\*\s*as\s+\w+\s+from\s*["'][^"']*\/eventsStream["']/;

/** `L1-M5-W11` D1: the one stats owner, and the one importer of the stats stream — and (`L1-M5-W13`) of the window fetch. */
const STATS_MOUNTS = /<StatsProvider\b/;
const IMPORTS_STATS = /\bimport\s+(?:type\s+)?\{[^}]*\bcreateStatsStream\b[^}]*\}\s*from|\bimport\s*\*\s*as\s+\w+\s+from\s*["'][^"']*\/statsStream["']/;
/** A value import only: the registry's and the fakes' `import type { FetchWindow … }` never names `fetchStatsWindow`. */
const IMPORTS_WINDOW = /\bimport\s+\{[^}]*\bfetchStatsWindow\b[^}]*\}\s*from|\bimport\s*\*\s*as\s+\w+\s+from\s*["'][^"']*\/statsWindow["']/;

function scan(files: Record<string, string>, mounts = MOUNTS, imports = IMPORTS_STREAM): { mounts: string[]; importers: string[] } {
  const paths = Object.keys(files).sort();
  return {
    mounts: paths.filter((path) => mounts.test(files[path] ?? "")),
    importers: paths.filter((path) => imports.test(files[path] ?? "")),
  };
}

describe("the one fleet client", () => {
  // W01-G1 (AC2) — design §6.2 as a source claim: exactly one module mounts the fleet provider
  // (`AppShell`, D13) and exactly one imports the many-host events stream (`FleetProvider`, D12),
  // so no screen can open a second client for fleet status. The negative control plants a screen
  // that does both, and both are reported.
  it("W01-G1 — only AppShell mounts FleetProvider, and only FleetProvider imports createEventsStream", () => {
    const real = sources();
    expect(scan(real)).toEqual({ mounts: ["src/shell/AppShell.tsx"], importers: ["src/lib/fleet/FleetProvider.tsx"] });

    const planted = {
      ...real,
      "src/features/planted.tsx": 'import { createEventsStream } from "@/lib/centrifuge/eventsStream";\nexport const P = () => <FleetProvider hosts={[]}>{null}</FleetProvider>;\nvoid createEventsStream;\n',
    };
    expect(scan(planted)).toEqual({
      mounts: ["src/features/planted.tsx", "src/shell/AppShell.tsx"],
      importers: ["src/features/planted.tsx", "src/lib/fleet/FleetProvider.tsx"],
    });
  });

  // W11-G1 (AC2; extended by `L1-M5-W13`, AC7) — the stats owner as a source claim (`L1-M5-W11`
  // D1): only `AppShell` mounts it, and only it imports `createStatsStream` and `fetchStatsWindow`,
  // so no screen opens a stats client or fetches a window outside the one registry. The negative
  // controls plant a screen that mounts and imports the stream, and a module that imports only the fetch.
  it("W11-G1 — only AppShell mounts StatsProvider, and only StatsProvider imports createStatsStream and fetchStatsWindow", () => {
    const real = sources();
    expect(scan(real, STATS_MOUNTS, IMPORTS_STATS)).toEqual({ mounts: ["src/shell/AppShell.tsx"], importers: ["src/features/stats/StatsProvider.tsx"] });
    expect(scan(real, STATS_MOUNTS, IMPORTS_WINDOW).importers).toEqual(["src/features/stats/StatsProvider.tsx"]);

    const planted = {
      ...real,
      "src/features/planted.tsx": 'import { createStatsStream } from "@/lib/centrifuge/statsStream";\nexport const P = () => <StatsProvider>{null}</StatsProvider>;\nvoid createStatsStream;\n',
      "src/features/plantedWindow.ts": 'import { fetchStatsWindow } from "@/lib/api/statsWindow";\nvoid fetchStatsWindow;\n',
    };
    expect(scan(planted, STATS_MOUNTS, IMPORTS_STATS)).toEqual({
      mounts: ["src/features/planted.tsx", "src/shell/AppShell.tsx"],
      importers: ["src/features/planted.tsx", "src/features/stats/StatsProvider.tsx"],
    });
    expect(scan(planted, STATS_MOUNTS, IMPORTS_WINDOW).importers).toEqual(["src/features/plantedWindow.ts", "src/features/stats/StatsProvider.tsx"]);
  });
});
