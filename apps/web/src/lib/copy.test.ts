import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

const here = dirname(fileURLToPath(import.meta.url));
const webRoot = join(here, "..", "..");
// The prototype's module list (paths relative to its src/, byte order), the public copy release/corpus keeps equal to
// the private prototype tree (X07-T13, L2-M4-X07 D8, D9).
const prototypeList = join(webRoot, "test-fixtures", "prototype-modules.txt");

/**
 * The prototype modules with no counterpart at the same path under `apps/web/src`, and why.
 *
 *  - `types/envelopes.ts` — the real one is authoritative and sits at the identical path
 *    (§4.0 :98-102, D7), so copying would overwrite the authority. Its `channel` export is
 *    replaced by `@/lib/centrifuge/channel`.
 *  - `App.tsx` and `main.tsx` — the Vite bootstrap, which §4.0 :84-87 says is **not copied as
 *    code**: the route map becomes the App Router tree and the stylesheet, font and no-flash
 *    bootstrap becomes `app/layout.tsx`. Their counterparts are asserted below in `app/`.
 */
const DECLARED_EXCEPTIONS: Record<string, string> = {
  "types/envelopes.ts": "the real envelope mirror wins the collision (D7)",
  "App.tsx": "the route map became the App Router tree (§4.0 :84-87)",
  "main.tsx": "the Vite bootstrap became app/layout.tsx (§4.0 :84-87)",
};

/** §5 *Deletions*: the M2 scaffolding this task owns the replacement of. */
const DELETED_M2_PATHS = [
  "src/features/logs/LogView.tsx",
  "src/features/logs/LogView.test.tsx",
  "src/features/containers/ContainerList.tsx",
  "src/features/containers/ContainerList.test.tsx",
  "src/features/containers/HostSelector.tsx",
  "src/features/containers/HostSelector.test.tsx",
  "app/hosts/page.tsx",
  "app/hosts/[hostId]/page.tsx",
  "app/hosts/[hostId]/containers/[containerId]/page.tsx",
  "app/hosts/layout.tsx",
  "app/hosts/layout.test.tsx",
  "app/page.tsx",
  "app/login/LoginForm.tsx",
  "app/login/LoginForm.test.tsx",
];

describe("prototype copy", () => {
  // A1 (AC2) — the copy is whole and there is exactly one frontend. §4.0 :75-81 is explicit
  // that nothing is cherry-picked, so the check is an inventory rather than a spot check: a
  // module that quietly failed to arrive is otherwise invisible until an M4 task goes looking
  // for the file its *Starting point* block names. The deletion half is the same claim from the
  // other side — two frontends in the tree is the failure this task exists to prevent.
  it("A1 — every prototype module has an apps/web counterpart, and no M2 scaffolding survives", () => {
    const prototypeModules = readFileSync(prototypeList, "utf8").replace(/\r\n/g, "\n").split("\n").filter((l) => l !== "");
    expect(prototypeModules.length).toBeGreaterThan(40);

    const missing: string[] = [];
    for (const relativePath of prototypeModules) {
      if (relativePath in DECLARED_EXCEPTIONS) continue;
      if (!existsSync(join(webRoot, "src", relativePath))) missing.push(relativePath);
    }
    expect(missing, "prototype modules with no apps/web counterpart").toEqual([]);

    // Every declared exception is a real prototype module, so the list cannot quietly grow to
    // excuse a module that was simply forgotten.
    for (const [exception, reason] of Object.entries(DECLARED_EXCEPTIONS)) {
      expect(prototypeModules, reason).toContain(exception);
    }
    // The Vite bootstrap's counterpart: the App Router root layout carries the stylesheets, the
    // fonts and the no-flash script, and the route map is a tree of segments.
    expect(existsSync(join(webRoot, "app", "layout.tsx"))).toBe(true);
    expect(existsSync(join(webRoot, "app", "(app)", "layout.tsx"))).toBe(true);

    const survivors = DELETED_M2_PATHS.filter((path) => existsSync(join(webRoot, path)));
    expect(survivors, "M2 scaffolding still on disk").toEqual([]);
    // The pure decision module survives the deletion of the markup around it (view.ts:8-19).
    expect(existsSync(join(webRoot, "src", "features", "containers", "view.ts"))).toBe(true);
  });
});
