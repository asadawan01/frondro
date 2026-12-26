/**
 * The roadmap switch (`MVP_SCOPE.md` §5.1, §4.1; `MVP_MILESTONE_4_TASK_LIST.md` §4.0 :124-129).
 *
 * The design prototype arrives whole, so `apps/web` now contains screens, controls and numbers
 * that the MVP deliberately cuts or defers. Every one of them is reachable only when this
 * build-time switch is explicitly on; with it off they answer not-found and render nothing.
 * That is a Milestone 4 exit-gate item (`MVP_SCOPE.md:383`), not a preference.
 *
 * Three shapes, one rule:
 *  - a whole **route** calls `requireRoadmap()` at the top of its default export;
 *  - a **field or control** inside an otherwise-wired surface is wrapped in `<Roadmap>`;
 *  - `ROADMAP_SEGMENTS` is the authoritative list both `disposition.ts` and the tests read.
 *
 * Two traps the compiler cannot catch:
 *  - Next inlines the **literal member expression** `process.env.NEXT_PUBLIC_ROADMAP_UI` and
 *    nothing else, so it must be written out in full inside the function body — destructuring
 *    `process.env` or indexing it dynamically yields `undefined` in the browser bundle.
 *  - an unset key is not defined at all at build time, so the comparison is an allow-list
 *    (`=== "on"`) and never a deny-list (`!== "off"`), which would default the switch on.
 *
 * `isRoadmapEnabled` is a function rather than a module constant so a test may restub the
 * environment; the DefinePlugin substitution still happens inside the body, so this costs
 * nothing in the shipped bundle.
 */

import { notFound } from "next/navigation";
import { createElement, Fragment, type ReactNode } from "react";

/** Off unless the value is exactly `"on"`. */
export function isRoadmapEnabled(): boolean {
  return process.env.NEXT_PUBLIC_ROADMAP_UI === "on";
}

/**
 * Called first in the default export of every roadmap route segment. With the switch off the
 * segment answers Next's not-found, so the URL does not resolve at all — the screen is not
 * merely hidden behind a link nobody renders.
 */
export function requireRoadmap(): void {
  if (!isRoadmapEnabled()) {
    notFound();
  }
}

/**
 * Wraps a roadmap field or control inside an otherwise-wired surface (D8). Hidden, not
 * disabled: a control nobody can act on is still a promise the MVP does not keep.
 */
export function Roadmap({ children }: { children: ReactNode }): React.JSX.Element | null {
  if (!isRoadmapEnabled()) {
    return null;
  }
  return createElement(Fragment, null, children);
}

/**
 * Every route segment gated by the switch, as the URL path spells it. `disposition.ts` keeps
 * these in step with the per-module manifest, and `roadmap.test.ts` walks the App Router tree
 * to prove each one really calls `requireRoadmap()`. `/overview` left it in L1 (🔶7, `L1-M4-W03`), `/history`
 * too (🔶22, `L1-M9-W22`), and `/admin/hosts` in L2 (🔶19, `L2-M5-W23`).
 */
export const ROADMAP_SEGMENTS: readonly string[] = [
  "/combined",
  "/events",
  "/admin/users",
  "/admin/audit",
  "/admin/health",
];
