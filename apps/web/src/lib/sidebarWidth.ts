/**
 * The sidebar's width bounds (`L1-M5-W07`, 🔶15 option (a); design §6.8): 300 px by default,
 * between 240 px and the smaller of 480 px and 40 % of the window, persisted per browser.
 *
 * D12: CSS reads only the `--sidebar-w-*` tokens (`styles/tokens.css`, layout block). These
 * numbers mirror them for what CSS cannot give a script — `aria-value*`, clamping, the keyboard
 * steps and the pre-paint script — and `SidebarResizer.test.tsx` W07-R1 fails if the two drift.
 *
 * D20: **no directive.** The server root layout (`app/layout.tsx`) imports
 * `SIDEBAR_WIDTH_PREPAINT`; a `"use client"` module would hand it a client reference instead of
 * the string (the `view.ts` lesson, B7).
 */

/** Mirrors `--sidebar-w-min/-default/-max/-cap` (`tokens.css`); `step` is D13's keyboard step. */
export const SIDEBAR_WIDTH = { min: 240, default: 300, max: 480, cap: 0.4, step: 16 } as const;

/** The `localStorage` key `sidebarPrefs` (`store.ts`) persists under. */
export const SIDEBAR_WIDTH_KEY = "porthole.sidebar";

/** The effective maximum for a window `viewport` px wide; `min` wins when the cap is below it, as CSS `clamp()` does (§7 F6). */
export function sidebarMaxWidth(viewport: number): number {
  return Math.max(SIDEBAR_WIDTH.min, Math.min(SIDEBAR_WIDTH.max, Math.floor(SIDEBAR_WIDTH.cap * viewport)));
}

/** A stored or computed width made safe: not a finite number → the default; then rounded and clamped. */
export function clampSidebarWidth(px: unknown, viewport: number): number {
  const width = typeof px === "number" && Number.isFinite(px) ? px : SIDEBAR_WIDTH.default;
  return Math.min(sidebarMaxWidth(viewport), Math.max(SIDEBAR_WIDTH.min, Math.round(width)));
}

/** D11(b): the viewer's preferred width, as the `--sidebar-w` custom property on `<html>`. CSS clamps it. */
export function applySidebarWidth(px: number): void {
  document.documentElement.style.setProperty("--sidebar-w", `${String(px)}px`);
}

/**
 * D11(a), spec §6.4: run before first paint, so a stored width never jumps or animates on reload.
 * It does not clamp — `--sidebar-col` does (D14) — and it leaves the property unset for anything
 * but a finite number. Its own `try`, so a failure here cannot skip the theme script, or the reverse.
 */
export const SIDEBAR_WIDTH_PREPAINT = `try {
  var s = JSON.parse(localStorage.getItem(${JSON.stringify(SIDEBAR_WIDTH_KEY)}) || "null");
  if (s && typeof s.width === "number" && isFinite(s.width)) document.documentElement.style.setProperty("--sidebar-w", Math.round(s.width) + "px");
} catch (e) {}`;
