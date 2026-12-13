"use client";

/**
 * Tiny persisted stores for viewer preferences and prototype flags. `useSyncExternalStore`
 * keeps every consumer in step without a state library.
 */

import { useSyncExternalStore } from "react";

import { SIDEBAR_WIDTH, SIDEBAR_WIDTH_KEY } from "./sidebarWidth";

export type Store<T> = {
  get: () => T;
  set: (patch: Partial<T>) => void;
  subscribe: (listener: () => void) => () => void;
  /** The `initial` passed to `createStore`, never the stored value: `useStore`'s server and hydration snapshot. */
  defaults: T;
};

export function createStore<T extends object>(key: string | null, initial: T): Store<T> {
  let state = initial;
  if (key) {
    try {
      const raw = localStorage.getItem(key);
      if (raw) state = { ...initial, ...(JSON.parse(raw) as Partial<T>) };
    } catch {
      /* private mode or corrupt value: fall back to defaults */
    }
  }
  const listeners = new Set<() => void>();
  return {
    get: () => state,
    set(patch) {
      state = { ...state, ...patch };
      if (key) {
        try {
          localStorage.setItem(key, JSON.stringify(state));
        } catch {
          /* ignore */
        }
      }
      listeners.forEach((l) => l());
    },
    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    defaults: initial,
  };
}

/**
 * MVP-M4-W03 D5(a): the third argument is the server snapshot. `"use client"` does not remove
 * the server prerender, and React throws "Missing getServerSnapshot" without it. `store.get` is
 * server-safe because `createStore`'s `localStorage` read is already inside a `try/catch` and
 * falls back to `initial` when there is no browser storage.
 *
 * `L1-M5-W07` D11: `serverSnapshot` is what the server render **and the hydration render** read.
 * `store.get` already holds the browser's stored value at module load, so a store whose value
 * reaches the markup would hydrate against server HTML that said something else. It must be a
 * module constant (React requires the same reference on every call, spec §7 F2); React re-renders
 * with `store.get` right after hydration.
 *
 * Owner hotfix 2026-11-29: it defaults to `store.defaults`, never `store.get`. React 19 does not
 * patch an attribute that hydrates differently ("This won't be patched up"), so a reader that
 * omitted it kept the server's class for good: a hard-loaded log pane stayed unwrapped while the
 * stored preference said wrap, until the toggle was pressed twice.
 */
export function useStore<T extends object>(store: Store<T>, serverSnapshot: T = store.defaults): T {
  return useSyncExternalStore(store.subscribe, store.get, () => serverSnapshot);
}

// ---------------------------------------------------------------- viewer preferences
export type Appearance = "auto" | "light" | "dark";
export type LogDensity = "compact" | "regular" | "roomy";

export type Prefs = {
  appearance: Appearance;
  logDensity: LogDensity;
  showTimestamps: boolean;
  showDate: boolean;
  hour12: boolean;
  utc: boolean;
  wrapLines: boolean;
  tailLines: 100 | 500 | 1000 | 5000;
  /** `null` = follow the server-configured `BROWSER_LOG_BUFFER_MAX` (`MVP-M4-W05` D9). */
  bufferMax: number | null;
  colorizeLevels: boolean;
  showStatsStrip: boolean;
};

export const prefs = createStore<Prefs>("porthole.prefs", {
  appearance: "auto",
  logDensity: "regular",
  showTimestamps: true,
  // L1-M5-W09 (🔶16): the gutter's date, on by default; Settings > Log Viewer
  showDate: true,
  hour12: false,
  utc: false,
  // Owner hotfix 2026-11-29: long lines wrap by default; a browser that saved a choice keeps it.
  wrapLines: true,
  tailLines: 500,
  bufferMax: null,
  colorizeLevels: true,
  showStatsStrip: true,
});

export function applyAppearance(p: Prefs): void {
  const root = document.documentElement;
  if (p.appearance === "auto") delete root.dataset.theme;
  else root.dataset.theme = p.appearance;
  if (p.logDensity === "regular") delete root.dataset.logDensity;
  else root.dataset.logDensity = p.logDensity;
  try {
    localStorage.setItem("porthole.appearance", p.appearance);
  } catch {
    /* ignore */
  }
}

// ---------------------------------------------------------------- prototype flags
export type ProtoFlags = {
  /** Mark each screen "MVP" or "Later" with its architecture section. Review aid only. */
  showScope: boolean;
  panelOpen: boolean;
};

export const protoFlags = createStore<ProtoFlags>("porthole.proto", { showScope: false, panelOpen: false });

// ---------------------------------------------------------------- sidebar width (`L1-M5-W07`)
/** The raw stored preference; it is clamped at the point of use (`clampSidebarWidth`, spec §6.3). */
export type SidebarPrefs = { width: number };

/** The server and hydration snapshot (D11): one module constant, so its reference never changes. */
export const SIDEBAR_DEFAULTS: Readonly<SidebarPrefs> = { width: SIDEBAR_WIDTH.default };

export const sidebarPrefs = createStore<SidebarPrefs>(SIDEBAR_WIDTH_KEY, SIDEBAR_DEFAULTS);
