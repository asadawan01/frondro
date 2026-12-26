"use client";

/**
 * Data hooks. Each one maps to a real data source: REST, a Centrifugo channel, or host state.
 *
 * `MVP-M4-W03` D3 split the prototype's single `hooks.ts` three ways, by moving declarations
 * rather than rewriting them, so that no wired surface names `@/mock` in any import position
 * (`MVP_SCOPE.md:383`):
 *  - what is left here is mock-free and may be imported from anywhere;
 *  - `useConnectionState` moved to `@/lib/connection`, with a real implementation (D6);
 *  - `useWorldVersion` and `useChannel` moved verbatim to `@/mock/hooks`, and only roadmap
 *    modules import them.
 */

import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react";

import { isInsecureOrigin } from "@/lib/insecureOrigin";
import { ApiError } from "@/types/api";

export type Async<T> =
  | { status: "loading"; data?: undefined; error?: undefined }
  | { status: "ready"; data: T; error?: undefined }
  | { status: "error"; data?: undefined; error: ApiError };

/** Fetch on mount and whenever `deps` change. `reload` refetches without dropping to a skeleton. */
export function useAsync<T>(load: () => Promise<T>, deps: unknown[]): Async<T> & { reload: () => void } {
  const [state, setState] = useState<Async<T>>({ status: "loading" });
  const [nonce, setNonce] = useState(0);
  const loadRef = useRef(load);
  // Declared before the fetch effect, so the ref is current by the time that one reads it.
  useEffect(() => {
    loadRef.current = load;
  });

  // A data fetch is precisely the "subscribe to an external system" case the rule cannot see:
  // the state this effect writes is the result of the request it owns.
  useEffect(() => {
    let alive = true;
    // eslint-disable-next-line react-hooks/set-state-in-effect
    if (nonce === 0) setState({ status: "loading" });
    void loadRef.current().then(
      (data) => alive && setState({ status: "ready", data }),
      (error: unknown) => alive && setState({ status: "error", error: error instanceof ApiError ? error : new ApiError(500, "not_found") }),
    );
    return () => {
      alive = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, nonce]);

  const reload = useCallback(() => setNonce((n) => n + 1), []);
  return { ...state, reload };
}

/** A value that re-renders on an interval: relative times, "last seen". */
export function useNow(intervalMs = 5000): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), intervalMs);
    return () => window.clearInterval(id);
  }, [intervalMs]);
  return now;
}

const subscribeNothing = (): (() => void) => () => {};
const browserOrigin = (): string => window.location.origin;
const prerenderOrigin = (): string => "";

/** `L2-M5-W23` D27, read so that the prerender and the first client render agree. */
export function useInsecureOrigin(): boolean {
  return isInsecureOrigin(useSyncExternalStore(subscribeNothing, browserOrigin, prerenderOrigin));
}

/** How many modal side panels hold the page's shortcuts (`L2-M3-W14` D10). */
let suspended = 0;

/**
 * `L2-M3-W14` D10: while a modal side panel is open the page behind it takes no shortcut, so the
 * log viewer's End and Space cannot eat the panel composer's caret and space bar, and ⌘K / ⌘\ / ⌘F
 * act on nothing hidden. Returns the release, which is idempotent.
 */
export function suspendHotkeys(): () => void {
  suspended += 1;
  let released = false;
  return () => {
    if (released) return;
    released = true;
    suspended -= 1;
  };
}

export function useHotkey(test: (e: KeyboardEvent) => boolean, run: (e: KeyboardEvent) => void): void {
  const testRef = useRef(test);
  const runRef = useRef(run);
  useEffect(() => {
    testRef.current = test;
    runRef.current = run;
  });
  useEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (suspended > 0) return;
      if (testRef.current(e)) {
        e.preventDefault();
        runRef.current(e);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);
}

export const isMac = typeof navigator !== "undefined" && /Mac|iPhone|iPad/.test(navigator.platform);
export const modKey = isMac ? "⌘" : "Ctrl";
