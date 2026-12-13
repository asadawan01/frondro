/**
 * Connection state for the shell, in one module-level external store.
 *
 * **This module deliberately carries no `"use client"` directive** — the `state.ts` rule: the
 * decision itself is pure and lives in `@/lib/centrifuge/state`, and this is the smallest store
 * that lets a wired surface read it without importing the mock realtime layer.
 *
 * It stores a label and derives nothing (`MVP-M4-W10` D1): each log stream derives its own label
 * from its client and subscription events and the log viewer publishes it here. With no log view
 * mounted the store is `idle` — nothing is wrong and nothing is connecting, so the shell's pill
 * shows nothing (D7). The stats strip publishes nothing here (D-66, W10 D8).
 */

import { useSyncExternalStore } from "react";

import type { ConnectionLabel } from "@/lib/centrifuge/state";

export type { ConnectionLabel };

let label: ConnectionLabel = "idle";
const listeners = new Set<() => void>();

export const connection = {
  get(): ConnectionLabel {
    return label;
  },

  /** Publishes only on change. */
  set(next: ConnectionLabel): void {
    if (next === label) {
      return;
    }
    label = next;
    listeners.forEach((listener) => {
      listener();
    });
  },

  /** No stream is mounted any more. */
  reset(): void {
    connection.set("idle");
  },

  subscribe(listener: () => void): () => void {
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
    };
  },
};

/** The third argument is the server snapshot: the store is module state, `idle` on the server. */
export function useConnectionState(): ConnectionLabel {
  return useSyncExternalStore(connection.subscribe, connection.get, connection.get);
}
