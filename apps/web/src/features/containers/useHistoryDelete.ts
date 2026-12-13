"use client";

/**
 * The admin history delete's lifecycle on the archive-mode page (`L1-M9-B28` §6.7, D2, D14): ask →
 * confirm → one `DELETE`, then a bounded poll of the status read until the store stops listing the
 * task. The backend keeps no state, so neither does this hook beyond the page's own life: a reload
 * mid-delete shows no progress (R8). Every wait and call stops on unmount, on `none` and on any
 * failure, and the poll on its cap (invariant 5). `generation` counts completed deletes, so the page
 * can remount its viewer to re-read.
 */

import { useCallback, useEffect, useRef, useState } from "react";

import { deleteContainerHistory, readHistoryDeletion, type HistoryDeleteFailure } from "@/lib/api/historyDelete";

/** D14: one status read every 2 s, at most 300 of them (10 min). Not env keys. */
export const HISTORY_DELETE_POLL_MS = 2_000;
export const HISTORY_DELETE_MAX_POLLS = 300;

export type HistoryDeletePhase = "idle" | "confirming" | "deleting" | "done" | "stalled";

export type HistoryDelete = {
  phase: HistoryDeletePhase;
  /** The failed call: the `DELETE` (phase back to `idle`) or a status read (phase `stalled`). */
  failure: HistoryDeleteFailure | null;
  generation: number;
  ask: () => void;
  cancel: () => void;
  confirm: () => void;
};

/** Resolves after `ms`, or at once when `signal` aborts. */
function pause(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener(
      "abort",
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}

export function useHistoryDelete(hostId: string, containerId: string): HistoryDelete {
  const [phase, setPhase] = useState<HistoryDeletePhase>("idle");
  const [failure, setFailure] = useState<HistoryDeleteFailure | null>(null);
  const [generation, setGeneration] = useState(0);
  const run = useRef<AbortController | null>(null);

  useEffect(() => () => run.current?.abort(), []);

  const ask = useCallback(() => {
    setFailure(null);
    setPhase("confirming");
  }, []);
  // `Confirm` calls onConfirm then onClose: a confirmed delete has already left `confirming`.
  const cancel = useCallback(() => setPhase((p) => (p === "confirming" ? "idle" : p)), []);

  const confirm = useCallback(() => {
    run.current?.abort();
    const controller = new AbortController();
    run.current = controller;
    const { signal } = controller;
    setFailure(null);
    setPhase("deleting");
    void (async () => {
      const started = await deleteContainerHistory(hostId, containerId, signal);
      if (signal.aborted) return;
      if (!started.ok) {
        setFailure(started);
        setPhase("idle");
        return;
      }
      for (let polls = 0; polls < HISTORY_DELETE_MAX_POLLS; polls++) {
        await pause(HISTORY_DELETE_POLL_MS, signal);
        if (signal.aborted) return;
        const read = await readHistoryDeletion(hostId, containerId, signal);
        if (signal.aborted) return;
        if (!read.ok) {
          setFailure(read);
          setPhase("stalled");
          return;
        }
        if (read.value === "none") {
          setGeneration((g) => g + 1);
          setPhase("done");
          return;
        }
      }
      setPhase("stalled");
    })();
  }, [hostId, containerId]);

  return { phase, failure, generation, ask, cancel, confirm };
}
