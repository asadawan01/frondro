"use client";

/**
 * **Investigate** on a live container's Logs and Stats tabs (`L2-M3-W05` D35; 🔶10 choice 2), which
 * since `L2-M3-W14` (🔶13 rulings 1–4) opens the chat in a side panel over the container page instead
 * of navigating: the page stays mounted, dimmed and streaming behind it. The click resolves the page's
 * `?statsRange=` range to an absolute window (W05 D6) for the draft chip; nothing is created until the
 * first send (D5). It renders nothing while the SRE switch is off (D24, D-308).
 *
 * The panel's body (`SrePanel`) is this module's one dynamic import (W14 D14): it loads on the first
 * open, so while the switch is off no panel chunk ever loads. Statically this module imports neither
 * the browser client, the generated contract nor `sre.css` — not even a type (G1) — so the container
 * page stays free of all three (D26, R11; T24 on the static graph, W14 D15).
 *
 * The reopen memory (W14 D4; the issue's *Expected behaviour* 3) is held by the container page through
 * `useInvestigateMemory`: in a ref, keyed by host and container id and cleared when either changes or
 * the page unmounts; never persisted (ruling 4).
 */

import { Bot } from "lucide-react";
import dynamic from "next/dynamic";
import { useEffect, useMemo, useRef, useState } from "react";

import type { StatsRange } from "@/features/stats/statsRange";
import { SkeletonRows } from "@/ui/feedback";
import { SidePanel } from "@/ui/overlay";

import { resolveRange, type DraftContext, type PanelView } from "./context";
import { useSreEnabled } from "./switch";

/** D4: the panel's reopen memory, held by the container page; a ref, cleared when the ids change or on unmount. */
export type InvestigateMemory = { read: () => PanelView | null; write: (next: PanelView | null) => void };

export function useInvestigateMemory(hostId: string, containerId: string): InvestigateMemory {
  // A ref, not state: typing in the panel re-renders nothing behind it.
  const box = useRef<{ hostId: string; containerId: string; view: PanelView } | null>(null);
  // "Cleared whenever they change. It does not depend on the page remounting" (issue :74).
  useEffect(
    () => () => {
      box.current = null;
    },
    [hostId, containerId],
  );
  return useMemo(
    () => ({
      read: () => {
        const held = box.current;
        return held !== null && held.hostId === hostId && held.containerId === containerId ? held.view : null;
      },
      write: (next) => {
        box.current = next === null ? null : { hostId, containerId, view: next };
      },
    }),
    [hostId, containerId],
  );
}

/** D21, G5: shown while the panel's chunk loads; `next/dynamic` passes it no props. */
function PanelLoading(): React.JSX.Element {
  return (
    <div className="side-panel__loading">
      <SkeletonRows rows={4} />
    </div>
  );
}

const SrePanel = dynamic(() => import("./SrePanel").then((m) => m.SrePanel), { ssr: false, loading: PanelLoading });

export function InvestigateButton({
  hostId,
  containerId,
  containerName,
  range,
  memory,
}: {
  hostId: string;
  containerId: string;
  containerName: string;
  range: StatsRange;
  memory: InvestigateMemory;
}): React.JSX.Element | null {
  const enabled = useSreEnabled();
  const trigger = useRef<HTMLButtonElement>(null);
  const [open, setOpen] = useState(false);
  // R10: what this open shows, snapshotted at the click. Owner hotfix 2026-12-01: it outlives the
  // close, so the body slides out with the panel; `n` gives each open a fresh body, even one that
  // lands while the last is still sliding out.
  const [shown, setShown] = useState<{ draft: DraftContext; view: PanelView | null; n: number } | null>(null);
  if (!enabled) return null;
  const close = (): void => setOpen(false);
  const onOpen = (): void => {
    const draft: DraftContext = { hostId, containerId, ...resolveRange(range, Date.now()) };
    const view = memory.read();
    setShown((last) => ({ draft, view, n: (last?.n ?? 0) + 1 }));
    setOpen(true);
  };
  return (
    <>
      <button ref={trigger} type="button" className="btn" aria-haspopup="dialog" onClick={onOpen}>
        <Bot />
        Investigate
      </button>
      <SidePanel open={open} onClose={close} label={`Investigate ${containerName}`} returnFocusRef={trigger}>
        {shown !== null && <SrePanel key={shown.n} hostId={hostId} containerId={containerId} containerName={containerName} draft={shown.draft} memory={shown.view} remember={memory.write} onClose={close} />}
      </SidePanel>
    </>
  );
}
