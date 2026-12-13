/**
 * The container context a chat starts from (`L2-M3-W05` §6.7; 🔶10 choice 2). **Investigate**
 * resolves the page's `?statsRange=` to an absolute window at the click (D6; proto :138, "the web
 * resolves a relative range before it sends one") and, since `L2-M3-W14` (🔶13), opens the chat in a
 * side panel over the container page with the context as a removable draft chip; the conversation
 * is created only at the first send (D5). `/sre?hostId&containerId&range` stays a valid page URL.
 *
 * Pure, no directive, and it imports only the stats range grammar: `InvestigateButton` imports it,
 * so the container page never pulls in the generated contract (D26, R11; `L2-M3-W14` D15). The create
 * body that carries this context is `contextRequestJson` in `src/lib/api/sre.ts`, its only caller's
 * module. The panel's memory types live here for the same reason (W14 G1).
 */

import { DEFAULT_LIVE_RANGE, parseStatsRange, type StatsRange } from "@/features/stats/statsRange";

export type DraftContext = { hostId: string; containerId: string; fromMs: number; toMs: number };

/** W05 D5: the conversation a failed send left behind, and the context it was created with (fixed). */
export type CreatedDraft = { conversationId: string; context: DraftContext | null };

/** 🔶13 ruling 3 (`L2-M3-W14` D4, D5): what the next Investigate on this container opens. In memory only. */
export type PanelView = { kind: "draft"; text: string; created: CreatedDraft | null } | { kind: "chat"; conversationId: string };

/** D6: live and preset against `now`; Custom (and Lifetime) as they are. */
export function resolveRange(range: StatsRange, now: number): { fromMs: number; toMs: number } {
  switch (range.kind) {
    case "live":
      return { fromMs: now - range.windowMs, toMs: now };
    case "preset":
      return { fromMs: now - range.ms, toMs: now };
    case "custom":
    case "lifetime":
      return { fromMs: range.from, toMs: range.to };
  }
}

/**
 * D5, §6.1: `/sre?hostId=…&containerId=…&range=<fromMs>_<toMs>`, encoded, keys in that order. Since
 * `L2-M3-W14` (D17) no product control links here — Investigate opens the side panel — but the URL is
 * still a supported `/sre` entry that `draftContext` reads, so it stays.
 */
export function investigateHref(a: { hostId: string; containerId: string; range: StatsRange; now: number }): string {
  const { fromMs, toMs } = resolveRange(a.range, a.now);
  return `/sre?${new URLSearchParams({ hostId: a.hostId, containerId: a.containerId, range: `${String(fromMs)}_${String(toMs)}` }).toString()}`;
}

/** The draft chip's context, or `null`: both ids non-empty and `range` a valid Custom pair. */
export function draftContext(params: { get(name: string): string | null }): DraftContext | null {
  const hostId = params.get("hostId") ?? "";
  const containerId = params.get("containerId") ?? "";
  if (hostId === "" || containerId === "") return null;
  const range = parseStatsRange(params.get("range"), { live: false, fallback: DEFAULT_LIVE_RANGE });
  if (range.kind !== "custom") return null;
  return { hostId, containerId, fromMs: range.from, toMs: range.to };
}
