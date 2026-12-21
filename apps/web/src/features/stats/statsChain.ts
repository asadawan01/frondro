/**
 * The Stats history chain's marks (`L2-M4-W22` §6.2, 🔶18): which chain member owns each point, the
 * redeploy dividers, the tooltip's per-point names and the stop marker, derived from `L2-M4-B10`'s
 * `containers[]` / `startReason` as narrowed by `asStatsHistory` (D3). The chart draws them
 * (`ui/charts.tsx`, D10); `StatsHistory.tsx` wires them (D14).
 *
 * Pure — no React, no `"use client"` — the `statsRange.ts` precedent. It imports the log viewer's
 * stop-marker wording (`historyStartText`, a pure function) so the two surfaces say the same thing
 * (card "as the log viewer lists them"; R10) and nothing live (invariant 6).
 */

import type { StatsChainMember, StatsHistory } from "@/lib/api/types";
import type { HistoryBoundary, HistoryStop } from "@/ui/charts";

import { historyStartText } from "../logs/logStore";

/** D7: the cap is B10's `history.maxChainMembers` / `metricstore.MaxMembers` (32); change the words with it (R8). */
export const CHAIN_LIMIT_TEXT = "History stops here · this chart follows at most 32 containers of this service";

/** D5/D6: the card's divider label, "Earlier container {name} ({12 hex})"; an empty name drops it. */
export const earlierLabel = (m: StatsChainMember): string => {
  const short = m.containerId.slice(0, 12);
  return m.name === "" ? `Earlier container ${short}` : `Earlier container ${m.name} (${short})`;
};

/**
 * D4 / D-377: per point of `times`, the index of the member (newest first) that owns it — the newest
 * member started strictly before the point (a creation exactly on a grid instant is the older's,
 * B10 R8); a point no member takes is the oldest's.
 */
export function chainOwners(times: readonly number[], members: readonly StatsChainMember[]): number[] {
  const oldest = Math.max(0, members.length - 1);
  return times.map((t) => {
    const i = members.findIndex((m) => m.from === null || m.from < t);
    return i < 0 ? oldest : i;
  });
}

export type ChainView = {
  /** D5: one per redeploy whose earlier member owns a point; key = that member's id. */
  boundaries: HistoryBoundary[];
  /** D6: aligned with `times`; `undefined` when no point belongs to an earlier member. */
  pointLabels: (string | null)[] | undefined;
  /** D7: where the chain stops, when that is after the first point. */
  stop: HistoryStop | null;
};

/** `null` when the body has no chain, or a chain with nothing to draw — the chart draws as today. */
export function chainView(value: StatsHistory): ChainView | null {
  const chain = value.chain;
  if (chain === undefined || chain.members.length === 0) return null;
  const members = chain.members;
  const owners = chainOwners(value.times, members);

  const boundaries: HistoryBoundary[] = [];
  for (let i = 1; i < members.length; i++) {
    const newer = members[i - 1];
    const earlier = members[i];
    if (newer === undefined || earlier === undefined || newer.from === null || !owners.includes(i)) continue;
    boundaries.push({ key: earlier.containerId, at: newer.from, label: earlierLabel(earlier) });
  }

  const labels = owners.map((o) => {
    const member = o === 0 ? undefined : members[o];
    return member === undefined ? null : earlierLabel(member);
  });
  const pointLabels = labels.some((l) => l !== null) ? labels : undefined;

  const oldest = members[members.length - 1];
  const first = value.times[0];
  let stop: HistoryStop | null = null;
  if (chain.startReason !== null && oldest !== undefined && oldest.from !== null && first !== undefined && oldest.from > first) {
    const title = chain.startReason === "chain-limit" ? CHAIN_LIMIT_TEXT : historyStartText(chain.startReason, chain.candidates);
    stop = { at: oldest.from, label: title.split(" · ")[0] ?? title, title };
  }

  return boundaries.length === 0 && stop === null && pointLabels === undefined ? null : { boundaries, pointLabels, stop };
}
