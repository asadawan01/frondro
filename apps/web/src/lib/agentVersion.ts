/**
 * An agent's version against the central stack's (`L2-M4-W20` D1–D5; 🔶17 R7): exact strings, no
 * ordering, no outbound call. Pure and total, so the Overview, the host page and the upgrade panel
 * share one rule.
 */

/** The string an unstamped build reports (D-371): the absence of a version, never a version. */
export const UNSTAMPED_VERSION = "dev";
export const VERSION_UNKNOWN_TEXT = "Version unknown";

export type AgentVersionState =
  | { kind: "none" } // equal, or no central reference to compare with
  | { kind: "differs"; central: string } // exact strings differ, either direction
  | { kind: "unknown" }; // the agent reports dev, "" or nothing

const absent = (v: string | null | undefined): v is null | undefined | "" | typeof UNSTAMPED_VERSION => v === undefined || v === null || v === "" || v === UNSTAMPED_VERSION;

/** `L2-M4-W20` D2: unknown agent → unknown; no central reference → none; equal → none; else differs. Exact strings (D4). */
export function compareAgentVersion(agent: string | null | undefined, central: string | null | undefined): AgentVersionState {
  if (absent(agent)) return { kind: "unknown" };
  if (absent(central)) return { kind: "none" };
  return agent === central ? { kind: "none" } : { kind: "differs", central };
}

/** The badge's words (D5); null when no badge shows. */
export function agentVersionBadgeText(state: AgentVersionState): string | null {
  switch (state.kind) {
    case "none":
      return null;
    case "differs":
      return `Differs from central (${state.central})`;
    case "unknown":
      return VERSION_UNKNOWN_TEXT;
  }
}
