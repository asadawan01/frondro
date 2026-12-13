/**
 * The SRE switch on the client (`L2-M3-W05` D24; D-308). `app/(app)/layout.tsx` reads
 * `sreEnabled()` on the server — a blank `SRE_AGENT_ADDR` is off — and `AppShell` provides it here,
 * so the sidebar link, the Quick Open item and **Investigate** read one bit. It defaults to `false`:
 * a tree rendered without the provider is exactly the dashboard without the agent (D19). Hiding an
 * entry point is not access control; W04's routes check the session on every call (invariant 11).
 */

import { createContext, useContext } from "react";

export const SreSwitch = createContext(false);

export function useSreEnabled(): boolean {
  return useContext(SreSwitch);
}
