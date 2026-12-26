"use client";

/**
 * The host page's `UpgradePanel` (`L2-M5-W24` D11, D12): the one command needs the central server's
 * enrollment address and pin, which only the admin host list has (D-407). This reads that list **once**
 * per mount and host, and only for an admin whose version badge shows. A version change or a rerender
 * never reads again. Mount it with the host id as its `key`.
 */

import { useEffect, useState } from "react";

import { compareAgentVersion } from "@/lib/agentVersion";
import { listAdminHosts } from "@/lib/api/adminHosts";
import { useSession } from "@/lib/session";

import { failureText, isManagedByCentral } from "../admin/hostRows";
import { UpgradePanel, type UpgradeCommandSource } from "./UpgradePanel";

export function HostUpgrade({ hostId, agentVersion }: { hostId: string; agentVersion: string | null }): React.JSX.Element | null {
  const { me, can } = useSession();
  const shown = can("admin") && compareAgentVersion(agentVersion, me?.centralVersion).kind !== "none";
  // Stays true: a badge that clears and comes back asks nothing new.
  const [wanted, setWanted] = useState(shown);
  if (shown && !wanted) setWanted(true);
  const [source, setSource] = useState<UpgradeCommandSource | "managed">({ kind: "loading" });

  useEffect(() => {
    if (!wanted) return;
    const controller = new AbortController();
    void listAdminHosts(controller.signal).then((outcome) => {
      if (controller.signal.aborted) return;
      if (!outcome.ok) {
        setSource({ kind: "failed", reason: failureText(outcome) });
        return;
      }
      const host = outcome.value.hosts.find((each) => each.hostId === hostId);
      if (host === undefined) setSource({ kind: "failed", reason: "This host is not in the list." });
      // `make up` upgrades these two; the command is refused on their machine.
      else setSource(isManagedByCentral(host) ? "managed" : { kind: "ready", enrollment: outcome.value.enrollment });
    });
    return () => controller.abort();
  }, [wanted, hostId]);

  if (!shown || source === "managed") return null;
  return <UpgradePanel hostId={hostId} agentVersion={agentVersion} command={source} />;
}
