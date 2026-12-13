import { notFound } from "next/navigation";

import { HostSummary } from "@/features/hosts/HostSummary";
import { backendFetch } from "@/lib/api/backend";
import { sessionCookieHeader } from "@/lib/api/session";
import type { HostsResponse } from "@/lib/api/types";

/** The detail pane before a container is chosen: the host registry record, and nothing else (D8). */
export default async function HostSummaryRoute({
  params,
}: {
  params: Promise<{ hostId: string }>;
}): Promise<React.JSX.Element> {
  const { hostId } = await params;
  const cookie = await sessionCookieHeader();
  const response = await backendFetch("/api/v1/hosts", {}, cookie);
  let hosts: HostsResponse["hosts"] = [];
  if (response.status === 200) {
    try {
      hosts = ((await response.json()) as HostsResponse).hosts ?? [];
    } catch {
      hosts = [];
    }
  }
  const host = hosts.find((candidate) => candidate.hostId === hostId);
  if (host === undefined) {
    notFound();
  }
  return <HostSummary host={host} />;
}
