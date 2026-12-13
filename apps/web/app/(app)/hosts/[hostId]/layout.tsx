import { notFound } from "next/navigation";
import { Suspense } from "react";

import { containerView } from "@/features/containers/view";
import { HostLayout, HostLayoutPending } from "@/features/hosts/HostLayout";
import { backendFetch } from "@/lib/api/backend";
import { hostsFromBody } from "@/lib/api/hosts";
import { sessionCookieHeader } from "@/lib/api/session";

/**
 * The host screen. Thin by construction (W01 D1, R5): fetch, map the upstream status and body
 * onto one terminal state with the **pure** `containerView`, hand plain props to a synchronous
 * Client Component. `containerView` is imported from `view.ts`, which carries no `"use client"`
 * directive precisely so a Server Component may call it — pulling it out of the markup module
 * instead makes React substitute a client reference and the call throws at request time
 * (`view.ts:8-19`). `params` is a Promise in Next.js 16.
 *
 * `L1-M4-W05` D1, D2: this layout awaits only the NATS-free `/api/v1/hosts` list, and 404s a host
 * that list does not carry **before** any boundary, so the status is still a real 404. The
 * `/containers` agent round trip starts at the same moment but is awaited inside `HostRouteBody`,
 * under a `<Suspense>` keyed on the host — `loading.tsx` never wraps its own segment's layout, so
 * without this boundary an `unknown` host would freeze navigation for the request timeout. A
 * failed list is not a 404: the `/containers` answer decides, and the detail renders it.
 *
 * `L1-M5-W07` D1, D3: the container column lives in the sidebar and reads the fleet provider, so
 * it never waits under this boundary. What waits here is the detail pane, and the server list it
 * receives seeds that provider and backs `LiveContainersContext`.
 *
 * The list follows `events:<hostId>` live through the fleet status provider the `(app)` layout
 * mounts (`L1-M4-W01` D13, D18), so this layout passes no Centrifugo URL and opens no client. It
 * keys `HostLayout` on the host so a host switch remounts it with the new server list — layouts
 * are otherwise reused across navigation (`MVP-M4-W11` spec §7 F6). The default export stays the
 * only export: Next rejects any other Layout export field.
 */
export default async function HostRouteLayout({
  params,
  children,
}: {
  params: Promise<{ hostId: string }>;
  children: React.ReactNode;
}): Promise<React.JSX.Element> {
  const { hostId } = await params;
  const cookie = await sessionCookieHeader();

  // Not awaited here: `backendFetch` never rejects, so a dropped promise on the 404 path is inert.
  const containers = backendFetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/containers`, {}, cookie);
  const hostsResponse = await backendFetch("/api/v1/hosts", {}, cookie);
  const hosts = hostsResponse.status === 200 ? hostsFromBody(await jsonOrNull(hostsResponse)) : null;
  const host = hosts?.find((candidate) => candidate.hostId === hostId);
  // A host the registry does not list is a 404, decided before the boundary streams a 200.
  if (hosts !== null && host === undefined) {
    notFound();
  }
  const hostName = host?.name ?? hostId;

  return (
    <Suspense key={hostId} fallback={<HostLayoutPending hostName={hostName} />}>
      <HostRouteBody hostId={hostId} hostName={hostName} containers={containers}>
        {children}
      </HostRouteBody>
    </Suspense>
  );
}

/** The agent round trip, under the layout's boundary. It never calls `notFound()` (D2). */
async function HostRouteBody({
  hostId,
  hostName,
  containers,
  children,
}: {
  hostId: string;
  hostName: string;
  containers: Promise<Response>;
  children: React.ReactNode;
}): Promise<React.JSX.Element> {
  const response = await containers;
  const view = containerView(response.status, await jsonOrNull(response));
  return (
    <HostLayout key={hostId} hostId={hostId} hostName={hostName} view={view}>
      {children}
    </HostLayout>
  );
}

async function jsonOrNull(response: Response): Promise<unknown> {
  try {
    return (await response.json()) as unknown;
  } catch {
    return null;
  }
}
