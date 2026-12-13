import { notFound } from "next/navigation";
import { Suspense } from "react";

import { ArchivedContainerPage } from "@/features/containers/ArchivedContainerPage";
import { ContainerPage, ContainerUnavailable } from "@/features/containers/ContainerPage";
import { containerView, removedRecord } from "@/features/containers/view";
import { HISTORY_TIMEOUT_MS, backendFetch } from "@/lib/api/backend";
import { hostsFromBody } from "@/lib/api/hosts";
import { sessionCookieHeader } from "@/lib/api/session";
import { configuredBufferMax } from "@/lib/bufferMax";
import { centrifugoBrowserUrl } from "@/lib/centrifugoUrl";

/**
 * The container screen. Thin by construction (W01 D1, D5): `await params`, read the server-only
 * env keys, hand plain values to the Client Component. `CENTRIFUGO_BROWSER_URL` is read by
 * `src/lib/centrifugoUrl.ts`, which the host layout shares (`MVP-M4-W11` D17).
 *
 * `L1-M4-W05` D6: the container list decides. A `not_found` host is a 404. A live id opens the live
 * page, and nothing else is read, so the open path is untouched. An id absent from a known list
 * opens archive mode when the archive holds a removed record for it, else it is a 404
 * (`L1-M9-W20` D2). A host whose list is unavailable (`offline`, `degraded`, `error`) opens archive
 * mode for a removed record too (D3: history outlives agents) and otherwise renders
 * `ContainerUnavailable` — its state and "Try Again", never `ContainerPage`, so nothing subscribes
 * to `logs:` or `stats:` on a host that cannot answer (D7). This supersedes `L1-M2-B07` H1's
 * "container page unaffected".
 *
 * The archive read is awaited before any `notFound()` (§7 F14), bounded by `HISTORY_TIMEOUT_MS`,
 * and made only on the miss path; any failure of it means "as before 🔶22" (D8). Archive mode reads
 * no `CENTRIFUGO_BROWSER_URL` (D10). Both pages read `useSearchParams`, so both sit in `<Suspense>` (F15).
 */

export default async function ContainerLogsRoute({
  params,
}: {
  params: Promise<{ hostId: string; containerId: string }>;
}): Promise<React.JSX.Element> {
  const { hostId, containerId } = await params;
  const cookie = await sessionCookieHeader();

  const [hostsResponse, containersResponse] = await Promise.all([
    backendFetch("/api/v1/hosts", {}, cookie),
    backendFetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/containers`, {}, cookie),
  ]);

  const hosts = hostsResponse.status === 200 ? hostsFromBody(await jsonOrNull(hostsResponse)) : null;
  const host = hosts?.find((candidate) => candidate.hostId === hostId);
  const hostName = host?.name ?? hostId;
  const view = containerView(containersResponse.status, await jsonOrNull(containersResponse));

  if (view.kind === "not_found") {
    notFound();
  }
  const container = view.kind === "list" ? view.containers.find((c) => c.containerId === containerId) : undefined;
  if (container !== undefined) {
    return (
      <Suspense>
        <ContainerPage hostId={hostId} hostName={hostName} container={container} host={host} centrifugoUrl={centrifugoBrowserUrl()} bufferMax={configuredBufferMax()} />
      </Suspense>
    );
  }
  // `L1-M9-W20` D2, D3: not live, or the list is unavailable. Containers are identified by ID, so a
  // recreated one gets a new address; the old address now leads to its archive once it is removed.
  const archived = await backendFetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/archived-containers`, {}, cookie, HISTORY_TIMEOUT_MS);
  const record = removedRecord(archived.status, await jsonOrNull(archived), containerId);
  if (record !== null) {
    return (
      <Suspense>
        <ArchivedContainerPage hostId={hostId} hostName={hostName} record={record} host={host} bufferMax={configuredBufferMax()} />
      </Suspense>
    );
  }
  if (view.kind === "list" || view.kind === "empty") {
    notFound();
  }
  return <ContainerUnavailable hostId={hostId} hostName={hostName} containerId={containerId} view={view} host={host} />;
}

async function jsonOrNull(response: Response): Promise<unknown> {
  try {
    return (await response.json()) as unknown;
  } catch {
    return null;
  }
}
