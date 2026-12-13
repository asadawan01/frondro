"use client";

/**
 * Citation chips and the container context chip (`L2-M3-W05` §6.6, D13, D29).
 *
 * A citation is the evidence id with an icon and a kind word — Logs, Metrics, Host or Record — that
 * opens the evidence inside the dashboard. Its `href` is the agent's `Evidence.link` only after
 * `safeAppPath` (D13); a refused link, or an id this conversation's ledger does not hold, renders
 * as an unlinked chip. `?logsAt=` landing is `L2-M3-W06`'s (D7): until then a logs chip opens the
 * Logs tab. Every link sets `prefetch={false}` (§7 G11): a case file with twenty chips would
 * otherwise prefetch the host segment twenty times. The context chip's remove button exists only
 * before the conversation is created (D5).
 */

import { Box, CircleSlash, X } from "lucide-react";
import Link from "next/link";

import type { Evidence } from "@/gen/observability/sre/v1/investigator_pb";
import { containerQuery } from "@/features/stats/statsRange";
import { useFleet } from "@/lib/fleet/FleetProvider";
import { formatDateTime, shortId } from "@/lib/format";

import { evidenceKind, excerptTitle, safeAppPath } from "./present";

const NOT_AVAILABLE = "Not available in this conversation";

function Citation({ id, evidence }: { id: string; evidence: Evidence | undefined }): React.JSX.Element {
  const href = evidence === undefined ? null : safeAppPath(evidence.link);
  if (evidence === undefined || href === null) {
    return (
      <span className="sre-cite sre-cite--dead" data-evidence-id={id} title={NOT_AVAILABLE}>
        <CircleSlash />
        {id}
        <span className="sre-cite__kind">Unavailable</span>
      </span>
    );
  }
  const kind = evidenceKind(href);
  return (
    <Link prefetch={false} href={href} className="sre-cite" data-evidence-id={id} title={excerptTitle(evidence.excerpt)}>
      <kind.icon />
      {id}
      <span className="sre-cite__kind">{kind.word}</span>
    </Link>
  );
}

export function Citations({ ids, ledger }: { ids: readonly string[]; ledger: ReadonlyMap<string, Evidence> }): React.JSX.Element | null {
  if (ids.length === 0) return null;
  return (
    <span className="sre-cites">
      {ids.map((id, i) => (
        <Citation key={`${id}:${String(i)}`} id={id} evidence={ledger.get(id)} />
      ))}
    </span>
  );
}

/** The host's name from the fleet, else its id. */
export function useHostName(hostId: string): string {
  const { hosts } = useFleet();
  return hosts.find((entry) => entry.host.hostId === hostId)?.host.name ?? hostId;
}

/**
 * The container's name from its host's live inventory, else its short id: a removed container, one the fleet has not
 * listed yet, or no fleet at all (owner change 2026-11-29, `HOTFIX: sre-container-names`).
 */
export function useContainerName(hostId: string, containerId: string): string {
  const { hosts } = useFleet();
  const view = hosts.find((entry) => entry.host.hostId === hostId)?.inventory?.view;
  const name = view?.kind === "list" ? view.containers.find((c) => c.containerId === containerId)?.name : undefined;
  return name !== undefined && name !== "" ? name : shortId(containerId);
}

/** The container and range a conversation is about; `onRemove` only on an uncreated draft (D5). */
export function ContextChip({ hostId, containerId, fromMs, toMs, onRemove }: { hostId: string; containerId: string; fromMs: number; toMs: number; onRemove?: () => void }): React.JSX.Element {
  const hostName = useHostName(hostId);
  const containerName = useContainerName(hostId, containerId);
  const target = `/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}${containerQuery("stats", `${String(fromMs)}_${String(toMs)}`)}`;
  const href = safeAppPath(target);
  const label = `${hostName} · ${containerName} · ${formatDateTime(new Date(fromMs).toISOString())} – ${formatDateTime(new Date(toMs).toISOString())}`;
  return (
    <span className="chip sre-context" data-testid="sre-context">
      <Box />
      {href === null ? (
        <span>{label}</span>
      ) : (
        <Link prefetch={false} href={href} className="sre-context__link">
          {label}
        </Link>
      )}
      {onRemove !== undefined && (
        <button type="button" aria-label="Remove the container context" title="Remove the container context" onClick={onRemove}>
          <X />
        </button>
      )}
    </span>
  );
}
