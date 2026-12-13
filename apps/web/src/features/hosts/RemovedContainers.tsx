"use client";

/**
 * The host page's "Removed — history kept" section (`L1-M9-W20`, 🔶22 choice 5a; scope §3.5.11):
 * the containers Docker no longer has whose record the archive still keeps, each linking to its
 * container URL, which the route opens in archive mode (D2).
 *
 * It reads W17's `fetchArchivedContainers` once per mount and per Try Again, and keeps the records
 * with `removedAt != null` in the server's order (B26 H4, D19; D4). The archived list is read from
 * the archive's state alone, so it never waits on an agent: an offline host's page lists them too
 * (B26 D10; D3). Each outcome is worded (D8), `aborted` is silent, and nothing polls, follows
 * events or filters by name (D15, R7, R8). Invariant 5: the request is bounded by W17's deadline and
 * aborted on unmount, and the DOM holds at most `shown` rows, raised by `REMOVED_ROWS_STEP` per
 * Show More (D15).
 */

import { Archive } from "lucide-react";
import Link from "next/link";
import { useEffect, useMemo, useState } from "react";

import { fetchArchivedContainers, type HistoryOutcome } from "@/lib/api/logHistory";
import type { ArchivedContainer } from "@/lib/api/types";
import { formatDateTime, shortId } from "@/lib/format";
import { Banner, SkeletonRows } from "@/ui/feedback";

/** The archived-list seam (D17): `fetchArchivedContainers`, or a test's fake; referentially stable. */
export type FetchArchived = (hostId: string, signal: AbortSignal) => Promise<HistoryOutcome<ArchivedContainer[]>>;

/** Invariant 5 (D15). Rows shown per step; compile-time, never an env key. */
export const REMOVED_ROWS_STEP = 50;

type Loaded = { hostId: string; attempt: number; outcome: HistoryOutcome<ArchivedContainer[]> };

export function RemovedContainers({ hostId, fetchArchived = fetchArchivedContainers }: { hostId: string; fetchArchived?: FetchArchived }): React.JSX.Element {
  const [attempt, setAttempt] = useState(0);
  const [loaded, setLoaded] = useState<Loaded | null>(null);
  const [shown, setShown] = useState(REMOVED_ROWS_STEP);

  useEffect(() => {
    const controller = new AbortController();
    void fetchArchived(hostId, controller.signal).then((outcome) => {
      if (controller.signal.aborted || (!outcome.ok && outcome.reason === "aborted")) return;
      setLoaded({ hostId, attempt, outcome });
    });
    return () => controller.abort();
  }, [hostId, fetchArchived, attempt]);

  // An answer for another host or an earlier attempt is not this one's: it reads as loading.
  const outcome = loaded !== null && loaded.hostId === hostId && loaded.attempt === attempt ? loaded.outcome : null;
  const removed = useMemo(() => (outcome?.ok === true ? outcome.value.filter((record) => record.removedAt !== null) : []), [outcome]);
  const state = outcome === null ? "loading" : outcome.ok ? (removed.length > 0 ? "list" : "empty") : outcome.reason === "archive_disabled" ? "off" : "failed";

  return (
    <div className="section" data-testid="removed-containers" data-state={state}>
      <div className="group-title t-section">Removed — history kept</div>
      {state === "loading" && (
        <div className="card">
          <SkeletonRows rows={2} />
        </div>
      )}
      {state === "list" && (
        <>
          <div className="card">
            {removed.slice(0, shown).map((record) => (
              <Link key={record.id} className="crow" data-testid="removed-row" href={`/hosts/${hostId}/containers/${record.id}`}>
                <Archive size={10} aria-hidden="true" />
                <span className="col">
                  <span className="crow__name t-truncate">{record.name}</span>
                  <span className="crow__image t-truncate">{`${record.image} · ${shortId(record.id)}`}</span>
                </span>
                <span className="crow__meta">{`removed ${formatDateTime(record.removedAt)}`}</span>
              </Link>
            ))}
          </div>
          {shown < removed.length && (
            <div className="row" style={{ marginTop: "var(--s-2)" }}>
              <span className="t-secondary t-footnote">{`${String(shown)} of ${String(removed.length)}`}</span>
              <button type="button" className="btn btn--link" onClick={() => setShown((n) => n + REMOVED_ROWS_STEP)}>
                Show More
              </button>
            </div>
          )}
        </>
      )}
      {state === "empty" && <p className="t-secondary t-footnote">Containers removed from this host appear here while their history is kept.</p>}
      {state === "off" && <p className="t-secondary t-footnote">This host has no archived log history, so removed containers aren’t kept.</p>}
      {state === "failed" && (
        <Banner tone="warn" action={{ label: "Try Again", onClick: () => setAttempt((n) => n + 1) }}>
          Removed containers can’t be listed right now.
        </Banner>
      )}
    </div>
  );
}
