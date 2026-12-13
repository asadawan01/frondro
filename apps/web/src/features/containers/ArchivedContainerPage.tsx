"use client";

/**
 * A removed container in archive mode (`L1-M9-W20`, 🔶22 choice 5a; scope §3.5.11): its history
 * only, with its metadata, and no live feed, tail or live stats.
 *
 * The container route opens this page for an id Docker no longer lists when `archived-containers`
 * holds a record for it with `removedAt` set (D2, D3), and hands that record down as a plain prop:
 * it is the only metadata there is (D7). The protos carry no exit code and no finish time, so
 * neither is shown (B26 D2). The absence of anything live is structural (D10): this module imports
 * nothing from `stats.tsx`, `series.ts`, `statsRegistry.ts` or `StatsProvider.tsx`, nor
 * `useLiveContainer`, never receives `centrifugoUrl`, and its `LogViewer` runs in `archiveMode`,
 * which opens no stream or tail anyway. `ContainerPage` is not used.
 *
 * `L2-M2-W02` (🔶8 choice 9a; scope §3.5.8 `:230`, reversing D-164's "no stats"): a **history-only**
 * Stats tab. It mounts `StatsHistoryPanel` alone, so it opens no `stats:` subscription and no
 * window fetch; its default range is the container's Lifetime, and its menu offers no live range
 * (D5). `?statsRange=` is kept across tabs (D19), a chart click opens Logs at that time (D2), and a
 * completed delete remounts the panel as it does the viewer (D14).
 *
 * The host's state is shown as on every host and container page (`L1-M4-W05` D4; scope §3.5.5):
 * the provider's live `Host` first, the route's server `Host` as fallback. History outlives agents
 * (B26 D10), so an offline host still opens here. `L1-M9-B28`'s admin delete sits beside the view
 * switch (D15): shown only to an admin (hidden, not disabled; the backend refuses everyone else), it
 * confirms, shows progress until the store's task is gone, then remounts the viewer so it re-reads.
 * `L2-M2-W03` (🔶8 choice 5a): the delete covers logs and metrics (B05 D4–D6), and its words say so.
 *
 * `L2-M3-W06` D5: `?logsAt=` lands here exactly as on `ContainerPage` — the same reader, the same
 * precedence over `?tab=`, the same `jumpTo` — since a removed container's evidence link reaches
 * this page when the archive holds its record. The archive viewer's jump supersedes its first page.
 */

import { Archive, ChartLine, Info, RefreshCw, ScrollText, Trash2 } from "lucide-react";
import { useRouter, useSearchParams } from "next/navigation";
import { useMemo, useState } from "react";

import type { ArchivedContainer, Host } from "@/lib/api/types";
import { useFleetHost } from "@/lib/fleet/FleetProvider";
import type { HistoryDeleteFailure } from "@/lib/api/historyDelete";
import { formatDateTime, shortId } from "@/lib/format";
import { useSession } from "@/lib/session";
import { logsAtInstant } from "@/lib/timestamp";
import { Toolbar } from "@/shell/AppShell";
import { Segmented } from "@/ui/controls";
import { Badge, Banner, HostStatusNotice, copyText } from "@/ui/feedback";
import { Confirm } from "@/ui/overlay";

import { LogViewer } from "../logs/LogViewer";
import type { FetchHistogram } from "../logs/useHistoryView";
import type { FetchPage } from "../logs/useScrollBack";
import { StatsHistoryPanel, type FetchStatsHistory } from "../stats/StatsHistory";
import { containerQuery, isHistoryRange, lifetimeRange, parseStatsRange, statsRangeParam, type HistoryRange, type StatsRange } from "../stats/statsRange";
import { useHistoryDelete, type HistoryDelete } from "./useHistoryDelete";

type Tab = "logs" | "stats" | "details";

type Props = {
  hostId: string;
  hostName: string;
  /** The route's removed record (D2, D7): `removedAt !== null`. Plain and serialisable. */
  record: ArchivedContainer;
  /** The route's server `Host`: the status notice's fallback (W05 D4). */
  host?: Host;
  bufferMax: number;
  /** Test-only history page seam (`L1-M9-W18` D26), forwarded to the log viewer; must be referentially stable. */
  fetchPage?: FetchPage;
  /** Test-only histogram seam (`L1-M9-W19` D19), forwarded to the log viewer; must be referentially stable. */
  fetchHistogram?: FetchHistogram;
  /** Test-only stats-history seam (`L2-M2-W02` D16), forwarded to the Stats tab; must be referentially stable. */
  fetchStatsHistory?: FetchStatsHistory;
};

export function ArchivedContainerPage({ hostId, hostName, record, host, bufferMax, fetchPage, fetchHistogram, fetchStatsHistory }: Props): React.JSX.Element {
  const params = useSearchParams();
  const router = useRouter();
  const hostState = useFleetHost(hostId)?.host ?? host;
  // Stable identity, as `ContainerPage`'s: the viewer rebuilds its window when its sources change.
  const sources = useMemo(() => [{ hostId, containerId: record.id, name: record.name, hostName }], [hostId, record.id, record.name, hostName]);

  // Logs, Stats (`L2-M2-W02`) and Details: any other value is Logs. A valid `?logsAt=` opens Logs (`L2-M3-W06` D3, D5).
  const linkedAt = logsAtInstant(params.get("logsAt"));
  const tab: Tab = linkedAt !== null ? "logs" : params.get("tab") === "details" ? "details" : params.get("tab") === "stats" ? "stats" : "logs";
  // D5: Lifetime is the default and never in the URL; `live: false` never yields a live range.
  const lifetime = useMemo(() => lifetimeRange(record), [record]);
  const parsed: StatsRange = parseStatsRange(params.get("statsRange"), { live: false, fallback: lifetime });
  const range: HistoryRange = isHistoryRange(parsed) ? parsed : lifetime;
  // D2: the instant a chart click hands the Logs tab; leaving Logs forgets it.
  const [logsAt, setLogsAt] = useState<string | null>(null);
  // D19: every URL keeps the range; with none it is byte-identical to the pre-W02 `?` / `?tab=x`.
  const setTab = (next: Tab): void => {
    if (next !== "logs") setLogsAt(null);
    router.replace(containerQuery(next, statsRangeParam(range)), { scroll: false });
  };
  const setRange = (next: StatsRange): void => router.replace(containerQuery("stats", statsRangeParam(next)), { scroll: false });
  const pick = (at: string): void => {
    setLogsAt(at);
    setTab("logs");
  };
  const { can } = useSession();
  const deletion = useHistoryDelete(hostId, record.id);

  return (
    <>
      <Toolbar crumbs={[{ label: hostName, to: `/hosts/${hostId}` }, { label: record.name }]}>
        <Segmented<Tab>
          label="View"
          value={tab}
          onChange={setTab}
          options={[
            { value: "logs", label: "Logs", icon: <ScrollText /> },
            { value: "stats", label: "Stats", icon: <ChartLine /> },
            { value: "details", label: "Details", icon: <Info /> },
          ]}
        />
        {can("admin") && (deletion.phase === "idle" || deletion.phase === "confirming") && (
          <button type="button" className="btn" onClick={deletion.ask}>
            <Trash2 /> Delete history
          </button>
        )}
      </Toolbar>
      <Confirm
        open={deletion.phase === "confirming"}
        onClose={deletion.cancel}
        onConfirm={deletion.confirm}
        icon={
          <span className="tile tile--lg tile--red">
            <Trash2 />
          </span>
        }
        title={`Delete the history of “${record.name}”?`}
        body="Its archived lines and its recorded metrics are deleted from both stores for everyone: the viewer, the Stats tab, MCP and search. Earlier containers in its chain keep theirs. This cannot be undone."
        confirmLabel="Delete"
        destructive
      />
      {hostState !== undefined && <HostStatusNotice status={hostState.status} reasons={hostState.reasons} />}

      <div className="chead">
        <span className="tile">
          <Archive />
        </span>
        <div className="col grow">
          <div className="row">
            <h1 className="t-headline t-truncate">{record.name}</h1>
            <Badge tone="gray" icon={Archive}>
              Removed
            </Badge>
          </div>
          <div className="chead__meta">
            <span className="t-truncate">{record.image}</span>
            <span className="sep">·</span>
            <button type="button" className="chead__id" title="Copy the full container ID" onClick={() => void copyText(record.id, "Container ID copied")}>
              {shortId(record.id)}
            </button>
            <span className="sep">·</span>
            <span style={{ whiteSpace: "nowrap" }}>{`Removed ${formatDateTime(record.removedAt)}`}</span>
          </div>
        </div>
      </div>

      <DeletionNotice deletion={deletion} />

      {tab === "logs" && <LogViewer key={deletion.generation} sources={sources} archiveMode bufferMax={bufferMax} fetchPage={fetchPage} fetchHistogram={fetchHistogram} jumpTo={logsAt ?? linkedAt ?? undefined} />}
      {tab === "stats" && <StatsHistoryPanel key={deletion.generation} hostId={hostId} containerId={record.id} range={range} menu="archive" onRange={setRange} onPick={pick} fetchHistory={fetchStatsHistory} lifetime={lifetime} />}
      {tab === "details" && <ArchivedDetails record={record} />}
    </>
  );
}

/**
 * §6.7, `L2-M2-W03` D9: a refused or failed `DELETE`, worded by its code. The delete spans both
 * stores and is all-or-503, so a failure may leave it incomplete, and a repeat is safe (B05 D6).
 */
function failureText(failure: HistoryDeleteFailure): string {
  switch (failure.code) {
    case "forbidden":
      return "Only an admin can delete history.";
    case "container_not_removed":
      return "This container is still live in the log archive or the metrics store, so its history can't be deleted. If Docker removed it moments ago, try again shortly.";
    case "archive_disabled":
      return "Neither the log archive nor the metrics store holds a record of this container.";
    case "host_not_found":
      return "This host is no longer registered.";
    case "archive_unavailable":
      return "The log store didn't answer, so the delete may be incomplete. Try again; repeating it is safe.";
    case "metrics_unavailable":
      return "The metrics store didn't answer, so the delete may be incomplete. Try again; repeating it is safe.";
    case "busy":
      return "The metrics store is busy, so the delete may be incomplete. Try again in a moment; repeating it is safe.";
    default:
      return "The delete failed and may be incomplete. Try again; repeating it is safe.";
  }
}

/** §6.7's progress and outcome wording; `L2-M2-W03` D8, D11: both stores, and no claim about disk. */
const DELETING = "Deleting this container's history. Its metrics go at once; its lines stay visible until the log store finishes, and the store works through deletes one at a time.";
const DELETED = "History deleted. This container's archived lines and recorded metrics are gone from the viewer, the Stats tab, MCP and search; earlier containers in its chain keep theirs.";
const STILL_DELETING = "Still deleting. Reload this page later to check.";
const PROGRESS_UNREAD = "Couldn't read the delete's progress. Reload to check.";

/** §6.7's one notice under the header: neutral for progress and done, the error tone for a failure. */
function DeletionNotice({ deletion }: { deletion: HistoryDelete }): React.JSX.Element | null {
  const { phase, failure } = deletion;
  switch (phase) {
    case "deleting":
      return (
        <Banner tone="neutral" icon={RefreshCw}>
          {DELETING}
        </Banner>
      );
    case "done":
      return <Banner tone="neutral">{DELETED}</Banner>;
    case "stalled":
      return failure === null ? <Banner tone="neutral">{STILL_DELETING}</Banner> : <Banner tone="error">{PROGRESS_UNREAD}</Banner>;
    default:
      return failure === null ? null : <Banner tone="error">{failureText(failure)}</Banner>;
  }
}

/** D7: every field of the record view, and nothing the protos do not carry. */
function ArchivedDetails({ record }: { record: ArchivedContainer }): React.JSX.Element {
  return (
    <div className="tabbody">
      <div className="tabbody__inner page-enter">
        <Banner tone="neutral">Recorded by the log archive. Docker no longer has this container; its archived lines are under Logs.</Banner>

        <div className="section" style={{ marginTop: "var(--s-5)" }}>
          <div className="group-title t-section">General</div>
          <dl className="card kv">
            <dt>Name</dt>
            <dd>{record.name}</dd>
            <dt>Container ID</dt>
            <dd className="mono t-footnote">{record.id}</dd>
            <dt>Image</dt>
            <dd className="mono t-footnote">{record.image}</dd>
            {record.composeProject !== "" && (
              <>
                <dt>Compose project</dt>
                <dd>{record.composeProject}</dd>
                <dt>Compose service</dt>
                <dd>{`${record.composeService} #${String(record.composeNumber)}${record.composeOneoff ? " · one-off" : ""}`}</dd>
              </>
            )}
            <dt>Created</dt>
            <dd>{formatDateTime(record.createdAt)}</dd>
            <dt>Started</dt>
            <dd>{formatDateTime(record.startedAt)}</dd>
            <dt>First archived line</dt>
            <dd>{formatDateTime(record.firstArchivedAt)}</dd>
            <dt>Last archived line</dt>
            <dd>{formatDateTime(record.lastArchivedAt)}</dd>
            <dt>Removed</dt>
            <dd>{formatDateTime(record.removedAt)}</dd>
          </dl>
        </div>
      </div>
    </div>
  );
}
