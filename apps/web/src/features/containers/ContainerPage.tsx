"use client";

/**
 * One container: header, live stats strip, and tabs. Logs is the default tab because it is why
 * people come here; the strip stays above it so CPU, memory and network are always in view, as
 * in the architecture's own sketch of the screen (§1).
 *
 * `MVP-M4-W03` D8 draws the line: the surface renders **only** the six fields the container-list
 * payload carries (`Container` in `src/lib/api/types.ts`), and no container-detail relay and no detail
 * type are added to fill the rest. Everything else the prototype drew from `ContainerDetail` —
 * ports, mounts, networks, labels, limits, the compose project, the exit code — sits behind
 * `<Roadmap>`. So do the Events tab (a scope decision `MVP-M4-W11` D3 leaves to the user), the
 * Terminal tab (§49) and Start / Stop / Restart / Kill (§48).
 *
 * The header, the stats and the logs follow the container's **live** state (`MVP-M4-W11` D5):
 * the host layout above provides its live inventory, and `useLiveContainer` overrides the
 * page-load prop — a container that left the inventory reads Unknown; one the live view never
 * knew, or no provider at all, keeps the prop. The stats strip and the Stats tab are wired
 * (`MVP-M4-W09` D14): **Stats** is offered second, after Logs, with the switch off. Their one
 * `stats:` subscription belongs to the stats owner in `AppShell` (`L1-M5-W11`; `L1-M5-W13`,
 * 🔶19): when one of them comes on screen the owner subscribes for a running container and fetches
 * the agent's 5-minute window, so a first open, a reload and a new tab start full. Leaving the
 * screen — another container, the Details tab, the strip turned off — closes the subscription at
 * once; there is no browser hold. A container that is not running shows its window with no
 * subscription (every subscribe holds backend demand and an agent source slot, and a stopped
 * container would only be retried). The log pane's Pause and Stop Receiving leave it alone. The log pane follows
 * the running rule too (`MVP-M4-W10` D5): `running={false}` opens no `logs:` subscription and
 * reads "Ended", so a live `die`/`stop` closes both and a `start` reopens them.
 *
 * `CENTRIFUGO_BROWSER_URL` and `BROWSER_LOG_BUFFER_MAX` arrive as plain props the route's Server
 * Component read, because client code cannot read `process.env` (`MVP-M2-W02` D4, `MVP-M4-W05`
 * D1). Both are pass-throughs here.
 *
 * `L1-M4-W05`: the page shows its host's state as a live `HostStatusNotice` (provider first, the
 * route's server `host` as fallback, D4). When the host's container list is unavailable the route
 * renders `ContainerUnavailable` instead (D6): no `LogViewer`, no stats, nothing subscribed (D7).
 *
 * `L2-M2-W02` (🔶8): the Stats tab's range is `?statsRange=` beside `?tab=`, kept across a tab
 * switch (D19). Only the live ranges, `1 min` and `5 min`, put the tab's stats on screen; a history
 * range reads `…/stats/history` and holds no `stats:` subscription (D4). A click on a history
 * chart opens the Logs tab at that point's window start, through the viewer's jump (D2).
 *
 * `L2-M3-W05` D35 (🔶10 choice 2): while the SRE switch is on, the toolbar's **Investigate** opens a
 * new chat carrying this container and the page's `?statsRange=` range, resolved at the click (D6),
 * on the Logs and Stats tabs only. With `SRE_AGENT_ADDR` blank it renders nothing (D19, D-308).
 * `L2-M3-W14` (🔶13): it opens that chat in a side panel over this page, which stays mounted and
 * streaming behind it, and the page holds the panel's reopen memory (`useInvestigateMemory`, D4) —
 * keyed by host and container id, cleared when they change or the page unmounts.
 *
 * `L2-M3-W06` (🔶9; scope §3.5.9 :252): `?logsAt=<RFC 3339>` lands on that instant. A value valid
 * under D1 (`logsAtInstant`) opens Logs whatever `?tab=` says (D3) and jumps the viewer through the
 * same `jumpTo` a chart click uses, in its UTC spelling; an invalid value is an absent one (D2). The
 * key stays until the next tab switch, which writes through `containerQuery` and so drops it: a
 * reload or a shared URL lands again, a return to Logs does not (D4). Not gated by the SRE switch (D6).
 */

import { Box, ChartLine, FileText, Info, RefreshCw, ScrollText, ServerOff, SquareTerminal } from "lucide-react";
import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";
import { useMemo, useState } from "react";

import type { BackfillOutcome } from "@/lib/api/logTail";
import type { Container, Host } from "@/lib/api/types";
import type { CentrifugeLike, LogStreamClientOptions } from "@/lib/centrifuge/client";
import { useFleetHost } from "@/lib/fleet/FleetProvider";
import { formatDateTime, shortId } from "@/lib/format";
import { Roadmap, isRoadmapEnabled } from "@/lib/roadmap";
import { prefs, useStore } from "@/lib/store";
import { logsAtInstant } from "@/lib/timestamp";
import { Toolbar } from "@/shell/AppShell";
import { Segmented } from "@/ui/controls";
import { Banner, Empty, HostStatusNotice, ScopeTag, StateBadge, copyText } from "@/ui/feedback";

import { useLiveContainer } from "../hosts/LiveContainers";
import { LogViewer } from "../logs/LogViewer";
import { InvestigateButton, useInvestigateMemory } from "../sre/InvestigateButton";
import type { FetchHistogram } from "../logs/useHistoryView";
import type { FetchPage } from "../logs/useScrollBack";
import { StatsStrip, StatsTab, useStats } from "../stats/stats";
import type { FetchStatsHistory } from "../stats/StatsHistory";
import { containerQuery, DEFAULT_LIVE_RANGE, parseStatsRange, statsRangeParam, type StatsRange } from "../stats/statsRange";
import { TerminalTab } from "./TerminalTab";
import type { ContainerView } from "./view";

type Tab = "logs" | "stats" | "details" | "events" | "terminal";

type Props = {
  hostId: string;
  hostName: string;
  container: Container;
  /** The route's server `Host`: the status notice's fallback when the provider has none (W05 D4). */
  host?: Host;
  centrifugoUrl: string;
  bufferMax: number;
  /** Test-only seam (D14), forwarded to the log viewer (the stats owner takes its own, `L1-M5-W11` D2). */
  createClient?: (url: string, options: LogStreamClientOptions) => CentrifugeLike;
  /** Test-only backfill seam (`MVP-M5-W13` D19), forwarded to the log viewer; must be referentially stable. */
  fetchTail?: (hostId: string, containerId: string, signal: AbortSignal, lines: number) => Promise<BackfillOutcome>;
  /** Test-only history page seam (`L1-M9-W18` D26), forwarded to the log viewer; must be referentially stable. */
  fetchPage?: FetchPage;
  /** Test-only histogram seam (`L1-M9-W19` D19), forwarded to the log viewer; must be referentially stable. */
  fetchHistogram?: FetchHistogram;
  /** Test-only stats-history seam (`L2-M2-W02` D16), forwarded to the Stats tab; must be referentially stable. */
  fetchStatsHistory?: FetchStatsHistory;
};

export function ContainerPage({ hostId, hostName, container, host, centrifugoUrl, bufferMax, createClient, fetchTail, fetchPage, fetchHistogram, fetchStatsHistory }: Props): React.JSX.Element {
  const params = useSearchParams();
  const hostState = useFleetHost(hostId)?.host ?? host;
  const router = useRouter();
  const p = useStore(prefs);
  // D5, D10: the live entry wins; gone → Unknown and not running; unknown to the live view → the prop.
  const live = useLiveContainer(container.containerId);
  const current = useMemo<Container>(() => (live === undefined ? container : live === null ? { ...container, state: "unknown", status: "" } : live), [container, live]);
  const running = current.state === "running";
  // Stable identity: the page re-renders on every preference change, the log viewer need not.
  const sources = useMemo(() => [{ hostId, containerId: container.containerId, name: current.name, hostName }], [hostId, container.containerId, current.name, hostName]);
  // `L2-M3-W14` D4: Investigate's panel memory, called whatever the switch says (a ref; nothing renders).
  const investigateMemory = useInvestigateMemory(hostId, container.containerId);

  // `L2-M3-W06` D1–D4: a valid `?logsAt=` opens Logs whatever `?tab=` says; an invalid one is an absent one.
  const linkedAt = logsAtInstant(params.get("logsAt"));
  const requested = linkedAt !== null ? "logs" : ((params.get("tab") as Tab | null) ?? "logs");
  const tab: Tab = requested === "logs" || requested === "stats" || requested === "details" || isRoadmapEnabled() ? requested : "logs";
  const range = parseStatsRange(params.get("statsRange"), { live: true, fallback: DEFAULT_LIVE_RANGE });
  // `L1-M5-W11` D3: shown while the strip or the Stats tab is on screen, dropped at once after (`L1-M5-W13`);
  // a history range draws nothing live, so it holds nothing live (`L2-M2-W02` D4).
  const statsVisible = (tab === "stats" && range.kind === "live") || (tab === "logs" && p.showStatsStrip);
  const series = useStats(hostId, container.containerId, { onScreen: statsVisible, running });
  // `L2-M2-W02` D2: the instant a chart click hands the Logs tab; leaving Logs forgets it, so a return does not re-jump.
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

  return (
    <>
      <Toolbar crumbs={[{ label: hostName, to: `/hosts/${hostId}` }, { label: current.name }]}>
        <Segmented<Tab>
          label="View"
          value={tab}
          onChange={setTab}
          options={[
            { value: "logs", label: "Logs", icon: <ScrollText /> },
            { value: "stats", label: "Stats", icon: <ChartLine /> },
            { value: "details", label: "Details", icon: <Info /> },
            ...(isRoadmapEnabled()
              ? [
                  { value: "events" as const, label: "Events", icon: <FileText /> },
                  { value: "terminal" as const, label: "Terminal", icon: <SquareTerminal /> },
                ]
              : []),
          ]}
        />
        {(tab === "logs" || tab === "stats") && <InvestigateButton hostId={hostId} containerId={container.containerId} containerName={current.name} range={range} memory={investigateMemory} />}
      </Toolbar>
      {hostState !== undefined && <HostStatusNotice status={hostState.status} reasons={hostState.reasons} />}

      <div className="chead">
        <span className="tile tile--blue">
          <Box />
        </span>
        <div className="col grow">
          <div className="row">
            <h1 className="t-headline t-truncate">{current.name}</h1>
            <StateBadge state={current.state} />
            <ScopeTag scope="mvp" section="§5.2" />
          </div>
          <div className="chead__meta">
            <span className="t-truncate">{current.image}</span>
            <span className="sep">·</span>
            <button type="button" className="chead__id" title="Copy the full container ID" onClick={() => void copyText(container.containerId, "Container ID copied")}>
              {shortId(container.containerId)}
            </button>
            {/* A live state change blanks Docker's status text until the next reconcile (W11 D10). */}
            {current.status !== "" && (
              <>
                <span className="sep">·</span>
                <span style={{ whiteSpace: "nowrap" }}>{current.status}</span>
              </>
            )}
          </div>
        </div>
      </div>

      {tab === "logs" && p.showStatsStrip && <StatsStrip series={series} container={current} />}
      {tab === "logs" && <LogViewer sources={sources} running={running} centrifugoUrl={centrifugoUrl} bufferMax={bufferMax} createClient={createClient} fetchTail={fetchTail} fetchPage={fetchPage} fetchHistogram={fetchHistogram} jumpTo={logsAt ?? linkedAt ?? undefined} emptyHint={running ? undefined : "This container isn’t running, so there is no live log stream."} />}
      {tab === "stats" && <StatsTab series={series} container={current} hostId={hostId} range={range} onRange={setRange} onPick={pick} fetchHistory={fetchStatsHistory} />}
      {tab === "details" && <DetailsTab container={current} />}
      {tab === "events" && (
        <Roadmap>
          <Empty icon={FileText} title="No lifecycle events yet">
            Starts, stops, restarts and exits for this container appear here as they happen.
          </Empty>
        </Roadmap>
      )}
      {tab === "terminal" && (
        <Roadmap>
          <TerminalTab container={current} />
        </Roadmap>
      )}
    </>
  );
}

/**
 * The container route's answer when its host's container list is unavailable (`L1-M4-W05` D6):
 * the host's state and a way to try again — no `ContainerPage`, so no `LogViewer`, no stats and no
 * Centrifuge client (D7). It does not heal into the page client-side; "Try Again" reloads the route.
 */
export function ContainerUnavailable({
  hostId,
  hostName,
  containerId,
  view,
  host,
}: {
  hostId: string;
  hostName: string;
  containerId: string;
  view: Extract<ContainerView, { kind: "offline" | "degraded" | "error" }>;
  host?: Host;
}): React.JSX.Element {
  const hostState = useFleetHost(hostId)?.host ?? host;
  return (
    <>
      <Toolbar crumbs={[{ label: hostName, to: `/hosts/${hostId}` }, { label: shortId(containerId) }]} />
      <div className="tabbody">
        <div className="tabbody__inner page-enter">
          {hostState !== undefined && <HostStatusNotice status={hostState.status} reasons={hostState.reasons} />}
          <div data-testid="container-unavailable" data-state={view.kind}>
            <Empty
              icon={ServerOff}
              title="This container can’t be opened right now"
              actions={
                <Link className="btn" href={`/hosts/${hostId}/containers/${containerId}`}>
                  <RefreshCw />
                  Try Again
                </Link>
              }
            >
              The host’s container list is unavailable, so its logs and stats can’t be opened. Nothing is subscribed until it is back.
            </Empty>
          </div>
        </div>
      </div>
    </>
  );
}

function DetailsTab({ container }: { container: Container }): React.JSX.Element {
  return (
    <div className="tabbody">
      <div className="tabbody__inner page-enter">
        <Banner tone="neutral">These are normalized fields from the agent’s inspect, not raw Docker output. Environment variables are deliberately left out.</Banner>

        <div className="section" style={{ marginTop: "var(--s-5)" }}>
          <div className="group-title t-section">General</div>
          <dl className="card kv">
            <dt>Name</dt>
            <dd>{container.name}</dd>
            <dt>Container ID</dt>
            <dd className="mono t-footnote">{container.containerId}</dd>
            <dt>Image</dt>
            <dd className="mono t-footnote">{container.image}</dd>
            <dt>State</dt>
            <dd>{container.state}</dd>
            <dt>Status</dt>
            <dd>{container.status}</dd>
            <dt>Created</dt>
            <dd>{formatDateTime(container.createdAt)}</dd>
          </dl>
        </div>

        <Roadmap>
          <div className="section">
            <div className="group-title t-section">Limits</div>
            <dl className="card kv">
              <dt>CPU</dt>
              <dd>—</dd>
              <dt>Memory</dt>
              <dd>—</dd>
            </dl>
          </div>

          <div className="section">
            <div className="group-title t-section">Network</div>
            <dl className="card kv">
              <dt>Networks</dt>
              <dd>—</dd>
              <dt>Published ports</dt>
              <dd className="mono t-footnote">—</dd>
            </dl>
          </div>

          <div className="section">
            <div className="group-title t-section">Labels</div>
            <dl className="card kv" />
          </div>
        </Roadmap>
      </div>
    </div>
  );
}
