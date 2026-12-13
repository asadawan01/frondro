"use client";

/**
 * Settings' METRICS STATUS section (`L2-M2-W03`, 🔶8 choice 9a; scope §3.5.8): one of the three
 * Settings cards that are not browser-local (with `McpAccessCard` and `ArchiveStatusCard`).
 * SettingsPage mounts it only when `can("admin")`; the backend still judges the call, so a 401 or
 * 403 here is one line.
 *
 * It is fed only by the admin metrics status relay (`metricsStatus.ts`), fetched once on mount, no
 * polling, no timer; a reload refreshes it (D16). The backend derives the ages, the lag and the
 * warnings (D-221); the card only renders them, as of `generatedAt`, with no browser clock (D12,
 * D15). Each section that could not be read says so on its own line, and the rest still shows: a
 * stopped store is such a section.
 */

import { CircleX } from "lucide-react";
import { useEffect, useState } from "react";

import { fetchMetricsStatus, type MetricsStatusFailure } from "@/lib/api/metricsStatus";
import { ErrorCode, type MetricsHostRow, type MetricsStatus, type MetricsTier, type MetricsWarning } from "@/lib/api/types";
import { formatBytes, formatCount, formatDateTime, formatDuration } from "@/lib/format";
import { useSession } from "@/lib/session";
import { Meter } from "@/ui/charts";
import { Badge, Banner } from "@/ui/feedback";

/** §6.4: the footer; it names the keys, never their values (design §6.5). */
const FOOTER = (
  <>
    Settings change in <code>.env</code> and apply on <code>make up</code>; a remote host’s publisher reads its own <code>agent.env</code>. The rollup lag includes <code>METRICS_ROLLUP_DELAY</code>, so a lag about that long is normal.
  </>
);

/** §6.4: each warning's tone and words, its lead word first; the Banner supplies the icon (design §6.8). */
const WARNING: Record<MetricsWarning, { tone: "error" | "warn"; text: React.ReactNode }> = {
  read_only: {
    tone: "error",
    text: (
      <>
        Read-only. A metric tier reached its free-disk floor (<code>METRICSTORE_MIN_FREE_DISK</code>) and stores nothing more, so metrics stop there while logs keep archiving. Free space on its disk.
      </>
    ),
  },
  near_floor: { tone: "warn", text: "Near the floor. A metric tier has less than twice its free-disk floor left; at the floor it turns read-only and metrics stop. Free space on its disk or shorten its retention." },
  over_budget: {
    tone: "warn",
    text: (
      <>
        Over budget. The rollup tier holds more than <code>METRICS_ROLLUP_MAX_DISK</code>; the writer deletes removed containers’ series to bring it back under.
      </>
    ),
  },
  budget_exceeded: {
    tone: "warn",
    text: (
      <>
        Budget can’t be met. The rollup tier is over <code>METRICS_ROLLUP_MAX_DISK</code> and the writer has no removed container left to delete: raise the budget or shorten <code>METRICSTORE_ROLLUP_RETENTION</code>.
      </>
    ),
  },
  rollup_gaps: { tone: "warn", text: "Rollup gaps. The writer fell further behind than the raw tier keeps and skipped ahead; the skipped minutes, counted per host below since the writer started, are missing from the long-term tier." },
};

function failureText(failure: MetricsStatusFailure): string {
  switch (failure.code) {
    case ErrorCode.Unauthenticated:
      return "Your session has ended. Sign in again to see the metrics status.";
    case ErrorCode.Forbidden:
      return "Only an administrator can see the metrics status.";
    case "timeout":
      return "The server did not answer in time.";
    default:
      return "The metrics status could not be loaded.";
  }
}

const losesAccess = (failure: MetricsStatusFailure): boolean => failure.code === ErrorCode.Unauthenticated || failure.code === ErrorCode.Forbidden;

const dur = (seconds: number): string => formatDuration(seconds * 1000);
/** The wire's resolution is 1000–60000 ms (scope §5.1). */
const res = (ms: number): string => `${ms / 1000} s`;
/** D15: a negative age is host clock skew, said in words rather than clamped. */
const since = (seconds: number): string => (seconds >= 0 ? `${dur(seconds)} ago` : `${dur(-seconds)} ahead of the server’s clock`);

/** §6.4: a host's publisher, from its heartbeat (B05 D7e): why a host is silent. */
export function publisherText(row: MetricsHostRow): string {
  const p = row.publisher;
  switch (p.status) {
    case "no_heartbeat":
      return "No heartbeat yet.";
    case "not_reported":
      return "Not reported: this host’s agent predates the metrics publisher.";
    case "off":
      return "Publisher off: METRICS_RESOLUTION is 0 on this host.";
    case "on":
      return `Publishing every ${res(p.resolutionMs)} · ${formatCount(p.batchesPublished)} batches sent · ${formatCount(p.batchesDropped)} dropped · ${formatBytes(p.bufferedBytes)} buffered.`;
  }
}

function hostLine(row: MetricsHostRow): string {
  const gaps = row.gapWindows === null ? "gaps unknown" : `${formatCount(row.gapWindows)} gap windows since the writer started`;
  if (row.state === "none") return ["Nothing recorded yet", gaps].join(" · ");
  if (row.state === "unavailable") return ["Its metrics state could not be read", gaps].join(" · ");
  const lag = row.rollupLagSeconds;
  return [
    `Resolution ${row.resolutionMs === null ? "—" : res(row.resolutionMs)}`,
    row.newestSampleAgeSeconds === null ? "no sample yet" : `newest sample ${since(row.newestSampleAgeSeconds)}`,
    lag === null ? "no rollup yet" : lag >= 0 ? `rollup lag ${dur(lag)}` : `rollup watermark ${dur(-lag)} ahead of the server’s clock`,
    `${formatCount(row.containers)} containers`,
    gaps,
  ].join(" · ");
}

function Row({ label, detail, testId, aside, children }: { label: string; detail?: React.ReactNode; testId?: string; aside?: React.ReactNode; children?: React.ReactNode }): React.JSX.Element {
  return (
    <div className="group__row" data-testid={testId}>
      <div className="group__label">
        {label}
        {detail !== undefined && <small>{detail}</small>}
        {children}
      </div>
      {aside}
    </div>
  );
}

function TierRow({ tier, label, testId, down }: { tier: MetricsTier; label: string; testId: string; down: string }): React.JSX.Element {
  if (tier.status !== "ok") return <Row label={label} testId={testId} detail={down} />;
  return (
    <Row
      label={label}
      testId={testId}
      detail={`${formatBytes(tier.dataBytes)} stored · ${formatBytes(tier.freeBytes)} free, floor ${formatBytes(tier.floorBytes)} · retention ${tier.retention ?? "—"}`}
      aside={
        tier.readOnly && (
          <Badge tone="red" icon={CircleX}>
            read-only
          </Badge>
        )
      }
    />
  );
}

function Figures({ status }: { status: MetricsStatus }): React.JSX.Element {
  const { tiers, budget, writer, transport, client } = status;
  return (
    <>
      {status.warnings.map((w) => (
        <Banner key={w} tone={WARNING[w].tone}>
          {WARNING[w].text}
        </Banner>
      ))}
      <TierRow tier={tiers.raw} label="Raw tier" testId="metrics-raw" down="The raw tier did not answer." />
      <TierRow tier={tiers.rollup} label="Rollup tier" testId="metrics-rollup" down="The rollup tier did not answer." />
      {budget.limitBytes === 0 ? (
        <Row label="Rollup budget" testId="metrics-budget" detail="No budget: METRICS_ROLLUP_MAX_DISK is 0." />
      ) : budget.usedBytes === null ? (
        <Row label="Rollup budget" testId="metrics-budget" detail={`${formatBytes(budget.limitBytes)} · its use is unknown while the rollup tier is down.`} />
      ) : (
        <Row label="Rollup budget" testId="metrics-budget" detail={`${formatBytes(budget.usedBytes)} of ${formatBytes(budget.limitBytes)}${budget.overBudget === true ? " · over budget" : ""}`}>
          <Meter value={budget.usedBytes} max={budget.limitBytes} label="Rollup tier against its budget" />
        </Row>
      )}
      <Row label="Metrics writer" testId="metrics-writer" detail={writer.status === "ok" ? "Answering. Its gap counts start from its last start." : "The metrics writer did not answer, so the gaps and its budget check are unknown."} />
      {transport.status === "ok" ? (
        <Row
          label="OBS_METRICS"
          testId="metrics-transport"
          detail={`${formatBytes(transport.bytes)} of ${transport.maxBytes < 0 ? "no limit" : formatBytes(transport.maxBytes)} · ${formatCount(transport.messages)} batches waiting · ${transport.maxAgeSeconds === 0 ? "no age limit" : `kept up to ${dur(transport.maxAgeSeconds)}`}`}
        >
          {transport.maxBytes > 0 && <Meter value={transport.bytes} max={transport.maxBytes} label="OBS_METRICS fill" />}
        </Row>
      ) : (
        <Row label="OBS_METRICS" testId="metrics-transport" detail="OBS_METRICS’s state could not be read." />
      )}
      <Row label="Store auth retries" testId="metrics-client" detail={`${formatCount(client.authRetries)} on reads · ${formatCount(client.deleteAuthRetries)} on deletes, since the backend started.`} />
      <Row label="As of" testId="metrics-asof" detail={`${formatDateTime(status.generatedAt)} · reload the page to refresh.`} />
      {status.hosts.map((row) => (
        <div key={row.hostId} className="group__row" data-testid="metrics-host">
          <div className="group__label">
            {row.name === "" ? row.hostId : row.name}
            <small>{hostLine(row)}</small>
            <small>{publisherText(row)}</small>
          </div>
        </div>
      ))}
    </>
  );
}

type CardState = { status: "loading" } | { status: "ready"; value: MetricsStatus } | { status: "error"; failure: MetricsStatusFailure };

export function MetricsStatusCard(): React.JSX.Element {
  const { signOut } = useSession();
  const [state, setState] = useState<CardState>({ status: "loading" });

  useEffect(() => {
    const controller = new AbortController();
    void fetchMetricsStatus(controller.signal).then((outcome) => {
      if (controller.signal.aborted) return;
      setState(outcome.ok ? { status: "ready", value: outcome.value } : { status: "error", failure: outcome });
    });
    return () => controller.abort();
  }, []);

  return (
    <section className="ins-settings-section">
      <h2 className="group-title t-section">METRICS STATUS</h2>
      <div className="group">
        {state.status === "loading" && (
          <div className="group__row">
            <span className="group__label t-secondary">Loading…</span>
          </div>
        )}
        {state.status === "error" && (
          <div className="group__row">
            <span className="group__label" role="alert">
              {failureText(state.failure)}
            </span>
            {state.failure.code === ErrorCode.Unauthenticated && (
              <button type="button" className="btn" onClick={() => void signOut()}>
                Sign in
              </button>
            )}
          </div>
        )}
        {state.status === "ready" && <Figures status={state.value} />}
      </div>
      {!(state.status === "error" && losesAccess(state.failure)) && <p className="group-note">{FOOTER}</p>}
    </section>
  );
}
