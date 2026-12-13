"use client";

/**
 * Settings' ARCHIVE STATUS section (`L1-M9-W21`, 🔶22 choice 3a; scope §3.5.11): one of the two
 * Settings cards that are not browser-local (with `McpAccessCard`). SettingsPage mounts it only
 * when `can("admin")`; the backend still judges the call, so a 401 or 403 here is one line (D23).
 *
 * It is fed only by the admin archive status relay (`archiveStatus.ts`), fetched once on mount — no
 * polling, no timer; a reload refreshes it. The backend computes the store's room, the projection
 * and the warnings (D6, D10): the card only renders them. Each section that could not be read says
 * so on its own line, and the rest still shows (D11).
 */

import { CircleDashed } from "lucide-react";
import { useEffect, useState } from "react";

import { fetchArchiveStatus, type ArchiveStatusFailure } from "@/lib/api/archiveStatus";
import { ErrorCode, type ArchiveHostRow, type ArchiveStatus, type ArchiveWarning } from "@/lib/api/types";
import { formatBytes, formatCount, formatDateTime, formatDuration, formatRelative } from "@/lib/format";
import { useNow } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { Meter } from "@/ui/charts";
import { Badge, Banner } from "@/ui/feedback";

/** §6.8: the mandated footer sentence. */
const FOOTER = (
  <>
    Settings change in <code>.env</code> and apply on <code>make up</code>. A remote host’s archive collector reads its own <code>agent.env</code>.
  </>
);

/** §6.6, §6.8: each warning's tone and words, its lead word first; the Banner supplies the icon. */
const WARNING: Record<ArchiveWarning, { tone: "error" | "warn"; text: React.ReactNode }> = {
  filesystem_full: { tone: "error", text: "Filesystem full. The log store is read-only and the archive is paused until space is freed." },
  filesystem_low: {
    tone: "warn",
    text: (
      <>
        Filesystem low. Free space plus the store is less than the limit plus 20% of the filesystem: lower <code>LOGSTORE_MAX_DISK</code> or free space.
      </>
    ),
  },
  near_limit: {
    tone: "warn",
    text: (
      <>
        Near the limit. At the limit the oldest days are dropped; raise <code>LOGSTORE_MAX_DISK</code> to keep more.
      </>
    ),
  },
  below_two_days: { tone: "warn", text: "Under two days. At the last 24 h’s rate the limit holds less than two days; the store always keeps the last two days, so it will go over the limit." },
};

const STORE_DOWN = "The log store did not answer.";

/** §6.7: the one place a failure becomes words. */
function failureText(failure: ArchiveStatusFailure): string {
  switch (failure.code) {
    case ErrorCode.Unauthenticated:
      return "Your session has ended. Sign in again to see the archive status.";
    case ErrorCode.Forbidden:
      return "Only an administrator can see the archive status.";
    case "timeout":
      return "The server did not answer in time.";
    default:
      return "The archive status could not be loaded.";
  }
}

const losesAccess = (failure: ArchiveStatusFailure): boolean => failure.code === ErrorCode.Unauthenticated || failure.code === ErrorCode.Forbidden;

/** §6.7: a host's backfill progress from its heartbeat's collector gauges (D1). */
export function backfillText(row: ArchiveHostRow): string {
  const c = row.collector;
  if (c.status === "no_heartbeat") return "No heartbeat yet.";
  if (c.status === "not_reported") return "Not reported: this host’s agent predates the status card.";
  if (c.maxContainers === 0) return "Archive off on this host.";
  if (c.backfilling === 0 && c.overCap === 0) return `Backfill complete · ${c.following} following · ${c.drained} drained.`;
  return `Backfilling ${c.backfilling} · ${c.overCap} waiting for a slot (cap ${c.maxContainers}) · ${c.following} following.`;
}

const days = (n: number): string => (n >= 10 ? formatCount(Math.round(n)) : n.toFixed(1));
const date = (iso: string | null): string => (iso === null ? "—" : formatDateTime(iso));

function Row({ label, detail, children }: { label: string; detail?: React.ReactNode; children?: React.ReactNode }): React.JSX.Element {
  return (
    <div className="group__row">
      <div className="group__label">
        {label}
        {detail !== undefined && <small>{detail}</small>}
        {children}
      </div>
    </div>
  );
}

function HostRow({ row }: { row: ArchiveHostRow }): React.JSX.Element {
  const parts = [
    row.stateStatus === "unavailable" ? "Its archive state could not be read." : row.registered ? `Archived up to ${row.horizon === null ? "—" : formatRelative(row.horizon)}` : null,
    `${formatCount(row.rowsLast24h)} lines in the last 24 h${row.storedBytesPerDay === null ? "" : ` ≈ ${formatBytes(row.storedBytesPerDay)}/day`}`,
    `Oldest line ${date(row.oldestLine)}`,
  ].filter((p): p is string => p !== null);
  return (
    <div className="group__row" data-testid="archive-host">
      <div className="group__label">
        {row.name === "" ? row.hostId : row.name}
        <small>{parts.join(" · ")}</small>
        <small>{backfillText(row)}</small>
      </div>
      {!row.registered && (
        <Badge tone="gray" icon={CircleDashed}>
          not registered
        </Badge>
      )}
    </div>
  );
}

function Figures({ status }: { status: ArchiveStatus }): React.JSX.Element {
  const { store, contents, transport, projection } = status;
  const storeOK = store.status === "ok";
  const limitText = store.limit.mode === "none" ? "no disk limit" : store.limit.mode === "percent" ? `${store.limit.percent}% of the filesystem` : formatBytes(store.limit.bytes);
  return (
    <>
      {status.warnings.map((w) => (
        <Banner key={w} tone={WARNING[w].tone}>
          {WARNING[w].text}
        </Banner>
      ))}
      {storeOK ? (
        <>
          <Row
            label="Store"
            detail={
              store.limit.mode === "none"
                ? `${formatBytes(store.sizeBytes)} · no disk limit`
                : `${formatBytes(store.sizeBytes)} of ${formatBytes(store.limit.bytes)}${store.limit.mode === "percent" ? ` (${store.limit.percent}% of the filesystem, less other data)` : ""}`
            }
          >
            {store.limit.mode !== "none" && <Meter value={store.sizeBytes} max={store.limit.bytes} label="Store size against its limit" />}
          </Row>
          <Row label="Filesystem" detail={`${formatBytes(store.filesystem.freeBytes)} free of ${formatBytes(store.filesystem.totalBytes)}${store.filesystem.readOnly ? " · read-only" : ""}`}>
            <Meter value={store.filesystem.totalBytes - store.filesystem.freeBytes} max={store.filesystem.totalBytes} label="Filesystem use" />
          </Row>
        </>
      ) : (
        <Row label="Store" detail={STORE_DOWN} />
      )}
      {contents.status === "ok" ? (
        <>
          <Row label="Oldest line kept" detail={contents.oldestLine === null ? "No lines archived yet." : date(contents.oldestLine)} />
          <Row
            label="Reach"
            detail={
              projection === null
                ? "No projection yet: it needs the store’s size and a day of lines."
                : `≈ ${days(projection.reachDays)} days at the last 24 h’s rate (${formatBytes(projection.bytesPerDay)}/day)${projection.limitedBy === "retention" ? " — limited by retention" : ""}`
            }
          />
        </>
      ) : (
        <Row label="Oldest line kept" detail={contents.status === "busy" ? "The log store is busy; reload in a moment." : STORE_DOWN} />
      )}
      {transport.status === "ok" ? (
        <Row label="OBS_ARCHIVE" detail={`${formatBytes(transport.bytes)} of ${transport.maxBytes < 0 ? "no limit" : formatBytes(transport.maxBytes)} · ${formatCount(transport.messages)} batches waiting`}>
          {transport.maxBytes > 0 && <Meter value={transport.bytes} max={transport.maxBytes} label="OBS_ARCHIVE fill" />}
        </Row>
      ) : (
        <Row label="OBS_ARCHIVE" detail="OBS_ARCHIVE’s state could not be read." />
      )}
      <Row
        label="Settings"
        detail={[
          storeOK ? `Retention ${store.settings.retention === "" ? "—" : store.settings.retention}` : null,
          storeOK ? `Disk limit ${limitText}` : null,
          storeOK ? `Memory ${store.settings.memoryPercent}% · ${formatBytes(store.settings.memoryAllowedBytes)} of ${formatBytes(store.settings.memoryLimitBytes)}` : null,
          transport.status === "ok" ? `OBS_ARCHIVE ${transport.maxBytes < 0 ? "no limit" : formatBytes(transport.maxBytes)}, ${transport.maxAgeSeconds === 0 ? "no age limit" : formatDuration(transport.maxAgeSeconds * 1000)}` : null,
        ]
          .filter((p): p is string => p !== null)
          .join(" · ")}
      />
      {status.hosts.map((row) => (
        <HostRow key={row.hostId} row={row} />
      ))}
    </>
  );
}

type CardState = { status: "loading" } | { status: "ready"; value: ArchiveStatus } | { status: "error"; failure: ArchiveStatusFailure };

export function ArchiveStatusCard(): React.JSX.Element {
  const { signOut } = useSession();
  useNow(60_000); // re-renders the relative horizons; it fetches nothing
  const [state, setState] = useState<CardState>({ status: "loading" });

  useEffect(() => {
    const controller = new AbortController();
    void fetchArchiveStatus(controller.signal).then((outcome) => {
      if (controller.signal.aborted) return;
      setState(outcome.ok ? { status: "ready", value: outcome.value } : { status: "error", failure: outcome });
    });
    return () => controller.abort();
  }, []);

  return (
    <section className="ins-settings-section">
      <h2 className="group-title t-section">ARCHIVE STATUS</h2>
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
