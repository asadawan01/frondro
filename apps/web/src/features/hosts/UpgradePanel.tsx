"use client";

/**
 * "Upgrade this host" (`L2-M4-W21`, `L2-M5-W24`; 🔶17 R1, R7): copy-ready commands for an admin, shown
 * only while the host's version badge says "differs" or "unknown" (D-373's one rule). The dashboard
 * runs nothing: copy buttons only. It leads with the one install command (D-415), which the page that
 * mounts it supplies, and folds M4's upgrade pack under it. The pack's lines are D-374's, filled with
 * the host id and the central version (D3, D4); the badge is confirmed after a reload (D-375, D11).
 *
 * Self-gated like `AgentVersionBadge` and prop-driven, so another page can mount it unchanged (D2).
 * The first-start notes read the two existing admin status relays, once each per mount and host,
 * under one abort (D5, D6, D8, D9). A `dev` or missing central version offers no pack (D7), but the one
 * command still: it installs whatever central has (`L2-M5-W24` D13).
 */

import { useEffect, useId, useState } from "react";

import { compareAgentVersion, UNSTAMPED_VERSION } from "@/lib/agentVersion";
import { fetchArchiveStatus, type ArchiveStatusOutcome } from "@/lib/api/archiveStatus";
import { fetchMetricsStatus, type MetricsStatusOutcome } from "@/lib/api/metricsStatus";
import { ErrorCode, type AdminHostList } from "@/lib/api/types";
import { useInsecureOrigin } from "@/lib/hooks";
import { upgradeCommand } from "@/lib/installCommand";
import { useSession } from "@/lib/session";
import { backfillFloorLines, BACKFILL_FLOOR, renderUpgradeSteps } from "@/lib/upgradeSteps";
import { Banner } from "@/ui/feedback";

import { CopyBlock, withCode } from "../settings/McpTokenReveal";

const NO_VERSION = "This host’s agent reports no version: it predates version stamping, was built outside `make`, or has not reported since the backend started.";
const NO_CENTRAL =
  "The central stack reports no version, so there is no upgrade pack to build. Stamp it first: run `make up` from a git clone that has its tags (runbook §12.1), then reload this page.";
const NO_HEARTBEAT = "this host has not sent a heartbeat since the backend started";

const PLAIN_HTTP_TEXT =
  "This page is open over plain HTTP. Someone on the network could change the command you paste. Open the dashboard over HTTPS, or through localhost (an SSH tunnel).";
const LOOPBACK_TEXT =
  "The one command cannot work yet: NATS_PUBLISH_ADDR is a loopback address, so other machines cannot reach the central server. Set it as in the operator runbook §1, then run `make up`.";
const WHAT_IT_DOES = "keeps the host’s settings and identity, and restarts the agent.";

/** D11: confirmed after a reload (D-375), never promised within a heartbeat. */
const expectText = (hostId: string, central: string): string =>
  `The command ends with \`host ${hostId} is connected\`. Reload this page to confirm the badge has cleared: it clears once this host reports \`${central}\`.`;

/** D10: no ordering exists, so the lead says so and points at the central host first. */
const differsText = (agent: string, central: string): string =>
  `This host’s agent reports \`${agent}\` and the central stack \`${central}\`. The command installs \`${central}\`, ${WHAT_IT_DOES} The dashboard cannot tell which is newer. If the central host runs the older one, upgrade it first (runbook §9.1), then reload this page.`;
const UNKNOWN_TEXT = `${NO_VERSION} The command installs the central stack’s version, ${WHAT_IT_DOES}`;

const lines = (list: readonly string[]): string => list.join("\n");

/** Where the one command's address and pin come from: only the admin host list has them (D-407). */
export type UpgradeCommandSource =
  | { kind: "loading" }
  | { kind: "ready"; enrollment: AdminHostList["enrollment"] }
  | { kind: "failed"; reason: string };

export function UpgradePanel({ hostId, agentVersion, command }: { hostId: string; agentVersion: string | null; command: UpgradeCommandSource }): React.JSX.Element | null {
  const { me, can } = useSession();
  const titleId = useId();
  if (!can("admin")) return null;
  const central = me?.centralVersion;
  const state = compareAgentVersion(agentVersion, central);
  if (state.kind === "none") return null;
  const version = central !== undefined && central !== "" && central !== UNSTAMPED_VERSION ? central : null;
  const noCommand = command.kind === "failed" || (command.kind === "ready" && command.enrollment.problem === "loopback");

  return (
    <section className="section" data-testid="upgrade-panel" data-state={state.kind} aria-labelledby={titleId}>
      <div className="group-title t-section" id={titleId}>
        Upgrade this host
      </div>
      <div className="card card--pad adm-form">
        <p className="t-secondary">{withCode(state.kind === "differs" ? differsText(agentVersion ?? "", state.central) : UNKNOWN_TEXT)}</p>
        {version !== null && <UpgradeChecks key={hostId} hostId={hostId} />}
        <OneCommand hostId={hostId} source={command} />
        {version !== null && (
          <p className="t-secondary" data-testid="upgrade-expect">
            {withCode(expectText(hostId, version))}
          </p>
        )}
        {/* React compares the prop, not the element, so what an admin opened or closed stays so. */}
        <details className="adm-fold" open={noCommand}>
          <summary>Upgrade by hand, with a pack from the central host</summary>
          <div className="adm-form" style={{ marginTop: "var(--s-3)" }}>
            {version === null ? <p data-testid="upgrade-no-central">{withCode(NO_CENTRAL)}</p> : <PackSteps hostId={hostId} central={version} />}
          </div>
        </details>
      </div>
    </section>
  );
}

/**
 * `L2-M5-W24` D4, D10: the same command where the versions may be equal. It always makes a new
 * container, which reads the identity on disk, and so it is also the way on when a rotation's agent
 * has not been seen to restart.
 */
export function RestartAgent({ hostId, enrollment }: { hostId: string; enrollment: AdminHostList["enrollment"] }): React.JSX.Element {
  const titleId = useId();
  return (
    <section className="section" data-testid="restart-agent" aria-labelledby={titleId}>
      <div className="group-title t-section" id={titleId}>
        Restart the agent
      </div>
      <div className="card card--pad adm-form">
        <p className="t-secondary">This restarts the agent with the identity stored on the host. It also installs the central stack’s version and keeps the host’s settings.</p>
        <OneCommand hostId={hostId} source={{ kind: "ready", enrollment }} />
      </div>
    </section>
  );
}

/** The one command, or why there is none (`L2-M5-W24` D13). An address that is not on the certificate still works: curl checks the pin. */
function OneCommand({ hostId, source }: { hostId: string; source: UpgradeCommandSource }): React.JSX.Element {
  const insecure = useInsecureOrigin();
  if (source.kind === "loading") return <p className="t-secondary">Loading the command…</p>;
  if (source.kind === "failed") return <Banner tone="warn">{`The one command could not be loaded: ${source.reason} The steps below work without it.`}</Banner>;
  const { url, pin, problem } = source.enrollment;
  if (problem === "loopback") return <Banner tone="warn">{withCode(LOOPBACK_TEXT)}</Banner>;
  return (
    <>
      {insecure && <Banner tone="warn">{PLAIN_HTTP_TEXT}</Banner>}
      <p>On this host, in a shell of a user who may use Docker, paste all lines, then press Enter.</p>
      <div data-testid="upgrade-command">
        <CopyBlock text={upgradeCommand({ pin, url, hostId })} copyLabel="Copy the upgrade command" />
      </div>
    </>
  );
}

/** M4's way: a pack built on the central host and copied over (D-374). */
function PackSteps({ hostId, central }: { hostId: string; central: string }): React.JSX.Element {
  const steps = renderUpgradeSteps(hostId, central);
  return (
    <>
      <Banner tone="info">{steps.note}</Banner>
      <span className="t-body-strong">On the central host, from the repository root</span>
      <div data-testid="upgrade-central-steps">
        <CopyBlock text={lines(steps.central)} copyLabel="Copy the central host’s commands" />
      </div>
      <p className="t-footnote">
        {withCode(
          "Replace `<state>` with the state directory (`.hostctl` by default) and `<remote>` with the host as `user@host` before you run the copy: a placeholder left in fails before anything runs.",
        )}
      </p>
      <p className="t-footnote">
        {withCode(`The pack goes into \`~/${hostId}\`, the bundle directory by the runbook’s convention. If this host keeps its bundle elsewhere, change the path in both the copy and the \`cd\`.`)}
      </p>
      <p className="t-footnote">
        {withCode(
          `Build the pack right after upgrading the central host, from the same tree: the last line of \`make agent-upgrade-pack\` then names \`${central}\`. If it names another version, the tree has changed since the central host was upgraded.`,
        )}
      </p>

      <span className="t-body-strong">{withCode(`On this host, in \`~/${hostId}\``)}</span>
      <div data-testid="upgrade-remote-steps">
        <CopyBlock text={lines(steps.remote)} copyLabel="Copy this host’s commands" />
      </div>
      <p className="t-secondary">{withCode("The log shows `nats connected`.")}</p>
    </>
  );
}

type Check<T> = { status: "loading" } | { status: "done"; outcome: T };
type Notice = { kind: "loading" } | { kind: "warn" } | { kind: "quiet" } | { kind: "unchecked"; reason: string };
type Failure = { ok: false; status: number; code: string };

/** D9: the card's failure words, by code. */
function failureReason(failure: Failure): string {
  if (failure.code === ErrorCode.Unauthenticated || failure.code === ErrorCode.Forbidden || failure.status === 401 || failure.status === 403) return "your session cannot read it";
  if (failure.code === "timeout") return "the server did not answer in time";
  return "it could not be loaded";
}

/** D6: `not_reported` warns; a reported status is quiet; no heartbeat, no row or a failure is "not checked". */
function notice<T>(check: Check<{ ok: true; value: T } | Failure>, statusOf: (value: T) => string | undefined, quiet: readonly string[]): Notice {
  if (check.status === "loading") return { kind: "loading" };
  const outcome = check.outcome;
  if (!outcome.ok) return { kind: "unchecked", reason: failureReason(outcome) };
  const status = statusOf(outcome.value);
  if (status === "not_reported") return { kind: "warn" };
  if (status !== undefined && quiet.includes(status)) return { kind: "quiet" };
  return { kind: "unchecked", reason: NO_HEARTBEAT };
}

/** D5: the two existing admin GETs, once each per mount; keyed by host, so a late answer never crosses hosts. */
function UpgradeChecks({ hostId }: { hostId: string }): React.JSX.Element {
  const [archive, setArchive] = useState<Check<ArchiveStatusOutcome>>({ status: "loading" });
  const [metrics, setMetrics] = useState<Check<MetricsStatusOutcome>>({ status: "loading" });
  useEffect(() => {
    const controller = new AbortController();
    void fetchArchiveStatus(controller.signal).then((outcome) => {
      if (!controller.signal.aborted) setArchive({ status: "done", outcome });
    });
    void fetchMetricsStatus(controller.signal).then((outcome) => {
      if (!controller.signal.aborted) setMetrics({ status: "done", outcome });
    });
    return () => controller.abort();
  }, []);

  const a = notice(archive, (value) => value.hosts.find((row) => row.hostId === hostId)?.collector.status, ["reported"]);
  const m = notice(metrics, (value) => value.hosts.find((row) => row.hostId === hostId)?.publisher.status, ["on", "off"]);
  const unchecked = [a.kind === "unchecked" ? { what: "the archive collector", reason: a.reason } : null, m.kind === "unchecked" ? { what: "the metrics publisher", reason: m.reason } : null].filter((u) => u !== null);
  const first = unchecked[0];

  return (
    <>
      {(a.kind === "loading" || m.kind === "loading") && (
        <p className="t-footnote t-secondary" data-testid="upgrade-checks-loading">
          Checking what this host has reported…
        </p>
      )}
      {a.kind === "warn" && (
        <div className="adm-form" data-testid="upgrade-backfill-warning">
          <Banner tone="warn">
            {withCode(
              "This host has never reported an archive collector: its agent predates the log archive. On its first start the new agent backfills every log line Docker still holds, across up to `LOG_ARCHIVE_MAX_CONTAINERS` containers (64 by default), with no age floor.",
            )}
          </Banner>
          <p className="t-footnote">
            {withCode(
              `Optional, on this host before its commands below: set a floor. These lines change \`agent.env\`, after a backup to \`~/agent.env.bak\`. \`${BACKFILL_FLOOR}\` keeps the last 30 days; any duration from \`1h\` works. If you shortened \`LOGSTORE_RETENTION\`, match it in hours (runbook §9.6).`,
            )}
          </p>
          <div data-testid="upgrade-backfill-line">
            <CopyBlock text={lines(backfillFloorLines(hostId))} copyLabel="Copy the optional backfill floor" />
          </div>
        </div>
      )}
      {m.kind === "warn" && (
        <div data-testid="upgrade-metrics-note">
          <Banner tone="neutral">
            {withCode(
              "This host has never reported a metrics publisher: its agent predates it. After the upgrade it records its containers’ stats history on the central host, every second by default (`METRICS_RESOLUTION`; `0` keeps it off).",
            )}
          </Banner>
        </div>
      )}
      {first !== undefined && (
        <div data-testid="upgrade-checks-unchecked">
          <Banner tone="neutral">
            {`Could not check ${unchecked.map((u) => u.what).join(" or ")} on this host: ${first.reason}. An agent older than the log archive backfills every log line Docker still holds on its first start.`}
          </Banner>
        </div>
      )}
    </>
  );
}
