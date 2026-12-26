"use client";

/**
 * Hosts & Agents, `/admin/hosts` (`L2-M5-W23`, `L2-M5-W24`; 🔶17, 🔶19; scope §3.5.3): every host with
 * its status, agent version and last-seen time, pending hosts, **Edit**, **Add Host**, **New token**,
 * **Cancel**, **Rotate** with **Finish**, and **Remove** with the command that cleans up its machine.
 *
 * Two sources, one per field (D32): the issuer's list, through the admin relays, says which hosts
 * exist and what each allows; the fleet provider says how they are. Buttons follow the issuer's
 * `actions` (D-400). The page is courtesy: the API refuses everyone but an admin (invariant 11,
 * D31). It never holds a token's text, which lives in the open `EnrollSheet` or `RotateSheet` alone
 * (D19).
 */

import { ArrowUpRight, Ban, Check, KeyRound, Pencil, Plus, RefreshCw, Server, Trash2 } from "lucide-react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useCallback, useEffect, useId, useMemo, useRef, useState, type ReactNode, type RefObject } from "react";

import { cancelHost, editHost, finishRotation, listAdminHosts, mayHaveChanged, removeHost, type HostFailure } from "@/lib/api/adminHosts";
import { ErrorCode, type AdminHost, type AdminHostList } from "@/lib/api/types";
import { useFleet } from "@/lib/fleet/FleetProvider";
import { formatDateTime, formatRelative } from "@/lib/format";
import { useInsecureOrigin, useNow } from "@/lib/hooks";
import { cleanupCommand } from "@/lib/installCommand";
import { useSession } from "@/lib/session";
import { Toolbar } from "@/shell/AppShell";
import { IconButton } from "@/ui/controls";
import { AgentVersionBadge, Badge, Banner, HostBadge, SkeletonRows } from "@/ui/feedback";
import { Confirm, Sheet } from "@/ui/overlay";

import { RestartAgent, UpgradePanel } from "../hosts/UpgradePanel";
import { CopyBlock, withCode } from "../settings/McpTokenReveal";
import { EnrollSheet, useReturnFocus, type EnrollMode } from "./EnrollSheet";
import {
  actionFailureText,
  ADMINS_ONLY,
  buttonsOf,
  changeFailureText,
  failureText,
  finishHeldBack,
  isManagedByCentral,
  isPending,
  isReporting,
  losesAccess,
  notesOf,
  PLAIN_HTTP_TEXT,
  PROBLEM_TEXT,
  RETIRED_FILE_TEXT,
  rowsOf,
  stateBadge,
  type ButtonState,
  type HostRow,
} from "./hostRows";
import { RotateSheet } from "./RotateSheet";

const TITLE = "Hosts & Agents";

export function AgentsPage(): React.JSX.Element {
  const { can } = useSession();
  return can("admin") ? <HostsAdmin /> : <NoAccess />;
}

/** D31: one line instead of the page, and nothing is requested. */
function NoAccess({ failure }: { failure?: HostFailure }): React.JSX.Element {
  const { signOut } = useSession();
  return (
    <>
      <Toolbar title={TITLE} />
      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <h1 className="t-title1">{TITLE}</h1>
          </div>
          <div className="row row-3">
            <p role="alert">{failure === undefined ? ADMINS_ONLY : failureText(failure)}</p>
            {failure?.code === ErrorCode.Unauthenticated && (
              <button type="button" className="btn" onClick={() => void signOut()}>
                Sign in
              </button>
            )}
          </div>
        </div>
      </div>
    </>
  );
}

type Loaded = { status: "loading" } | { status: "ready"; list: AdminHostList } | { status: "error"; failure: HostFailure };
type OpenSheet =
  | { kind: "enroll"; mode: EnrollMode; enrollment: AdminHostList["enrollment"]; tokenTtlSeconds: number } | { kind: "edit"; host: AdminHost }
  | { kind: "rotate"; host: AdminHost; restart: boolean; enrollment: AdminHostList["enrollment"] }
  | { kind: "removed"; host: AdminHost; retired: boolean };
/** What `Confirm` asks about. It is mounted only while it asks, so that it takes the focus after a closing sheet has given it back. */
type Asking = { action: "cancel" | "finish" | "remove"; host: AdminHost };

function HostsAdmin(): React.JSX.Element {
  useNow(5_000); // relative times
  const router = useRouter();
  const fleet = useFleet();
  const live = useMemo(() => fleet.hosts.map((entry) => entry.host), [fleet]);
  const insecure = useInsecureOrigin();

  const [loaded, setLoaded] = useState<Loaded>({ status: "loading" });
  const [generation, setGeneration] = useState(0);
  const [answered, setAnswered] = useState(-1);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [notice, setNotice] = useState<ReactNode>(null);
  const [sheet, setSheet] = useState<OpenSheet | null>(null);
  const [asking, setAsking] = useState<Asking | null>(null);
  const [pending, setPending] = useState<ReadonlySet<string>>(() => new Set());
  const heading = useRef<HTMLHeadingElement | null>(null);

  const reload = useCallback(() => setGeneration((n) => n + 1), []);

  // What a late answer needs to know, without making it a reason to ask again.
  const latest = useRef({ router, live, enrolling: false });
  useEffect(() => {
    latest.current = { router, live, enrolling: sheet?.kind === "enroll" };
  });

  /** D11: however many reasons one tick brings, the layout is asked for its host list once. */
  const refreshing = useRef(false);
  const refreshFleet = useCallback(() => {
    if (refreshing.current) return;
    refreshing.current = true;
    queueMicrotask(() => {
      refreshing.current = false;
      latest.current.router.refresh();
    });
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    void listAdminHosts(controller.signal).then((outcome) => {
      if (controller.signal.aborted) return;
      setAnswered(generation);
      if (!outcome.ok) {
        setLoaded({ status: "error", failure: outcome });
        return;
      }
      setLoaded({ status: "ready", list: outcome.value });
      // D32: once per loaded list, a registered host the fleet lacks brings the fleet up to date. The open sheet does its own.
      const { live: known, enrolling } = latest.current;
      if (!enrolling && outcome.value.hosts.some((host) => host.state !== "pending" && !known.some((member) => member.hostId === host.hostId))) refreshFleet();
    });
    return () => controller.abort();
  }, [generation, refreshFleet]);

  const editHosts = useCallback(
    (edit: (hosts: AdminHost[]) => AdminHost[]) => setLoaded((state) => (state.status === "ready" ? { status: "ready", list: { ...state.list, hosts: edit(state.list.hosts) } } : state)),
    [],
  );

  /** D31: the page becomes one line, and an open sheet goes with it. */
  const loseAccess = useCallback((failure: HostFailure) => {
    setSheet(null);
    setLoaded({ status: "error", failure });
  }, []);

  const openEnroll = (mode: EnrollMode): void => {
    if (loaded.status !== "ready") return;
    setNotice(null);
    setSheet({ kind: "enroll", mode, enrollment: loaded.list.enrollment, tokenTtlSeconds: loaded.list.tokenTtlSeconds });
  };

  const enrollFailed = (failure: HostFailure, mode: EnrollMode): void => {
    if (losesAccess(failure)) loseAccess(failure);
    // The row a token was asked for may be stale: the issuer's 404 or 409 says so (R9).
    else if (mayHaveChanged(failure) || (mode.kind === "token" && (failure.status === 404 || failure.status === 409))) reload();
  };

  const save = async (host: AdminHost, name: string, description: string): Promise<HostFailure | null> => {
    const outcome = await editHost(host.hostId, { name, description });
    if (outcome.ok) {
      editHosts((hosts) => hosts.map((each) => (each.hostId === host.hostId ? outcome.value : each)));
      setSheet(null);
      return null;
    }
    if (losesAccess(outcome)) {
      loseAccess(outcome);
      return null;
    }
    if (outcome.code === ErrorCode.NotFound) {
      setSheet(null);
      setNotice(failureText(outcome));
      reload();
      return null;
    }
    if (mayHaveChanged(outcome)) reload();
    return outcome;
  };

  /** `Confirm` closes at once; the host's buttons carry the pending state until the answer. */
  const change = async <T,>(host: AdminHost, call: (hostId: string) => Promise<T>): Promise<T> => {
    setNotice(null);
    setPending((ids) => new Set(ids).add(host.hostId));
    const outcome = await call(host.hostId);
    setPending((ids) => {
      const next = new Set(ids);
      next.delete(host.hostId);
      return next;
    });
    return outcome;
  };

  const cancel = async (host: AdminHost): Promise<void> => {
    const outcome = await change(host, cancelHost);
    if (outcome.ok || outcome.code === ErrorCode.NotFound) {
      editHosts((hosts) => hosts.filter((each) => each.hostId !== host.hostId));
    } else if (losesAccess(outcome)) {
      loseAccess(outcome);
    } else {
      setNotice(changeFailureText(outcome));
      if (outcome.code === ErrorCode.NotPending || mayHaveChanged(outcome)) reload();
    }
  };

  /** The row may be stale (404, 409), or changed although the call failed. Nothing is repeated by itself (D-422). */
  const reloadAfter = (failure: HostFailure): void => {
    if (failure.status === 404 || failure.status === 409 || mayHaveChanged(failure)) reload();
  };

  const finish = async (host: AdminHost): Promise<void> => {
    const outcome = await change(host, finishRotation);
    if (outcome.ok) {
      editHosts((hosts) => hosts.map((each) => (each.hostId === host.hostId ? outcome.value.host : each)));
      setNotice(
        <>
          The rotation of “{host.name}” is finished. Only the new identity works.{outcome.value.retiredFile !== "" && <> {withCode(RETIRED_FILE_TEXT)}</>}
        </>,
      );
    } else if (losesAccess(outcome)) {
      loseAccess(outcome);
    } else {
      // D23: what a repeat answers once it is done, so not an error.
      setNotice(outcome.code === ErrorCode.NoRotation ? `No rotation of “${host.name}” is waiting any more. The list was loaded again.` : actionFailureText(outcome));
      reloadAfter(outcome);
    }
  };

  /** D23: a 404 is the answer to a repeat that had already succeeded, so it counts as removed. */
  const remove = async (host: AdminHost): Promise<void> => {
    const outcome = await change(host, removeHost);
    if (outcome.ok || outcome.code === ErrorCode.NotFound) {
      editHosts((hosts) => hosts.filter((each) => each.hostId !== host.hostId));
      setSheet({ kind: "removed", host, retired: outcome.ok && outcome.value.retiredFile !== "" });
    } else if (losesAccess(outcome)) {
      loseAccess(outcome);
    } else {
      const open = mayHaveChanged(outcome) && outcome.changed !== true;
      setNotice(`${actionFailureText(outcome)}${open ? " If the host is no longer listed, it is removed; runbook §5 has the cleanup for its machine." : ""}`);
      reloadAfter(outcome);
    }
  };

  if (loaded.status === "error" && losesAccess(loaded.failure)) return <NoAccess failure={loaded.failure} />;

  const reloading = answered !== generation;
  const list = loaded.status === "ready" ? loaded.list : null;
  const rows = loaded.status === "loading" ? [] : rowsOf(list?.hosts ?? null, live);
  const selected = rows.find((row) => row.hostId === selectedId);
  const registered = rows.filter((row) => !isPending(row));
  const waiting = rows.length - registered.length;
  const problem = list?.enrollment.problem ?? "";
  const canEnroll = list !== null && problem === "";

  return (
    <>
      <Toolbar title={TITLE} subtitle={loaded.status === "loading" ? undefined : `${registered.filter(isReporting).length} of ${registered.length} agents reporting${waiting === 0 ? "" : ` · ${waiting} pending`}`}>
        <IconButton label="Reload" aria-busy={reloading} onClick={reload}>
          <RefreshCw className={reloading ? "spin" : undefined} />
        </IconButton>
        <button type="button" className="btn btn--primary" disabled={!canEnroll} onClick={() => openEnroll({ kind: "add" })}>
          <Plus />
          Add Host
        </button>
      </Toolbar>

      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col">
              <h1 className="t-title1" ref={heading} tabIndex={-1}>
                {TITLE}
              </h1>
              <p className="page__lede">Each Docker host runs one agent. The agent only connects out to the central server, so a host needs no open port.</p>
            </div>
          </div>

          {insecure && <PageBanner tone="warn">{PLAIN_HTTP_TEXT}</PageBanner>}
          {problem !== "" && <PageBanner tone="warn">{PROBLEM_TEXT[problem]}</PageBanner>}
          {loaded.status === "error" && (
            <PageBanner tone="error" action={{ label: "Try again", onClick: reload }}>
              {failureText(loaded.failure)}
            </PageBanner>
          )}
          {notice !== null && (
            <PageBanner tone="info" action={{ label: "Dismiss", onClick: () => setNotice(null) }}>
              {notice}
            </PageBanner>
          )}

          <div className="card adm-table-card">
            {loaded.status === "loading" ? <SkeletonRows rows={3} /> : <HostTable rows={rows} selectedId={selectedId} onToggle={(hostId) => setSelectedId((current) => (current === hostId ? null : hostId))} />}
          </div>
          {loaded.status !== "loading" && selected === undefined && <p className="group-note">{rows.length === 0 ? "No hosts yet." : "Select a host for its details and actions."}</p>}

          {selected !== undefined && (
            <HostDetails
              key={selected.hostId}
              row={selected}
              busy={pending.has(selected.hostId)}
              canEnroll={canEnroll}
              enrollment={list?.enrollment ?? null}
              onEdit={(host) => {
                setNotice(null);
                setSheet({ kind: "edit", host });
              }}
              onNewToken={(host) => {
                if (host.state === "pending") {
                  openEnroll({ kind: "token", host });
                } else if (list !== null) {
                  setNotice(null);
                  setSheet({ kind: "rotate", host, restart: buttonsOf(host).token.restart, enrollment: list.enrollment });
                }
              }}
              onAsk={(action, host) => setAsking({ action, host })}
            />
          )}
        </div>
      </div>

      {sheet?.kind === "enroll" && (
        <EnrollSheet
          mode={sheet.mode}
          enrollment={sheet.enrollment}
          tokenTtlSeconds={sheet.tokenTtlSeconds}
          fallbackFocus={heading}
          onClose={(hostId) => {
            setSheet(null);
            if (hostId === null) return;
            setSelectedId(hostId);
            reload();
          }}
          onFailure={enrollFailed}
          onAlreadyEnrolled={(host) => {
            setSheet(null);
            setNotice(`“${host.name}” has enrolled in the meantime and needs no token. The list was loaded again.`);
            reload();
          }}
          onEnrolled={() => {
            refreshFleet();
            reload();
          }}
          onReporting={refreshFleet}
        />
      )}
      {sheet?.kind === "edit" && <EditSheet host={sheet.host} fallbackFocus={heading} onClose={() => setSheet(null)} onSave={save} />}
      {sheet?.kind === "rotate" && (
        <RotateSheet
          host={sheet.host}
          restart={sheet.restart}
          enrollment={sheet.enrollment}
          fallbackFocus={heading}
          onClose={() => {
            setSheet(null);
            reload();
          }}
          onFailure={(failure) => {
            if (losesAccess(failure)) loseAccess(failure);
            else reloadAfter(failure);
          }}
          onNotRotating={() => {
            setSheet(null);
            setNotice(`“${sheet.host.name}” has changed in the meantime, so its new token is not shown. The list was loaded again.`);
            reload();
          }}
          onList={(fresh) => setLoaded({ status: "ready", list: fresh })}
          onFinish={(host) => {
            setSheet(null);
            setAsking({ action: "finish", host });
          }}
        />
      )}
      {sheet?.kind === "removed" && (
        <CleanupSheet
          host={sheet.host}
          retired={sheet.retired}
          fallbackFocus={heading}
          onClose={() => {
            setSheet(null);
            refreshFleet(); // D25: at the answer, the backend's registry could still hold the host
          }}
        />
      )}
      {asking !== null && (
        <Confirm
          open
          onClose={() => setAsking(null)}
          onConfirm={() => void { cancel, finish, remove }[asking.action](asking.host)}
          icon={<span className="tile tile--lg tile--red">{asking.action === "cancel" ? <Ban /> : asking.action === "finish" ? <KeyRound /> : <Trash2 />}</span>}
          {...questionOf(asking)}
          destructive
        />
      )}
    </>
  );
}

/** What a confirmation says: which host, and what cannot be undone (EB 6; D27). */
function questionOf({ action, host }: Asking): { title: string; body: string; confirmLabel: string; dismissLabel: string } {
  switch (action) {
    case "cancel":
      return { title: `Cancel adding “${host.name}”?`, body: "Its token stops working at once. Nothing on the machine changes.", confirmLabel: "Cancel host", dismissLabel: "Keep it" };
    case "finish":
      return {
        title: `Finish the rotation of “${host.name}”?`,
        body: host.rotation?.previousRevoked
          ? "The old identity is already revoked. This completes the rotation."
          : `The old identity is revoked at once and cannot be restored. If the agent still uses it, the host is cut off. Finish only if the command on the host ended with “host ${host.hostId} is connected”. If the host is cut off all the same, use Rotate to give it a new identity.`,
        confirmLabel: "Finish",
        dismissLabel: "Not yet",
      };
    case "remove":
      return {
        title: `Remove “${host.name}”?`,
        body: `${host.hostId} is cut off within seconds and cannot reconnect. Its stored logs and metrics can no longer be read or deleted in the app. If you want a removed container’s history deleted, do that before you remove the host (runbook §9.7). This cannot be undone.`,
        confirmLabel: "Remove host",
        dismissLabel: "Keep it",
      };
  }
}

function PageBanner(props: React.ComponentProps<typeof Banner>): React.JSX.Element {
  return (
    <div className="adm-banner-round" style={{ margin: "0 0 var(--s-4)" }}>
      <Banner {...props} />
    </div>
  );
}

/** A registered host's live status, or "Pending", and beside it whatever is unfinished, each in words. */
function RowStatus({ row }: { row: HostRow }): React.JSX.Element {
  const unfinished = row.admin === null ? null : stateBadge(row.admin);
  return (
    <span className="row" style={{ flexWrap: "wrap" }}>
      {isPending(row) ? <Badge>Pending</Badge> : <HostBadge status={row.live?.status ?? "unknown"} reasons={row.live?.reasons} />}
      {unfinished !== null && <Badge tone="orange">{unfinished}</Badge>}
    </span>
  );
}

/** The version and its badge. No badge without a live record: there is nothing to compare yet. */
function RowVersion({ row }: { row: HostRow }): React.JSX.Element {
  return (
    <span className="row adm-nowrap">
      <span className="t-num">{row.live?.agentVersion ?? "—"}</span>
      {row.live !== null && <AgentVersionBadge agentVersion={row.live.agentVersion} />}
    </span>
  );
}

const lastSeen = (row: HostRow): string => (row.live === null ? "—" : formatRelative(row.live.lastSeenAt));

function HostTable({ rows, selectedId, onToggle }: { rows: HostRow[]; selectedId: string | null; onToggle: (hostId: string) => void }): React.JSX.Element {
  return (
    <table className="table table--hover">
      <thead>
        <tr>
          <th>Host</th>
          <th>Status</th>
          <th>Agent version</th>
          <th>Last seen</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={row.hostId} data-testid="host-row" className={row.hostId === selectedId ? "is-selected" : ""} onClick={() => onToggle(row.hostId)}>
            <td>
              <div className="adm-cell-2">
                {/* The keyboard's way in; its click bubbles to the row's handler. */}
                <button type="button" className="t-body-strong t-truncate" style={{ alignSelf: "flex-start", maxWidth: "100%" }} aria-expanded={row.hostId === selectedId}>
                  {row.name}
                </button>
                <span className="inline-id t-truncate">{row.hostId}</span>
              </div>
            </td>
            <td>
              <RowStatus row={row} />
            </td>
            <td>
              <RowVersion row={row} />
            </td>
            <td className="adm-muted-cell">{lastSeen(row)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function tokenText(host: AdminHost): string | null {
  if (host.token === null) return host.state === "pending" ? "None" : null;
  const kind = host.token.kind === "enroll" ? "Enrollment" : "Rotation";
  return `${kind}, ${host.token.expired ? "expired" : `valid until ${formatDateTime(host.token.expiresAt)}`}`;
}

type HostDetailsProps = {
  row: HostRow;
  busy: boolean;
  canEnroll: boolean;
  /** `null` only while there is no admin list, and then `row.admin` is `null` too. */
  enrollment: AdminHostList["enrollment"] | null;
  onEdit: (host: AdminHost) => void;
  /** Rotate too: the same action of the issuer. */
  onNewToken: (host: AdminHost) => void;
  onAsk: (action: Asking["action"], host: AdminHost) => void;
};

function HostDetails({ row, busy, canEnroll, enrollment, onEdit, onNewToken, onAsk }: HostDetailsProps): React.JSX.Element {
  const { admin, live } = row;
  const registered = !isPending(row);
  const shown = admin === null ? null : buttonsOf(admin);
  const notesId = useId();
  const reason = (state: ButtonState): string | undefined => (state === "off" ? notesId : undefined); // D8
  const token = admin === null ? null : tokenText(admin);
  return (
    <>
      <section className="card adm-inspector" aria-label={`${row.name} details`}>
        <div className="adm-inspector__head">
          <span className="tile tile--lg tile--ink">
            <Server />
          </span>
          <div className="col grow">
            <h2 className="t-title3 t-truncate">{row.name}</h2>
            <span className="inline-id t-truncate">{row.hostId}</span>
          </div>
          {live !== null && (
            <Link className="btn" href={`/hosts/${row.hostId}`}>
              <ArrowUpRight />
              View Containers
            </Link>
          )}
          {admin?.actions.includes("edit") && (
            <button type="button" className="btn" disabled={busy} onClick={() => onEdit(admin)}>
              <Pencil />
              Edit
            </button>
          )}
          {admin !== null && shown !== null && shown.token.state !== "absent" && (
            <button type="button" className="btn" disabled={busy || !canEnroll || shown.token.state === "off"} aria-describedby={reason(shown.token.state)} onClick={() => onNewToken(admin)}>
              <KeyRound />
              {shown.token.label}
            </button>
          )}
          {admin !== null && shown !== null && shown.finish !== "absent" && (
            <button type="button" className={`btn ${shown.finish === "on" ? "btn--primary" : ""}`} disabled={busy || shown.finish === "off"} aria-describedby={reason(shown.finish)} onClick={() => onAsk("finish", admin)}>
              <Check />
              Finish
            </button>
          )}
          {admin !== null && shown !== null && shown.remove !== "absent" && (
            <button type="button" className="btn btn--danger" disabled={busy || shown.remove === "off"} aria-describedby={reason(shown.remove)} onClick={() => onAsk("remove", admin)}>
              <Trash2 />
              Remove
            </button>
          )}
          {admin?.actions.includes("cancel") && (
            <button type="button" className="btn btn--danger" disabled={busy} onClick={() => onAsk("cancel", admin)}>
              Cancel
            </button>
          )}
        </div>

        <div className="adm-inspector__body">
          <div className="adm-inspector__col">
            <h3 className="t-section">Identity</h3>
            <dl className="adm-kv">
              <dt>Host ID</dt>
              <dd className="inline-id">{row.hostId}</dd>
              <dt>Description</dt>
              <dd>{row.description === "" ? "—" : row.description}</dd>
              {registered && (
                <>
                  <dt>Agent ID</dt>
                  <dd className="inline-id">{live?.agentId ?? "—"}</dd>
                </>
              )}
              {registered && admin !== null && (
                <>
                  <dt>Identity issued</dt>
                  <dd>{formatDateTime(admin.identityIssuedAt)}</dd>
                  <dt>Key</dt>
                  <dd>{admin.holdsOwnKey ? "Made on the host. Central has only the public half." : "Made on the central server, delivered in a bundle."}</dd>
                </>
              )}
            </dl>
          </div>
          <div className="adm-inspector__col">
            <h3 className="t-section">Status</h3>
            <dl className="adm-kv">
              <dt>Status</dt>
              <dd>
                <RowStatus row={row} />
              </dd>
              <dt>Agent version</dt>
              <dd>
                <RowVersion row={row} />
              </dd>
              <dt>Last seen</dt>
              <dd>{lastSeen(row)}</dd>
              {token !== null && (
                <>
                  <dt>Token</dt>
                  <dd>{token}</dd>
                </>
              )}
            </dl>
            <div className="adm-form" style={{ marginTop: "var(--s-4)" }} id={notesId} data-testid="host-notes">
              {notesOf(row).map((note) => (
                <p key={note.text}>
                  {withCode(note.text)}
                  {note.code !== undefined && (
                    <>
                      {" "}
                      <span data-testid="cli-hint">{note.code}</span>
                    </>
                  )}
                </p>
              ))}
            </div>
          </div>
        </div>
      </section>
      {/* D-376: one host at a time. The central server's own agents have no remote directory to upgrade. */}
      {registered && admin !== null && enrollment !== null && !isManagedByCentral(admin) && <HostCommand host={admin} agentVersion={live?.agentVersion ?? null} enrollment={enrollment} />}
    </>
  );
}

/** `L2-M5-W24` D10: one upgrade command on screen at a time, and none for a host whose identity is revoked. */
function HostCommand({ host, agentVersion, enrollment }: { host: AdminHost; agentVersion: string | null; enrollment: AdminHostList["enrollment"] }): React.JSX.Element | null {
  if (host.state === "removal_interrupted") return null;
  if (finishHeldBack(host)) return <RestartAgent hostId={host.hostId} enrollment={enrollment} />;
  return <UpgradePanel key={host.hostId} hostId={host.hostId} agentVersion={agentVersion} command={{ kind: "ready", enrollment }} />;
}

/** After a removal: the one command for the removed host's machine (D15, D17, D18). The page runs nothing there. */
function CleanupSheet({ host, retired, fallbackFocus, onClose }: { host: AdminHost; retired: boolean; fallbackFocus: RefObject<HTMLElement | null>; onClose: () => void }): React.JSX.Element {
  useReturnFocus(fallbackFocus);
  const elsewhere =
    `The files are in \`~/${host.hostId}\` unless the agent was installed elsewhere; the install command’s last line named the directory. In that case change ` +
    "`~/${H:?}` and `~/$H`. A message that an image does not exist is harmless: `:previous` exists only after an upgrade.";
  return (
    <Sheet
      open
      onClose={onClose}
      size="wide"
      title={`“${host.name}” is removed`}
      footer={
        <button type="button" className="btn btn--primary" autoFocus onClick={onClose}>
          Done
        </button>
      }
    >
      <div className="adm-form">
        <p>
          Its identity is revoked and it cannot reconnect. On its machine, paste this to stop the agent and delete its files and images. Until then the agent keeps restarting and is refused each time.
        </p>
        <div>
          <CopyBlock text={cleanupCommand(host.hostId)} copyLabel="Copy the cleanup command" />
        </div>
        <p className="t-footnote t-secondary">{withCode(elsewhere)}</p>
        {!host.holdsOwnKey && <p className="t-footnote t-secondary">{withCode(`On the central server, also delete \`<state>/bundles/${host.hostId}\` if it is there (runbook §5).`)}</p>}
        {retired && <p className="t-footnote t-secondary">{withCode(RETIRED_FILE_TEXT)}</p>}
      </div>
    </Sheet>
  );
}

function EditSheet({
  host,
  fallbackFocus,
  onClose,
  onSave,
}: {
  host: AdminHost;
  fallbackFocus: RefObject<HTMLElement | null>;
  onClose: () => void;
  onSave: (host: AdminHost, name: string, description: string) => Promise<HostFailure | null>;
}): React.JSX.Element {
  const [name, setName] = useState(host.name);
  const [description, setDescription] = useState(host.description);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<HostFailure | null>(null);
  useReturnFocus(fallbackFocus);

  const submit = async (): Promise<void> => {
    setBusy(true);
    setFailure(null);
    const result = await onSave(host, name.trim(), description.trim());
    setBusy(false);
    setFailure(result);
  };
  const close = (): void => {
    if (!busy) onClose();
  };

  return (
    <Sheet
      open
      onClose={close}
      title="Edit host"
      subtitle={host.hostId}
      footer={
        <>
          <button type="button" className="btn" disabled={busy} onClick={close}>
            Cancel
          </button>
          <button type="button" className="btn btn--primary" disabled={busy || name.trim() === ""} onClick={() => void submit()}>
            {busy ? "Saving…" : "Save"}
          </button>
        </>
      }
    >
      <div className="adm-form">
        <label className="field">
          <span className="field__label">Name</span>
          <input className="input" autoFocus value={name} disabled={busy} spellCheck={false} onChange={(e) => setName(e.target.value)} />
        </label>
        <label className="field">
          <span className="field__label">Description</span>
          <input className="input" value={description} disabled={busy} onChange={(e) => setDescription(e.target.value)} />
        </label>
        <p className="field__hint">Other screens show the new name after they reload.</p>
        {failure !== null && (
          <p className="field__hint adm-hint--error" role="alert">
            {changeFailureText(failure)}
          </p>
        )}
      </div>
    </Sheet>
  );
}
