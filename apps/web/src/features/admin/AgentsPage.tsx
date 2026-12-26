"use client";

/**
 * Hosts & Agents, `/admin/hosts` (`L2-M5-W23`; 🔶17, 🔶19; scope §3.5.3): every host with its status,
 * agent version and last-seen time, pending hosts, **Edit**, **Add Host**, **New token** and
 * **Cancel**.
 *
 * Two sources, one per field (D32): the issuer's list, through the admin relays, says which hosts
 * exist and what each allows; the fleet provider says how they are. Buttons follow the issuer's
 * `actions` (D-400). The page is courtesy: the API refuses everyone but an admin (invariant 11,
 * D31). It never holds a token's text, which lives in the open `EnrollSheet` alone (D19).
 */

import { ArrowUpRight, Ban, KeyRound, Pencil, Plus, RefreshCw, Server } from "lucide-react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useCallback, useEffect, useMemo, useRef, useState, type RefObject } from "react";

import { cancelHost, editHost, listAdminHosts, mayHaveChanged, type HostFailure } from "@/lib/api/adminHosts";
import { ErrorCode, type AdminHost, type AdminHostList } from "@/lib/api/types";
import { useFleet } from "@/lib/fleet/FleetProvider";
import { formatDateTime, formatRelative } from "@/lib/format";
import { useNow } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { Toolbar } from "@/shell/AppShell";
import { IconButton } from "@/ui/controls";
import { AgentVersionBadge, Badge, Banner, HostBadge, SkeletonRows } from "@/ui/feedback";
import { Confirm, Sheet } from "@/ui/overlay";

import { UpgradePanel } from "../hosts/UpgradePanel";
import { withCode } from "../settings/McpTokenReveal";
import { EnrollSheet, useInsecureOrigin, useReturnFocus, type EnrollMode } from "./EnrollSheet";
import {
  ADMINS_ONLY,
  changeFailureText,
  failureText,
  isManagedByCentral,
  isPending,
  isReporting,
  losesAccess,
  notesOf,
  offersNewToken,
  PLAIN_HTTP_TEXT,
  PROBLEM_TEXT,
  rowsOf,
  stateBadge,
  type HostRow,
} from "./hostRows";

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
type OpenSheet = { kind: "enroll"; mode: EnrollMode; enrollment: AdminHostList["enrollment"]; tokenTtlSeconds: number } | { kind: "edit"; host: AdminHost };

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
  const [notice, setNotice] = useState<string | null>(null);
  const [sheet, setSheet] = useState<OpenSheet | null>(null);
  const [cancelling, setCancelling] = useState<AdminHost | null>(null);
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
  const cancel = async (host: AdminHost): Promise<void> => {
    setNotice(null);
    setPending((ids) => new Set(ids).add(host.hostId));
    const outcome = await cancelHost(host.hostId);
    setPending((ids) => {
      const next = new Set(ids);
      next.delete(host.hostId);
      return next;
    });
    if (outcome.ok || outcome.code === ErrorCode.NotFound) {
      editHosts((hosts) => hosts.filter((each) => each.hostId !== host.hostId));
    } else if (losesAccess(outcome)) {
      loseAccess(outcome);
    } else {
      setNotice(changeFailureText(outcome));
      if (outcome.code === ErrorCode.NotPending || mayHaveChanged(outcome)) reload();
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
              onEdit={(host) => {
                setNotice(null);
                setSheet({ kind: "edit", host });
              }}
              onNewToken={(host) => openEnroll({ kind: "token", host })}
              onCancel={setCancelling}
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
      <Confirm
        open={cancelling !== null}
        onClose={() => setCancelling(null)}
        onConfirm={() => {
          if (cancelling !== null) void cancel(cancelling);
        }}
        icon={
          <span className="tile tile--lg tile--red">
            <Ban />
          </span>
        }
        title={`Cancel adding “${cancelling?.name ?? ""}”?`}
        body="Its token stops working at once. Nothing on the machine changes."
        confirmLabel="Cancel host"
        dismissLabel="Keep it"
        destructive
      />
    </>
  );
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
  onEdit: (host: AdminHost) => void;
  onNewToken: (host: AdminHost) => void;
  onCancel: (host: AdminHost) => void;
};

function HostDetails({ row, busy, canEnroll, onEdit, onNewToken, onCancel }: HostDetailsProps): React.JSX.Element {
  const { admin, live } = row;
  const registered = !isPending(row);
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
          {admin !== null && offersNewToken(admin) && (
            <button type="button" className="btn" disabled={busy || !canEnroll} onClick={() => onNewToken(admin)}>
              <KeyRound />
              New token
            </button>
          )}
          {admin?.actions.includes("cancel") && (
            <button type="button" className="btn btn--danger" disabled={busy} onClick={() => onCancel(admin)}>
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
            <div className="adm-form" style={{ marginTop: "var(--s-4)" }} data-testid="host-notes">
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
      {/* D-376: one host at a time. D7: the central server's own agents have no remote directory to upgrade. */}
      {registered && admin !== null && !isManagedByCentral(admin) && <UpgradePanel key={row.hostId} hostId={row.hostId} agentVersion={live?.agentVersion ?? null} />}
    </>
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
