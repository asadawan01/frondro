"use client";

/**
 * Settings' MCP ACCESS section (`L1-M7-W16`, 🔶21 (3a); scope §3.5.10): one of the three Settings
 * cards that are not browser-local (with `ArchiveStatusCard`, `L1-M9-W21`, and `MetricsStatusCard`, `L2-M2-W03`). SettingsPage mounts it only when `can("admin")`; the backend still judges
 * every call, so a 403 here is one line, not a crash (D15).
 *
 * It is fed only by the admin relays (`mcpTokens.ts`): the list is fetched once on mount and every
 * reply is merged, never reloaded (D16). A new token's secret goes into one state value and
 * straight to the reveal, and Done drops it (D20).
 */

import { CircleCheck, Clock, Copy, Trash2 } from "lucide-react";
import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react";

import { createMcpToken, deleteMcpToken, listMcpTokens, redateMcpToken, type McpFailure } from "@/lib/api/mcpTokens";
import { ErrorCode, type McpToken } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
import { useNow } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { IconButton, Segmented } from "@/ui/controls";
import { Badge, Banner } from "@/ui/feedback";
import { Confirm, Sheet } from "@/ui/overlay";

import { DEFAULT_PRESET_DAYS, EXPIRY_PRESET_DAYS, MCP_TOKEN_LIMIT, dateBounds, expiryFor, isExpired, localDate, mcpEndpoint, normalizeLabel, type ExpiryChoice, type PresetDays } from "./mcpAccess";
import { COPY_UNAVAILABLE, McpTokenReveal, copyOrSelect } from "./McpTokenReveal";

const DAY_MS = 86_400_000;

const LABEL_RULE = "A label is 1–64 letters, digits, spaces, dots, underscores or hyphens.";
const LIMIT_TEXT = "20 tokens is the limit, expired ones included. Delete one to create another.";
const GONE_TEXT = "That token no longer exists.";

/** §6.4: the one place a failure becomes words. Never the body, never the token. */
function failureText(failure: McpFailure): string {
  switch (failure.code) {
    case ErrorCode.InvalidLabel:
      return LABEL_RULE;
    case ErrorCode.InvalidExpiry:
      return "The expiry must be 1 hour to 90 days from now. Check this computer’s clock.";
    case ErrorCode.TooManyTokens:
      return LIMIT_TEXT;
    case ErrorCode.TokenNotFound:
      return GONE_TEXT;
    case ErrorCode.BadRequest:
    case ErrorCode.UnsupportedMediaType:
    case "bad_body":
      return "The server could not read that request.";
    case ErrorCode.Unauthenticated:
      return "Your session has ended. Sign in again to manage MCP tokens.";
    case ErrorCode.Forbidden:
      return "Only an administrator can manage MCP tokens.";
    case "timeout":
      return "The server did not answer in time.";
    default:
      return "The server could not complete that. Try again.";
  }
}

/** D14, D15: a 401 or 403 from any call turns the card into its one line. */
const losesAccess = (failure: McpFailure): boolean => failure.code === ErrorCode.Unauthenticated || failure.code === ErrorCode.Forbidden;

type ListState = { status: "loading" } | { status: "ready"; mcpEnabled: boolean; tokens: McpToken[] } | { status: "error"; failure: McpFailure };

/** A failure a sheet keeps on screen, or `null` when the card has handled it. */
type Settle = Promise<McpFailure | null>;

/** D21: the origin exists only in the browser; the prerender's snapshot is `""`. */
const subscribeNothing = (): (() => void) => () => {};
const browserOrigin = (): string => window.location.origin;
const prerenderOrigin = (): string => "";

type PickerValue = `${PresetDays}` | "date";

/** D5–D7: presets, or a date at 23:59 local; the preview shows exactly what would be sent. */
function ExpiryPicker({ choice, onChange, now }: { choice: ExpiryChoice; onChange: (choice: ExpiryChoice) => void; now: number }): React.JSX.Element {
  const { min, max } = dateBounds(now);
  const expiresAt = expiryFor(choice, now);
  return (
    <div className="field">
      <span className="field__label">Expires in</span>
      <Segmented<PickerValue>
        label="Expiry"
        value={choice.kind === "preset" ? `${choice.days}` : "date"}
        onChange={(value) => onChange(value === "date" ? { kind: "date", date: localDate(now + DEFAULT_PRESET_DAYS * DAY_MS) } : { kind: "preset", days: Number(value) as PresetDays })}
        options={[...EXPIRY_PRESET_DAYS.map((days) => ({ value: `${days}` as PickerValue, label: `${days} days` })), { value: "date", label: "Date" }]}
      />
      {choice.kind === "date" && <input type="date" className="input" aria-label="Expiry date" min={min} max={max} value={choice.date} onChange={(e) => onChange({ kind: "date", date: e.target.value })} />}
      <span className={`field__hint ${expiresAt === null ? "adm-hint--error" : ""}`}>{expiresAt === null ? `Pick a date from ${min} to ${max}.` : `Expires ${formatDateTime(expiresAt)}`}</span>
    </div>
  );
}

function FailureNote({ failure }: { failure: McpFailure | null }): React.JSX.Element | null {
  if (failure === null) return null;
  return (
    <p className="field__hint adm-hint--error" role="alert">
      {failureText(failure)}
    </p>
  );
}

function CreateSheet({ now, onClose, onCreate }: { now: number; onClose: () => void; onCreate: (label: string, expiresAt: string) => Settle }): React.JSX.Element {
  const [label, setLabel] = useState("");
  const [choice, setChoice] = useState<ExpiryChoice>({ kind: "preset", days: DEFAULT_PRESET_DAYS });
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<McpFailure | null>(null);
  const normalized = normalizeLabel(label);
  const labelInvalid = label !== "" && normalized === null;

  const submit = async (): Promise<void> => {
    // Measured from the moment of sending; an invalid label or an out-of-bounds date sends nothing (D6, D23).
    const expiresAt = expiryFor(choice, Date.now());
    if (normalized === null || expiresAt === null) return;
    setBusy(true);
    setFailure(null);
    const result = await onCreate(normalized, expiresAt);
    setBusy(false);
    setFailure(result);
  };

  return (
    <Sheet
      open
      onClose={onClose}
      title="Create token"
      subtitle="For one MCP client on one computer"
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button type="button" className="btn btn--primary" disabled={busy || normalized === null || expiryFor(choice, now) === null} onClick={() => void submit()}>
            {busy ? "Creating…" : "Create"}
          </button>
        </>
      }
    >
      <div className="adm-form">
        <label className="field">
          <span className="field__label">Label</span>
          <input className={`input ${labelInvalid ? "is-invalid" : ""}`} value={label} placeholder="claude-code-pc" spellCheck={false} aria-invalid={labelInvalid} onChange={(e) => setLabel(e.target.value)} />
          <span className={`field__hint ${labelInvalid ? "adm-hint--error" : ""}`}>{labelInvalid ? LABEL_RULE : "Where the token is used, such as the computer and the client."}</span>
        </label>
        <ExpiryPicker choice={choice} onChange={setChoice} now={now} />
        <FailureNote failure={failure} />
      </div>
    </Sheet>
  );
}

function RedateSheet({ token, now, onClose, onRedate }: { token: McpToken; now: number; onClose: () => void; onRedate: (token: McpToken, expiresAt: string) => Settle }): React.JSX.Element {
  const [choice, setChoice] = useState<ExpiryChoice>({ kind: "preset", days: DEFAULT_PRESET_DAYS });
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<McpFailure | null>(null);

  const submit = async (): Promise<void> => {
    // D7: measured from the change, not from the old expiry.
    const expiresAt = expiryFor(choice, Date.now());
    if (expiresAt === null) return;
    setBusy(true);
    setFailure(null);
    const result = await onRedate(token, expiresAt);
    setBusy(false);
    setFailure(result);
  };

  return (
    <Sheet
      open
      onClose={onClose}
      title="Change expiry"
      subtitle={token.label}
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button type="button" className="btn btn--primary" disabled={busy || expiryFor(choice, now) === null} onClick={() => void submit()}>
            {busy ? "Saving…" : "Save"}
          </button>
        </>
      }
    >
      <div className="adm-form">
        <p className="t-secondary">Currently expires {formatDateTime(token.expiresAt)}.</p>
        {isExpired(token.expiresAt, now) && <Banner tone="info">This token has expired. A new date turns it back on.</Banner>}
        <ExpiryPicker choice={choice} onChange={setChoice} now={now} />
        <FailureNote failure={failure} />
      </div>
    </Sheet>
  );
}

function TokenRow({ token, now, deleting, onRedate, onDelete }: { token: McpToken; now: number; deleting: boolean; onRedate: () => void; onDelete: () => void }): React.JSX.Element {
  const expired = isExpired(token.expiresAt, now);
  return (
    <div className="group__row" data-testid="mcp-token">
      <span className="group__label">
        {token.label}
        <small>
          Created {formatDateTime(token.createdAt)} by {token.owner} · Expires {formatDateTime(token.expiresAt)}
        </small>
      </span>
      {/* D8: an icon and a word, never colour alone. */}
      <Badge tone={expired ? "gray" : "green"} icon={expired ? Clock : CircleCheck}>
        {expired ? "Expired" : "Active"}
      </Badge>
      <button type="button" className="btn" disabled={deleting} onClick={onRedate}>
        Change expiry
      </button>
      <button type="button" className="btn btn--danger" disabled={deleting} onClick={onDelete}>
        {deleting ? "Deleting…" : "Delete"}
      </button>
    </div>
  );
}

export function McpAccessCard(): React.JSX.Element {
  const { signOut } = useSession();
  const now = useNow(60_000);
  const origin = useSyncExternalStore(subscribeNothing, browserOrigin, prerenderOrigin);
  const url = origin === "" ? "" : mcpEndpoint(origin);

  const [list, setList] = useState<ListState>({ status: "loading" });
  const [generation, setGeneration] = useState(0);
  const [revealed, setRevealed] = useState<{ token: McpToken; secret: string } | null>(null);
  const [createOpen, setCreateOpen] = useState(false);
  const [redating, setRedating] = useState<McpToken | null>(null);
  const [deleting, setDeleting] = useState<McpToken | null>(null);
  const [pending, setPending] = useState<ReadonlySet<string>>(() => new Set());
  const [notice, setNotice] = useState<string | null>(null);
  const [urlCopyFailed, setUrlCopyFailed] = useState(false);
  const urlRef = useRef<HTMLElement | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    void listMcpTokens(controller.signal).then((outcome) => {
      if (controller.signal.aborted) return;
      setList(outcome.ok ? { status: "ready", mcpEnabled: outcome.value.mcpEnabled, tokens: outcome.value.tokens } : { status: "error", failure: outcome });
    });
    return () => controller.abort();
  }, [generation]);

  const reload = useCallback(() => {
    setList({ status: "loading" });
    setGeneration((n) => n + 1);
  }, []);
  const editTokens = useCallback((edit: (tokens: McpToken[]) => McpToken[]) => setList((state) => (state.status === "ready" ? { ...state, tokens: edit(state.tokens) } : state)), []);
  const dropRow = useCallback((id: string) => editTokens((tokens) => tokens.filter((t) => t.id !== id)), [editTokens]);
  const loseAccess = useCallback((failure: McpFailure) => {
    setCreateOpen(false);
    setRedating(null);
    setList({ status: "error", failure });
  }, []);
  const closeCreate = useCallback(() => setCreateOpen(false), []);
  const closeRedate = useCallback(() => setRedating(null), []);

  const create = useCallback(
    async (label: string, expiresAt: string): Settle => {
      const outcome = await createMcpToken({ label, expiresAt });
      if (outcome.ok) {
        const { token, secret } = outcome.value;
        editTokens((tokens) => [...tokens, token]);
        setCreateOpen(false);
        setRevealed({ token, secret });
        return null;
      }
      if (losesAccess(outcome)) {
        loseAccess(outcome);
        return null;
      }
      // R3: a 201 the browser could not read still made a token; reload so it can be deleted.
      if (outcome.code === "bad_body") reload();
      return outcome;
    },
    [editTokens, loseAccess, reload],
  );

  const redate = useCallback(
    async (token: McpToken, expiresAt: string): Settle => {
      const outcome = await redateMcpToken(token.id, expiresAt);
      if (outcome.ok) {
        const updated = outcome.value.token;
        editTokens((tokens) => tokens.map((t) => (t.id === token.id ? updated : t)));
        setRedating(null);
        return null;
      }
      if (outcome.code === ErrorCode.TokenNotFound) {
        dropRow(token.id);
        setRedating(null);
        setNotice(GONE_TEXT);
        return null;
      }
      if (losesAccess(outcome)) {
        loseAccess(outcome);
        return null;
      }
      return outcome;
    },
    [dropRow, editTokens, loseAccess],
  );

  /** D13: `Confirm` closes at once; the row carries the pending state until the reply. */
  const remove = async (token: McpToken): Promise<void> => {
    setNotice(null);
    setPending((ids) => new Set(ids).add(token.id));
    const outcome = await deleteMcpToken(token.id);
    setPending((ids) => {
      const next = new Set(ids);
      next.delete(token.id);
      return next;
    });
    if (outcome.ok || outcome.code === ErrorCode.TokenNotFound) {
      dropRow(token.id);
      if (!outcome.ok) setNotice(GONE_TEXT);
    } else if (losesAccess(outcome)) {
      loseAccess(outcome);
    } else {
      setNotice(failureText(outcome));
    }
  };

  const copyUrl = async (): Promise<void> => setUrlCopyFailed(!(await copyOrSelect(url, urlRef.current)));

  const atLimit = list.status === "ready" && list.tokens.length >= MCP_TOKEN_LIMIT;

  return (
    <section className="ins-settings-section">
      <h2 className="group-title t-section">MCP ACCESS</h2>
      <div className="group">
        {list.status === "error" && losesAccess(list.failure) ? (
          <div className="group__row">
            <span className="group__label" role="alert">
              {failureText(list.failure)}
            </span>
            {list.failure.code === ErrorCode.Unauthenticated && (
              <button type="button" className="btn" onClick={() => void signOut()}>
                Sign in
              </button>
            )}
          </div>
        ) : (
          <>
            {notice !== null && <Banner tone="info" action={{ label: "Dismiss", onClick: () => setNotice(null) }}>{notice}</Banner>}
            <div className="group__row">
              <span className="group__label">Endpoint</span>
              <code ref={urlRef} className="group__value" data-testid="mcp-endpoint">
                {url === "" ? "—" : url}
              </code>
              <IconButton label="Copy URL" disabled={url === ""} onClick={() => void copyUrl()}>
                <Copy />
              </IconButton>
            </div>
            {urlCopyFailed && (
              <div className="group__row">
                <span className="group__label field__hint adm-hint--error">{COPY_UNAVAILABLE}</span>
              </div>
            )}
            {list.status === "loading" && (
              <div className="group__row">
                <span className="group__label t-secondary">Loading…</span>
              </div>
            )}
            {list.status === "error" && (
              <div className="group__row">
                <span className="group__label" role="alert">
                  {failureText(list.failure)}
                </span>
                <button type="button" className="btn" onClick={reload}>
                  Try again
                </button>
              </div>
            )}
            {list.status === "ready" && (
              <>
                <div className="group__row">
                  <span className="group__label">Status</span>
                  {/* D18: the list works either way; there is no switch here. */}
                  <span className="group__value" data-testid="mcp-status">
                    {list.mcpEnabled ? (
                      "On."
                    ) : (
                      <>
                        Off. Set <code>MCP_ENABLED=true</code> in <code>.env</code> on the central host, then run <code>make up</code>.
                      </>
                    )}
                  </span>
                </div>
                {list.tokens.length === 0 && (
                  <div className="group__row">
                    <span className="group__label t-secondary">No tokens yet.</span>
                  </div>
                )}
                {list.tokens.map((token) => (
                  <TokenRow key={token.id} token={token} now={now} deleting={pending.has(token.id)} onRedate={() => setRedating(token)} onDelete={() => setDeleting(token)} />
                ))}
                <div className="group__row">
                  <span className="group__label">{atLimit && <small>{LIMIT_TEXT}</small>}</span>
                  <button type="button" className="btn btn--primary" disabled={atLimit} onClick={() => setCreateOpen(true)}>
                    Create token
                  </button>
                </div>
              </>
            )}
          </>
        )}
      </div>
      <p className="group-note">A token reads every host and container. It is shown once, when it is created.</p>

      {createOpen && <CreateSheet now={now} onClose={closeCreate} onCreate={create} />}
      {redating !== null && <RedateSheet key={redating.id} token={redating} now={now} onClose={closeRedate} onRedate={redate} />}
      <Confirm
        open={deleting !== null}
        onClose={() => setDeleting(null)}
        onConfirm={() => {
          if (deleting !== null) void remove(deleting);
        }}
        icon={
          <span className="tile tile--lg tile--red">
            <Trash2 />
          </span>
        }
        title={`Delete “${deleting?.label ?? ""}”?`}
        body="Clients using it lose access on their next call."
        confirmLabel="Delete"
        destructive
      />
      {revealed !== null && <McpTokenReveal token={revealed.token} secret={revealed.secret} url={url} onDone={() => setRevealed(null)} />}
    </section>
  );
}
