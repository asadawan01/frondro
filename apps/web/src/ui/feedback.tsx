"use client";

/**
 * Status vocabulary. State is never colour alone: every badge pairs its tint with an icon and a
 * word, so it survives a colour-vision difference and a greyscale screenshot.
 */

import { ArrowLeftRight, Check, CircleAlert, CircleCheck, CircleDashed, CirclePause, CircleX, Info, RefreshCw, TriangleAlert, Trash2, WifiOff, type LucideIcon } from "lucide-react";
import { useSyncExternalStore, type ReactNode } from "react";

import { agentVersionBadgeText, compareAgentVersion } from "@/lib/agentVersion";
import type { ContainerState, Host } from "@/lib/api/types";
import { isRoadmapEnabled } from "@/lib/roadmap";
import { useSession } from "@/lib/session";
import { protoFlags, useStore } from "@/lib/store";
import type { HostStatusReasonType } from "@/types/envelopes";

type Tone = "green" | "orange" | "red" | "yellow" | "blue" | "purple" | "gray";

export function Badge({ tone = "gray", icon: Icon, className, children }: { tone?: Tone; icon?: LucideIcon; className?: string; children: ReactNode }): React.JSX.Element {
  return (
    <span className={`badge ${tone === "gray" ? "" : `badge--${tone}`} ${Icon ? "" : "badge--plain"}${className === undefined ? "" : ` ${className}`}`}>
      {Icon && <Icon />}
      {children}
    </span>
  );
}

/**
 * The agent's version against the central stack's (`L2-M4-W20` D2–D8; 🔶17 R1, R7): admins only, and
 * nothing when they match. The words carry the state, and the tint and icon repeat it. The gate only
 * hides the badge; both versions stay readable by every role (D12, invariant 11).
 */
export function AgentVersionBadge({ agentVersion }: { agentVersion: string | null }): React.JSX.Element | null {
  const { me, can } = useSession();
  if (!can("admin")) return null;
  const state = compareAgentVersion(agentVersion, me?.centralVersion);
  const text = agentVersionBadgeText(state);
  if (text === null) return null;
  const differs = state.kind === "differs";
  return (
    <span data-testid="agent-version-badge" data-state={state.kind}>
      <Badge tone={differs ? "orange" : "gray"} icon={differs ? ArrowLeftRight : CircleDashed} className="badge--version">
        {text}
      </Badge>
    </span>
  );
}

const CONTAINER_STATE: Record<ContainerState, { label: string; tone: Tone; icon: LucideIcon; dot: string }> = {
  running: { label: "Running", tone: "green", icon: CircleCheck, dot: "dot--green" },
  restarting: { label: "Restarting", tone: "orange", icon: RefreshCw, dot: "dot--orange dot--pulse" },
  paused: { label: "Paused", tone: "yellow", icon: CirclePause, dot: "dot--yellow" },
  created: { label: "Created", tone: "blue", icon: CircleDashed, dot: "dot--hollow" },
  exited: { label: "Exited", tone: "gray", icon: CircleX, dot: "dot--hollow" },
  dead: { label: "Dead", tone: "red", icon: CircleAlert, dot: "dot--red" },
  removing: { label: "Removing", tone: "gray", icon: Trash2, dot: "dot--hollow dot--pulse" },
  unknown: { label: "Unknown", tone: "gray", icon: CircleDashed, dot: "dot--hollow" },
};

export function StateBadge({ state }: { state: ContainerState }): React.JSX.Element {
  const s = CONTAINER_STATE[state];
  return (
    <Badge tone={s.tone} icon={s.icon}>
      {s.label}
    </Badge>
  );
}

/** "Running" · "Exited" · … — the one word source for a container state (`L1-M4-W03` D14). */
export function containerStateText(state: ContainerState): string {
  return CONTAINER_STATE[state].label;
}

/** The compact form for dense lists. Shape varies with state (solid, hollow, pulsing), not just hue. */
export function StateDot({ state }: { state: ContainerState }): React.JSX.Element {
  const s = CONTAINER_STATE[state];
  return <span className={`dot ${s.dot}`} role="img" aria-label={s.label} title={s.label} />;
}

/** The words for the closed `host_status` reason set (`L1-M4-W01` §6.8). */
export const HOST_REASON_TEXT: Readonly<Record<HostStatusReasonType, string>> = {
  heartbeat_late: "heartbeat late",
  heartbeat_expired: "heartbeat expired",
  docker_unreachable: "Docker unreachable",
  duplicate_agent: "duplicate agent",
  clock_skew: "clock skew",
  publish_errors: "publish errors",
};

/**
 * Design §6.8 (`L1_DESIGN.md`): `online` solid, `degraded` hollow with its reasons as text,
 * `offline` a distinct glyph, `unknown` pulsing — and each with its own icon and word, so no
 * status relies on hue.
 */
const HOST_STATUS: Record<Host["status"], { label: string; tone: Tone; icon: LucideIcon; dot: string }> = {
  online: { label: "Online", tone: "green", icon: CircleCheck, dot: "dot--green" },
  degraded: { label: "Degraded", tone: "orange", icon: TriangleAlert, dot: "dot--orange dot--hollow" },
  offline: { label: "Offline", tone: "red", icon: WifiOff, dot: "dot--red dot--glyph" },
  unknown: { label: "Unknown", tone: "gray", icon: CircleDashed, dot: "dot--pulse" },
};

/** The wired status fields; a wired caller passes its `Host`'s `status` and `reasons`. */
type HostStatusProps = { status: Host["status"]; reasons?: Host["reasons"] };

/** Reasons render as text for `degraded` only (§6.8). */
const reasonText = ({ status, reasons }: HostStatusProps): string => (status === "degraded" && reasons !== undefined ? reasons.map((reason) => HOST_REASON_TEXT[reason]).join(", ") : "");

/** "Online" · "Degraded · heartbeat late, clock skew" · "Offline" · "Unknown" (§6.8) — the one visible status text. */
export function hostStatusText(props: HostStatusProps): string {
  const label = HOST_STATUS[props.status].label;
  const why = reasonText(props);
  return why === "" ? label : `${label} · ${why}`;
}

export function HostBadge(props: HostStatusProps): React.JSX.Element {
  const s = HOST_STATUS[props.status];
  return (
    <Badge tone={s.tone} icon={s.icon}>
      {hostStatusText(props)}
    </Badge>
  );
}

export function HostDot(props: HostStatusProps): React.JSX.Element {
  const s = HOST_STATUS[props.status];
  const why = reasonText(props);
  const label = why === "" ? s.label : `${s.label}: ${why}`;
  return <span className={`dot ${s.dot}`} role="img" aria-label={label} title={label} />;
}

type BannerTone = "info" | "warn" | "error" | "ok" | "neutral";
const BANNER_ICON: Record<BannerTone, LucideIcon> = { info: Info, warn: TriangleAlert, error: CircleAlert, ok: CircleCheck, neutral: Info };

export function Banner({ tone = "neutral", icon, children, action }: { tone?: BannerTone; icon?: LucideIcon; children: ReactNode; action?: { label: string; onClick: () => void } }): React.JSX.Element {
  const Icon = icon ?? BANNER_ICON[tone];
  return (
    <div className={`banner ${tone === "neutral" ? "" : `banner--${tone}`}`} role="status">
      <Icon className={Icon === RefreshCw ? "spin" : undefined} />
      <span className="grow">{children}</span>
      {action && (
        <button type="button" className="banner__action" onClick={action.onClick}>
          {action.label}
        </button>
      )}
    </div>
  );
}

/** Arch §29.3's two lines for an offline host (`L1-M4-W05` D8). */
export const HOST_DISCONNECTED = "Host disconnected";
export const ATTEMPTING_TO_RECONNECT = "Attempting to reconnect…";

/** What each non-`online` status means for the page (scope §3.4.2), after its `hostStatusText` lead. */
const HOST_STATUS_NOTICE: Record<Exclude<Host["status"], "online">, { tone: BannerTone; body: string }> = {
  unknown: { tone: "neutral", body: "Its agent hasn’t reported since the backend started." },
  degraded: { tone: "warn", body: "Data from this host may be late or incomplete." },
  offline: { tone: "error", body: `${HOST_DISCONNECTED} — ${ATTEMPTING_TO_RECONNECT.toLowerCase()}` },
};

/**
 * One host's state on its own pages (`L1-M4-W05` D4, D12): `null` for `online`. It is per host and
 * never the toolbar's connection label, which stays the log streams'. Icon and word, never colour
 * alone (design §6.8).
 */
export function HostStatusNotice(props: HostStatusProps): React.JSX.Element | null {
  if (props.status === "online") return null;
  const notice = HOST_STATUS_NOTICE[props.status];
  return (
    <div data-testid="host-state" data-status={props.status}>
      <Banner tone={notice.tone} icon={HOST_STATUS[props.status].icon}>
        <strong>{hostStatusText(props)}</strong> · {notice.body}
      </Banner>
    </div>
  );
}

export function Empty({ icon: Icon, title, children, actions }: { icon: LucideIcon; title: string; children?: ReactNode; actions?: ReactNode }): React.JSX.Element {
  return (
    <div className="empty">
      <Icon />
      <div className="empty__title">{title}</div>
      {children && <div className="empty__body">{children}</div>}
      {actions && <div className="empty__actions">{actions}</div>}
    </div>
  );
}

export function SkeletonRows({ rows = 6 }: { rows?: number }): React.JSX.Element {
  return (
    <div style={{ padding: "10px 12px", display: "grid", gap: 14 }} aria-busy="true" aria-label="Loading">
      {Array.from({ length: rows }, (_, i) => (
        <div key={i} style={{ display: "grid", gap: 6 }}>
          <div className="skeleton" style={{ height: 11, width: `${46 + ((i * 17) % 30)}%` }} />
          <div className="skeleton" style={{ height: 9, width: `${62 + ((i * 11) % 28)}%` }} />
        </div>
      ))}
    </div>
  );
}

/**
 * Review aid, off by default: marks a screen or control as in the MVP or planned for later, with
 * the architecture section that describes it. Toggled from the prototype panel.
 *
 * Scope badges are review tooling, so they sit behind the roadmap switch too
 * (`MVP_SCOPE.md` §4.1) — the flag alone is not enough.
 */
export function ScopeTag({ scope, section }: { scope: "mvp" | "later"; section?: string }): React.JSX.Element | null {
  const { showScope } = useStore(protoFlags);
  if (!showScope || !isRoadmapEnabled()) return null;
  return (
    <span className={`scope-tag ${scope === "mvp" ? "scope-tag--mvp" : ""}`} title={section ? `ARCHITECTURE.md ${section}` : undefined}>
      {scope === "mvp" ? "MVP" : "Later"}
      {section ? ` · ${section}` : ""}
    </span>
  );
}

// ---------------------------------------------------------------- toast
type Toast = { id: number; text: string };
let toasts: Toast[] = [];
let toastId = 0;
const toastListeners = new Set<() => void>();

export function toast(text: string): void {
  const item = { id: ++toastId, text };
  toasts = [...toasts, item];
  toastListeners.forEach((l) => l());
  window.setTimeout(() => {
    toasts = toasts.filter((t) => t !== item);
    toastListeners.forEach((l) => l());
  }, 2200);
}

export function Toasts(): React.JSX.Element {
  // The third argument is D5(a)'s server snapshot: the queue is module state and starts empty.
  const items = useSyncExternalStore(
    (l) => {
      toastListeners.add(l);
      return () => toastListeners.delete(l);
    },
    () => toasts,
    () => toasts,
  );
  return (
    <div className="toasts" aria-live="polite">
      {items.map((t) => (
        <div key={t.id} className="toast">
          <Check />
          {t.text}
        </div>
      ))}
    </div>
  );
}

export async function copyText(text: string, message = "Copied"): Promise<void> {
  try {
    await navigator.clipboard.writeText(text);
  } catch {
    /* clipboard can be blocked in an insecure context; the toast still confirms intent */
  }
  toast(message);
}
