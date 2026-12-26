"use client";

/**
 * Add Host and New token (`L2-M5-W23` §6.6; 🔶19, Q10): details, the one command to paste, and the
 * live wait for the first heartbeat. The dashboard runs nothing on the host (🔶17).
 *
 * **The token's text lives in one state value of this component and nowhere else** (D19, invariant
 * 13): no storage, URL, log, toast, `title`, `aria-label`, parent state or module variable carries
 * it. The page mounts the sheet only while it is open, so closing it drops the token, and the
 * pending host's **New token** is the way on.
 *
 * The host exists from the moment the details are sent. So there is no way back to them, and from
 * then on Escape and the scrim close nothing (D18).
 */

import { Check, CircleCheck, LoaderCircle, Server } from "lucide-react";
import { useCallback, useEffect, useRef, useState, useSyncExternalStore, type RefObject } from "react";

import { createHost, issueHostToken, type HostFailure } from "@/lib/api/adminHosts";
import type { AdminHost, AdminHostList } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
import { useNow } from "@/lib/hooks";
import { isInsecureOrigin } from "@/lib/insecureOrigin";
import { enrollCommand, LOG_HISTORY } from "@/lib/installCommand";
import { Segmented } from "@/ui/controls";
import { Banner, HostBadge } from "@/ui/feedback";
import { Sheet } from "@/ui/overlay";

import { CopyBlock } from "../settings/McpTokenReveal";
import { changeFailureText, NEW_HOST_ID, PLAIN_HTTP_TEXT, suggestHostId } from "./hostRows";
import { useFirstHeartbeat, type Wait } from "./useFirstHeartbeat";

/** A stable no-op, so the sheet's Escape and scrim handlers close nothing. */
const IGNORE = (): void => {};

const subscribeNothing = (): (() => void) => () => {};
const browserOrigin = (): string => window.location.origin;
const prerenderOrigin = (): string => "";

/** D27, read so that the prerender and the first client render agree. */
export function useInsecureOrigin(): boolean {
  return isInsecureOrigin(useSyncExternalStore(subscribeNothing, browserOrigin, prerenderOrigin));
}

/**
 * Focus goes back to the control that opened the sheet, or to `fallback` when that is gone or can no
 * longer take it. `Sheet` renders its content only after its first effect, so the opener still has
 * the focus when this one runs.
 */
export function useReturnFocus(fallback: RefObject<HTMLElement | null>): void {
  useEffect(() => {
    const opener = document.activeElement instanceof HTMLElement && document.activeElement !== document.body ? document.activeElement : null;
    const instead = fallback.current;
    return () => {
      opener?.focus();
      if (opener === null || document.activeElement !== opener) instead?.focus();
    };
  }, [fallback]);
}

export type EnrollMode = { kind: "add" } | { kind: "token"; host: AdminHost };

type EnrollSheetProps = {
  mode: EnrollMode;
  /** As they were when the sheet opened: a reload behind it must not change a command on screen. */
  enrollment: AdminHostList["enrollment"];
  tokenTtlSeconds: number;
  fallbackFocus: RefObject<HTMLElement | null>;
  /** The host that got a token, or `null` when nothing was sent. */
  onClose: (hostId: string | null) => void;
  /** The page reloads or steps back as the failure asks; the sheet shows the words. */
  onFailure: (failure: HostFailure, mode: EnrollMode) => void;
  /** D21: the issuer answered with a rotation, so the host has enrolled in the meantime. */
  onAlreadyEnrolled: (host: AdminHost) => void;
  onEnrolled: () => void;
  onReporting: () => void;
};

const STEPS = ["Details", "Paste the command", "Wait for the host"] as const;
type Step = 0 | 1 | 2;
type History = keyof typeof LOG_HISTORY;
type Issued = { hostId: string; name: string; secret: string; expiresAt: string };

export function EnrollSheet({ mode, enrollment, tokenTtlSeconds, fallbackFocus, onClose, onFailure, onAlreadyEnrolled, onEnrolled, onReporting }: EnrollSheetProps): React.JSX.Element {
  const [step, setStep] = useState<Step>(0);
  const [name, setName] = useState("");
  const [typedId, setTypedId] = useState<string | null>(null);
  const [description, setDescription] = useState("");
  const [history, setHistory] = useState<History>("days30");
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<HostFailure | null>(null);
  // D19: the one place the token's text exists.
  const [issued, setIssued] = useState<Issued | null>(null);
  const insecure = useInsecureOrigin();
  useReturnFocus(fallbackFocus);

  const hostId = typedId ?? suggestHostId(name);
  const idInvalid = hostId !== "" && !NEW_HOST_ID.test(hostId);
  const complete = mode.kind === "token" || (name.trim() !== "" && NEW_HOST_ID.test(hostId));

  const wait = useFirstHeartbeat({
    hostId: issued?.hostId ?? "",
    sinceMs: issued === null ? Number.NaN : Date.parse(issued.expiresAt) - tokenTtlSeconds * 1000,
    active: issued !== null && step === 2,
    onEnrolled,
    onReporting,
  });

  const stepHeading = useRef<HTMLHeadingElement | null>(null);
  useEffect(() => {
    if (step !== 0) stepHeading.current?.focus();
  }, [step]);
  const focusChosen = useCallback((node: HTMLElement | null) => node?.querySelector<HTMLElement>('[aria-checked="true"]')?.focus(), []);

  const submit = async (): Promise<void> => {
    if (busy || !complete) return;
    setBusy(true);
    setFailure(null);
    const outcome = mode.kind === "add" ? await createHost({ hostId, name: name.trim(), description: description.trim() }) : await issueHostToken(mode.host.hostId);
    setBusy(false);
    if (!outcome.ok) {
      setFailure(outcome);
      onFailure(outcome, mode);
      return;
    }
    const token = "issued" in outcome.value ? outcome.value.issued : outcome.value;
    if (mode.kind === "token" && token.kind !== "enroll") {
      onAlreadyEnrolled(mode.host);
      return;
    }
    setIssued({ hostId: token.hostId, name: mode.kind === "add" ? name.trim() : mode.host.name, secret: token.secret, expiresAt: token.expiresAt });
    setStep(1);
  };

  const close = (): void => onClose(issued?.hostId ?? null);

  const footer =
    step === 0 ? (
      <>
        <button type="button" className="btn" disabled={busy} onClick={close}>
          Cancel
        </button>
        <button type="button" className="btn btn--primary" disabled={busy || !complete} onClick={() => void submit()}>
          {mode.kind === "add" ? (busy ? "Adding…" : "Add Host and Show Command") : busy ? "Making…" : "Make New Token"}
        </button>
      </>
    ) : step === 1 ? (
      <>
        <button type="button" className="btn" onClick={close}>
          Close
        </button>
        <button type="button" className="btn btn--primary" onClick={() => setStep(2)}>
          Continue
        </button>
      </>
    ) : (
      <>
        <button type="button" className="btn" onClick={() => setStep(1)}>
          Show the Command
        </button>
        <button type="button" className={`btn ${wait.phase === "reporting" ? "btn--primary" : ""}`} onClick={close}>
          {wait.phase === "reporting" ? "Done" : "Close"}
        </button>
      </>
    );

  return (
    <Sheet
      open
      onClose={step === 0 && !busy ? close : IGNORE}
      size="wide"
      title={mode.kind === "add" ? "Add Host" : `New token for ${mode.host.name}`}
      subtitle={mode.kind === "add" ? "One command on the new server connects it." : "A new command for a host that has not enrolled yet."}
      icon={
        <span className="tile tile--lg tile--blue">
          <Server />
        </span>
      }
      footer={footer}
    >
      <ol className="adm-steps" aria-label="Progress">
        {STEPS.map((label, i) => (
          <li key={label} className="row grow" style={{ flex: i === STEPS.length - 1 ? "none" : undefined }}>
            <span className={`adm-step ${i === step ? "is-current" : i < step ? "is-done" : ""}`} aria-current={i === step ? "step" : undefined}>
              <span className="adm-step__num">{i < step ? <Check /> : i + 1}</span>
              {label}
            </span>
            {i < STEPS.length - 1 && <span className="adm-step__rule" />}
          </li>
        ))}
      </ol>

      {step === 0 && (
        <div className="adm-form">
          {mode.kind === "add" ? (
            <>
              <label className="field">
                <span className="field__label">Name</span>
                <input className="input" autoFocus value={name} disabled={busy} spellCheck={false} onChange={(e) => setName(e.target.value)} />
                <span className="field__hint">Shown wherever the host is listed. You can change it later.</span>
              </label>
              <label className="field">
                <span className="field__label">Host ID</span>
                <input className={`input mono ${idInvalid ? "is-invalid" : ""}`} value={hostId} disabled={busy} spellCheck={false} aria-invalid={idInvalid} onChange={(e) => setTypedId(e.target.value)} />
                <span className={`field__hint ${idInvalid ? "adm-hint--error" : ""}`}>
                  {idInvalid ? "Use 1 to 64 characters: lower-case letters, digits, _ and -." : "Permanent. It is also the name of the agent’s directory on the server."}
                </span>
              </label>
              <label className="field">
                <span className="field__label">Description</span>
                <input className="input" value={description} disabled={busy} onChange={(e) => setDescription(e.target.value)} />
                <span className="field__hint">Optional.</span>
              </label>
            </>
          ) : (
            <>
              <p>
                <span className="t-body-strong">{mode.host.name}</span> <span className="inline-id">{mode.host.hostId}</span>
              </p>
              <Banner tone="info">The previous command stops working as soon as the new token is made.</Banner>
            </>
          )}
          <div className="field" ref={mode.kind === "token" ? focusChosen : undefined}>
            <span className="field__label">Log history</span>
            <Segmented<History>
              label="Log history"
              value={history}
              onChange={setHistory}
              options={[
                { value: "days30", label: "Last 30 days" },
                { value: "everything", label: "Everything" },
              ]}
            />
            <span className="field__hint">How much of the logs Docker already holds the host sends at first. The choice is part of the command and is not stored.</span>
          </div>
          {busy && (
            <p className="t-secondary" role="status">
              This can take up to a minute.
            </p>
          )}
          {failure !== null && (
            <p className="field__hint adm-hint--error" role="alert">
              {changeFailureText(failure, mode.kind === "add")}
            </p>
          )}
        </div>
      )}

      {step === 1 && issued !== null && (
        <div className="adm-form">
          <h3 className="t-title3" ref={stepHeading} tabIndex={-1}>
            Paste the command
          </h3>
          {insecure && <Banner tone="warn">{PLAIN_HTTP_TEXT}</Banner>}
          <p>
            On <strong>{issued.name}</strong>, open a shell as a user who may use Docker. Paste all lines, then press Enter.
          </p>
          <div>
            <CopyBlock text={enrollCommand({ token: issued.secret, pin: enrollment.pin, url: enrollment.url, hostId: issued.hostId, limit: LOG_HISTORY[history] })} copyLabel="Copy the command" />
          </div>
          <p className="t-secondary">
            The token works once and is valid until {formatDateTime(issued.expiresAt)}. The command is shown only while this window is open. After that, use New token.
          </p>
          <p className="t-footnote t-secondary">Needs Linux on x86-64 with Docker, Compose 2.24 or later and curl 7.44 or later. It does not run in the fish shell.</p>
          <ByHand hostId={issued.hostId} />
        </div>
      )}

      {step === 2 && issued !== null && <WaitStep issued={issued} wait={wait} heading={stepHeading} />}
    </Sheet>
  );
}

/** D4: what the command does, in prose. Nothing here is a command to paste, so the sheet has exactly one block (D3). */
function ByHand({ hostId }: { hostId: string }): React.JSX.Element {
  return (
    <details className="adm-fold">
      <summary>What the command does, and how to do it by hand</summary>
      <ol>
        <li>It downloads the install script from the central server. curl accepts only the server that holds the key in the line P=.</li>
        <li>The script checks this machine: Docker, Compose, x86-64, and that no other host is installed here. If something is missing, it says what and changes nothing.</li>
        <li>It downloads the agent’s image and its Compose file, and checks both against their checksums.</li>
        <li>
          The agent makes its own key pair in ~/{hostId}. It sends the public half and the token to the central server, and writes its settings there. The private half never leaves the machine.
        </li>
        <li>It starts the agent with Docker Compose and waits until it is connected.</li>
      </ol>
      <p>
        If the server has no curl, or cannot reach the enrollment port (8443 by default), install a bundle instead: operator runbook §2. The bundle’s key is made on the central server. Adding the host
        that way replaces this pending entry, so set its name again.
      </p>
    </details>
  );
}

function waitTitle(name: string, wait: Wait): string {
  if (wait.phase === "waiting") return "Waiting for the host…";
  if (wait.phase === "enrolled") return "Enrolled, waiting for the first heartbeat…";
  return wait.host?.status === "degraded" ? `${name} is reporting` : `${name} is online`;
}

/** D9–D13. Each line says its state in words; the icon repeats it. */
function WaitStep({ issued, wait, heading }: { issued: Issued; wait: Wait; heading: RefObject<HTMLHeadingElement | null> }): React.JSX.Element {
  const now = useNow(5_000);
  const { phase, host } = wait;
  const enrolled = phase !== "waiting";
  const reporting = phase === "reporting";
  // By this computer's clock (R7): it words a hint and decides nothing.
  const expired = phase === "waiting" && Date.parse(issued.expiresAt) <= now;
  const pendingIcon = wait.stopped ? null : <LoaderCircle className="spin" />;

  return (
    <>
      <div className="adm-wait" role="status">
        <span className={`adm-wait__icon ${reporting ? "is-ok" : ""}`}>{reporting ? <Check /> : (pendingIcon ?? <Server />)}</span>
        <h3 className="t-title3" ref={heading} tabIndex={-1}>
          {waitTitle(issued.name, wait)}
        </h3>
        {reporting && host?.status === "degraded" && <HostBadge status={host.status} reasons={host.reasons} />}
        {phase === "enrolled" && <p className="t-secondary">If the command ended with an error, follow what it printed.</p>}
        {expired && <p className="t-secondary">The token has expired. Close this window and use New token.</p>}
        {wait.unreadable && !wait.stopped && <p className="t-secondary">The host list could not be read. Trying again.</p>}
        {wait.stopped && <p className="t-secondary">Stopped checking after an hour.</p>}
        <ul className="adm-wait__list">
          <li className="is-ok">
            <CircleCheck />
            <span>
              Added as <span className="inline-id">{issued.hostId}</span>
            </span>
          </li>
          <li className={enrolled ? "is-ok" : ""}>
            {enrolled ? <CircleCheck /> : pendingIcon}
            {enrolled ? "Enrolled" : "Not enrolled yet"}
          </li>
          <li className={reporting ? "is-ok" : ""}>
            {reporting ? <CircleCheck /> : pendingIcon}
            {reporting ? "First heartbeat received" : "No heartbeat yet"}
          </li>
        </ul>
      </div>
      {wait.stopped && (
        <div className="row" style={{ justifyContent: "center" }}>
          <button type="button" className="btn" onClick={wait.checkAgain}>
            Check again
          </button>
        </div>
      )}
    </>
  );
}
