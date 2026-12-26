"use client";

/**
 * Rotate, and New token on an enrolled host (`L2-M5-W24` §6.3; 🔶19): make a token, show the one command
 * to paste, and wait until the agent has restarted. The dashboard runs nothing on the host (🔶17).
 *
 * **The token's text lives in one state value of this component and nowhere else** (D-420, invariant
 * 13), as in `EnrollSheet`: the page mounts the sheet only while it is open, so closing it drops the
 * token.
 *
 * The sheet never finishes a rotation. **Finish…** hands the host to the page's one confirmation.
 */

import { Check, CircleCheck, KeyRound, LoaderCircle } from "lucide-react";
import { useState, type RefObject } from "react";

import { issueHostToken, listAdminHosts, type HostFailure } from "@/lib/api/adminHosts";
import type { AdminHost, AdminHostList } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
import { useInsecureOrigin, useNow } from "@/lib/hooks";
import { rotateCommand } from "@/lib/installCommand";
import { Banner } from "@/ui/feedback";
import { Sheet } from "@/ui/overlay";

import { CopyBlock, withCode } from "../settings/McpTokenReveal";
import { StepList, useReturnFocus } from "./EnrollSheet";
import { actionFailureText, buttonsOf, finishHeldBack, losesAccess, PLAIN_HTTP_TEXT } from "./hostRows";
import { useBoundedReads, type BoundedReads } from "./useBoundedReads";

/** A stable no-op, so the sheet's Escape and scrim handlers close nothing. */
const IGNORE = (): void => {};
/** Each step's heading takes the focus when it appears. */
const focusOnMount = (node: HTMLElement | null): void => node?.focus();

type RotateSheetProps = {
  /** As it was when the sheet opened. */
  host: AdminHost;
  /** `actions` had `restart_rotation`: the token starts the rotation again (D20). */
  restart: boolean;
  enrollment: AdminHostList["enrollment"];
  fallbackFocus: RefObject<HTMLElement | null>;
  onClose: () => void;
  onFailure: (failure: HostFailure) => void;
  /** D32: the token was not a rotate token, so it is dropped unseen. */
  onNotRotating: () => void;
  /** Each answer of the wait, which is newer than the page's list. */
  onList: (list: AdminHostList) => void;
  onFinish: (host: AdminHost) => void;
};

const STEPS = ["Make a token", "Paste the command", "Wait for the agent"] as const;
type Step = 0 | 1 | 2;
type Issued = { secret: string; expiresAt: string };
/** Only ever moves forward. `restarted` and `changed` end the reading. */
type Phase = "waiting" | "enrolled" | "restarted" | "changed";

function phaseOf(host: AdminHost | undefined, before: Phase): Phase {
  if (host === undefined) return "changed";
  if (host.state === "active") return before === "waiting" ? "waiting" : "changed";
  if (host.state !== "rotation_waiting" || !host.actions.includes("finish")) return "changed";
  if (finishHeldBack(host)) return "enrolled";
  // Finish may also be offered because somebody else has begun one. That is no restart.
  return host.rotation?.restartedAt == null ? "changed" : "restarted";
}

export function RotateSheet({ host, restart, enrollment, fallbackFocus, onClose, onFailure, onNotRotating, onList, onFinish }: RotateSheetProps): React.JSX.Element {
  const [step, setStep] = useState<Step>(0);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<HostFailure | null>(null);
  // D-420: the one place the token's text exists.
  const [issued, setIssued] = useState<Issued | null>(null);
  const [phase, setPhase] = useState<Phase>("waiting");
  const [seen, setSeen] = useState(host);
  const insecure = useInsecureOrigin();
  useReturnFocus(fallbackFocus);

  const wait = useBoundedReads<AdminHostList>({
    active: issued !== null && step === 2,
    read: async () => {
      const outcome = await listAdminHosts();
      if (outcome.ok) return outcome.value;
      if (losesAccess(outcome)) onFailure(outcome);
      return null;
    },
    onAnswer: (list) => {
      onList(list);
      const now = list.hosts.find((each) => each.hostId === host.hostId);
      const next = phaseOf(now, phase);
      if (now !== undefined) setSeen(now);
      setPhase(next);
      return next === "restarted" || next === "changed";
    },
  });

  const submit = async (): Promise<void> => {
    if (busy) return;
    setBusy(true);
    setFailure(null);
    const outcome = await issueHostToken(host.hostId, restart);
    setBusy(false);
    if (!outcome.ok) {
      setFailure(outcome);
      onFailure(outcome);
      return;
    }
    if (outcome.value.kind !== "rotate") {
      onNotRotating();
      return;
    }
    setIssued({ secret: outcome.value.secret, expiresAt: outcome.value.expiresAt });
    setStep(1);
  };

  const footer =
    step === 0 ? (
      <>
        <button type="button" className="btn" disabled={busy} onClick={onClose}>
          Cancel
        </button>
        <button type="button" className="btn btn--primary" disabled={busy} onClick={() => void submit()}>
          {busy ? "Making…" : "Make New Token"}
        </button>
      </>
    ) : step === 1 ? (
      <>
        <button type="button" className="btn" onClick={onClose}>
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
        <button type="button" className="btn" onClick={onClose}>
          Close
        </button>
        {phase === "restarted" && (
          <button type="button" className="btn btn--primary" onClick={() => onFinish(seen)}>
            Finish…
          </button>
        )}
      </>
    );

  return (
    <Sheet
      open
      onClose={step === 0 && !busy ? onClose : IGNORE}
      size="wide"
      title={buttonsOf(host).token.label === "Rotate" ? `Rotate ${host.name}` : `New token for ${host.name}`}
      subtitle="One command on the host gives it a new identity."
      icon={
        <span className="tile tile--lg tile--blue">
          <KeyRound />
        </span>
      }
      footer={footer}
    >
      <StepList steps={STEPS} current={step} />

      {step === 0 && (
        <div className="adm-form">
          <h3 className="t-title3" ref={focusOnMount} tabIndex={-1}>
            Make a token
          </h3>
          <p>
            <span className="t-body-strong">{host.name}</span> <span className="inline-id">{host.hostId}</span>
          </p>
          {restart ? (
            <Banner tone="warn">{host.state === "rotation_interrupted" ? INTERRUPTED_TEXT : RESTART_TEXT}</Banner>
          ) : (
            <p>The host gets a new identity. Its old one keeps working until you choose Finish, so nothing is cut off now. The command also installs central’s agent version.</p>
          )}
          {host.token !== null && <Banner tone="info">The previous command stops working as soon as the new token is made.</Banner>}
          {busy && (
            <p className="t-secondary" role="status">
              This can take up to a minute.
            </p>
          )}
          {failure !== null && (
            <p className="field__hint adm-hint--error" role="alert">
              {actionFailureText(failure)}
            </p>
          )}
        </div>
      )}

      {step === 1 && issued !== null && (
        <div className="adm-form">
          <h3 className="t-title3" ref={focusOnMount} tabIndex={-1}>
            Paste the command
          </h3>
          {insecure && <Banner tone="warn">{PLAIN_HTTP_TEXT}</Banner>}
          <p>
            On <strong>{host.name}</strong>, open a shell as a user who may use Docker. Paste all lines, then press Enter.
          </p>
          <div>
            <CopyBlock text={rotateCommand({ token: issued.secret, pin: enrollment.pin, url: enrollment.url, hostId: host.hostId })} copyLabel="Copy the command" />
          </div>
          <p className="t-secondary">
            The token works once and is valid until {formatDateTime(issued.expiresAt)}. The command is shown only while this window is open. After that, use New token.
          </p>
          <p className="t-footnote t-secondary">Needs Linux on x86-64 with Docker, Compose 2.24 or later and curl 7.44 or later. It does not run in the fish shell.</p>
          <p className="t-footnote t-secondary">On a reinstalled machine the command sets the agent up again and sends the last 30 days of logs.</p>
        </div>
      )}

      {step === 2 && issued !== null && <WaitStep hostId={host.hostId} expiresAt={issued.expiresAt} phase={phase} wait={wait} />}
    </Sheet>
  );
}

const RESTART_TEXT =
  "A rotation of this host is waiting for Finish. A new token starts it again: the newer identity is revoked at once. If the agent already uses it, the host is cut off until you paste the new command. The older identity keeps working.";
const INTERRUPTED_TEXT = "The last rotation was cut off. A new token clears it and starts a new one. The older identity keeps working.";

const PHASE_TITLE: Readonly<Record<Phase, string>> = {
  waiting: "Waiting for the host…",
  enrolled: "New identity issued, waiting for the agent to restart…",
  restarted: "The agent has restarted",
  changed: "This host has changed in the meantime",
};

/** D30: each line says its state in words; the icon repeats it. A restart is never called proof of the identity (D3). */
function WaitStep({ hostId, expiresAt, phase, wait }: { hostId: string; expiresAt: string; phase: Phase; wait: BoundedReads }): React.JSX.Element {
  const now = useNow(5_000);
  const restarted = phase === "restarted";
  const enrolled = phase === "enrolled" || restarted;
  // By this computer's clock: it words a hint and decides nothing.
  const expired = phase === "waiting" && Date.parse(expiresAt) <= now;
  const pendingIcon = wait.stopped || phase === "changed" ? null : <LoaderCircle className="spin" />;

  return (
    <>
      <div className="adm-wait" role="status">
        <span className={`adm-wait__icon ${restarted ? "is-ok" : ""}`}>{restarted ? <Check /> : (pendingIcon ?? <KeyRound />)}</span>
        <h3 className="t-title3" ref={focusOnMount} tabIndex={-1}>
          {PHASE_TITLE[phase]}
        </h3>
        {phase === "enrolled" && (
          <p className="t-secondary">If the command ended with an error, follow what it printed. To try again, close this window: the host’s details show the command that restarts the agent.</p>
        )}
        {restarted && <p className="t-secondary">{withCode(`That alone does not show which identity it uses. Check the last line of the command: it must say \`host ${hostId} is connected\`. Then choose Finish.`)}</p>}
        {phase === "changed" && <p className="t-secondary">Close this window to see its state.</p>}
        {expired && <p className="t-secondary">The token has expired. Close this window and use New token.</p>}
        {wait.unreadable && !wait.stopped && <p className="t-secondary">The host list could not be read. Trying again.</p>}
        {wait.stopped && <p className="t-secondary">Stopped checking after an hour.</p>}
        {phase !== "changed" && (
          <ul className="adm-wait__list">
            <li className="is-ok">
              <CircleCheck />
              Token made
            </li>
            <li className={enrolled ? "is-ok" : ""}>
              {enrolled ? <CircleCheck /> : pendingIcon}
              {enrolled ? "New identity issued" : "Not used yet"}
            </li>
            <li className={restarted ? "is-ok" : ""}>
              {restarted ? <CircleCheck /> : pendingIcon}
              {restarted ? "Agent restarted" : "No restart seen yet"}
            </li>
          </ul>
        )}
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
