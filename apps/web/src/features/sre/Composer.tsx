"use client";

/**
 * The composer (`L2-M3-W05` §6.5). Its mode is derived, never stored:
 *  - `loading` until the replay has caught up with the conversation's `last_seq`;
 *  - `running` while a turn runs — or from a send's 202 (or a Resume's 200) until the stream
 *    delivers that turn (D27; the 202's event never enters the fold) — with **Cancel**;
 *  - `paused` for a paused or interrupted turn, with its reason, **Resume** and **Cancel**;
 *  - `idle` otherwise. **Send** is disabled while any turn is open, running or paused (D18, proto :18).
 * The agent judges the message (W04 D13): its 400/409/429 detail shows verbatim, and a 401 goes to
 * `/login`. Every control is the same for every role (D-309): nothing here reads `useSession().can`.
 */

import { CirclePause, LoaderCircle, Play, SendHorizontal, Square } from "lucide-react";
import { useRouter } from "next/navigation";
import { useState, type ReactNode, type Ref } from "react";

import { TurnState } from "@/gen/observability/sre/v1/investigator_pb";
import { isSignedOut, type SreError } from "@/lib/api/sre";
import { formatClock } from "@/lib/format";

import { openTurn, type ChatState, type TurnView } from "./chatState";
import { errorText, nsToIso, pauseText } from "./present";

/** D27: set by a successful send or resume, superseded by the stream. */
export type Pending = { kind: "send"; turnId: string; number: number } | { kind: "resume"; turnId: string; atSeq: bigint };

export type ComposerMode =
  | { kind: "loading" }
  | { kind: "idle" }
  | { kind: "running"; turnId: string; number: number }
  | { kind: "paused"; turn: TurnView };

/** Whether `pending` still speaks for the turn: a send until its `TurnStarted` arrives; a resume until any later event of that turn. */
function pendingLive(pending: Pending, chat: ChatState): boolean {
  if (pending.kind === "send") return !chat.turns.some((t) => t.turnId === pending.turnId);
  const turn = chat.turns.find((t) => t.turnId === pending.turnId);
  return turn !== undefined && turn.state === TurnState.PAUSED && turn.resumePending && chat.lastSeq <= pending.atSeq;
}

export function composerMode(chat: ChatState, caughtUp: boolean, pending: Pending | null): ComposerMode {
  if (!caughtUp) return { kind: "loading" };
  if (pending !== null && pendingLive(pending, chat)) {
    const number = pending.kind === "send" ? pending.number : (chat.turns.find((t) => t.turnId === pending.turnId)?.number ?? 0);
    return { kind: "running", turnId: pending.turnId, number };
  }
  const open = openTurn(chat);
  if (open?.state === TurnState.RUNNING) return { kind: "running", turnId: open.turnId, number: open.number };
  if (open?.state === TurnState.PAUSED) return { kind: "paused", turn: open };
  return { kind: "idle" };
}

type Action = () => Promise<SreError | null>;

type Props = {
  mode: ComposerMode;
  onSend: (text: string) => Promise<SreError | null>;
  onCancel?: (turnId: string) => Promise<SreError | null>;
  onResume?: (turnId: string) => Promise<SreError | null>;
  /** The draft chip on `/sre`. */
  context?: ReactNode;
  textareaRef?: Ref<HTMLTextAreaElement>;
  autoFocus?: boolean;
  /** `L2-M3-W14` D5: the panel's remembered text, read at mount. */
  initialText?: string;
  /** `L2-M3-W14` D5: every user edit (the textarea's onChange); never the clear after a successful send (G6). */
  onTextChange?: (text: string) => void;
};

export function Composer({ mode, onSend, onCancel, onResume, context, textareaRef, autoFocus, initialText, onTextChange }: Props): React.JSX.Element {
  const router = useRouter();
  const [text, setText] = useState(initialText ?? "");
  const [busy, setBusy] = useState<"send" | "cancel" | "resume" | null>(null);
  const [error, setError] = useState<SreError | null>(null);

  const run = async (which: "send" | "cancel" | "resume", action: Action): Promise<boolean> => {
    setBusy(which);
    setError(null);
    const failed = await action();
    setBusy(null);
    if (failed === null) return true;
    if (isSignedOut(failed)) {
      router.replace("/login");
      router.refresh();
    } else {
      setError(failed);
    }
    return false;
  };

  const canSend = mode.kind === "idle" && busy === null && text.trim() !== "";
  const send = async (): Promise<void> => {
    if (!canSend) return;
    const sent = text;
    if (await run("send", () => onSend(sent))) setText("");
  };

  const turnId = mode.kind === "running" ? mode.turnId : mode.kind === "paused" ? mode.turn.turnId : null;
  const cancel = turnId !== null && onCancel !== undefined ? () => void run("cancel", () => onCancel(turnId)) : null;
  const resume = mode.kind === "paused" && onResume !== undefined ? () => void run("resume", () => onResume(mode.turn.turnId)) : null;

  return (
    <div className="sre-composer" data-testid="sre-composer">
      {context}
      {mode.kind === "running" && (
        <div className="sre-composer__status" role="status">
          <LoaderCircle className="spin" />
          <span className="grow">{`Turn ${String(mode.number)} is running`}</span>
          {cancel !== null && (
            <button type="button" className="btn" disabled={busy !== null} onClick={cancel}>
              <Square />
              Cancel
            </button>
          )}
        </div>
      )}
      {mode.kind === "paused" && (
        <div className="sre-composer__status" role="status">
          <CirclePause />
          <span className="grow">
            <span>{`Turn ${String(mode.turn.number)} is paused.`}</span> <span>{mode.turn.pause === null ? "Paused" : pauseText(mode.turn.pause)}</span>
            {mode.turn.pause !== null && mode.turn.pause.resumeAfterNs > 0n && <span>{` Try again after ${formatClock(nsToIso(mode.turn.pause.resumeAfterNs))}.`}</span>}
          </span>
          {resume !== null && (
            <button type="button" className="btn btn--primary" disabled={busy !== null} onClick={resume}>
              <Play />
              Resume
            </button>
          )}
          {cancel !== null && (
            <button type="button" className="btn" disabled={busy !== null} onClick={cancel}>
              <Square />
              Cancel
            </button>
          )}
        </div>
      )}
      <div className="sre-composer__row">
        <textarea
          ref={textareaRef}
          className="input sre-composer__input"
          aria-label="Message"
          rows={2}
          autoFocus={autoFocus}
          value={text}
          disabled={mode.kind === "loading"}
          placeholder={mode.kind === "loading" ? "Loading the conversation…" : "Ask about your containers…"}
          onChange={(e) => {
            setText(e.target.value);
            onTextChange?.(e.target.value);
          }}
          onKeyDown={(e) => {
            if (e.key !== "Enter" || e.shiftKey || e.nativeEvent.isComposing) return;
            e.preventDefault();
            void send();
          }}
        />
        <button type="button" className="btn btn--primary" disabled={!canSend} onClick={() => void send()}>
          <SendHorizontal />
          Send
        </button>
      </div>
      {error !== null && (
        <p className="sre-composer__error" role="alert">
          {errorText(error)}
        </p>
      )}
    </div>
  );
}
