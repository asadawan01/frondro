"use client";

/**
 * The thread: one renderer for live and finished conversations (`L2-M3-W05` §6.6). Each turn shows,
 * in order, the user's message; the router's route and reason (scope §3.8 :315); the investigation
 * card for an `investigate` turn; the answer — the streamed draft, markers removed and labelled
 * unverified, until `AnswerReady`'s verified segments replace it (D12, D29) — with citation chips
 * and "General" tags; the claims the verifier dropped; its state; and its start time.
 *
 * Text is plain React text: no Markdown, no linkification, no raw HTML injection, so a URL in model
 * text is never a link (D13). The one exception, by the owner's change of 2026-11-29: a verified answer renders a safe
 * Markdown subset with its chips in place (`answerMarkdown.tsx`), still with no link from model text, no `src` and no
 * injected HTML. The draft, the dropped claims and every other text stay plain. Times are absolute and nothing ticks, so a live render and a
 * replay produce the same DOM (D28); each turn is memoised on its `TurnView` (the fold shares
 * structure), so a streamed delta re-renders only its own turn.
 *
 * `L2-M3-W07` (D29): given `onSelect`, each turn's footer ends with a **Show the work** button that
 * selects it for the work panel, and the selected turn is marked (`aria-pressed`, `data-selected`).
 * Without `onSelect` the thread renders exactly as W05's.
 *
 * `L2-M3-W09` (§6.5, D28, D30): the thread is the case-first page's side column and its turn list.
 * Each block gains v0's speaker label — "You", then "SRE agent" over everything from the route line
 * down — for the rail; the markup, keys and hooks are otherwise W05's and W07's. The selected turn is
 * marked by shape as well as colour (a wider segment on the rail and the pressed button, in `sre.css`).
 *
 * Owner change 2026-11-30 (HOTFIX: sre-user-message-unrailed): like a coding agent's chat, the user's
 * message is off the rail — no dot, no line, flush with the thread's left edge — and its "You" label
 * is screen-reader text only, so the thread still says who is speaking. The rail is the agent's alone.
 */

import { CircleMinus, Info, PanelRight, TriangleAlert } from "lucide-react";
import { memo, type Ref } from "react";

import { Route, TurnState } from "@/gen/observability/sre/v1/investigator_pb";
import { formatClock } from "@/lib/format";

import { isOpen, type ChatState, type TurnView } from "./chatState";
import { AnswerMarkdown } from "./answerMarkdown";
import { Citations } from "./chips";
import { InvestigationCard } from "./InvestigationCard";
import { draftText, footer, nsToIso, rejectionText, routeBadge, SPEAKER, WORK_BUTTON } from "./present";

type TurnProps = { turn: TurnView; ledger: ChatState["ledger"]; selected: boolean; onSelect?: (turnId: string) => void };

const TurnArticle = memo(function TurnArticle({ turn, ledger, selected, onSelect }: TurnProps): React.JSX.Element {
  const running = turn.state === TurnState.RUNNING;
  const route = routeBadge(turn.route, running);
  const draft = turn.answer === null ? draftText(turn.draft) : "";
  const state = footer(turn);
  return (
    <article className={selected ? "sre-turn sre-turn--selected" : "sre-turn"} data-turn-id={turn.turnId} data-selected={selected ? "true" : undefined}>
      {turn.userText !== "" && (
        <div className="sre-turn__user">
          <span className="sr-only">{SPEAKER.user}</span>
          <span className="sre-turn__text">{turn.userText}</span>
        </div>
      )}
      <div className="sre-turn__agent">
        <span className="sre-turn__who">{SPEAKER.agent}</span>
        {route !== null && (
          <div className="sre-turn__route">
            <span className="badge badge--purple">
              <route.icon />
              {route.word}
            </span>
            {turn.reason !== "" && <span className="t-secondary">{turn.reason}</span>}
          </div>
        )}
        {(turn.route === Route.INVESTIGATE || turn.caseFile !== null) && <InvestigationCard turn={turn} />}
        {turn.answer !== null ? (
          <AnswerMarkdown segments={turn.answer} ledger={ledger} />
        ) : (
          draft.trim() !== "" && (
            <div className="sre-draft">
              {isOpen(turn) ? (
                <span className="sre-draft__label">
                  <Info />
                  Unverified draft
                </span>
              ) : (
                <span className="sre-draft__label sre-draft__label--partial">
                  <TriangleAlert />
                  Unverified partial answer
                </span>
              )}
              <p className="sre-draft__text" data-testid="sre-draft">
                {draft}
              </p>
            </div>
          )
        )}
        {turn.rejected.length > 0 && (
          <details className="sre-dropped" data-testid="sre-dropped" open>
            <summary>
              <CircleMinus />
              {`Dropped by the verifier (${String(turn.rejected.length)})`}
            </summary>
            <ul>
              {turn.rejected.map((claim, i) => (
                <li key={i}>
                  <span className="sre-dropped__claim">{claim.claim}</span> <span className="t-secondary">{rejectionText(claim.reason)}</span> <Citations ids={claim.evidenceIds} ledger={ledger} />
                </li>
              ))}
            </ul>
          </details>
        )}
        {(state !== null || turn.startedNs > 0n || onSelect !== undefined) && (
          <div className="sre-turn__foot">
            {state !== null && (
              <span className="sre-state">
                <state.icon className={running ? "spin" : undefined} />
                {state.word}
              </span>
            )}
            {turn.startedNs > 0n && <time className="sre-turn__time">{formatClock(nsToIso(turn.startedNs))}</time>}
            {onSelect !== undefined && (
              <button type="button" className="btn sre-turn__work" aria-pressed={selected} onClick={() => onSelect(turn.turnId)}>
                <PanelRight />
                {WORK_BUTTON}
              </button>
            )}
          </div>
        )}
      </div>
    </article>
  );
});

/** `ref` is the thread's element, which scrolls on its own from 1024 px (D-340: ChatPage scrolls it after a Send). */
export function Thread({ chat, selectedTurnId = null, onSelect, ref }: { chat: ChatState; selectedTurnId?: string | null; onSelect?: (turnId: string) => void; ref?: Ref<HTMLElement> }): React.JSX.Element {
  return (
    <section ref={ref} className="sre-thread" data-testid="sre-thread" role="log" aria-label="Conversation">
      {chat.turns.map((turn) => (
        <TurnArticle key={turn.turnId} turn={turn} ledger={chat.ledger} selected={turn.turnId === selectedTurnId} onSelect={onSelect} />
      ))}
    </section>
  );
}
