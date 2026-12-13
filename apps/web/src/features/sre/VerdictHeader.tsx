"use client";

/**
 * The verdict header (`L2-M3-W09` §6.3; D14, D15, D19, D28, D31): the selected turn's place in the
 * conversation with a stepper, its question, the page's one `h1` — the case file's verdict, else a
 * word for the turn's state — the state as an icon and a word, the confidence as a ring with its
 * value and meaning in text, and the notes: each ruled-out hypothesis and the claims the verifier
 * dropped. Everything is plain React text from the wire (D5, D-312); nothing here is a link.
 *
 * **Resume** and **Cancel** stay in the composer (D14): a paused turn's header says so in words and
 * has no button, so there is one submit path. While a turn runs the header shows the route's
 * progress headline and the board's leader, never the streamed draft (D15). The stepper pins the
 * adjacent turn through the same setter as **Show the work**; selecting moves neither focus nor
 * scroll (D32).
 */

import { ChevronLeft, ChevronRight, CircleSlash, LoaderCircle, TriangleAlert } from "lucide-react";

import { TurnState } from "@/gen/observability/sre/v1/investigator_pb";
import { formatClock } from "@/lib/format";
import { IconButton } from "@/ui/controls";
import { RingGauge } from "@/ui/diagram";

import { verdictView } from "./caseModel";
import type { ChatState } from "./chatState";
import { CONFIDENCE, droppedClaims, FOLLOW_LATEST, leadingSoFar, NEXT_TURN, nsToIso, PREVIOUS_TURN, RESUME_HINT, routeBadge, tryAgainAfter, turnOf, TURNS_NAV } from "./present";

export function VerdictHeader({ chat, index, pinned, onFollow, onSelect }: { chat: ChatState; index: number; pinned: boolean; onFollow: () => void; onSelect: (turnId: string) => void }): React.JSX.Element | null {
  const turn = chat.turns[index];
  if (turn === undefined) return null;
  const view = verdictView(chat.turns, index, chat.hypotheses);
  const route = routeBadge(turn.route, turn.state === TurnState.RUNNING);
  const prev = chat.turns[index - 1]?.turnId ?? null;
  const next = chat.turns[index + 1]?.turnId ?? null;
  return (
    <header className="sre-verdict" data-testid="sre-verdict" data-verdict={view.kind}>
      <div className="sre-verdict__nav">
        <span className="sre-verdict__kicker">
          {turnOf(index + 1, chat.turns.length)}
          {route !== null && ` · ${route.word}`}
        </span>
        <nav className="sre-verdict__stepper" aria-label={TURNS_NAV}>
          <IconButton label={PREVIOUS_TURN} disabled={prev === null} onClick={() => prev !== null && onSelect(prev)}>
            <ChevronLeft />
          </IconButton>
          <IconButton label={NEXT_TURN} disabled={next === null} onClick={() => next !== null && onSelect(next)}>
            <ChevronRight />
          </IconButton>
          {pinned && (
            <button type="button" className="btn sre-verdict__follow" onClick={onFollow}>
              {FOLLOW_LATEST}
            </button>
          )}
        </nav>
      </div>
      {turn.userText !== "" && <p className="sre-verdict__question">{turn.userText}</p>}
      <div className="sre-verdict__body">
        <div className="sre-verdict__main">
          <h1 className="sre-verdict__headline">
            {view.kind === "running" && <LoaderCircle className="spin" />}
            {view.headline}
          </h1>
          <p className="sre-verdict__state">
            <view.state.icon />
            {view.state.word}
          </p>
          {view.leader !== null && <p className="sre-verdict__line">{leadingSoFar(view.leader.title, view.leader.percent)}</p>}
          {view.exhausted.map((line) => (
            <p key={line} className="sre-verdict__line">
              {line}
            </p>
          ))}
          {view.pause !== null && view.pause.resumeAfterNs > 0n && <p className="sre-verdict__line">{tryAgainAfter(formatClock(nsToIso(view.pause.resumeAfterNs)))}</p>}
          {view.kind === "paused" && <p className="sre-verdict__line">{RESUME_HINT}</p>}
          {view.noCase !== null && <p className="sre-verdict__line">{view.noCase}</p>}
        </div>
        {view.confidence !== null && (
          <figure className="sre-verdict__confidence" data-tone={view.confidence.tone}>
            <RingGauge value={view.confidence.percent} tone={view.confidence.tone} />
            <figcaption>
              <span className="sre-verdict__conf-title">{CONFIDENCE}</span> <span className="sre-verdict__conf-value">{`${String(view.confidence.percent)}%`}</span> <span>{view.confidence.caption}</span>
            </figcaption>
          </figure>
        )}
      </div>
      {(view.ruledOut.length > 0 || view.dropped > 0) && (
        <ul className="sre-verdict__notes">
          {view.ruledOut.map((t) => (
            <li key={t}>
              <CircleSlash />
              {t}
            </li>
          ))}
          {view.dropped > 0 && (
            <li>
              <TriangleAlert />
              {droppedClaims(view.dropped)}
            </li>
          )}
        </ul>
      )}
    </header>
  );
}
