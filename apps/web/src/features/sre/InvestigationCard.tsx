"use client";

/**
 * An `investigate` turn's card (`L2-M3-W05` D3): while it runs, its state and three counts from the
 * turn's own events — records gathered, gaps found, hypotheses live out of those seen. A turn that
 * stops without a case file keeps its state and counts.
 *
 * `L2-M3-W09` (D11): on `CaseFileReady` the card ends in a one-line summary — the verdict, and
 * "Concluded · n%" or "Inconclusive" — so the thread still reads as a complete record. The full case
 * file, with its Markdown export, is the case view's, in the selected turn's Findings tab.
 */

import { CircleCheck, LoaderCircle, Microscope } from "lucide-react";

import { TurnState } from "@/gen/observability/sre/v1/investigator_pb";

import type { TurnView } from "./chatState";
import { caseOutcome, FINISHED, footer, INVESTIGATING, INVESTIGATION, workLine, type Word } from "./present";

export function InvestigationCard({ turn }: { turn: TurnView }): React.JSX.Element {
  let state: Word;
  if (turn.state === TurnState.RUNNING) state = { icon: LoaderCircle, word: INVESTIGATING };
  else state = footer(turn) ?? { icon: CircleCheck, word: FINISHED };
  return (
    <div className="sre-card" data-testid="sre-card">
      <div className="sre-card__head">
        <Microscope />
        <span className="t-body-strong">{INVESTIGATION}</span>
      </div>
      {turn.caseFile !== null ? (
        <div className="sre-card__summary">
          {turn.caseFile.verdict !== "" && <p className="sre-card__verdict">{turn.caseFile.verdict}</p>}
          <span className="sre-card__outcome">{caseOutcome(turn.caseFile)}</span>
        </div>
      ) : (
        <div className="sre-card__live">
          <span className="sre-state">
            <state.icon className={turn.state === TurnState.RUNNING ? "spin" : undefined} />
            {state.word}
          </span>
          <span className="sre-card__counts">{workLine(turn.work)}</span>
        </div>
      )}
    </div>
  );
}
