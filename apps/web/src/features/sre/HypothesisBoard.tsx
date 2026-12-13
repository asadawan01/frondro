"use client";

/**
 * The hypothesis board (`L2-M3-W07` §6.7; D4, D11(b), D34; scope §3.8 :332, :337): the selected
 * turn's hypotheses at their latest values in that turn, live first, then untestable, then those with
 * no status, then refuted. Each row shows its status in an icon and a word, its half-even percent
 * (D33) and the leader; **Contributions (n)** opens every log-odds contribution to it up to this turn,
 * whose sum is the row's log-odds (D-279), each with its evidence chip. A refuted title is struck
 * through; an untestable row is hatched and says why in words — the wire names no blind spot per
 * hypothesis, so the row points at the case file's next steps (D4, D-310). The skeptic's challenges
 * are pinned under the row they name (S07 H4). Everything is plain text (D-312).
 */

import { useMemo, useState } from "react";

import { HypothesisStatus, type Evidence } from "@/gen/observability/sre/v1/investigator_pb";
import { WeightBar } from "@/ui/diagram";

import type { TurnView } from "./chatState";
import { Citations } from "./chips";
import { boardView, contributionsFor } from "./panelModel";
import {
  BOARD_EMPTY,
  contributionsLabel,
  dispositionWord,
  fromTurn,
  isLiveHypothesis,
  LEADING,
  OTHER_CHALLENGES,
  percent,
  SKEPTIC,
  stanceWord,
  statusWord,
  UNTESTABLE_LINE,
  UNTESTABLE_SEE_CASE,
  weightText,
} from "./present";

const statusKey = (status: number): "live" | "untestable" | "unspecified" | "refuted" => {
  if (isLiveHypothesis(status)) return "live";
  if (status === HypothesisStatus.UNTESTABLE) return "untestable";
  if (status === HypothesisStatus.UNSPECIFIED) return "unspecified";
  return "refuted";
};

function Challenge({ disposition, text }: { disposition: number; text: string }): React.JSX.Element {
  const word = dispositionWord(disposition);
  return (
    <div className="sre-board__challenge">
      <span className="t-body-strong">{SKEPTIC}</span>{" "}
      <span className="sre-board__disposition">
        <word.icon />
        {word.word}
      </span>{" "}
      <span>{text}</span>
    </div>
  );
}

export function HypothesisBoard({ turns, index, ledger }: { turns: readonly TurnView[]; index: number; ledger: ReadonlyMap<string, Evidence> }): React.JSX.Element {
  const view = useMemo(() => boardView(turns, index), [turns, index]);
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(new Set());
  const turn = turns[index];
  if (view.rows.length === 0 && view.otherChallenges.length === 0) return <p className="t-secondary">{BOARD_EMPTY}</p>;

  const toggle = (id: string): void =>
    setExpanded((before) => {
      const next = new Set(before);
      if (!next.delete(id)) next.add(id);
      return next;
    });

  return (
    <>
      {view.rows.length === 0 ? (
        <p className="t-secondary">{BOARD_EMPTY}</p>
      ) : (
        <ul className="sre-board">
          {view.rows.map((row) => {
            const key = statusKey(row.status);
            const status = statusWord(row.status);
            const entries = contributionsFor(turns, index, row.hypothesisId);
            const open = expanded.has(row.hypothesisId);
            const title = row.title === "" ? row.hypothesisId : row.title;
            return (
              <li key={row.hypothesisId} className={`sre-board__row sre-board__row--${key}`} data-hypothesis-id={row.hypothesisId} data-status={key} data-leader={row.leader ? "true" : undefined}>
                <div className="sre-board__head">
                  <span className={key === "refuted" ? "sre-board__title sre-board__title--refuted" : "sre-board__title"}>{title}</span>
                  <span className="sre-board__status">
                    <status.icon />
                    {status.word}
                  </span>
                  <span className="sre-board__percent">{`${String(percent(row.confidence))}%`}</span>
                  {row.leader && <span className="badge badge--green">{LEADING}</span>}
                </div>
                {key === "untestable" && (
                  <p className="sre-board__why">
                    {UNTESTABLE_LINE}
                    {turn?.caseFile !== null && turn?.caseFile !== undefined && ` ${UNTESTABLE_SEE_CASE}`}
                  </p>
                )}
                <div className="sre-board__weights">
                  <WeightBar
                    segments={entries.map((e, i) => ({ key: `${String(e.turnNumber)}:${e.contribution.evidenceId}:${String(i)}`, weight: e.contribution.weight, label: `${stanceWord(e.contribution.stance).word} ${weightText(e.contribution.weight)} · ${e.contribution.evidenceId}` }))}
                    label={`Contributions to ${title}`}
                  />
                  <span className="sre-board__logodds">{`Log-odds ${weightText(row.logOdds)}`}</span>
                </div>
                <button type="button" className="btn sre-board__toggle" aria-expanded={open} onClick={() => toggle(row.hypothesisId)}>
                  {contributionsLabel(entries.length)}
                </button>
                {open && (
                  <ul className="sre-board__contributions" data-testid="sre-contributions">
                    {entries.map((e, i) => {
                      const stance = stanceWord(e.contribution.stance);
                      return (
                        <li key={`${String(e.turnNumber)}:${e.contribution.evidenceId}:${String(i)}`}>
                          <span className="sre-board__stance" data-stance={stance.word.toLowerCase()}>
                            <stance.icon />
                            {stance.word}
                          </span>{" "}
                          <span>{weightText(e.contribution.weight)}</span> <Citations ids={[e.contribution.evidenceId]} ledger={ledger} />
                          {e.earlier && <span className="t-secondary">{` ${fromTurn(e.turnNumber)}`}</span>}
                        </li>
                      );
                    })}
                  </ul>
                )}
                {row.challenges.map((c, i) => (
                  <Challenge key={i} disposition={c.disposition} text={c.text} />
                ))}
              </li>
            );
          })}
        </ul>
      )}
      {view.otherChallenges.length > 0 && (
        <div className="sre-board__others">
          <h4 className="t-section">{OTHER_CHALLENGES}</h4>
          {view.otherChallenges.map((c, i) => (
            <Challenge key={i} disposition={c.disposition} text={c.text} />
          ))}
        </div>
      )}
    </>
  );
}
