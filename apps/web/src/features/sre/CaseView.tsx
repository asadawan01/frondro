"use client";

/**
 * The case view (`L2-M3-W09` §6.2; scope §3.5.9 :250; 🔶11 choice 3, amending 🔶10 choice 3; D9,
 * D10, D23, D27): the case column's body for the selected turn, live while it runs — the verdict
 * header, the incident canvas, and the **Findings / Evidence / Run** tabs holding the hypothesis board
 * and the case file, the evidence, and the reasoning map with the tool ledger. It was `L2-M3-W07`'s
 * work panel (`WorkPanel.tsx`), and keeps its test hooks: the root is `sre-panel` with `data-turn-id`,
 * and every section keeps its id.
 *
 * One renderer serves live and finished conversations: every part derives from W05's one fold
 * (D-313) and nothing ticks. **Every panel stays mounted** and an inactive one is `hidden` (D9): the
 * map reads the graph once per page and the timeline's reads stay cached, so switching tabs or turns
 * reads nothing new. This component is never keyed by turn, and the chosen tab survives a switch; it
 * is component state, never in the URL (D27).
 *
 * The tabs follow the WAI-ARIA APG pattern with automatic activation (§7 F1): roving `tabIndex`, the
 * arrow keys with wrap, Home and End. The export (W07 D8, D9) is the agent's own `case_markdown`,
 * byte for byte, downloaded through a detached anchor whose object URL is revoked at once.
 */

import { useRef, useState, type KeyboardEvent } from "react";

import { TurnState } from "@/gen/observability/sre/v1/investigator_pb";
import type { FetchStatsHistory } from "@/features/stats/StatsHistory";
import { toast } from "@/ui/feedback";

import { evidenceRows } from "./caseModel";
import { caseMarkdown } from "./caseMarkdown";
import { CaseFileView } from "./CaseFileView";
import type { ChatState } from "./chatState";
import { EvidenceList } from "./EvidenceList";
import { EvidenceTimeline, type TimelineContext } from "./EvidenceTimeline";
import { HypothesisBoard } from "./HypothesisBoard";
import { CASE_LABEL, EXPORTED, LIVE, SECTION, TABLIST_LABEL, TABS } from "./present";
import { ReasoningMap } from "./ReasoningMap";
import { ToolLedger } from "./ToolLedger";
import { VerdictHeader } from "./VerdictHeader";

const TAB_IDS = ["findings", "evidence", "run"] as const;
type TabId = (typeof TAB_IDS)[number];

/** W07 D9: a detached anchor, clicked, then its object URL revoked (the `LogViewer` precedent). */
function download(text: string, name: string): void {
  const blob = new Blob([text], { type: "text/markdown;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  a.click();
  URL.revokeObjectURL(url);
}

/** APG keys with automatic activation: the index to move to, or null for any other key. */
function moveTo(key: string, at: number): number | null {
  const n = TAB_IDS.length;
  if (key === "ArrowRight") return (at + 1) % n;
  if (key === "ArrowLeft") return (at - 1 + n) % n;
  if (key === "Home") return 0;
  if (key === "End") return n - 1;
  return null;
}

export function CaseView({
  chat,
  turnId,
  pinned,
  onFollow,
  onSelect,
  conversationId,
  context,
  fetchHistory,
}: {
  chat: ChatState;
  turnId: string;
  /** A turn other than the latest is selected: offer to follow the latest again (W07 D11(a)). */
  pinned: boolean;
  onFollow: () => void;
  /** D19: the stepper pins the adjacent turn through the same setter the thread uses. */
  onSelect: (turnId: string) => void;
  conversationId: string;
  context: TimelineContext | null;
  fetchHistory: FetchStatsHistory;
}): React.JSX.Element | null {
  const [active, setActive] = useState<TabId>("findings");
  const tabs = useRef(new Map<TabId, HTMLButtonElement>());
  const index = chat.turns.findIndex((t) => t.turnId === turnId);
  const turn = chat.turns[index];
  if (turn === undefined) return null;

  const caseFile = turn.caseFile;
  const exportIt = (): void => {
    if (caseFile === null) return;
    const titles = new Map([...chat.hypotheses].filter(([, h]) => h.title !== "").map(([id, h]) => [id, h.title]));
    download(caseMarkdown(caseFile, chat.ledger, chat.gaps, titles), `case-file-${conversationId}-turn-${String(turn.number)}.md`);
    toast(EXPORTED);
  };
  const roving = (e: KeyboardEvent<HTMLButtonElement>, at: number): void => {
    const to = moveTo(e.key, at);
    const id = to === null ? undefined : TAB_IDS[to];
    if (id === undefined) return;
    e.preventDefault();
    setActive(id);
    tabs.current.get(id)?.focus();
  };
  const count = (id: TabId): { text: string; live: boolean } | null => {
    if (id === "evidence") return { text: String(evidenceRows(turn, chat.ledger).length), live: false };
    if (id === "run" && turn.state === TurnState.RUNNING) return { text: LIVE, live: true };
    return null;
  };

  return (
    <section className="sre-case" data-testid="sre-panel" data-turn-id={turnId} aria-label={CASE_LABEL}>
      <VerdictHeader chat={chat} index={index} pinned={pinned} onFollow={onFollow} onSelect={onSelect} />
      <section className="sre-canvas" aria-labelledby="sre-panel-timeline" data-testid="sre-timeline">
        <h2 id="sre-panel-timeline" className="sre-canvas__title">
          {SECTION.timeline}
        </h2>
        <EvidenceTimeline turn={turn} chat={chat} context={context} fetchHistory={fetchHistory} />
      </section>
      <div className="sre-tabs" data-testid="sre-tabs">
        <div role="tablist" aria-label={TABLIST_LABEL} className="sre-tabs__list">
          {TAB_IDS.map((id, at) => {
            const c = count(id);
            return (
              <button
                key={id}
                type="button"
                role="tab"
                id={`sre-tab-${id}`}
                className="sre-tabs__tab"
                aria-selected={active === id}
                aria-controls={`sre-tabpanel-${id}`}
                tabIndex={active === id ? 0 : -1}
                ref={(el) => {
                  if (el === null) tabs.current.delete(id);
                  else tabs.current.set(id, el);
                }}
                onClick={() => setActive(id)}
                onKeyDown={(e) => roving(e, at)}
              >
                {TABS[id]}
                {c !== null && (
                  <>
                    {" "}
                    <span className="sre-tabs__count" data-live={c.live ? "true" : undefined}>
                      {c.text}
                    </span>
                  </>
                )}
              </button>
            );
          })}
        </div>
        <div role="tabpanel" id="sre-tabpanel-findings" aria-labelledby="sre-tab-findings" tabIndex={0} hidden={active !== "findings"} className="sre-tabs__panel sre-findings">
          <section className="sre-findings__board" aria-labelledby="sre-panel-board" data-testid="sre-board">
            <h3 id="sre-panel-board" className="t-section">
              {SECTION.board}
            </h3>
            <HypothesisBoard turns={chat.turns} index={index} ledger={chat.ledger} />
          </section>
          {caseFile !== null && (
            <section className="sre-findings__case" aria-labelledby="sre-panel-casefile-title" data-testid="sre-panel-casefile">
              <h3 id="sre-panel-casefile-title" className="t-section">
                {SECTION.caseFile}
              </h3>
              <CaseFileView caseFile={caseFile} ledger={chat.ledger} gaps={chat.gaps} hypotheses={chat.hypotheses} onExport={exportIt} />
            </section>
          )}
        </div>
        <div role="tabpanel" id="sre-tabpanel-evidence" aria-labelledby="sre-tab-evidence" tabIndex={0} hidden={active !== "evidence"} className="sre-tabs__panel">
          <section aria-labelledby="sre-panel-evidence" data-testid="sre-evidence">
            <h3 id="sre-panel-evidence" className="t-section">
              {SECTION.evidence}
            </h3>
            <EvidenceList turn={turn} ledger={chat.ledger} />
          </section>
        </div>
        <div role="tabpanel" id="sre-tabpanel-run" aria-labelledby="sre-tab-run" tabIndex={0} hidden={active !== "run"} className="sre-tabs__panel sre-run">
          <section className="sre-run__map" aria-labelledby="sre-panel-map" data-testid="sre-map">
            <h3 id="sre-panel-map" className="t-section">
              {SECTION.map}
            </h3>
            <ReasoningMap turn={turn} chat={chat} />
          </section>
          <section className="sre-run__ledger" aria-labelledby="sre-panel-ledger" data-testid="sre-ledger">
            <h3 id="sre-panel-ledger" className="t-section">
              {SECTION.ledger}
            </h3>
            <ToolLedger turns={chat.turns} index={index} ledger={chat.ledger} />
          </section>
        </div>
      </div>
    </section>
  );
}
