"use client";

/**
 * An investigation's case file (`L2-M3-W05` D2; S07 H4, met jointly with `L2-M3-W07`): the verdict,
 * the leading hypothesis with its confidence, the timeline and the ruled-out hypotheses with their
 * citations, the blind spots (`blind_spot_gap_ids`, D-310), the read-only next steps, and what would
 * settle it when inconclusive. Empty sections are omitted. Everything is plain text (D13). W07's
 * case file view reuses this component and adds the Markdown export (D1, H1).
 *
 * `L2-M3-W07` (D10, D33): the percent is half-even, as the agent's `case_markdown` rounds it, so the
 * page and its export agree; `onExport`, given only by the work panel, puts **Export Markdown** in the
 * head. The thread's card passes none, so it renders as before.
 *
 * `L2-M3-W09` (§6.7, D11, D28): the case view's Findings tab is now its only home. Its timeline is
 * headed "Chain of events", so the page has one "timeline" (the canvas), and its outcome words come
 * from `present.ts`; class names, lists and the export are kept.
 */

import { CircleCheck, CircleSlash, FileDown } from "lucide-react";

import type { CaseFile, Evidence, Gap } from "@/gen/observability/sre/v1/investigator_pb";
import { formatDateTime } from "@/lib/format";
import { Badge } from "@/ui/feedback";

import { Citations } from "./chips";
import { CHAIN_OF_EVENTS, CONCLUDED, EXPORT_MARKDOWN, INCONCLUSIVE, nsToIso, percent } from "./present";

type Props = {
  caseFile: CaseFile;
  ledger: ReadonlyMap<string, Evidence>;
  gaps: ReadonlyMap<string, Gap>;
  hypotheses: ReadonlyMap<string, { title: string }>;
  /** W07 D10: the case view's Markdown export (W09: the case file's only home). */
  onExport?: () => void;
};

export function CaseFileView({ caseFile, ledger, gaps, hypotheses, onExport }: Props): React.JSX.Element {
  const title = (id: string): string => hypotheses.get(id)?.title || id;
  const blindSpot = (id: string): string => {
    const gap = gaps.get(id);
    return gap === undefined ? id : `${gap.kind.replaceAll("_", " ")}: ${gap.detail}`;
  };
  return (
    <div className="sre-casefile" data-testid="sre-casefile">
      <div className="sre-casefile__head">
        {caseFile.inconclusive ? (
          <Badge tone="yellow" icon={CircleSlash}>
            {INCONCLUSIVE}
          </Badge>
        ) : (
          <Badge tone="green" icon={CircleCheck}>
            {CONCLUDED}
          </Badge>
        )}
        {onExport !== undefined && (
          <button type="button" className="btn" onClick={onExport}>
            <FileDown />
            {EXPORT_MARKDOWN}
          </button>
        )}
      </div>
      {caseFile.verdict !== "" && <p className="sre-casefile__verdict">{caseFile.verdict}</p>}
      {!caseFile.inconclusive && caseFile.hypothesisId !== "" && (
        <p className="sre-casefile__leader">{`Leading hypothesis: ${title(caseFile.hypothesisId)} · confidence ${String(percent(caseFile.confidence))}%`}</p>
      )}
      {caseFile.timeline.length > 0 && (
        <section className="sre-casefile__section">
          <h4 className="t-section">{CHAIN_OF_EVENTS}</h4>
          <ol className="sre-casefile__chain">
            {caseFile.timeline.map((entry, i) => (
              <li key={i}>
                <time className="sre-casefile__time">{formatDateTime(nsToIso(entry.timeUnixNano))}</time> <span>{entry.text}</span> <Citations ids={entry.evidenceIds} ledger={ledger} />
              </li>
            ))}
          </ol>
        </section>
      )}
      {caseFile.rejected.length > 0 && (
        <section className="sre-casefile__section">
          <h4 className="t-section">Ruled out</h4>
          <ul>
            {caseFile.rejected.map((entry, i) => (
              <li key={i}>
                <strong>{title(entry.hypothesisId)}</strong> <span>{entry.reason}</span> <Citations ids={entry.evidenceIds} ledger={ledger} />
              </li>
            ))}
          </ul>
        </section>
      )}
      {caseFile.blindSpotGapIds.length > 0 && (
        <section className="sre-casefile__section">
          <h4 className="t-section">Blind spots</h4>
          <ul>
            {caseFile.blindSpotGapIds.map((id, i) => (
              <li key={i}>{blindSpot(id)}</li>
            ))}
          </ul>
        </section>
      )}
      {caseFile.nextSteps.length > 0 && (
        <section className="sre-casefile__section">
          <h4 className="t-section">Next steps</h4>
          <ul>
            {caseFile.nextSteps.map((step, i) => (
              <li key={i}>{step}</li>
            ))}
          </ul>
        </section>
      )}
      {caseFile.inconclusive && caseFile.settleWith !== "" && (
        <section className="sre-casefile__section">
          <h4 className="t-section">What would settle it</h4>
          <p>{caseFile.settleWith}</p>
        </section>
      )}
    </div>
  );
}
