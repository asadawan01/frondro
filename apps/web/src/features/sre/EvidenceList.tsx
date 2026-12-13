"use client";

/**
 * The Evidence tab (`L2-M3-W09` §6.4; D2, D5): the selected turn's records in the order the turn
 * gathered or cited them, each from wire data only — its citation chip (the one link, through
 * `safeAppPath`, else a dead chip), its signal or tool, the container, the time or range, the excerpt
 * as plain text (never linkified or parsed, D-312), "From" its sources, and **Cited** when the turn's
 * answer or case file cites it. No readout, unit or note is invented from the excerpt.
 */

import type { Evidence } from "@/gen/observability/sre/v1/investigator_pb";

import { evidenceRows, rangeText, type EvidenceRow } from "./caseModel";
import type { TurnView } from "./chatState";
import { Citations, useContainerName, useHostName } from "./chips";
import { CITED, EVIDENCE_EMPTY, FROM } from "./present";

function Row({ row, ledger }: { row: EvidenceRow; ledger: ReadonlyMap<string, Evidence> }): React.JSX.Element {
  const { id, evidence, cited } = row;
  const container = evidence?.container;
  const hostName = useHostName(container?.hostId ?? "");
  const containerName = useContainerName(container?.hostId ?? "", container?.containerId ?? "");
  const when = rangeText(evidence);
  return (
    <li className="sre-evidence__item" data-evidence-id={id} data-cited={cited ? "true" : undefined}>
      <div className="sre-evidence__head">
        <Citations ids={[id]} ledger={ledger} />
        {evidence !== null && <span className="sre-evidence__source">{evidence.signal !== "" ? evidence.signal : evidence.tool}</span>}
        {cited && <span className="sre-evidence__cited">{CITED}</span>}
      </div>
      {container !== undefined && <p className="sre-evidence__where">{`${hostName} · ${containerName}`}</p>}
      {when !== null && <p className="sre-evidence__when">{when}</p>}
      {evidence !== null && evidence.excerpt !== "" && <p className="sre-evidence__excerpt">{evidence.excerpt}</p>}
      {evidence !== null && evidence.derivedFrom.length > 0 && (
        <p className="sre-evidence__from">
          {FROM} <Citations ids={evidence.derivedFrom} ledger={ledger} />
        </p>
      )}
    </li>
  );
}

export function EvidenceList({ turn, ledger }: { turn: TurnView; ledger: ReadonlyMap<string, Evidence> }): React.JSX.Element {
  const rows = evidenceRows(turn, ledger);
  if (rows.length === 0) return <p className="t-secondary">{EVIDENCE_EMPTY}</p>;
  return (
    <ol className="sre-evidence">
      {rows.map((row) => (
        <Row key={row.id} row={row} ledger={ledger} />
      ))}
    </ol>
  );
}
