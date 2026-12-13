"use client";

/**
 * The tool ledger and the budget gauges (`L2-M3-W07` §6.7; D7, D17, D35, D36; scope §3.8 :338).
 * One row per `ToolCall` in arrival order — time, tool, node, duration, its outcome in words, and the
 * records it returned, the wire's only "size" — never deduplicated, so a resumed node's first attempt
 * stays beside its re-run and reads "No result" once the turn is not running (S08 R3). The arguments
 * are the row's title, as plain text (they are redacted by the agent, proto :282).
 *
 * The gauges read the turn's last `BudgetTick` only: "This turn" and "This conversation" as of that
 * turn, a `Meter` where a limit exists and "No limit" where it does not (proto :413). No client clock
 * ticks a number (D36), so a live view and a replay agree.
 */

import type { Evidence } from "@/gen/observability/sre/v1/investigator_pb";
import { formatClock } from "@/lib/format";
import { Meter } from "@/ui/charts";

import type { TurnView } from "./chatState";
import { Citations } from "./chips";
import { budgetRows, callStatus, conversationCallCount } from "./panelModel";
import { BUDGET_EMPTY, budgetText, busyRetries, CACHED, callWord, excerptTitle, GAUGE_GROUP, GAUGE_ROW, LEDGER_EMPTY, ledgerCounts, msText, nsToIso, records } from "./present";

function Gauges({ scope, turn }: { scope: keyof typeof GAUGE_GROUP; turn: TurnView }): React.JSX.Element {
  const group = GAUGE_GROUP[scope];
  const tick = turn.panel.budget;
  return (
    <div className="sre-ledger__gauges" data-scope={scope}>
      <h4 className="t-section">{group}</h4>
      {tick === null ? (
        <p className="t-secondary">{BUDGET_EMPTY}</p>
      ) : (
        budgetRows(scope === "turn" ? tick.turn : tick.conversation).map((row) => (
          <div key={row.key} className="sre-gauge" data-budget={row.key}>
            <span className="sre-gauge__name">{GAUGE_ROW[row.key]}</span>
            <span className="sre-gauge__value">{budgetText(row)}</span>
            {row.limit > 0 && <Meter value={row.used} max={row.limit} label={`${group} ${GAUGE_ROW[row.key].toLowerCase()}`} />}
          </div>
        ))
      )}
    </div>
  );
}

export function ToolLedger({ turns, index, ledger }: { turns: readonly TurnView[]; index: number; ledger: ReadonlyMap<string, Evidence> }): React.JSX.Element | null {
  const turn = turns[index];
  if (turn === undefined) return null;
  const calls = turn.panel.calls;
  return (
    <div className="sre-ledger">
      <p className="sre-ledger__counts">{ledgerCounts(calls.length, conversationCallCount(turns, index))}</p>
      {calls.length === 0 ? (
        <p className="t-secondary">{LEDGER_EMPTY}</p>
      ) : (
        <div className="sre-ledger__scroll">
          <table className="sre-ledger__calls">
            <thead>
              <tr>
                <th scope="col">Time</th>
                <th scope="col">Tool</th>
                <th scope="col">Node</th>
                <th scope="col">Took</th>
                <th scope="col">Outcome</th>
                <th scope="col">Records</th>
              </tr>
            </thead>
            <tbody>
              {calls.map((row, i) => {
                const status = callStatus(row, turn);
                const result = row.result;
                return (
                  <tr key={`${row.callId}:${String(i)}`} data-call-id={row.callId} data-status={status} title={row.argumentsJson === "" ? undefined : excerptTitle(row.argumentsJson)}>
                    <td>{row.calledNs > 0n ? formatClock(nsToIso(row.calledNs)) : "—"}</td>
                    <td>{row.tool === "" ? "—" : row.tool}</td>
                    <td>{row.nodeId === "" ? "—" : row.nodeId}</td>
                    <td>{result === null ? "—" : msText(Number(result.durationMs))}</td>
                    <td>
                      <span className="sre-ledger__status">{callWord(status, result?.error ?? "")}</span>
                      {result?.cached === true && <span className="badge badge--plain">{CACHED}</span>}
                      {result !== null && result.busyRetries > 0 && <span className="badge badge--yellow">{busyRetries(result.busyRetries)}</span>}
                    </td>
                    <td>
                      {result === null ? "—" : records(result.evidenceIds.length)} <Citations ids={result?.evidenceIds ?? []} ledger={ledger} />
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
      <Gauges scope="turn" turn={turn} />
      <Gauges scope="conversation" turn={turn} />
    </div>
  );
}
