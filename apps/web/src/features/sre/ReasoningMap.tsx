"use client";

/**
 * The reasoning map (`L2-M3-W07` §6.7; D5, D6, D7, D11(d), D12, D13, D31): the agent's graph as
 * `GetGraph` lays it out (🔶9 choice 9, D-298), with the selected turn's path lit and each node's
 * state as a word, `×n` for parallel runs and `loop k` for a later pass. A node opens a sheet with
 * what the wire carries — its runs, its tool calls and its failure; there are no inputs or outputs
 * on the wire, so none are shown (D5). Runs whose node is not in today's graph are listed beneath,
 * and a turn that ran under another configuration says so (D13).
 *
 * The graph is read once per mount through the session-checked route (`GET /api/sre/graph`, D31);
 * the panel keeps this component mounted across turn selections, so that is once per chat page. A
 * 401 signs out (W05 D15), and a result after unmount is ignored (invariant 5).
 */

import { useRouter } from "next/navigation";
import { useEffect, useEffectEvent, useMemo, useState } from "react";

import type { Graph } from "@/gen/observability/sre/v1/investigator_pb";
import { getGraph, isSignedOut } from "@/lib/api/sre";
import { formatClock, formatCount } from "@/lib/format";
import { GraphMap } from "@/ui/diagram";
import { Sheet } from "@/ui/overlay";

import type { ChatState, NodeRun, TurnView } from "./chatState";
import { Citations } from "./chips";
import { callStatus, mapView, runsByNode, runTone } from "./panelModel";
import { callWord, footer, MAP_LOADING, MAP_OLDER_CONFIG, MAP_RELOAD, MAP_STRAYS, MAP_UNAVAILABLE, msText, nsToIso, ROOT_BODY, runWord, SECTION } from "./present";

type GraphState = { state: "loading" } | { state: "ok"; graph: Graph } | { state: "error" };

/** One run's facts, each omitted when empty or zero (D5). */
function runFacts(run: NodeRun): string[] {
  const facts = [`Run ${run.runId}`, `Pass ${String(run.loop + 1)}`];
  if (run.startedNs > 0n) facts.push(`Started ${formatClock(nsToIso(run.startedNs))}`);
  const done = run.finished;
  if (done !== null) {
    if (done.durationMs > 0n) facts.push(`Took ${msText(Number(done.durationMs))}`);
    if (done.tokens > 0n) facts.push(`Tokens ${formatCount(Number(done.tokens))}`);
    if (done.modelId !== "") facts.push(`Model ${done.modelId}`);
    if (done.promptHash !== "") facts.push(`Prompt hash ${done.promptHash}`);
  }
  return facts;
}

/** D5: a node's sheet body — where it lives, its runs, its calls, and why it ended when it did not finish. */
function NodeSheet({ nodeId, graph, turn, chat }: { nodeId: string; graph: Graph | null; turn: TurnView; chat: ChatState }): React.JSX.Element {
  const node = graph?.nodes.find((n) => n.nodeId === nodeId);
  const body = node === undefined || node.subgraph === "" ? ROOT_BODY : (graph?.nodes.find((n) => n.nodeId === node.subgraph)?.label ?? node.subgraph);
  const runs = runsByNode(turn).get(nodeId) ?? [];
  const calls = turn.panel.calls.filter((c) => c.nodeId === nodeId);
  const stopped = runs.some((r) => runTone(r, turn) === "stopped");
  const ended = footer(turn);
  return (
    <div className="sre-map__sheet">
      <p className="t-secondary">{`${nodeId} · ${body}`}</p>
      <h4 className="t-section">Runs</h4>
      {runs.length === 0 ? (
        <p className="t-secondary">{runWord("idle")}</p>
      ) : (
        <ul className="sre-map__runs">
          {runs.map((run) => (
            <li key={run.runId} data-run-id={run.runId}>
              <span className="sre-map__run-state">{runWord(runTone(run, turn))}</span>
              {runFacts(run).map((fact) => (
                <span key={fact} className="sre-map__fact">
                  {fact}
                </span>
              ))}
            </li>
          ))}
        </ul>
      )}
      {calls.length > 0 && (
        <>
          <h4 className="t-section">Tool calls</h4>
          <ul className="sre-map__calls">
            {calls.map((call, i) => (
              <li key={`${call.callId}:${String(i)}`} data-call-id={call.callId}>
                <span className="t-body-strong">{call.tool === "" ? call.callId : call.tool}</span> <span>{callWord(callStatus(call, turn), call.result?.error ?? "")}</span>{" "}
                <Citations ids={call.result?.evidenceIds ?? []} ledger={chat.ledger} />
              </li>
            ))}
          </ul>
        </>
      )}
      {turn.panel.failedNodeId === nodeId && turn.failure !== null && <p className="sre-map__failure">{turn.failure === "" ? "Failed" : `Failed: ${turn.failure}`}</p>}
      {stopped && ended !== null && <p className="sre-map__ended">{ended.word}</p>}
    </div>
  );
}

export function ReasoningMap({ turn, chat }: { turn: TurnView; chat: ChatState }): React.JSX.Element {
  const router = useRouter();
  const [graph, setGraph] = useState<GraphState>({ state: "loading" });
  const [attempt, setAttempt] = useState(0);
  const [open, setOpen] = useState<string | null>(null);

  const signedOut = useEffectEvent(() => {
    router.replace("/login");
    router.refresh();
  });

  useEffect(() => {
    let live = true;
    void getGraph().then((outcome) => {
      if (!live) return;
      if (outcome.ok) setGraph({ state: "ok", graph: outcome.value });
      else if (isSignedOut(outcome)) signedOut();
      else setGraph({ state: "error" });
    });
    return () => {
      live = false;
    };
  }, [attempt]);

  const loaded = graph.state === "ok" ? graph.graph : null;
  const view = useMemo(() => (loaded === null ? null : mapView(loaded, turn)), [loaded, turn]);
  const title = open === null ? "" : (loaded?.nodes.find((n) => n.nodeId === open)?.label ?? open);

  let body: React.JSX.Element;
  if (graph.state === "loading") {
    body = <p className="t-secondary">{MAP_LOADING}</p>;
  } else if (view === null) {
    body = (
      <p className="sre-map__status" role="status">
        {MAP_UNAVAILABLE}{" "}
        <button
          type="button"
          className="btn"
          onClick={() => {
            setGraph({ state: "loading" });
            setAttempt((n) => n + 1);
          }}
        >
          {MAP_RELOAD}
        </button>
      </p>
    );
  } else {
    body = (
      <>
        {view.digestDiffers && <p className="sre-map__note">{MAP_OLDER_CONFIG}</p>}
        <GraphMap nodes={view.nodes} edges={view.edges} label={SECTION.map} selectedId={open} onSelect={setOpen} />
        {view.strays.length > 0 && (
          <div className="sre-map__strays">
            <h4 className="t-section">{MAP_STRAYS}</h4>
            <ul>
              {view.strays.map((stray) => (
                <li key={stray.nodeId} data-node-id={stray.nodeId}>
                  <button type="button" className="btn" onClick={() => setOpen(stray.nodeId)}>
                    {stray.nodeId}
                  </button>{" "}
                  <span>{runWord(stray.tone)}</span>
                </li>
              ))}
            </ul>
          </div>
        )}
      </>
    );
  }

  return (
    <div className="sre-map">
      {body}
      <Sheet open={open !== null} onClose={() => setOpen(null)} title={title}>
        {open !== null && <NodeSheet nodeId={open} graph={loaded} turn={turn} chat={chat} />}
      </Sheet>
    </div>
  );
}
