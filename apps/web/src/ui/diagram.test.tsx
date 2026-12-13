import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { fireEvent, render } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { FIXTURE_GRAPH } from "@/lib/api/sreFake";

import { GraphMap, WeightBar, type DiagramNode } from "./diagram";

const here = dirname(fileURLToPath(import.meta.url));
const node = (n: { nodeId: string; label: string; x: number; y: number }, over: Partial<DiagramNode> = {}): DiagramNode => {
  const terminal = n.nodeId.endsWith("__start__") || n.nodeId.endsWith("__end__");
  return { id: n.nodeId, label: n.label, x: n.x, y: n.y, tone: "idle", word: terminal ? "" : "Not run", badges: [], terminal, ...over };
};

describe("GraphMap and WeightBar (L2-M3-W07 §6.5, D19)", () => {
  // W07-T9 (AC3, AC4, AC9; D19, D21) — the map sits on the caller's grid with fixed geometry; a node
  // shows its state as a class, a word and badges; non-terminal nodes are keyboard buttons; edges
  // read active or dashed with their labels; the weight bar splits about its centre on one scale; and
  // `src/ui` stays generic: no contract, no feature import, no injected HTML.
  it("W07-T9 — GraphMap geometry, states, selection and edges; WeightBar's signed segments; src/ui imports", () => {
    const root = FIXTURE_GRAPH.nodes.filter((n) => n.subgraph === "");
    const onSelect = vi.fn();
    const nodes = root.map((n) => (n.nodeId === "route" ? node(n, { tone: "running", word: "Running", badges: ["×2", "loop 1"] }) : node(n, n.nodeId === "lookup" ? { tone: "done", word: "Done" } : {})));
    const edges = [
      { key: "route>lookup", from: "route", to: "lookup", label: "lookup", active: true },
      { key: "route>answer", from: "route", to: "answer", label: "", active: false },
    ];
    const { container, rerender } = render(<GraphMap nodes={nodes} edges={edges} label="Reasoning map" onSelect={onSelect} />);
    expect(container.querySelector("svg")?.getAttribute("viewBox")).toBe("0 0 684 274");
    const route = container.querySelector<SVGGElement>('g[data-node-id="route"]');
    expect([route?.getAttribute("transform"), route?.getAttribute("data-state"), container.querySelector('g[data-node-id="lookup"]')?.getAttribute("data-state")]).toEqual(["translate(148 12)", "running", "done"]);
    expect([...container.querySelectorAll(".diagram__node--running")].map((g) => g.getAttribute("data-node-id"))).toEqual(["route"]);
    expect(route?.querySelectorAll("text")[1]?.textContent).toBe("Running · ×2 · loop 1");
    expect([route?.getAttribute("role"), route?.getAttribute("tabindex"), route?.getAttribute("aria-pressed")]).toEqual(["button", "0", "false"]);
    if (route === null) throw new Error("no route node");
    fireEvent.click(route);
    fireEvent.keyDown(route, { key: "Enter" });
    fireEvent.keyDown(route, { key: " " });
    fireEvent.keyDown(route, { key: "a" });
    expect(onSelect.mock.calls).toEqual([["route"], ["route"], ["route"]]);
    const start = container.querySelector('g[data-node-id="__start__"]');
    expect([start?.getAttribute("role"), start?.getAttribute("tabindex")]).toEqual([null, null]);
    if (start !== null) fireEvent.click(start);
    expect(onSelect).toHaveBeenCalledTimes(3);
    rerender(<GraphMap nodes={nodes} edges={edges} label="Reasoning map" selectedId="route" onSelect={onSelect} />);
    expect(container.querySelector('g[data-node-id="route"]')?.getAttribute("aria-pressed")).toBe("true");

    const active = container.querySelector('path[data-edge="route>lookup"]');
    const inactive = container.querySelector('path[data-edge="route>answer"]');
    expect([active?.getAttribute("data-active"), active?.getAttribute("stroke-dasharray"), inactive?.getAttribute("data-active"), inactive?.getAttribute("stroke-dasharray")]).toEqual(["true", null, "false", "4 3"]);
    // route's right-middle (264, 32) to lookup's left-middle (284, 92): the label sits at (274, 58).
    const label = [...container.querySelectorAll("text")].find((t) => t.textContent === "lookup");
    expect([label?.getAttribute("x"), label?.getAttribute("y")]).toEqual(["274", "58"]);

    const all = FIXTURE_GRAPH.nodes.map((n) => node(n, n.nodeId === "plan_tests" ? { label: "Plan the next test now" } : {}));
    rerender(<GraphMap nodes={all} edges={[]} label="Reasoning map" />);
    expect(container.querySelector("svg")?.getAttribute("viewBox")).toBe("0 0 1092 514");
    const long = container.querySelector('g[data-node-id="plan_tests"]');
    expect([long?.querySelector("text")?.textContent, long?.querySelector("title")?.textContent]).toEqual(["Plan the next tes…", "Plan the next test now"]);
    expect(container.querySelector('[role="button"]'), "no onSelect, no buttons").toBeNull();

    const bar = render(<WeightBar label="Contributions" segments={[{ key: "a", weight: 1.2, label: "a" }, { key: "b", weight: 0.4, label: "b" }, { key: "c", weight: -2.5, label: "c" }]} />);
    const rects = [...bar.container.querySelectorAll("rect[data-segment]")].map((r) => [r.getAttribute("data-segment"), Number(r.getAttribute("x")), Number(r.getAttribute("width"))]);
    expect(rects).toEqual([
      ["a", 100, 48],
      ["b", 148, 16],
      ["c", 0, 100],
    ]);
    bar.rerender(<WeightBar label="Contributions" segments={[{ key: "z", weight: 0, label: "z" }]} />);
    expect(bar.container.querySelectorAll("rect[data-segment]")).toHaveLength(0);

    const sources = ["diagram.tsx", "charts.tsx"].map((f) => readFileSync(join(here, f), "utf8"));
    for (const source of sources) expect([source.includes("@/gen"), source.includes("@/features")]).toEqual([false, false]);
    expect(sources[0]?.includes("dangerouslySetInnerHTML")).toBe(false);
  });
});
