"use client";

/**
 * Diagrams, hand-drawn in SVG (`L2-M3-W07` §6.5, D19; scope §3.5.9 :248, design :132): `GraphMap`, a
 * node-link diagram on a grid the caller lays out, and `WeightBar`, signed contributions about a
 * centre line. Props are plain data, so this module imports nothing but React: no generated contract
 * and no feature code, and the pages that do not draw a diagram never load one.
 *
 * Geometry is fixed (no measuring, so it renders the same everywhere). A node's state is a tone, a
 * word and, while running, a dashed outline that pulses through a CSS class (`components.css`;
 * reduced motion is handled globally) — never colour alone and never a timer (D21). Nothing here is
 * a link: a node is a button when the caller passes `onSelect`.
 */

export const DIAGRAM_COL_W = 136;
export const DIAGRAM_ROW_H = 60;
export const DIAGRAM_NODE_W = 116;
export const DIAGRAM_NODE_H = 40;
export const DIAGRAM_PAD = 12;

/** A label longer than this is cut to `LABEL_CUT` characters and "…", with the full label in its title. */
const LABEL_MAX = 18;
const LABEL_CUT = 17;

export type DiagramTone = "idle" | "running" | "paused" | "done" | "stopped" | "failed";

/** `x` and `y` are grid steps; `word` and `badges` are shown under the label. */
export type DiagramNode = { id: string; label: string; x: number; y: number; tone: DiagramTone; word: string; badges: readonly string[]; terminal: boolean };
export type DiagramEdge = { key: string; from: string; to: string; label: string; active: boolean };

const TONE: Record<DiagramTone, { fill: string; stroke: string }> = {
  idle: { fill: "var(--bg-elevated)", stroke: "var(--separator)" },
  running: { fill: "var(--accent-wash)", stroke: "var(--accent)" },
  paused: { fill: "var(--yellow-wash)", stroke: "var(--yellow-fill)" },
  done: { fill: "var(--green-wash)", stroke: "var(--green-fill)" },
  stopped: { fill: "var(--orange-wash)", stroke: "var(--orange-fill)" },
  failed: { fill: "var(--red-wash)", stroke: "var(--red-fill)" },
};

type Point = { x: number; y: number };

/** The edge's path between two node boxes (top-left corners): forward, same column, or back. */
function edgePath(from: DiagramNode, to: DiagramNode, a0: Point, b0: Point): { d: string; mid: Point } {
  let a: Point;
  let b: Point;
  let d: string;
  if (to.x > from.x) {
    a = { x: a0.x + DIAGRAM_NODE_W, y: a0.y + DIAGRAM_NODE_H / 2 };
    b = { x: b0.x, y: b0.y + DIAGRAM_NODE_H / 2 };
    const dx = (b.x - a.x) / 2;
    d = `M ${a.x} ${a.y} C ${a.x + dx} ${a.y} ${b.x - dx} ${b.y} ${b.x} ${b.y}`;
  } else if (to.x === from.x) {
    const down = to.y >= from.y;
    a = { x: a0.x + DIAGRAM_NODE_W / 2, y: down ? a0.y + DIAGRAM_NODE_H : a0.y };
    b = { x: b0.x + DIAGRAM_NODE_W / 2, y: down ? b0.y : b0.y + DIAGRAM_NODE_H };
    d = `M ${a.x} ${a.y} L ${b.x} ${b.y}`;
  } else {
    a = { x: a0.x + DIAGRAM_NODE_W / 2, y: a0.y + DIAGRAM_NODE_H };
    b = { x: b0.x + DIAGRAM_NODE_W / 2, y: b0.y + DIAGRAM_NODE_H };
    const bow = DIAGRAM_ROW_H / 2;
    d = `M ${a.x} ${a.y} C ${a.x} ${a.y + bow} ${b.x} ${b.y + bow} ${b.x} ${b.y}`;
  }
  return { d, mid: { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 } };
}

export function GraphMap({ nodes, edges, label, selectedId = null, onSelect }: { nodes: readonly DiagramNode[]; edges: readonly DiagramEdge[]; label: string; selectedId?: string | null; onSelect?: (id: string) => void }): React.JSX.Element {
  const xs = nodes.map((n) => n.x);
  const ys = nodes.map((n) => n.y);
  const [minX, maxX, minY, maxY] = nodes.length === 0 ? [0, 0, 0, 0] : [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)];
  const width = (maxX - minX) * DIAGRAM_COL_W + DIAGRAM_NODE_W + 2 * DIAGRAM_PAD;
  const height = (maxY - minY) * DIAGRAM_ROW_H + DIAGRAM_NODE_H + 2 * DIAGRAM_PAD + DIAGRAM_ROW_H / 2;
  const corner = (n: DiagramNode): Point => ({ x: (n.x - minX) * DIAGRAM_COL_W + DIAGRAM_PAD, y: (n.y - minY) * DIAGRAM_ROW_H + DIAGRAM_PAD });
  const byId = new Map(nodes.map((n) => [n.id, n]));

  return (
    <div className="diagram">
      <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={label}>
        {edges.map((e) => {
          const from = byId.get(e.from);
          const to = byId.get(e.to);
          if (from === undefined || to === undefined) return null;
          const { d, mid } = edgePath(from, to, corner(from), corner(to));
          return (
            <g key={e.key}>
              <path
                data-edge={e.key}
                data-active={String(e.active)}
                d={d}
                fill="none"
                stroke={e.active ? "var(--accent)" : "var(--separator)"}
                strokeWidth={e.active ? 2 : 1}
                strokeDasharray={e.active ? undefined : "4 3"}
              />
              {e.label !== "" && (
                <text x={mid.x} y={mid.y - 4} fontSize={10} fill="var(--label-3)" textAnchor="middle">
                  {e.label}
                </text>
              )}
            </g>
          );
        })}
        {nodes.map((n) => {
          const { x, y } = corner(n);
          const tone = TONE[n.tone];
          const shown = n.label.length > LABEL_MAX ? `${n.label.slice(0, LABEL_CUT)}…` : n.label;
          const detail = [n.word, ...n.badges].filter((part) => part !== "").join(" · ");
          const select = !n.terminal && onSelect !== undefined ? onSelect : undefined;
          return (
            <g
              key={n.id}
              className={`diagram__node diagram__node--${n.tone}`}
              transform={`translate(${x} ${y})`}
              data-node-id={n.id}
              data-state={n.tone}
              role={select === undefined ? undefined : "button"}
              tabIndex={select === undefined ? undefined : 0}
              aria-label={select === undefined ? undefined : `${n.label}: ${n.word}`}
              aria-pressed={select === undefined ? undefined : selectedId === n.id}
              onClick={select === undefined ? undefined : () => select(n.id)}
              onKeyDown={
                select === undefined
                  ? undefined
                  : (e) => {
                      if (e.key !== "Enter" && e.key !== " ") return;
                      e.preventDefault();
                      select(n.id);
                    }
              }
            >
              <title>{n.label}</title>
              <rect
                width={DIAGRAM_NODE_W}
                height={DIAGRAM_NODE_H}
                rx={n.terminal ? DIAGRAM_NODE_H / 2 : 8}
                fill={tone.fill}
                stroke={tone.stroke}
                strokeWidth={1.5}
                strokeDasharray={n.tone === "running" ? "4 3" : undefined}
              />
              <text x={DIAGRAM_NODE_W / 2} y={detail === "" ? DIAGRAM_NODE_H / 2 + 4 : 17} fontSize={12} fill="var(--label-1)" textAnchor="middle">
                {shown}
              </text>
              {detail !== "" && (
                <text x={DIAGRAM_NODE_W / 2} y={31} fontSize={10} fill="var(--label-2)" textAnchor="middle">
                  {detail}
                </text>
              )}
            </g>
          );
        })}
      </svg>
    </div>
  );
}

/** Signed weights about a centre line: positive to the right, negative to the left, one scale for both. */
export function WeightBar({ segments, label, width = 200, height = 10 }: { segments: readonly { key: string; weight: number; label: string }[]; label: string; width?: number; height?: number }): React.JSX.Element {
  const positive = segments.reduce((sum, s) => sum + Math.max(0, s.weight), 0);
  const negative = segments.reduce((sum, s) => sum + Math.max(0, -s.weight), 0);
  const scale = Math.max(positive, negative, 1);
  const half = width / 2;
  const rects: React.JSX.Element[] = [];
  let right = half;
  let left = half;
  for (const s of segments) {
    if (s.weight === 0) continue;
    const w = (half * Math.abs(s.weight)) / scale;
    const x = s.weight > 0 ? right : left - w;
    if (s.weight > 0) right += w;
    else left -= w;
    rects.push(
      <rect key={s.key} data-segment={s.key} data-weight={String(s.weight)} x={x} y={0} width={w} height={height} fill={s.weight > 0 ? "var(--green-fill)" : "var(--red-fill)"}>
        <title>{s.label}</title>
      </rect>,
    );
  }
  return (
    <svg className="weightbar" width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={label}>
      {rects}
      <line x1={half} x2={half} y1={0} y2={height} stroke="var(--label-3)" strokeWidth={1} />
    </svg>
  );
}

const RING_R = 26;
const RING_C = 2 * Math.PI * RING_R;

/** `L2-M3-W09` D24: a 64 px ring for a 0–100 value. Decorative: the caller prints the value and its meaning as text. */
export function RingGauge({ value, tone }: { value: number; tone: "signal" | "muted" }): React.JSX.Element {
  const v = Math.min(100, Math.max(0, Math.round(value)));
  return (
    <svg width="64" height="64" viewBox="0 0 64 64" aria-hidden="true" className="ring-gauge">
      <circle cx={32} cy={32} r={RING_R} fill="none" stroke="var(--chart-grid)" strokeWidth={5} />
      <circle cx={32} cy={32} r={RING_R} fill="none" stroke={tone === "signal" ? "var(--signal)" : "var(--label-2)"} strokeWidth={5} strokeDasharray={`${String((v / 100) * RING_C)} ${String(RING_C)}`} transform="rotate(-90 32 32)" />
      <text x={32} y={32} textAnchor="middle" dominantBaseline="central" fill="var(--label-1)" style={{ fontFamily: "var(--font-mono)", fontSize: 15, fontWeight: 600 }}>
        {v}
      </text>
    </svg>
  );
}
