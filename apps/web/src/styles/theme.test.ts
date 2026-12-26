import { existsSync, readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

// L2-M3-W08: the theme contract (spec §6.1–§6.4, §6.7). jsdom applies no stylesheet, so the tokens
// are read as text. The pair families are hand-kept; T6 keeps them from drifting silently (D18).

const here = dirname(fileURLToPath(import.meta.url));
const web = join(here, "..", "..");
const read = (path: string): string => readFileSync(path, "utf8").replace(/\r\n/g, "\n");
const stripCss = (css: string): string => css.replace(/\/\*[\s\S]*?\*\//g, "");

type Rgba = { r: number; g: number; b: number; a: number };
type Scope = Map<string, string>;

function parseColour(value: string): Rgba | null {
  const v = value.trim().toLowerCase();
  const hex = /^#([0-9a-f]{3}|[0-9a-f]{6}|[0-9a-f]{8})$/.exec(v)?.[1];
  if (hex !== undefined) {
    const full = hex.length === 3 ? [...hex].map((c) => c + c).join("") : hex;
    const n = (i: number): number => parseInt(full.slice(i, i + 2), 16);
    return { r: n(0), g: n(2), b: n(4), a: full.length === 8 ? n(6) / 255 : 1 };
  }
  const fn = /^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*([\d.]+)\s*)?\)$/.exec(v);
  if (fn === null) return null;
  return { r: Number(fn[1]), g: Number(fn[2]), b: Number(fn[3]), a: fn[4] === undefined ? 1 : Number(fn[4]) };
}

function over(top: Rgba, base: Rgba): Rgba {
  const a = top.a + base.a * (1 - top.a);
  const mix = (t: number, b: number): number => (t * top.a + b * base.a * (1 - top.a)) / a;
  return { r: mix(top.r, base.r), g: mix(top.g, base.g), b: mix(top.b, base.b), a };
}

function luminance({ r, g, b }: Rgba): number {
  const lin = (c: number): number => {
    const s = c / 255;
    return s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  };
  return 0.2126 * lin(r) + 0.7152 * lin(g) + 0.0722 * lin(b);
}

function ratio(fg: string | Rgba, bg: string | Rgba): number {
  const p = (c: string | Rgba): Rgba => (typeof c === "string" ? (parseColour(c) ?? fail(`not a colour: ${c}`)) : c);
  const back = p(bg);
  const front = over(p(fg), back);
  const [hi, lo] = [luminance(front), luminance(back)].sort((x, y) => y - x) as [number, number];
  return (hi + 0.05) / (lo + 0.05);
}

function fail(message: string): never {
  throw new Error(message);
}

/** The declarations of the first rule whose selector matches `selector` (values carry no braces). */
function scope(css: string, selector: RegExp): Scope {
  const body = new RegExp(`${selector.source}\\s*\\{([^}]*)\\}`).exec(stripCss(css))?.[1] ?? fail(`no scope ${selector.source}`);
  const out: Scope = new Map();
  for (const decl of body.split(";")) {
    const m = /^\s*(--[\w-]+)\s*:\s*([\s\S]+?)\s*$/.exec(decl);
    if (m?.[1] !== undefined && m[2] !== undefined) out.set(m[1], m[2].replace(/\s+/g, " "));
  }
  return out;
}

const NON_COLOUR = /^--(font-|text-|s-\d|r-|sidebar-|toolbar-h$|log-row-h$|log-wrap-pad$|log-font$|ease-|t-|shadow-|blur$)/;
const colourRoles = (s: Scope): string[] => [...s.keys()].filter((k) => !NON_COLOUR.test(k));
/** Theme-independent roles, declared in :root only (L2-M3-W13 D1). */
const FIXED = /^--brand-/;

const tokensCss = read(join(here, "tokens.css"));
const L = scope(tokensCss, /(?:^|\n):root/);
const Dm = scope(tokensCss, /@media \(prefers-color-scheme: dark\)\s*\{\s*:root:where\(:not\(\[data-theme="light"\]\)\)/);
const Dt = scope(tokensCss, /(?:^|\n):root\[data-theme="dark"\]/);

/** §6.1 / D5: every colour role is a literal, declared in all three scopes, and Dm ≡ Dt. */
function scopeProblems(l: Scope, dm: Scope, dt: Scope): string[] {
  const problems: string[] = [];
  for (const [name, s] of [["L", l], ["Dm", dm], ["Dt", dt]] as const) {
    for (const role of colourRoles(s)) if (parseColour(s.get(role) ?? "") === null) problems.push(`${name} ${role}: not a colour literal`);
    for (const role of colourRoles(l).filter((r) => !FIXED.test(r))) if (!s.has(role)) problems.push(`${name} lacks ${role}`);
    if (name !== "L") for (const role of colourRoles(s)) if (FIXED.test(role)) problems.push(`${name} redefines ${role}`);
    for (const role of colourRoles(s)) if (!l.has(role)) problems.push(`${name} has ${role}, which :root lacks`);
  }
  for (const key of new Set([...dm.keys(), ...dt.keys()])) {
    const [a, b] = [dm.get(key), dt.get(key)];
    const [ca, cb] = [parseColour(a ?? ""), parseColour(b ?? "")];
    const same = ca !== null && cb !== null ? JSON.stringify(ca) === JSON.stringify(cb) : a === b;
    if (!same) problems.push(`Dm ≠ Dt ${key}: ${String(a)} / ${String(b)}`);
  }
  return problems;
}

// ---- The pair contract (§6.4) ----

type Layer = string | { role: string; alpha: number };
type Bg = { label: string; layers: Layer[] };
type Family = { fgs: string[]; bgs: Bg[] };

const plane = (...layers: Layer[]): Bg => ({ label: layers.map((l) => (typeof l === "string" ? l : `${l.role}@${String(l.alpha)}`)).join(" over "), layers: [...layers].reverse() });
// "--chart-surface": charts draw axis text on it; equal to --bg-elevated by value (L2-M3-X05 D6b).
const SURFACES = ["--bg-window", "--bg-grouped", "--bg-sidebar", "--bg-elevated", "--bg-toolbar", "--bg-log", "--canvas", "--panel", "--composer", "--code", "--chart-surface"];
const TINTS = ["--accent-wash", "--accent-wash-strong", "--selection", "--selection-inactive", "--signal-soft", "--green-wash", "--orange-wash", "--red-wash", "--yellow-wash", "--purple-wash", "--gray-wash"];
const CONTROL_PLANES = ["--bg-window", "--bg-elevated", "--bg-sidebar", "--bg-toolbar", "--bg-log", "--composer"];
const FILLS = ["--fill-1", "--fill-2", "--fill-3", "--fill-4"];
const LOG_ROWS: Bg[] = [
  plane("--bg-log"),
  plane("--log-row-shade", "--bg-log"),
  plane("--log-hover", "--bg-log"),
  plane("--log-error-wash", "--bg-log"),
  plane("--log-error-wash", "--log-row-shade", "--bg-log"),
  plane("--log-stderr-wash", "--log-row-shade", "--bg-log"),
  plane("--accent-wash-strong", "--bg-log"),
  plane("--log-stderr-wash", "--bg-log"), // insights.css .ins-hit--stderr: History's stderr hit has no row shade (L2-M3-W12 D9)
];
const STATE_TINT: Record<string, string> = { "--green-text": "--green-wash", "--orange-text": "--orange-wash", "--red-text": "--red-wash", "--yellow-text": "--yellow-wash", "--purple-text": "--purple-wash", "--info": "--accent-wash", "--signal": "--signal-soft" };
const MUTED = ["--label-2", "--label-3", "--gray-text", "--accent-text", "--accent"];

const FAMILIES: Family[] = [
  { fgs: ["--label-1", "--body-ink", ...MUTED], bgs: [...SURFACES, ...TINTS].map((b) => plane(b)) }, // P1
  { fgs: ["--label-1", "--body-ink"], bgs: FILLS.flatMap((f) => SURFACES.map((s) => plane(f, s))) }, // P2
  { fgs: MUTED, bgs: ["--fill-3", "--fill-4"].flatMap((f) => CONTROL_PLANES.map((s) => plane(f, s))) },
  ...Object.entries(STATE_TINT).map(([fg, tint]) => ({ fgs: [fg], bgs: [...new Set([...SURFACES, tint, "--accent-wash", "--selection"])].map((b) => plane(b)) })), // P3
  { fgs: ["--log-text", "--log-dim", "--log-stderr-text", "--log-level-error", "--log-level-warn", "--log-level-info", "--log-level-debug", "--level-trace", "--log-debug-text", "--log-time", "--accent-text"], bgs: LOG_ROWS }, // P4
  { fgs: ["--log-text"], bgs: [plane("--log-match", "--bg-log"), plane("--log-match", "--accent-wash-strong", "--bg-log"), plane("--log-match", "--log-stderr-wash", "--bg-log"), plane("--log-match", "--log-hover", "--bg-log")] },
  { fgs: ["--label-2"], bgs: [plane("--log-stderr-wash", "--bg-log"), plane("--log-hover", "--bg-log")] }, // insights.css .ins-hit__src on a stderr or hovered hit (L2-M3-W12 D9)
  { fgs: ["--log-match-active-text"], bgs: [plane("--log-match-active", "--bg-log")] }, // screens.css .hit--active (L2-M3-W11 D5)
  { fgs: ["--label-on-accent"], bgs: ["--accent-fill", "--accent", "--accent-hover", "--accent-pressed"].map((b) => plane(b)) }, // P5
  { fgs: ["--bg-window"], bgs: [plane("--red-fill"), plane({ role: "--label-1", alpha: 0.88 }, "--bg-grouped")] },
  // L2-M3-X05 (D6c): same-rule pairs X05-C2 found unmodelled — components.css .search__clear; .avatar and .tile.
  { fgs: ["--bg-window"], bgs: [plane("--label-3")] },
  { fgs: ["--label-on-accent"], bgs: [plane("--gray-fill")] },
];
const DECORATIVE = ["--label-4", "--chatgpt-mark"]; // --chatgpt-mark: the ChatGPT mark, an aria-hidden icon; its ≥ 3:1 is W18-T1 (L2-M4-W18 D2)
const FOREGROUNDS = new Set(FAMILIES.flatMap((f) => f.fgs).filter((fg) => fg.startsWith("--")));

function pairFailures(theme: string, s: Scope): string[] {
  const colour = (role: string): Rgba => (role.startsWith("#") ? parseColour(role) : parseColour(s.get(role) ?? "")) ?? fail(`${theme}: unknown role ${role}`);
  const failures: string[] = [];
  for (const { fgs, bgs } of FAMILIES) {
    for (const bg of bgs) {
      const [bottom, ...rest] = bg.layers.map((l) => (typeof l === "string" ? colour(l) : { ...colour(l.role), a: l.alpha }));
      if (bottom === undefined || bottom.a < 1) fail(`${theme}: ${bg.label} has no opaque base`);
      const back = rest.reduce((acc, top) => over(top, acc), bottom);
      for (const fg of fgs) {
        const r = ratio(colour(fg), back);
        if (r < 4.5) failures.push(`${theme} ${fg} on ${bg.label} = ${r.toFixed(2)}`);
      }
    }
  }
  return failures;
}

// ---- v0 (D22) ----

// v0 role → its primary app role (§6.2, the ★ rows), and the §6.3 fixes F1–F5 by (v0 role, theme).
const V0_MAP: Record<string, string> = {
  window: "--bg-grouped", surface: "--bg-window", sidebar: "--bg-sidebar", canvas: "--canvas", panel: "--panel", composer: "--composer",
  edge: "--separator-strong", "dim-edge": "--separator", ink: "--label-1", "body-ink": "--body-ink", muted: "--label-2",
  accent: "--accent-text", "accent-fill": "--accent-fill", "accent-ink": "--label-on-accent", "accent-soft": "--accent-wash",
  signal: "--signal", "signal-soft": "--signal-soft", complete: "--green-text", "complete-soft": "--green-wash",
  warning: "--orange-text", "warning-soft": "--orange-wash", code: "--code", shadow: "--shadow", grid: "--chart-grid", hatch: "--hatch",
  danger: "--red-text", "danger-soft": "--red-wash", info: "--info", "level-error": "--log-level-error", "level-warn": "--log-level-warn",
  "level-info": "--log-level-info", "level-debug": "--log-level-debug", "level-trace": "--level-trace",
  "series-cpu": "--series-cpu", "series-cpu-max": "--series-cpu-max", "series-memory": "--series-memory", "series-memory-max": "--series-memory-max",
  "series-rx": "--series-rx", "series-rx-max": "--series-rx-max", "series-tx": "--series-tx", "series-tx-max": "--series-tx-max", scrim: "--bg-scrim",
};
const FIXES: Record<string, string> = {
  "accent light": "#9c5306", "signal light": "#9a5408", "level-trace light": "#6b675d", "level-trace dark": "#98948b",
  "muted light": "#69655c", "muted dark": "#98948b", "level-debug dark": "#98948b",
};

// ---- Raw colour (§6.7) ----

/** The sources the theme guards: W08's, then each rollout card's (W09–W12). Every stylesheet but tokens.css is here (W12-R1). */
export const THEMED_SOURCES = [
  "src/styles/base.css", "src/styles/components.css", "src/styles/shell.css",
  "src/shell/AppShell.tsx", "src/shell/Sidebar.tsx", "src/shell/SidebarResizer.tsx", "src/shell/CommandPalette.tsx", "src/shell/AppIcon.tsx",
  "src/ui/controls.tsx", "src/ui/feedback.tsx", "src/ui/overlay.tsx",
  "src/features/hosts/HostColumn.tsx",
  // L2-M3-W09 (D33): the SRE pilot.
  "src/styles/sre.css", "src/ui/diagram.tsx",
  "src/features/sre/CaseFileView.tsx", "src/features/sre/CaseView.tsx", "src/features/sre/ChatPage.tsx", "src/features/sre/chips.tsx",
  "src/features/sre/Composer.tsx", "src/features/sre/EvidenceList.tsx", "src/features/sre/EvidenceTimeline.tsx", "src/features/sre/HypothesisBoard.tsx",
  "src/features/sre/InvestigateButton.tsx", "src/features/sre/InvestigationCard.tsx", "src/features/sre/ProviderChip.tsx", "src/features/sre/ReasoningMap.tsx",
  "src/features/sre/SrePage.tsx", "src/features/sre/Thread.tsx", "src/features/sre/ToolLedger.tsx", "src/features/sre/VerdictHeader.tsx",
  // L2-M3-W10 (D8): rollout 1. LiveContainers.tsx has no markup and is not listed.
  "src/features/auth/LoginPage.tsx", "src/features/overview/OverviewPage.tsx",
  "src/features/hosts/HostLayout.tsx", "src/features/hosts/HostSummary.tsx", "src/features/hosts/RemovedContainers.tsx",
  "app/not-found.tsx", "app/(app)/not-found.tsx", "app/(app)/hosts/[hostId]/error.tsx", "app/(app)/hosts/[hostId]/loading.tsx",
  // L2-M3-W11 (D4): rollout 2. screens.css leaves THEMED_BLOCKS; its roadmap .term* is exempt by selector.
  "src/styles/screens.css", "src/ui/charts.tsx",
  "src/features/containers/ContainerPage.tsx", "src/features/containers/ArchivedContainerPage.tsx",
  "src/features/logs/LogViewer.tsx", "src/features/logs/HistorySheets.tsx",
  "src/features/stats/stats.tsx", "src/features/stats/StatsHistory.tsx",
  // L2-M3-W12 (D4): rollout 3. insights.css and admin.css whole; with them every stylesheet but tokens.css is here (W12-R1).
  "src/styles/insights.css", "src/styles/admin.css",
  "src/features/history/HistoryPage.tsx", "src/features/settings/SettingsPage.tsx",
  "src/features/settings/McpAccessCard.tsx", "src/features/settings/McpTokenReveal.tsx",
  "src/features/settings/ArchiveStatusCard.tsx", "src/features/settings/MetricsStatusCard.tsx",
  // L2-M3-W14 (🔶13): the bodies split out of the SRE pages, and Investigate's side panel.
  "src/features/sre/DraftBody.tsx", "src/features/sre/ChatBody.tsx", "src/features/sre/SrePanel.tsx",
  // Owner hotfix 2026-11-30: the app-wide error boundary.
  "app/error.tsx",
  // L2-M3-X05 (D6): wired files with markup no card listed — owner hotfixes dd9a708 / cef9bcc, W06's mark, the root layout.
  "src/features/sre/answerMarkdown.tsx", "src/features/sre/ThreadResizer.tsx", "src/ui/chatgptMark.tsx", "app/layout.tsx",
  // L2-M4-W21 (D16): the host page's "Upgrade this host" panel.
  "src/features/hosts/UpgradePanel.tsx",
  // L2-M5-W23: the promoted host management page and its Add Host sheet.
  "src/features/admin/AgentsPage.tsx", "src/features/admin/EnrollSheet.tsx",
  // L2-M5-W24: its Rotate sheet, and the host page's mount of the upgrade panel.
  "src/features/admin/RotateSheet.tsx", "src/features/hosts/HostUpgrade.tsx",
];

/** TSX with markup that scope §4.1 keeps behind the roadmap switch, unredesigned (§3.5.10 :259; L2-M3-X05 D6). */
const ROADMAP_SOURCES = [
  "src/features/admin/AuditPage.tsx", "src/features/admin/HealthPage.tsx", "src/features/admin/UsersPage.tsx",
  "src/features/containers/TerminalTab.tsx", "src/features/events/EventRow.tsx", "src/features/events/EventsPage.tsx",
  "src/features/logs/CombinedLogsPage.tsx", "src/shell/PrototypePanel.tsx",
];

/** Roadmap rules scope §4.1 keeps unredesigned: W08 D16's Prototype panel and the Terminal tab (L2-M3-W11 D4). */
const ROADMAP_SELECTOR = /^\.(?:proto|term)(?![a-z0-9])/i;

function rawColours(text: string, kind: "css" | "tsx"): string[] {
  let src = text.replace(/\/\*[\s\S]*?\*\//g, "");
  if (kind === "css") src = src.replace(/(?<=^|[{}])([^{}]*)\{[^{}]*\}/g, (all, sel: string) => (ROADMAP_SELECTOR.test(sel.trim()) ? "" : all));
  else src = src.replace(/^\s*\/\/.*$/gm, "");
  const patterns = [/#[0-9a-fA-F]{3,8}\b/g, /%23[0-9a-fA-F]{3,8}/g, /\b(?:rgb|rgba|hsl|hsla)\(/g, kind === "css" ? /:\s*(?:white|black)\b/g : /["'](?:white|black)["']/g];
  return patterns.flatMap((p) => [...src.matchAll(p)].map((m) => m[0]));
}

const colourUses = (css: string): string[] => [...stripCss(css).matchAll(/(?<![-\w])color\s*:\s*var\(\s*(--[\w-]+)/g)].map((m) => m[1] ?? "");

/** Every rule of `css` as its selector list and declarations (nested at-rules yield their inner rules). */
function cssRules(css: string): { selectors: string[]; decls: [string, string][] }[] {
  return [...stripCss(css).matchAll(/([^{}]+)\{([^{}]*)\}/g)].map((m) => ({
    selectors: (m[1] ?? "").split(/,(?![^(]*\))/).map((s) => s.trim()),
    decls: (m[2] ?? "").split(";").filter((d) => d.includes(":")).map((d) => [d.slice(0, d.indexOf(":")).trim().toLowerCase(), d.slice(d.indexOf(":") + 1).trim().replace(/\s+/g, " ")]),
  }));
}
const declsOf = (css: string, selector: string): Map<string, string> => new Map(cssRules(css).filter((r) => r.selectors.includes(selector)).flatMap((r) => r.decls));

const PITCH_PROPERTY = /^(?:height|min-height|max-height|line-height|padding-top|padding-bottom|padding-block.*|margin-top|margin-bottom|margin-block.*|border|border-top.*|border-bottom.*|border-block.*|border-width|border-style)$/;
const PITCH_SOURCES = new Set([".lrow line-height var(--log-row-h)", ".lrow__sev height var(--log-row-h)", ".lmark__pill line-height 16px"]);

/** The declarations that could change a log row's or a marker's height, outside wrap mode (L2-M3-W11 D8, D24; `names`/`allowed`, L2-M3-W12 D22). */
function pitchBreaks(css: string, names: RegExp = /^(?:lrow|lmark|hit|lv-)/, allowed: ReadonlySet<string> = PITCH_SOURCES): string[] {
  const breaks: string[] = [];
  for (const { selectors, decls } of cssRules(css)) {
    for (const selector of selectors) {
      const last = selector.split(/\s*[>+~]\s*|\s+/).filter((c) => c !== "").at(-1) ?? "";
      const name = /^\.([\w-]+)/.exec(last)?.[1];
      if (selector.includes(".is-wrap") || last.includes("::") || name === undefined || !names.test(name)) continue;
      for (const [property, value] of decls) {
        const parts = value.split(/\s+(?![^(]*\))/);
        const vertical = /^(?:padding|margin)$/.test(property) ? (parts.length < 3 ? [parts[0]] : [parts[0], parts[2]]).some((v) => v !== undefined && !/^0(?:px)?$/.test(v)) : PITCH_PROPERTY.test(property);
        if (vertical && !allowed.has(`.${name} ${property} ${value}`)) breaks.push(`.${name} { ${property} }`);
      }
    }
  }
  return breaks;
}

describe("the Porthole theme (L2-M3-W08)", () => {
  // W08-T1 (AC2) — the checker's own negative control: it reproduces the issue's figures.
  it("W08-T1 — the contrast maths reproduces the issue's figures", () => {
    expect([ratio("#c26a0a", "#f6e6cf"), ratio("#c26a0a", "#fbfaf7"), ratio("#8a857a", "#fbfaf7"), ratio("#6f6c64", "#151513"), ratio("#000", "#fff")].map((r) => r.toFixed(2))).toEqual(["3.20", "3.75", "3.52", "3.49", "21.00"]);
    const half = over(parseColour("rgba(0, 0, 0, 0.5)") ?? fail("parse"), parseColour("#ffffff") ?? fail("parse"));
    expect([half.r, half.g, half.b].every((c) => Math.abs(c - 128) <= 1)).toBe(true);
  });

  // W08-T2 / W08-T3 (AC1, AC2) — every §6.4 pair is ≥ 4.5:1; one run lists every failure.
  it.each([
    ["W08-T2", "light", L],
    ["W08-T3", "dark", Dt],
  ])("%s — every pair in the contract is ≥ 4.5:1 in %s", (_id, theme, s) => {
    expect(pairFailures(theme, s)).toEqual([]);
  });

  // W08-T4 (AC2, AC5) — the three scopes are complete, identical in dark, and parse as literals.
  it("W08-T4 — the scopes are complete, identical and parseable", () => {
    const fx = (o: Record<string, string>): Scope => new Map(Object.entries(o));
    expect(scopeProblems(fx({ "--a": "#fff", "--b": "var(--a)" }), fx({ "--a": "#111", "--b": "#222" }), fx({ "--a": "#112", "--b": "#222" }))).toEqual(["L --b: not a colour literal", "Dm ≠ Dt --a: #111 / #112"]);
    expect(scopeProblems(fx({ "--a": "#fff", "--b": "#000" }), fx({ "--a": "#111", "--b": "#222" }), fx({ "--a": "#111" }))).toEqual(["Dt lacks --b", "Dm ≠ Dt --b: #222 / undefined"]);
    // L2-M3-W13 D1: a FIXED role is :root-only — never "lacks" in dark, and declaring it there is a problem.
    expect(scopeProblems(fx({ "--a": "#fff", "--brand-x": "#123" }), fx({ "--a": "#111", "--brand-x": "#123" }), fx({ "--a": "#111" }))).toEqual(["Dm redefines --brand-x", "Dm ≠ Dt --brand-x: #123 / undefined"]);
    expect(scopeProblems(fx({ "--a": "#fff", "--brand-x": "#123" }), fx({ "--a": "#111" }), fx({ "--a": "#111" }))).toEqual([]);

    expect(scopeProblems(L, Dm, Dt)).toEqual([]);
    const named = [...new Set(FAMILIES.flatMap((f) => [...f.fgs, ...f.bgs.flatMap((b) => b.layers.map((l) => (typeof l === "string" ? l : l.role)))]))].filter((r) => r.startsWith("--"));
    expect(named.filter((r) => !L.has(r) || !Dm.has(r) || !Dt.has(r))).toEqual([]);
  });

  // W08-T5 (AC2) — each of v0's 42 colour roles lands at v0's value, except exactly the §6.3 fixes.
  it("W08-T5 — v0's 42 roles land at v0's values", () => {
    // X07-T11: v0's two theme scopes, the public excerpt release/corpus keeps equal to v0's globals.css (L2-M4-X07 D8).
    const v0Css = read(join(web, "test-fixtures", "v0-theme-scopes.css"));
    const v0 = { light: scope(v0Css, /(?:^|\n):root/), dark: scope(v0Css, /(?:^|\n):root\[data-theme='dark'\]/) };
    const v0Roles = (s: Scope): string[] => [...s.keys()].filter((k) => parseColour(s.get(k) ?? "") !== null).map((k) => k.slice(2)).sort();
    expect(Object.keys(V0_MAP)).toHaveLength(42);
    expect([v0Roles(v0.light), v0Roles(v0.dark)]).toEqual([Object.keys(V0_MAP).sort(), Object.keys(V0_MAP).sort()]);

    const wrong: string[] = [];
    for (const [theme, scopes] of [["light", [L]], ["dark", [Dm, Dt]]] as const) {
      for (const [v0Role, appRole] of Object.entries(V0_MAP)) {
        const want = parseColour(FIXES[`${v0Role} ${theme}`] ?? v0[theme].get(`--${v0Role}`) ?? "");
        for (const s of scopes) {
          const got = parseColour(s.get(appRole) ?? "");
          if (want === null || got === null || [want.r - got.r, want.g - got.g, want.b - got.b].some((d) => d !== 0) || Math.abs(want.a - got.a) > 0.002) wrong.push(`${theme} ${appRole} (v0 --${v0Role}) = ${String(s.get(appRole))}`);
        }
      }
    }
    expect(wrong).toEqual([]);
  });

  // W08-T6 (AC2) — every role a stylesheet uses as `color:` is a contract foreground or decorative.
  it("W08-T6 — every color: role is in the contract", () => {
    const outside = (css: string): string[] => colourUses(css).filter((r) => !FOREGROUNDS.has(r) && !DECORATIVE.includes(r));
    expect(outside(".x{color:var(--made-up)} .y{background-color:var(--made-up)} .z{color: var(--label-1)}")).toEqual(["--made-up"]);
    const found = readdirSync(here).filter((f) => f.endsWith(".css")).flatMap((f) => outside(read(join(here, f))).map((r) => `${f}: ${r}`));
    expect(found).toEqual([]);
  });

  // W08-T7 (AC4) — no raw colour in the sources W08 themes; colour comes from tokens.css only.
  it("W08-T7 — no raw colour in the sources W08 themes", () => {
    expect(rawColours(`.a{color:#fff}.b{background:url("data:image/svg+xml,%3Csvg stroke='%238e8e93'")}.c{box-shadow:0 1px rgba(0,0,0,.1)}`, "css")).toHaveLength(3);
    expect(rawColours(".proto__head{color:#fff} .proto-fab{color:#000} .term__dim{color:#77777c} .terminal{color:#123}", "css")).toEqual(["#123"]);
    const found = THEMED_SOURCES.flatMap((f) => rawColours(read(join(web, f)), f.endsWith(".css") ? "css" : "tsx").map((m) => `${f}: ${m}`));
    expect(found).toEqual([]);
  });
});

describe("the container screens' contracts (L2-M3-W11)", () => {
  // W11-V1 (AC3; D8, D24) — log density: no rule on a row, marker, hit or level tint adds height
  // outside wrap mode, and the 21 px / 12 px mono chain holds from tokens.css at every density.
  it("W11-V1 — no log-row rule breaks the pitch, and rows are --log-row-h with --log-font mono at all three densities", () => {
    expect(pitchBreaks(".lrow{line-height:var(--log-row-h);border-bottom:1px solid var(--x)} .lrow__time{padding:2px 0 0 9px} .logscroll.is-wrap .lrow{padding-block:3px} .lrow__sev{height:var(--log-row-h)} .lrow__sev svg{height:30px} .lmark::before{height:4px} .lmark__pill{line-height:16px;border:1px solid var(--x)}")).toEqual([".lrow { border-bottom }", ".lrow__time { padding }", ".lmark__pill { border }"]);
    const screens = read(join(here, "screens.css"));
    expect(pitchBreaks(screens)).toEqual([]);
    const [scroll, row] = [declsOf(screens, ".logscroll"), declsOf(screens, ".lrow")];
    expect([scroll.get("font-family"), scroll.get("font-size"), row.get("line-height"), row.get("box-shadow")]).toEqual(["var(--font-mono)", "var(--log-font)", "var(--log-row-h)", "inset 0 -1px 0 var(--log-row-rule)"]);
    const density = (d: string): string | undefined => scope(tokensCss, new RegExp(`:root\\[data-log-density="${d}"\\]`)).get("--log-font");
    expect([L.get("--log-font"), density("compact"), density("roomy")]).toEqual(["12px", "11.5px", "13px"]);
  });

  // W11-V2 (AC4; D6; WCAG 2.2 SC 1.4.11) — the dashboard draws only v0's four metric series, and each
  // line is ≥ 3:1 on every plane a chart sits on, in light and dark.
  it("W11-V2 — the stats sources read exactly v0's metric series, each ≥ 3:1 on the chart planes", () => {
    expect(ratio("#b7c6d8", "#fbfaf7"), "v0's --series-cpu-max on Paper").toBeLessThan(3);
    const roles = [...new Set(["stats.tsx", "StatsHistory.tsx"].flatMap((f) => [...read(join(web, "src", "features", "stats", f)).replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "").matchAll(/var\((--series-[\w-]+)\)/g)].map((m) => m[1] ?? "")))].sort();
    expect(roles).toEqual(["--series-cpu", "--series-memory", "--series-rx", "--series-tx"]);
    const failures: string[] = [];
    for (const [theme, s] of [["light", L], ["dark", Dt]] as const) {
      for (const role of roles) {
        for (const bg of ["--bg-elevated", "--chart-surface", "--bg-window"]) {
          const r = ratio(s.get(role) ?? fail(`${theme} lacks ${role}`), s.get(bg) ?? fail(`${theme} lacks ${bg}`));
          if (r < 3) failures.push(`${theme} ${role} on ${bg} = ${r.toFixed(2)}`);
        }
      }
    }
    expect(failures).toEqual([]);
  });
});

/** Each stylesheet in src/styles/ that the raw-colour scan does not read (L2-M3-W12 D4). tokens.css is the theme itself. */
const unlisted = (files: readonly string[], sources: readonly string[]): string[] => files.filter((f) => f.endsWith(".css") && f !== "tokens.css" && !sources.includes(`src/styles/${f}`));

/** The appearance thumbnails' roles (L2-M3-W12 D5): each pictures one theme's role and is the same in every scope. */
const THUMB_SOURCES: Record<string, string> = { window: "--bg-window", side: "--bg-sidebar", ink: "--hatch", "ink-strong": "--label-4", accent: "--accent", danger: "--red-fill" };
function thumbProblems(l: Scope, dm: Scope, dt: Scope, sources: Record<string, string> = THUMB_SOURCES): string[] {
  const same = (a: string | undefined, b: string | undefined): boolean => {
    const [ca, cb] = [parseColour(a ?? ""), parseColour(b ?? "")];
    return ca !== null && cb !== null && JSON.stringify(ca) === JSON.stringify(cb);
  };
  const problems: string[] = [];
  for (const [theme, label, home] of [["paper", "Paper", l], ["graphite", "Graphite", dt]] as const) {
    for (const [part, source] of Object.entries(sources)) {
      const role = `--thumb-${theme}-${part}`;
      if (!same(home.get(role), home.get(source))) problems.push(`${role} ≠ ${label} ${source}`);
      if (!same(l.get(role), dm.get(role)) || !same(l.get(role), dt.get(role))) problems.push(`${role} changes with the theme`);
    }
  }
  return problems;
}

/** History's hits and the Settings preview rows, and their text children; not the absolutely placed Open pill (L2-M3-W12 D6). */
const HISTORY_PITCH_NAMES = /^ins-(?:hit(?:--[\w-]+|__(?:time|src|tag|msg))?|sample__(?:row(?:--[\w-]+)?|time|date|msg))$/;
const HISTORY_PITCH_SOURCES = new Set([".ins-hit line-height var(--log-row-h)", ".ins-sample__row min-height var(--log-row-h)", ".ins-sample__row line-height var(--log-row-h)"]);

/** The series and stream roles a TSX source draws with, comments stripped (L2-M3-W12 D7). */
const chartRoles = (tsx: string): string[] =>
  [...new Set([...tsx.replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "").matchAll(/var\((--(?:series|log-stderr)-[\w-]+)\)/g)].map((m) => m[1] ?? ""))].sort();

describe("the History and Settings contracts (L2-M3-W12)", () => {
  // W12-R1 (AC5; D4) — the raw-colour scan is whole-file over every stylesheet but tokens.css.
  it("W12-R1 — every stylesheet in src/styles/ but tokens.css is in THEMED_SOURCES", () => {
    expect(unlisted(["a.css", "tokens.css", "b.css", "c.ts"], ["src/styles/a.css"])).toEqual(["b.css"]);
    expect(unlisted(readdirSync(here), THEMED_SOURCES)).toEqual([]);
  });

  // W12-R2 (AC5, AC6; D5) — the thumbnails picture Paper and Graphite in every theme, from tokens.css only.
  it("W12-R2 — the --thumb-* roles equal Paper's and Graphite's roles, never change with the theme, and insights.css reads all twelve", () => {
    const fx = (o: Record<string, string>): Scope => new Map(Object.entries(o));
    expect(
      thumbProblems(
        fx({ "--bg-window": "#fbfaf7", "--thumb-paper-window": "#fbfaf7", "--thumb-graphite-window": "#151513" }),
        fx({ "--bg-window": "#151513", "--thumb-paper-window": "#fbfaf7", "--thumb-graphite-window": "#151513" }),
        fx({ "--bg-window": "#151514", "--thumb-paper-window": "#ffffff", "--thumb-graphite-window": "#151513" }),
        { window: "--bg-window" },
      ),
    ).toEqual(["--thumb-paper-window changes with the theme", "--thumb-graphite-window ≠ Graphite --bg-window"]);
    expect(thumbProblems(L, Dm, Dt)).toEqual([]);
    const twelve = ["paper", "graphite"].flatMap((t) => Object.keys(THUMB_SOURCES).map((p) => `--thumb-${t}-${p}`)).sort();
    expect([...L.keys()].filter((k) => k.startsWith("--thumb-")).sort()).toEqual(twelve);
    const reads = [...new Set([...stripCss(read(join(here, "insights.css"))).matchAll(/var\((--thumb-[\w-]+)\)/g)].map((m) => m[1] ?? ""))].sort();
    expect(reads).toEqual(twelve);
  });

  // W12-R3 (AC4; D6, D22) — History's hits keep the log pitch: 21 px mono rows at --log-font, the live row's hairline.
  it("W12-R3 — no History hit or preview rule breaks the pitch, and .ins-hit is --log-font mono on --log-row-h with the hairline", () => {
    expect(
      pitchBreaks(".ins-hit{line-height:var(--log-row-h);padding:3px 16px} .ins-hit__time{padding-top:2px} .ins-hit__open{height:20px} .ins-sample__row.is-wrapped{padding-block:3px}", HISTORY_PITCH_NAMES, HISTORY_PITCH_SOURCES),
    ).toEqual([".ins-hit { padding }", ".ins-hit__time { padding-top }"]);
    const insights = read(join(here, "insights.css"));
    expect(pitchBreaks(insights, HISTORY_PITCH_NAMES, HISTORY_PITCH_SOURCES)).toEqual([]);
    const hit = declsOf(insights, ".ins-hit");
    expect(["font-family", "font-size", "line-height", "box-shadow", "align-items"].map((p) => hit.get(p))).toEqual(["var(--font-mono)", "var(--log-font)", "var(--log-row-h)", "inset 0 -1px 0 var(--log-row-rule)", "center"]);
  });

  // W12-R4 (AC4; D7; WCAG 2.2 SC 1.4.11) — History's bars draw exactly the two stream roles, each ≥ 3:1 on the chart planes.
  it("W12-R4 — HistoryPage draws --series-stdout and --log-stderr-bar, each ≥ 3:1 on the chart planes in light and dark", () => {
    expect(chartRoles('{ color: "var(--series-1)" }\n// var(--series-2)\n/* var(--log-stderr-wash) */')).toEqual(["--series-1"]);
    const roles = chartRoles(read(join(web, "src", "features", "history", "HistoryPage.tsx")));
    expect(roles).toEqual(["--log-stderr-bar", "--series-stdout"]);
    const failures: string[] = [];
    for (const [theme, s] of [["light", L], ["dark", Dt]] as const) {
      for (const role of roles) {
        for (const bg of ["--bg-elevated", "--chart-surface"]) {
          const r = ratio(s.get(role) ?? fail(`${theme} lacks ${role}`), s.get(bg) ?? fail(`${theme} lacks ${bg}`));
          if (r < 3) failures.push(`${theme} ${role} on ${bg} = ${r.toFixed(2)}`);
        }
      }
    }
    expect(failures).toEqual([]);
  });
});

describe("the brand mark (L2-M3-W15)", () => {
  // W15-T4 (AC2; D3, D5, D15) — one theme-independent token, the kit's own fill, ≥ 3:1 (non-text) where the mark sits.
  it("W15-T4 — --brand-mark is the kit's fill, :root only, ≥ 3:1 where the mark sits, and the only fill .app-icon uses", () => {
    // X07-T12: the public copy of the kit's mark, kept byte-equal to it by release/corpus (L2-M4-X07 D8, D9).
    const kit = read(join(web, "test-fixtures", "frondro-mark.svg"));
    const fills = new Set([...kit.matchAll(/<path\b[^>]*\sfill="([^"]+)"/g)].map((m) => JSON.stringify(parseColour(m[1] ?? ""))));
    expect([...fills]).toEqual([JSON.stringify(parseColour(L.get("--brand-mark") ?? ""))]);
    expect(["--brand-mark"].filter((r) => Dm.has(r) || Dt.has(r))).toEqual([]);
    expect(["--brand-gold", "--brand-ash"].filter((r) => L.has(r))).toEqual([]);

    const mark = L.get("--brand-mark") ?? fail("no --brand-mark");
    const failures: string[] = [];
    for (const [theme, s] of [["L", L], ["Dm", Dm]] as const) {
      for (const bg of ["--bg-sidebar", "--bg-window"]) {
        const r = ratio(mark, s.get(bg) ?? fail(`${theme} lacks ${bg}`));
        if (r < 3) failures.push(`${theme} --brand-mark on ${bg} = ${r.toFixed(2)}`);
      }
    }
    expect(failures).toEqual([]);

    const shell = read(join(here, "shell.css"));
    const icon = declsOf(shell, ".app-icon");
    expect([icon.get("background"), icon.has("color")]).toEqual(["transparent", false]);
    expect(declsOf(shell, ".app-icon__mark").get("fill")).toBe("var(--brand-mark)");
    expect(declsOf(shell, ".app-icon__gold").size + declsOf(shell, ".app-icon__ash").size).toBe(0);
  });
});

/** Selector lists of the rules in `css` with a declaration whose value names `role` (L2-M4-W18 D4). */
const roleRules = (css: string, role: string): string[] =>
  cssRules(css)
    .filter(({ decls }) => decls.some(([, v]) => v.includes(`var(${role}`)))
    .map(({ selectors }) => selectors.join(", "));

describe("the ChatGPT mark (L2-M4-W18)", () => {
  const sre = read(join(here, "sre.css"));

  // W18-T1 (AC1, AC2; D1, D3, D5, D12) — .sre-mark keeps W17's declarations but its colour, which is
  // --chatgpt-mark: #000000 in light, #ffffff in both dark scopes, ≥ 3:1 (non-text) on the button's planes.
  it("W18-T1 — .sre-mark resolves to #000000 in light and #ffffff in dark, ≥ 3:1 where the mark sits", () => {
    expect([...declsOf(sre, ".sre-mark")]).toEqual([
      ["width", "14px"],
      ["height", "14px"],
      ["flex", "none"],
      ["color", "var(--chatgpt-mark)"],
    ]);
    expect([L, Dm, Dt].map((s) => s.get("--chatgpt-mark"))).toEqual(["#000000", "#ffffff", "#ffffff"]);
    const components = read(join(here, "components.css"));
    expect([declsOf(components, ".btn").get("background"), declsOf(components, ".btn:hover").get("background")]).toEqual(["var(--bg-window)", "var(--accent-wash)"]);
    const failures: string[] = [];
    for (const [theme, s] of [["L", L], ["Dm", Dm]] as const) {
      for (const bg of ["--bg-window", "--accent-wash"]) {
        const r = ratio(s.get("--chatgpt-mark") ?? fail(`${theme} lacks --chatgpt-mark`), s.get(bg) ?? fail(`${theme} lacks ${bg}`));
        if (r < 3) failures.push(`${theme} --chatgpt-mark on ${bg} = ${r.toFixed(2)}`);
      }
    }
    expect(failures).toEqual([]);
  });

  // W18-T2 (AC2; D4) — nothing but .sre-mark uses the role: one stylesheet, one rule, no TS/TSX.
  it("W18-T2 — --chatgpt-mark is used by .sre-mark alone", () => {
    expect(roleRules(".sre-mark{color:var(--chatgpt-mark)} .a,.b{fill:var(--chatgpt-mark)} .c{color:var(--label-1)}", "--chatgpt-mark")).toEqual([".sre-mark", ".a, .b"]);
    const files = ["src", "app"]
      .flatMap((d) => (readdirSync(join(web, d), { recursive: true }) as string[]).map((p) => `${d}/${p.split("\\").join("/")}`))
      .filter((p) => /\.(?:css|tsx?)$/.test(p) && !/\.test\.tsx?$/.test(p) && p !== "src/styles/tokens.css");
    expect(files.filter((p) => read(join(web, p)).includes("--chatgpt-mark"))).toEqual(["src/styles/sre.css"]);
    expect(roleRules(sre, "--chatgpt-mark")).toEqual([".sre-mark"]);
  });
});

// ---- The redesign check (L2-M3-X05 §6.2) ----

/** A removed outline, keyed by its rule's selector list as written, and what shows focus instead (L2-M3-X05 D7, D19). */
type FocusReplacement = { via: string } | { notAControl: string } | { finding: string };
const FOCUS_REPLACEMENTS: Record<string, FocusReplacement> = {
  ":focus": { via: ":focus-visible" },
  ".search input": { via: ".search:focus-within" },
  ".side-panel": { notAControl: "role=dialog, tabIndex -1: focused by script, not a control (overlay.tsx:376)" },
  ".logpane": { notAControl: "tabIndex -1, nothing focuses it (LogViewer.tsx:618)" },
  ".sidebar__resize:focus-visible": { via: ".sidebar__resize:focus-visible::after" },
  ".palette__input input": { via: ".palette__input:focus-within" },
  ".sre-chat__resize:focus-visible": { via: ".sre-chat__resize:focus-visible::after" },
  ".sre-composer__input:focus-visible": { via: ".sre-composer:focus-within" },
};

/** Same-rule text pairs no family models, each filed in docs/issues/redesign-check-findings.md (L2-M3-X05 D7). */
const PAIR_FINDINGS: string[] = []; // entries "<file>: <fg> on <bg>"

const MARKUP = /\bclassName=|\bstyle=\{/;
const roadmapRule = (selectors: string[]): boolean => selectors.every((s) => ROADMAP_SELECTOR.test(s));

/** Non-test TSX with markup in neither list, a listed TSX path that is not among `files`, and a path in both lists (X05-C1). */
function unlistedSources(files: { path: string; text: string }[], listed: readonly string[], exempt: readonly string[]): string[] {
  const paths = new Set(files.map((f) => f.path));
  return [
    ...files.filter((f) => MARKUP.test(f.text) && !listed.includes(f.path) && !exempt.includes(f.path)).map((f) => `unlisted ${f.path}`),
    ...[...listed, ...exempt].filter((p) => p.endsWith(".tsx") && !paths.has(p)).map((p) => `missing ${p}`),
    ...listed.filter((p) => exempt.includes(p)).map((p) => `in both ${p}`),
  ];
}

/** Each rule outside ROADMAP_SELECTOR with `color: var(--fg)` and a background whose first var() is --bg (X05-C2). */
function sameRulePairs(css: string): { rule: string; fg: string; bg: string }[] {
  return cssRules(css).flatMap(({ selectors, decls }) => {
    if (roadmapRule(selectors)) return [];
    const fg = /^var\((--[\w-]+)\)$/.exec(decls.find(([p]) => p === "color")?.[1] ?? "")?.[1];
    const bg = /var\((--[\w-]+)/.exec(decls.find(([p]) => p === "background" || p === "background-color")?.[1] ?? "")?.[1];
    return fg !== undefined && bg !== undefined ? [{ rule: selectors.join(", "), fg, bg }] : [];
  });
}

/** True when some family lists fg over a plane whose top layer is bg; plane() stores layers bottom-first. */
function modelled(fg: string, bg: string): boolean {
  if (DECORATIVE.includes(fg)) return true;
  const top = (b: Bg): string | undefined => {
    const l = b.layers.at(-1);
    return typeof l === "string" ? l : l?.role;
  };
  return FAMILIES.some((f) => f.fgs.includes(fg) && f.bgs.some((b) => top(b) === bg));
}

/** Selector lists of rules outside ROADMAP_SELECTOR that set outline / outline-style / outline-width to none or 0 (X05-F2). */
function focusRemovals(css: string): string[] {
  return cssRules(css)
    .filter(({ selectors, decls }) => !roadmapRule(selectors) && decls.some(([p, v]) => /^outline(?:-style|-width)?$/.test(p) && /^(?:none|0)(?:\s|$)/.test(v)))
    .map(({ selectors }) => selectors.join(", "));
}

const themedSheets = (): [string, string][] => THEMED_SOURCES.filter((f) => f.endsWith(".css")).map((f) => [f, read(join(web, f))]);

describe("the redesign check (L2-M3-X05)", () => {
  // L2-M3-X05 (AC3; D6a) — every wired TSX with markup is read by the theme guards, or is a listed roadmap file.
  it("X05-C1 — every non-test TSX with markup is in THEMED_SOURCES or ROADMAP_SOURCES", () => {
    expect(unlistedSources([{ path: "src/a.tsx", text: '<div className="x"/>' }, { path: "src/b.tsx", text: "export const n = 1;" }, { path: "src/c.tsx", text: "<i style={{}} />" }], ["src/c.tsx"], ["src/c.tsx"])).toEqual(["unlisted src/a.tsx", "in both src/c.tsx"]);
    const tsx = ["src", "app"].flatMap((d) => (readdirSync(join(web, d), { recursive: true }) as string[]).map((p) => `${d}/${p.split("\\").join("/")}`)).filter((p) => p.endsWith(".tsx") && !p.endsWith(".test.tsx"));
    expect(unlistedSources(tsx.map((path) => ({ path, text: read(join(web, path)) })), THEMED_SOURCES, ROADMAP_SOURCES)).toEqual([]);
    expect([...THEMED_SOURCES, ...ROADMAP_SOURCES].filter((p) => !existsSync(join(web, p)))).toEqual([]);
  });

  // L2-M3-X05 (AC3; D6c) — a text pair set in one rule is modelled by a family (top layer read), or filed.
  it("X05-C2 — every same-rule text pair in a themed stylesheet is modelled or in PAIR_FINDINGS", () => {
    const unmodelled = (css: string): string[] => sameRulePairs(css).filter((p) => !modelled(p.fg, p.bg)).map((p) => `${p.fg} on ${p.bg}`);
    expect(unmodelled(".a{color:var(--label-1);background:var(--made-up)} .b{color:var(--label-1);background:var(--bg-window)} .c{color:var(--label-1);background:var(--fill-2)} .term__x{color:var(--made-up);background:var(--made-up)}")).toEqual(["--label-1 on --made-up"]);
    const found = themedSheets().flatMap(([f, css]) => unmodelled(css).map((p) => `${f}: ${p}`));
    expect(found.filter((p) => !PAIR_FINDINGS.includes(p))).toEqual([]);
    expect(PAIR_FINDINGS.filter((p) => !found.includes(p))).toEqual([]);
  });

  // L2-M3-X05 (AC3; D19; WCAG 2.2 SC 1.4.11) — the focus ring is ≥ 3:1 on every surface; one run lists every failure.
  it.each([
    ["light", L],
    ["dark", Dt],
  ])("X05-F1 — --focus-ring is ≥ 3:1 on every surface in %s", (theme, s) => {
    const ring = s.get("--focus-ring") ?? fail(`${theme} lacks --focus-ring`);
    const failures = SURFACES.map((b) => [b, ratio(ring, s.get(b) ?? fail(`${theme} lacks ${b}`))] as const).filter(([, r]) => r < 3).map(([b, r]) => `${theme} --focus-ring on ${b} = ${r.toFixed(2)}`);
    expect(failures).toEqual([]);
  });

  // L2-M3-X05 (AC4; D7) — every removed outline names its replacement, a non-control, or a filed finding.
  it("X05-F2 — every outline removal in a themed stylesheet resolves in FOCUS_REPLACEMENTS", () => {
    expect(focusRemovals(".x input{outline:none} .term__input input{outline:0} .y:focus-visible{outline:2px solid red}")).toEqual([".x input"]);
    const sheets = themedSheets();
    const removals = sheets.flatMap(([, css]) => focusRemovals(css));
    expect(removals.filter((r) => !(r in FOCUS_REPLACEMENTS))).toEqual([]);
    expect(Object.keys(FOCUS_REPLACEMENTS).filter((k) => !removals.includes(k))).toEqual([]);
    const selectors = new Set(sheets.flatMap(([, css]) => cssRules(css).flatMap((r) => r.selectors)));
    const broken = Object.entries(FOCUS_REPLACEMENTS).flatMap(([k, r]) => ("via" in r && !selectors.has(r.via) ? [`${k}: no ${r.via}`] : "finding" in r && !existsSync(join(web, "..", "..", r.finding)) ? [`${k}: no ${r.finding}`] : []));
    expect(broken).toEqual([]);
  });
});

// ---- Visible focus on Quick Open and the menu items (L2-M3-W16 §6.4) ----

/** What stops `focus` being a v0 focus ring that is inset and is not `hover`'s rule (L2-M3-W16 D1, D2). */
function focusIndicatorProblems(css: string, focus: string, hover: string): string[] {
  const d = declsOf(css, focus);
  const offset = /^(-?\d+)px$/.exec(d.get("outline-offset") ?? "0px")?.[1];
  return [
    ...(d.get("outline") === "2px solid var(--focus-ring)" ? [] : [`${focus}: outline ${d.get("outline") ?? "unset"}`]),
    ...(offset !== undefined && Number(offset) <= -2 ? [] : [`${focus}: outline-offset ${d.get("outline-offset") ?? "unset"} is not inset`]),
    ...([...d.keys()].some((k) => k.startsWith("background")) ? [`${focus}: sets a background`] : []),
    ...(cssRules(css).some((r) => r.selectors.includes(focus) && r.selectors.includes(hover)) ? [`${focus}: shares a rule with ${hover}`] : []),
  ];
}

describe("visible focus on Quick Open and the menu items (L2-M3-W16)", () => {
  const shell = read(join(here, "shell.css"));
  const components = read(join(here, "components.css"));

  // L2-M3-W16 (AC2, AC1; D1, D3, D15) — the palette row's ring is inset, so .palette's overflow: hidden cannot clip it.
  it("W16-F1 — the Quick Open input row has an inset --focus-ring indicator", () => {
    const fixture = ".a:hover,.a:focus-visible{background:var(--accent-wash);outline:none} .b:focus-visible{outline:2px solid var(--focus-ring);outline-offset:1px}";
    expect(focusIndicatorProblems(fixture, ".a:focus-visible", ".a:hover")).toEqual([".a:focus-visible: outline none", ".a:focus-visible: outline-offset unset is not inset", ".a:focus-visible: sets a background", ".a:focus-visible: shares a rule with .a:hover"]);
    expect(focusIndicatorProblems(fixture, ".b:focus-visible", ".b:hover")).toEqual([".b:focus-visible: outline-offset 1px is not inset"]);
    expect(focusIndicatorProblems(shell, ".palette__input:focus-within", ".palette__input:hover")).toEqual([]);
    expect(FOCUS_REPLACEMENTS[".palette__input input"]).toEqual({ via: ".palette__input:focus-within" });
  });

  // L2-M3-W16 (AC3, AC1; D2, D4) — focus is the ring, hover is the wash; the danger item's focus adds no wash.
  it("W16-F2 — a focused menu item shows an inset ring, not the hover wash, the danger item included", () => {
    expect(focusIndicatorProblems(components, ".menu__item:focus-visible", ".menu__item:hover")).toEqual([]);
    expect([...declsOf(components, ".menu__item:hover")]).toEqual([["background", "var(--accent-wash)"]]);
    expect(declsOf(components, ".menu__item--danger:hover").get("background")).toBe("var(--red-wash)");
    expect([...declsOf(components, ".menu__item--danger:focus-visible").keys()].filter((k) => /^(?:background|outline)/.test(k))).toEqual([]);
  });

  // L2-M3-W16 (AC2, AC3, AC1; D5, D7; WCAG 2.2 SC 1.4.11) — each ring is ≥ 3:1 on the colours beside and under it.
  it.each([
    ["light", L],
    ["dark", Dt],
  ])("W16-F3 — each focus ring is ≥ 3:1 on its planes in %s", (theme, s) => {
    const rings: [string, string, string[]][] = [
      [shell, ".palette__input:focus-within", ["--bg-window", "--separator", "--separator-strong"]],
      [components, ".menu__item:focus-visible", ["--composer", "--accent-wash", "--red-wash"]],
    ];
    const failures = rings.flatMap(([css, selector, planes]) => {
      const role = /var\((--[\w-]+)\)/.exec(declsOf(css, selector).get("outline") ?? "")?.[1] ?? fail(`${selector}: no outline role`);
      const ring = s.get(role) ?? fail(`${theme} lacks ${role}`);
      return planes.map((p) => [p, ratio(ring, s.get(p) ?? fail(`${theme} lacks ${p}`))] as const).filter(([, r]) => r < 3).map(([p, r]) => `${theme} ${selector} ${role} on ${p} = ${r.toFixed(2)}`);
    });
    expect(failures).toEqual([]);
  });
});
