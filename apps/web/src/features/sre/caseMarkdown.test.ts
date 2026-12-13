import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { CaseFileSchema, EvidenceSchema, GapSchema, type Evidence, type Gap } from "@/gen/observability/sre/v1/investigator_pb";

import { caseMarkdown, formatTimeNs, md, roundHalfEven } from "./caseMarkdown";

// S07 T14's inputs (`apps/sre-agent/tests/test_casefile.py:232-275`), transcribed (spec §7 K4).
const EVIL = "[x](https://evil) <script>alert(1)</script> | *bold* \\ line\nbreak `code`";
const ESC = String.raw`\[x\]\(https\:\/\/evil\) \<script\>alert\(1\)\<\/script\> \| \*bold\* \\ line break \`code\``;
const LINK10 = "/hosts/h/containers/c?logsAt=2026-11-26T09:24:00Z";
const at0924 = 1795685040000000000n;

const evidence = (init: MessageInitShape<typeof EvidenceSchema>): Evidence => create(EvidenceSchema, init);
const ledgerOf = (...records: Evidence[]): ReadonlyMap<string, Evidence> => new Map(records.map((r) => [r.evidenceId, r]));
const gapsOf = (...gaps: Gap[]): ReadonlyMap<string, Gap> => new Map(gaps.map((g) => [g.gapId, g]));
const caseOf = (init: MessageInitShape<typeof CaseFileSchema>) => create(CaseFileSchema, init);

const T14_LEDGER = ledgerOf(
  evidence({ evidenceId: "e2", excerpt: "x", range: { startUnixNano: at0924, endUnixNano: at0924 }, link: "https://evil/", signal: "memory.near_limit" }),
  evidence({ evidenceId: "e10", excerpt: "y", range: { startUnixNano: 1795683600000000000n, endUnixNano: 1795685400000000000n }, link: LINK10, tool: "get_container" }),
);
const T14_GAPS = gapsOf(
  create(GapSchema, {
    gapId: "g1",
    kind: "coverage",
    tool: "get_container_stats_history",
    container: { hostId: "host_01", containerId: "14c2529e0479" },
    range: { startUnixNano: 1795683600000000000n + 600_000_000_000n, endUnixNano: 1795683600000000000n + 1_200_000_000_000n },
    detail: EVIL,
  }),
);

const K4_CONCLUDED = `${[
  "# Case file",
  "",
  `**Verdict:** ${ESC}`,
  "**Confidence:** 83%",
  "",
  "## Timeline",
  `- 2026-11-26T09:24:00Z — ${ESC} ([e10](${LINK10}), e2)`,
  "## Evidence",
  String.raw`- e2: memory\.near\_limit, 2026-11-26T09:24:00Z`,
  `- [e10](${LINK10}): ${String.raw`get\_container`}, 2026-11-26T09:00:00Z to 2026-11-26T09:30:00Z`,
  "## Rejected hypotheses",
  `- ${String.raw`memory\-leak`}: ${ESC} ([e10](${LINK10}))`,
  "## Blind spots",
  `- g1 (coverage, ${String.raw`get\_container\_stats\_history`}): ${ESC}`,
  "## Next steps",
  `- ${ESC}`,
].join("\n")}\n`;

const K4_INCONCLUSIVE = `${[
  "# Case file",
  "",
  String.raw`**Verdict:** Inconclusive\.`,
  "**Inconclusive.** Leading confidence: 50%",
  "",
  "## Timeline",
  "- none",
  "## Evidence",
  "- none",
  "## Rejected hypotheses",
  "- none",
  "## Blind spots",
  "- none",
  "## Next steps",
  "- none",
  "## What would settle it",
  ESC,
].join("\n")}\n`;

describe("the Markdown export (D8, D-286)", () => {
  // W07-T6 (AC8; D8, S07 H4) — the export equals the agent's `case_markdown` on S07 T14's inputs,
  // byte for byte, concluded and inconclusive; T14's own claims hold on the same output.
  it("W07-T6 — caseMarkdown equals case_markdown on S07 T14's inputs (K4)", () => {
    const concluded = caseOf({
      inconclusive: false,
      verdict: EVIL,
      hypothesisId: "oom-kill",
      confidence: 0.832,
      timeline: [{ timeUnixNano: at0924, text: EVIL, evidenceIds: ["e10", "e2"] }],
      rejected: [{ hypothesisId: "memory-leak", reason: EVIL, evidenceIds: ["e10"] }],
      blindSpotGapIds: ["g1"],
      nextSteps: [EVIL],
    });
    const out = caseMarkdown(concluded, T14_LEDGER, T14_GAPS);
    expect(out).toBe(K4_CONCLUDED);
    expect(out.split(md(EVIL)).length - 1).toBe(5);
    expect([out.includes("https://"), out.includes("<script>"), out.includes("\r"), out.endsWith("\n"), out.endsWith("\n\n")]).toEqual([false, false, false, true, false]);

    const inconclusive = caseOf({ inconclusive: true, verdict: "Inconclusive.", confidence: 0.5, settleWith: EVIL });
    expect(caseMarkdown(inconclusive, new Map(), new Map())).toBe(K4_INCONCLUSIVE);
  });

  // W07-T7 (AC8; D8, K1–K6, R3) — the parity rows where JS and Python differ: whitespace, escaping,
  // half-even rounding, floor division, the citation rule (Python's `\s`, `/\…` kept), the evidence
  // order, titles, a missing blind spot and an empty record.
  it("W07-T7 — md, roundHalfEven, formatTimeNs, citations, ordering and titles match the reference", () => {
    expect([md("a\x1cb\x85c　d﻿e  f\tg"), md("mem.near_limit (x) [y] {z} ~!"), md("")]).toEqual(["a b c d﻿e f g", String.raw`mem\.near\_limit \(x\) \[y\] \{z\} \~\!`, ""]);
    const rounding: [number, number][] = [
      [0.125, 12],
      [0.845, 84],
      [0.005, 0],
      [0.025, 2],
      [0.135, 14],
      [0.835, 84],
      [0.832, 83],
      [1, 100],
    ];
    for (const [c, want] of rounding) expect(roundHalfEven(c * 100), String(c)).toBe(want);
    const times: [bigint, string][] = [
      [1795788000123456700n, "2026-11-27T14:00:00.1234567Z"],
      [0n, "1970-01-01T00:00:00Z"],
      [1795788000000000001n, "2026-11-27T14:00:00.000000001Z"],
      [1795685040000000000n, "2026-11-26T09:24:00Z"],
      [-1n, "1969-12-31T23:59:59.999999999Z"],
    ];
    for (const [ns, want] of times) expect(formatTimeNs(ns), String(ns)).toBe(want);

    // Each citation through a one-entry timeline: line 6 is its row.
    const citeOf = (id: string, link: string, inLedger = true): string => {
      const ledger = inLedger ? ledgerOf(evidence({ evidenceId: id, tool: "t", link })) : new Map<string, Evidence>();
      const row = caseMarkdown(caseOf({ timeline: [{ timeUnixNano: 1_000_000_000n, text: "x", evidenceIds: [id] }] }), ledger, new Map()).split("\n")[6] ?? "";
      return row.slice("- 1970-01-01T00:00:01Z — x (".length, -1);
    };
    const citations: [string, string, boolean, string][] = [
      ["x-1", "/ok", true, String.raw`x\-1`],
      ["e5", "/ok", false, "e5"],
      ["e1", "//evil", true, "e1"],
      ["e1", "/a b", true, "e1"],
      ["e1", "/a　b", true, "e1"],
      ["e1", "/a﻿b", true, "[e1](/a﻿b)"],
      ["e1", "/\\evil", true, "[e1](/\\evil)"],
    ];
    for (const [id, link, inLedger, want] of citations) expect(citeOf(id, link, inLedger), JSON.stringify(link)).toBe(want);

    const ordered = caseMarkdown(
      caseOf({ timeline: [{ timeUnixNano: 1n, text: "t", evidenceIds: ["e10", "x"] }], rejected: [{ hypothesisId: "h1", reason: "r", evidenceIds: ["e2", "a"] }, { hypothesisId: "h2", reason: "r" }], blindSpotGapIds: ["g9"] }),
      ledgerOf(...["e10", "x", "e2", "a"].map((id) => evidence({ evidenceId: id, tool: "t", link: "" }))),
      new Map(),
      new Map([["h1", "Memory leak"]]),
    ).split("\n");
    const after = (heading: string, n: number): string[] => ordered.slice(ordered.indexOf(heading) + 1, ordered.indexOf(heading) + 1 + n);
    expect(after("## Evidence", 4)).toEqual(["- a: t, no time", "- x: t, no time", "- e2: t, no time", "- e10: t, no time"]);
    expect(after("## Rejected hypotheses", 2)).toEqual(["- Memory leak: r (e2, a)", "- h2: r ()"]);
    expect(after("## Blind spots", 1)).toEqual(["- none"]);

    const bare = caseMarkdown(caseOf({ timeline: [{ timeUnixNano: 1n, text: "t", evidenceIds: ["e1"] }] }), ledgerOf(evidence({ evidenceId: "e1" })), new Map()).split("\n");
    expect(bare[bare.indexOf("## Evidence") + 1]).toBe("- e1: , no time");
  });
});
