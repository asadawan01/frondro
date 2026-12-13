import { create } from "@bufbuild/protobuf";
import { cleanup, render } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";

import { AnswerSegmentSchema, EvidenceSchema, type AnswerSegment, type Evidence } from "@/gen/observability/sre/v1/investigator_pb";

import { AnswerMarkdown, answerSource, parseBlocks } from "./answerMarkdown";

// The owner's change of 2026-11-29 (docs/issues/sre-answer-markdown-rendering.md): a verified answer renders a safe
// Markdown subset with its chips in place, and still nothing from model text becomes a link, an image or HTML.

afterEach(cleanup);

const seg = (text: string, evidenceIds: string[] = [], general = false): AnswerSegment => create(AnswerSegmentSchema, { text, evidenceIds, general });
const ledger = new Map<string, Evidence>(["e3", "e5", "e6", "e7", "e9", "e11"].map((id) => [id, create(EvidenceSchema, { evidenceId: id, link: "/hosts/h1/containers/c1?tab=stats&statsRange=1795787940000_1795788000000" })]));

/** The owner's evidence answer, as the agent now cuts it: the line breaks before a segment are kept. */
const TABLE: AnswerSegment[] = [
  seg("Usage samples are available for only 8 containers.", ["e3"]),
  seg("\n\n| Rank | Container by CPU | CPU usage | Container by memory | Memory usage |\n|---:|---|---:|---|---:|\n| 1 | `metricstore-1` | 6.4%", ["e6"]),
  seg("| `fastapistream` | 2.8%", ["e11"]),
  seg("|\n| 2 | `gostream` | 4.1%", ["e7"]),
  seg("| `metricstore-1` | 2.1%", ["e6"]),
  seg("|", [], true),
  seg("\n\nLooked at gostream on Local Docker host.", ["e9"]),
];

describe("answerMarkdown", () => {
  it("M1 — a table cut at its citations renders as one table, each chip in its cell", () => {
    const { container } = render(<AnswerMarkdown segments={TABLE} ledger={ledger} />);
    const tables = container.querySelectorAll("table");
    expect(tables).toHaveLength(1);
    const table = tables[0];
    expect([...(table?.querySelectorAll("th") ?? [])].map((th) => th.textContent)).toEqual(["Rank", "Container by CPU", "CPU usage", "Container by memory", "Memory usage"]);
    const rows = [...(table?.querySelectorAll("tbody tr") ?? [])];
    expect(rows).toHaveLength(2);
    const cells = (r: number): Element[] => [...(rows[r]?.querySelectorAll("td") ?? [])];
    expect(cells(0).map((td) => [td.querySelector("code")?.textContent ?? null, [...td.querySelectorAll(".sre-cite")].map((c) => c.getAttribute("data-evidence-id"))])).toEqual([
      [null, []],
      ["metricstore-1", []],
      [null, ["e6"]],
      ["fastapistream", []],
      [null, ["e11"]],
    ]);
    expect(cells(1).map((td) => td.className)).toEqual(["sre-md__right", "", "sre-md__right", "", "sre-md__right"]);
    expect(cells(1)[4]?.querySelector(".sre-cite")?.getAttribute("data-evidence-id")).toBe("e6");
    // The closing pipe the agent marked general draws no General tag; the paragraphs around the table keep their chips.
    expect(container.querySelectorAll(".sre-general")).toHaveLength(0);
    const paragraphs = [...container.querySelectorAll(".sre-md > p")];
    expect(paragraphs.map((p) => [p.textContent?.startsWith(p === paragraphs[0] ? "Usage samples" : "Looked at"), p.querySelector(".sre-cite")?.getAttribute("data-evidence-id")])).toEqual([
      [true, "e3"],
      [true, "e9"],
    ]);
  });

  it("M2 — bold, italic, code, lists, fenced code and headings render; a General tag follows its claim", () => {
    const { container } = render(
      <AnswerMarkdown
        segments={[seg("### Summary\nMemory is **low** and *steady* in `api`.", ["e5"]), seg("\n\n- first item\n- second **item**", ["e6"]), seg("\n\n1. one\n2. two"), seg("\n\n```\nfree -m\n```\nKernels kill at the limit.", [], true)]}
        ledger={ledger}
      />,
    );
    expect(container.querySelector(".sre-md__h")?.textContent).toBe("Summary");
    expect([container.querySelector("strong")?.textContent, container.querySelector("em")?.textContent, container.querySelector("p code")?.textContent]).toEqual(["low", "steady", "api"]);
    expect([...container.querySelectorAll("ul li")].map((li) => li.textContent)).toEqual(["first item", expect.stringContaining("second item")]);
    expect(container.querySelector("ul li:last-child .sre-cite")?.getAttribute("data-evidence-id")).toBe("e6");
    expect([...container.querySelectorAll("ol li")].map((li) => li.textContent)).toEqual(["one", "two"]);
    expect(container.querySelector("pre code")?.textContent).toBe("free -m");
    const general = container.querySelector(".sre-general");
    expect([general?.textContent, general?.closest("p")?.textContent?.trimEnd().endsWith("Kernels kill at the limit. General")]).toEqual(["General", true]);
  });

  it("M3 — links, autolinks, images and HTML in model text stay text; the only links are the chips", () => {
    const text = 'See [click](https://evil.example), <https://evil.example/a>, ![x](https://evil.example/i.png) and <img src="x" onerror="alert(1)"> **[bold](https://evil.example)**';
    const { container } = render(<AnswerMarkdown segments={[seg(text, ["e5"])]} ledger={ledger} />);
    expect([...container.querySelectorAll("a")].map((a) => a.getAttribute("href"))).toEqual(["/hosts/h1/containers/c1?tab=stats&statsRange=1795787940000_1795788000000"]);
    expect(container.querySelectorAll("img, [src], [onerror]")).toHaveLength(0);
    expect(container.textContent).toContain('[click](https://evil.example), <https://evil.example/a>, ![x](https://evil.example/i.png) and <img src="x" onerror="alert(1)">');
    expect(container.querySelector("strong")?.textContent).toBe("[bold](https://evil.example)");
  });

  it("M5 — a sentence that runs into the header row (no line break) is a paragraph before the table", () => {
    // HOTFIX: sre-thread-column-width — the owner's screenshot: segments as an agent that trims line breaks sends them.
    const { container } = render(
      <AnswerMarkdown segments={[seg("Only 8 containers are sampled.", ["e3"]), seg("| Rank | Container | CPU |\n|---:|---|---:|\n| 1 | `gostream` | 4.1%", ["e7"]), seg("|", [], true)]} ledger={ledger} />,
    );
    const p = container.querySelector(".sre-md > p");
    expect([p?.textContent?.startsWith("Only 8 containers are sampled."), p?.querySelector(".sre-cite")?.getAttribute("data-evidence-id")]).toEqual([true, "e3"]);
    expect([...container.querySelectorAll("th")].map((th) => th.textContent)).toEqual(["Rank", "Container", "CPU"]);
    expect([...container.querySelectorAll("tbody td")].map((td) => td.textContent?.trim().slice(0, 4))).toEqual(["1", "gost", "4.1%"]);
    expect(parseBlocks("a \\| b | x | y |\n|---|---|\n| 1 | 2 |").map((b) => b.kind)).toEqual(["p", "table"]);
  });

  it("M4 — a placeholder character in model text is dropped, and escapes and unmatched marks stay text", () => {
    expect(answerSource([seg("a0b"), seg("c")])).toBe("a0b0 c1");
    expect(parseBlocks("x\n\n| a | b |\n|---|:-:|\n| 1 | 2 | 3 |")).toEqual([
      { kind: "p", text: "x" },
      { kind: "table", align: [null, "center"], head: ["a", "b"], rows: [["1", "2 3"]] },
    ]);
    const { container } = render(<AnswerMarkdown segments={[seg("2 \\* 3 = 6, a_b_c, **open and `tick", [], true)]} ledger={ledger} />);
    expect(container.querySelector("p")?.textContent).toBe("2 * 3 = 6, a_b_c, **open and `tick General");
    expect(container.querySelectorAll("strong, em, code")).toHaveLength(0);
  });
});
