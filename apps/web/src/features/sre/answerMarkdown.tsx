/**
 * A verified answer as a safe Markdown subset (owner change of 2026-11-29,
 * `docs/issues/sre-answer-markdown-rendering.md`). It amends D-312 (`L2-M3-W05` D13) for verified answers only: the
 * streamed draft, the dropped claims and the case file stay plain text.
 *
 * The segments are joined into one Markdown source, and each segment's chips become a placeholder where its text ends
 * (`answerSource`). The agent keeps the line breaks before a segment (`claims.parse_answer`), so a table's rows and the
 * paragraph before a table survive the cut at citation markers. The source is parsed once (`parseBlocks`) and rendered
 * as React elements:
 * - blocks: paragraphs, headings (shown as bold paragraphs), bulleted and numbered lists, fenced code, GFM tables and
 *   rules;
 * - inline: **bold**, *italic*, `code` and backslash escapes.
 *
 * Everything else stays literal text in React text nodes: links, autolinks, images and HTML. No `href` comes from model
 * text, nothing has a `src`, and no raw HTML is ever injected (T11 scans for it). D-312's link rule stands: the only links are
 * the citation chips, and they still go through `Citations` and `safeAppPath`.
 */

import { Lightbulb } from "lucide-react";
import { Fragment, useMemo, type ReactNode } from "react";

import type { AnswerSegment, Evidence } from "@/gen/observability/sre/v1/investigator_pb";

import { Citations } from "./chips";

/** A segment's chips: a private-use placeholder `<index>`, which model text can never carry. */
const OPEN = "";
const CLOSE = "";
const PRIVATE = /[]/g;
const PLACEHOLDER = /(\d+)/g;

/** A segment that is only table punctuation (a row's closing `|`, closed as general by the agent) gets no tag. */
const LAYOUT_ONLY = /^[\s|:-]*$/;

export type Align = "left" | "center" | "right" | null;

export type Block =
  | { kind: "p"; text: string }
  | { kind: "h"; text: string }
  | { kind: "ul"; items: string[] }
  | { kind: "ol"; items: string[]; start: number }
  | { kind: "code"; text: string }
  | { kind: "table"; align: Align[]; head: string[]; rows: string[][] }
  | { kind: "hr" };

/** The segments as one Markdown source: each segment's text, then its placeholder; a space joins texts that touch. */
export function answerSource(segments: readonly Pick<AnswerSegment, "text">[]): string {
  let out = "";
  segments.forEach((segment, i) => {
    const text = segment.text.replace(PRIVATE, "");
    if (i > 0 && text !== "" && !/^\s/.test(text)) out += " ";
    out += `${text}${OPEN}${String(i)}${CLOSE}`;
  });
  // Chips that land after a row's closing pipe belong to its last cell.
  return out
    .split("\n")
    .map((line) => line.replace(/\|\s*((?:\d+\s*)+)$/, (_m, chips: string) => `${chips.trim()} |`))
    .join("\n");
}

const FENCE = /^\s{0,3}(`{3,}|~{3,})/;
const RULE = /^\s{0,3}([-*_])(?:\s*\1){2,}\s*$/;
const HEADING = /^\s{0,3}#{1,6}\s+(.*?)(?:\s+#+)?\s*$/;
const BULLET = /^\s{0,3}[-*+]\s+(.*)$/;
const ORDERED = /^\s{0,3}(\d{1,9})[.)]\s+(.*)$/;
const DELIMITER = /^\s*\|?\s*:?-+:?\s*(?:\|\s*:?-+:?\s*)*\|?\s*$/;

/** A row's cells: split at unescaped pipes, with the outer pipes dropped and every cell trimmed. */
function cells(line: string): string[] {
  let row = line.trim();
  if (row.startsWith("|")) row = row.slice(1);
  if (row.endsWith("|") && !row.endsWith("\\|")) row = row.slice(0, -1);
  const out: string[] = [];
  let cell = "";
  for (let i = 0; i < row.length; i++) {
    const c = row[i];
    if (c === "\\" && row[i + 1] === "|") {
      cell += "|";
      i++;
    } else if (c === "|") {
      out.push(cell.trim());
      cell = "";
    } else {
      cell += c;
    }
  }
  out.push(cell.trim());
  return out;
}

/** The index of the first pipe that is not escaped, or the line's length. */
function firstPipe(line: string): number {
  for (let i = 0; i < line.length; i++) {
    if (line[i] === "\\") i++;
    else if (line[i] === "|") return i;
  }
  return line.length;
}

function alignOf(cell: string): Align {
  const left = cell.startsWith(":");
  const right = cell.endsWith(":");
  return left && right ? "center" : right ? "right" : left ? "left" : null;
}

const startsTable = (lines: readonly string[], i: number): boolean => (lines[i] ?? "").includes("|") && DELIMITER.test(lines[i + 1] ?? "") && (lines[i + 1] ?? "").includes("-");

/** The source's blocks, line by line. Anything that is not a block start is paragraph text. */
export function parseBlocks(source: string): Block[] {
  const lines = source.replace(/\r\n?/g, "\n").split("\n");
  const blocks: Block[] = [];
  let para: string[] = [];
  const flush = (): void => {
    if (para.length > 0) blocks.push({ kind: "p", text: para.join("\n") });
    para = [];
  };
  let i = 0;
  while (i < lines.length) {
    const line = lines[i] ?? "";
    if (line.trim() === "") {
      flush();
      i++;
      continue;
    }
    const fence = FENCE.exec(line);
    if (fence !== null) {
      flush();
      const marker = fence[1] ?? "```";
      const body: string[] = [];
      i++;
      while (i < lines.length && !(lines[i] ?? "").trimStart().startsWith(marker)) body.push(lines[i++] ?? "");
      blocks.push({ kind: "code", text: body.join("\n") });
      if (i < lines.length) {
        const after = (lines[i] ?? "").trimStart().slice(marker.length).trim();
        if (after !== "") para.push(after);
        i++;
      }
      continue;
    }
    if (startsTable(lines, i)) {
      // Text that runs into the header row (a sentence and its chips, with no line break between them and the table)
      // is a paragraph: a header with more cells than its delimiter row, and no leading pipe, starts at its first pipe.
      let headLine = line;
      if (!line.trimStart().startsWith("|") && cells(line).length > cells(lines[i + 1] ?? "").length) {
        const cut = firstPipe(line);
        para.push(line.slice(0, cut).trimEnd());
        headLine = line.slice(cut);
      }
      flush();
      const head = cells(headLine);
      const align = cells(lines[i + 1] ?? "").map(alignOf);
      const rows: string[][] = [];
      i += 2;
      while (i < lines.length && (lines[i] ?? "").trim() !== "" && (lines[i] ?? "").includes("|")) {
        const row = cells(lines[i] ?? "");
        // Extra cells are joined onto the last one, so nothing a model writes (a chip included) is lost.
        const fitted = row.length > head.length ? [...row.slice(0, head.length - 1), row.slice(head.length - 1).join(" ")] : row;
        rows.push(head.map((_, j) => fitted[j] ?? ""));
        i++;
      }
      blocks.push({ kind: "table", align: head.map((_, j) => align[j] ?? null), head, rows });
      continue;
    }
    if (RULE.test(line)) {
      flush();
      blocks.push({ kind: "hr" });
      i++;
      continue;
    }
    const heading = HEADING.exec(line);
    if (heading !== null) {
      flush();
      blocks.push({ kind: "h", text: heading[1] ?? "" });
      i++;
      continue;
    }
    const bullet = BULLET.exec(line);
    const ordered = ORDERED.exec(line);
    if (bullet !== null || ordered !== null) {
      flush();
      const items: string[] = [];
      const kind = bullet !== null ? "ul" : "ol";
      const start = ordered !== null ? Number(ordered[1]) : 1;
      while (i < lines.length) {
        const next = lines[i] ?? "";
        const b = BULLET.exec(next);
        const o = ORDERED.exec(next);
        if ((kind === "ul" ? b : o) !== null) {
          items.push((kind === "ul" ? b?.[1] : o?.[2]) ?? "");
        } else if (next.trim() !== "" && b === null && o === null && !FENCE.test(next) && !RULE.test(next) && !HEADING.test(next) && !startsTable(lines, i) && items.length > 0) {
          items[items.length - 1] += `\n${next.trim()}`; // a continuation line of the item
        } else {
          break;
        }
        i++;
      }
      blocks.push(kind === "ul" ? { kind, items } : { kind, items, start });
      continue;
    }
    para.push(line);
    i++;
  }
  flush();
  return blocks;
}

type Chip = (index: number) => ReactNode;

/** A code span or block's text without placeholders, and the chips they carried, to render after it. */
function splitCode(text: string, chip: Chip, key: string): { code: string; chips: ReactNode[] } {
  const chips: ReactNode[] = [];
  const code = text.replace(PLACEHOLDER, (_m, n: string) => {
    chips.push(<Fragment key={`${key}c${String(chips.length)}`}>{chip(Number(n))}</Fragment>);
    return "";
  });
  return { code, chips };
}

const ESCAPABLE = /[\\`*_{}[\]()#+\-.!|<>~]/;

/** Inline Markdown: `code`, **bold** or __bold__, *italic*, escapes and placeholders; everything else is text. */
function inline(text: string, chip: Chip, key: string): ReactNode[] {
  const out: ReactNode[] = [];
  let buf = "";
  const push = (node: ReactNode): void => {
    if (buf !== "") out.push(buf);
    buf = "";
    out.push(node);
  };
  let i = 0;
  while (i < text.length) {
    const c = text[i] ?? "";
    const k = `${key}.${String(out.length)}`;
    if (c === "\\" && ESCAPABLE.test(text[i + 1] ?? "")) {
      buf += text[i + 1];
      i += 2;
      continue;
    }
    if (c === OPEN) {
      const end = text.indexOf(CLOSE, i);
      if (end > i) {
        push(<Fragment key={k}>{chip(Number(text.slice(i + 1, end)))}</Fragment>);
        i = end + 1;
        continue;
      }
    }
    if (c === "`") {
      let run = 0;
      while (text[i + run] === "`") run++;
      const fence = "`".repeat(run);
      const end = text.indexOf(fence, i + run);
      if (end > i) {
        const { code, chips } = splitCode(text.slice(i + run, end), chip, k);
        push(<code key={k}>{code.trim() === "" ? code : code.replace(/^ (.*) $/s, "$1")}</code>);
        for (const node of chips) push(node);
        i = end + run;
        continue;
      }
      buf += fence;
      i += run;
      continue;
    }
    if ((c === "*" || c === "_") && text[i + 1] === c) {
      const delim = c + c;
      const end = text.indexOf(delim, i + 2);
      const inner = end > i + 2 ? text.slice(i + 2, end) : "";
      if (inner !== "" && !/^\s|\s$/.test(inner)) {
        push(<strong key={k}>{inline(inner, chip, k)}</strong>);
        i = end + 2;
        continue;
      }
    }
    if (c === "*" && text[i + 1] !== "*") {
      const end = text.indexOf("*", i + 1);
      const inner = end > i + 1 ? text.slice(i + 1, end) : "";
      if (inner !== "" && !/^\s|\s$/.test(inner) && text[end + 1] !== "*") {
        push(<em key={k}>{inline(inner, chip, k)}</em>);
        i = end + 1;
        continue;
      }
    }
    buf += c;
    i++;
  }
  if (buf !== "") out.push(buf);
  return out;
}

const alignClass = (align: Align): string | undefined => (align === "right" ? "sre-md__right" : align === "center" ? "sre-md__center" : undefined);

function renderBlock(block: Block, key: string, chip: Chip): ReactNode {
  switch (block.kind) {
    case "p":
      return <p key={key}>{inline(block.text, chip, key)}</p>;
    case "h":
      return (
        <p key={key} className="sre-md__h">
          {inline(block.text, chip, key)}
        </p>
      );
    case "ul":
      return (
        <ul key={key}>
          {block.items.map((item, j) => (
            <li key={j}>{inline(item, chip, `${key}.${String(j)}`)}</li>
          ))}
        </ul>
      );
    case "ol":
      return (
        <ol key={key} start={block.start === 1 ? undefined : block.start}>
          {block.items.map((item, j) => (
            <li key={j}>{inline(item, chip, `${key}.${String(j)}`)}</li>
          ))}
        </ol>
      );
    case "code": {
      const { code, chips } = splitCode(block.text, chip, key);
      return (
        <Fragment key={key}>
          <pre>
            <code>{code}</code>
          </pre>
          {chips.length > 0 && <p>{chips}</p>}
        </Fragment>
      );
    }
    case "table":
      return (
        <div key={key} className="sre-md__table">
          <table>
            <thead>
              <tr>
                {block.head.map((cell, j) => (
                  <th key={j} scope="col" className={alignClass(block.align[j] ?? null)}>
                    {inline(cell, chip, `${key}.h${String(j)}`)}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {block.rows.map((row, r) => (
                <tr key={r}>
                  {row.map((cell, j) => (
                    <td key={j} className={alignClass(block.align[j] ?? null)}>
                      {inline(cell, chip, `${key}.${String(r)}.${String(j)}`)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    case "hr":
      return <hr key={key} />;
  }
}

/** The verified answer: its Markdown blocks, with each segment's citation chips (or its General tag) in place. */
export function AnswerMarkdown({ segments, ledger }: { segments: AnswerSegment[]; ledger: ReadonlyMap<string, Evidence> }): React.JSX.Element {
  const blocks = useMemo(() => parseBlocks(answerSource(segments)), [segments]);
  const chip: Chip = (index) => {
    const segment = segments[index];
    if (segment === undefined || (!segment.general && segment.evidenceIds.length === 0)) return null;
    if (segment.general) {
      if (LAYOUT_ONLY.test(segment.text)) return null;
      return (
        <>
          {" "}
          <span className="sre-general">
            <Lightbulb />
            General
          </span>
        </>
      );
    }
    return (
      <>
        {" "}
        <Citations ids={segment.evidenceIds} ledger={ledger} />
      </>
    );
  };
  return <div className="sre-answer sre-md">{blocks.map((block, k) => renderBlock(block, String(k), chip))}</div>;
}
