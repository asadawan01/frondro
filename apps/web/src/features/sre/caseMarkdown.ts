/**
 * The case file as Markdown (`L2-M3-W07` §6.4, D8; D-286, S07 H4): a byte-for-byte transcription of
 * the agent's reference renderer `case_markdown` (`apps/sre-agent/src/sre_agent/investigation/
 * casefile.py:344-412`) and `format_time_ns` (`gateway/normalize.py:80-85`), fed the same wire data,
 * so the page's export and the agent's renderer never disagree. S07 T14's inputs are its golden.
 *
 * Three Python behaviours are reproduced on purpose (§7 K1–K6): `round()` rounds half to even on the
 * exact float (`roundHalfEven`, never `Math.round`); `str.split()` and `re`'s `\s` use Python's
 * whitespace set (`PY_WS`, never JS `\s`, which adds U+FEFF and drops U+001C–U+001F and U+0085); and
 * `divmod` floors (`formatTimeNs`, never BigInt's truncating `/`). The page's percent uses the same
 * half-even helper (D33). Pure, no directive.
 */

import type { CaseFile, Evidence, Gap } from "@/gen/observability/sre/v1/investigator_pb";

/** Python's `str.isspace()` set (K2), as the body of one character class; NOT JS `\s`. */
export const PY_WS = "\\t\\n\\v\\f\\r\\x1c-\\x1f \\x85\\xa0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000";

const WS_RUN = new RegExp(`[${PY_WS}]+`, "u");
/** `string.punctuation` (K3): exactly U+0021–002F, U+003A–0040, U+005B–0060 and U+007B–007E. */
const PUNCTUATION = /[!-/:-@[-`{-~]/g;
/** `_EVIDENCE_ID` (`casefile.py:92`), fully matched. */
const EVIDENCE_ID = /^e(\d+)$/;
/** `_APP_LINK` (`casefile.py:93`), fully matched, with Python's whitespace. */
const APP_LINK = new RegExp(`^/(?!/)[^${PY_WS}()<>\\[\\]]*$`, "u");
const NS_PER_S = 1_000_000_000n;

/** `casefile.py:344-346`: whitespace runs collapsed to one space (empties dropped), then every `string.punctuation` character backslashed. */
export function md(text: string): string {
  return text
    .split(WS_RUN)
    .filter((part) => part !== "")
    .join(" ")
    .replace(PUNCTUATION, "\\$&");
}

/** Python's `round()` on a float: half to even (K1). `x − floor(x)` is exact for |x| < 2^52. */
export function roundHalfEven(x: number): number {
  const floor = Math.floor(x);
  const fraction = x - floor;
  if (fraction > 0.5) return floor + 1;
  if (fraction < 0.5) return floor;
  return floor % 2 === 0 ? floor : floor + 1;
}

/** `normalize.py:80-85`: UTC, Go's RFC3339Nano, the fraction's trailing zeros trimmed; floor division as `divmod` (K6). Years 1000–9999. */
export function formatTimeNs(ns: bigint): string {
  let seconds = ns / NS_PER_S;
  let fraction = ns % NS_PER_S;
  if (fraction < 0n) {
    fraction += NS_PER_S;
    seconds -= 1n;
  }
  const text = new Date(Number(seconds) * 1000).toISOString().slice(0, 19);
  return fraction === 0n ? `${text}Z` : `${text}.${fraction.toString().padStart(9, "0").replace(/0+$/, "")}Z`;
}

/** `casefile.py:115-120`: one instant, `start to end`, or `no time`. */
function span(ev: Evidence): string {
  if (ev.range === undefined || ev.range.startUnixNano <= 0n) return "no time";
  const { startUnixNano: start, endUnixNano: end } = ev.range;
  return end <= start ? formatTimeNs(start) : `${formatTimeNs(start)} to ${formatTimeNs(end)}`;
}

/** `casefile.py:349-357`: `[eN](link)` for an `e<n>` id in the ledger with an app link, else the id escaped. */
function cite(ids: readonly string[], ledger: ReadonlyMap<string, Evidence>): string {
  return ids
    .map((id) => {
      const record = ledger.get(id);
      return EVIDENCE_ID.test(id) && record !== undefined && APP_LINK.test(record.link) ? `[${id}](${record.link})` : md(id);
    })
    .join(", ");
}

/** `casefile.py:360-362`: `e<n>` ids by n; every other id first, by its text. */
function numberKey(id: string): [bigint, string] {
  const match = EVIDENCE_ID.exec(id);
  return match === null ? [-1n, id] : [BigInt(match[1] ?? "0"), ""];
}

function byNumber(a: string, b: string): number {
  const [an, at] = numberKey(a);
  const [bn, bt] = numberKey(b);
  if (an !== bn) return an < bn ? -1 : 1;
  return at < bt ? -1 : at > bt ? 1 : 0;
}

/** `casefile.py:365-366`. */
const section = (title: string, rows: readonly string[]): string[] => [`## ${title}`, ...(rows.length > 0 ? rows : ["- none"])];

/** `casefile.py:369-412`, byte for byte: LF-joined, one trailing newline. `titles` defaults to none, as in the reference. */
export function caseMarkdown(caseFile: CaseFile, ledger: ReadonlyMap<string, Evidence>, gaps: ReadonlyMap<string, Gap>, titles: ReadonlyMap<string, string> = new Map()): string {
  const percent = roundHalfEven(caseFile.confidence * 100);
  const lines = ["# Case file", "", `**Verdict:** ${md(caseFile.verdict)}`];
  lines.push(caseFile.inconclusive ? `**Inconclusive.** Leading confidence: ${String(percent)}%` : `**Confidence:** ${String(percent)}%`);
  lines.push("");
  const timeline = caseFile.timeline.map((e) => `- ${formatTimeNs(e.timeUnixNano)} — ${md(e.text)} (${cite(e.evidenceIds, ledger)})`);
  const cited = [...new Set([...caseFile.timeline.flatMap((e) => e.evidenceIds), ...caseFile.rejected.flatMap((r) => r.evidenceIds)])];
  const evidence = cited
    .filter((id) => ledger.has(id))
    .sort(byNumber)
    .map((id) => {
      const record = ledger.get(id) as Evidence;
      return `- ${cite([id], ledger)}: ${md(record.signal || record.tool)}, ${span(record)}`;
    });
  const rejected = caseFile.rejected.map((r) => `- ${md(titles.get(r.hypothesisId) ?? r.hypothesisId)}: ${md(r.reason)} (${cite(r.evidenceIds, ledger)})`);
  const blind = caseFile.blindSpotGapIds.flatMap((id) => {
    const g = gaps.get(id);
    return g === undefined ? [] : [`- ${md(g.gapId)} (${md(g.kind)}, ${md(g.tool)}): ${md(g.detail)}`];
  });
  const steps = caseFile.nextSteps.map((step) => `- ${md(step)}`);
  lines.push(...section("Timeline", timeline), ...section("Evidence", evidence), ...section("Rejected hypotheses", rejected), ...section("Blind spots", blind), ...section("Next steps", steps));
  if (caseFile.inconclusive) lines.push("## What would settle it", md(caseFile.settleWith));
  return `${lines.join("\n")}\n`;
}
