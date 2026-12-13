import { describe, expect, it } from "vitest";

import { findLinks, type LinkRange } from "./logLinks";

type Linked = [text: string, href: string];

/** Each range as the text it covers and the href it opens. */
const read = (message: string): Linked[] => findLinks(message).map((r) => [message.slice(r.from, r.to), r.href]);

function expectAll(rows: [string, Linked[]][]): void {
  for (const [message, expected] of rows) expect(read(message), JSON.stringify(message)).toEqual(expected);
}

/** The issue's evidence line with its redacted host replaced by a reserved one (D1). */
const EVIDENCE = '[api/sources/:id/ingest] ingest of "dogs" failed: Error [UpstreamError]: Upstream https://upstream.example/download_channels?portal=dogs returned HTTP 404';
const FRAMES = ["at async l (.next/server/chunks/_05u.wp6._.js:1:5624)", "at <unknown> (.next/server/chunks/[root-of-the-server]__0_ug598._.js:68:2267)"];
const same = (url: string): Linked[] => [[url, url]];
const X = "https://a.example/x";

const LINKED: [string, Linked[]][] = [
  [EVIDENCE, same("https://upstream.example/download_channels?portal=dogs")],
  // Trimming (D11): punctuation, unbalanced closers, a balanced `(…)` kept.
  [`see ${X}.`, same(X)],
  [`(${X}), next`, same(X)],
  [`${X}:`, same(X)],
  ["https://a.example/q?x=1!?", same("https://a.example/q?x=1")],
  ["https://wiki.example/Foo_(bar)", same("https://wiki.example/Foo_(bar)")],
  ["(see https://wiki.example/Foo_(bar)).", same("https://wiki.example/Foo_(bar)")],
  [`[${X}]`, same(X)],
  [`{${X}}`, same(X)],
  // Ends: quotes, a JSON string, angle brackets, ANSI, NBSP and a backslash escape (D12).
  ['url="https://a.example/v1"', same("https://a.example/v1")],
  ["url='https://a.example/v1'", same("https://a.example/v1")],
  ["url=`https://a.example/v1`", same("https://a.example/v1")],
  ['{"u":"https://a.example/v1","n":1}', same("https://a.example/v1")],
  [`<${X}>`, same(X)],
  [`ok ${X}\u001b[0m`, same(X)],
  [`${X} y`, same(X)],
  [`{"msg":"GET \\"${X}\\" 404"}`, same(X)],
  [`see ${X}\\nat next`, same(X)],
  // Case, local addresses, IPv6, IDN and a `+` prefix (D10, D11).
  ["HTTPS://A.EXAMPLE/Path", [["HTTPS://A.EXAMPLE/Path", "https://a.example/Path"]]],
  ["http://localhost:3000", [["http://localhost:3000", "http://localhost:3000/"]]],
  ["http://backend:8080", [["http://backend:8080", "http://backend:8080/"]]],
  ["http://0.0.0.0:8080/x", same("http://0.0.0.0:8080/x")],
  ["http://10.0.0.5/", same("http://10.0.0.5/")],
  ["http://127.0.0.1:9000/", same("http://127.0.0.1:9000/")],
  ["http://[::1]:3000/metrics", same("http://[::1]:3000/metrics")],
  ["http://[::1]", [["http://[::1]", "http://[::1]/"]]],
  ["https://bücher.example/", [["https://bücher.example/", "https://xn--bcher-kva.example/"]]],
  ["git+https://a.example/r.git", same("https://a.example/r.git")],
  ["a https://a.example/1 b http://b.example/2", [...same("https://a.example/1"), ...same("http://b.example/2")]],
];

const PLAIN: string[] = [
  "[api/sources/:id/ingest] ingest of \"dogs\" failed: Error [UpstreamError]: Upstream https://<upstream-host>/download_channels?portal=dogs returned HTTP 404",
  ...FRAMES,
  "node.js",
  "main.go:42",
  "v1.2.3",
  "config.yaml",
  "www.example.com",
  "a.example/path",
  "javascript:alert(1)",
  "data:text/html,hi",
  "file:///etc/hosts",
  "ftp://files.example/",
  "ws://a.example/",
  "xhttps://a.example/",
  "9https://a.example/",
  "éhttps://a.example/",
  "https://user:pass@db.example/",
  "https://deploy@git.example/r.git",
  "https://:secret@db.example/",
  "https://user:pass@a.example/?next=https://b.example/",
  "https:\\/\\/a.example\\/x",
  "https://",
  "http:// x",
  "http://host.example:99999/",
  "http://[::1/",
];

describe("findLinks (L1-M5-W10)", () => {
  // W10-L1 (AC2; D1, D10, D11, D12) — what is linked, and exactly: the evidence URL ends before
  // ` returned`, every end and trim rule leaves the bare URL, and the href is WHATWG-normalised.
  it("W10-L1 — each absolute http(s) URL is one range covering exactly its text, with a normalised href", () => {
    expectAll(LINKED);
    const [range] = findLinks(EVIDENCE);
    expect([range?.from, range?.to]).toEqual([EVIDENCE.indexOf("https"), EVIDENCE.indexOf(" returned")]);
  });

  // W10-L2 (AC2; D1, D4, D11) — what stays text: the redacted line, stack frames, paths, versions,
  // other schemes, a word prefix, any userinfo (wholly, nested URL included) and unparseable hosts.
  it("W10-L2 — paths, versions, other schemes, prefixed starts, userinfo and hostless URLs give no range", () => {
    expectAll(PLAIN.map((message) => [message, []]));
  });

  // W10-L3 (AC2; D3, G2, invariant 5) — the per-row bound counts rejected candidates too, a hostile
  // line stays correct (linear trim; no timing assertion), and the finder is total.
  it("W10-L3 — at most 40 candidates per message, hostile lines stay correct, and every output is well-formed", () => {
    const many = Array.from({ length: 41 }, (_, n) => `https://a.example/${String(n)}`).join(" ");
    expect(findLinks(many), "MAX_LINK_CANDIDATES").toHaveLength(40);
    expect(findLinks(`${"http:// ".repeat(45)}https://a.example/`), "rejected candidates count").toEqual([]);
    expectAll([
      [`https://a.example/${")".repeat(16_000)}`, same("https://a.example/")],
      [`${"x".repeat(20_000)} https://a.example/`, same("https://a.example/")],
    ]);

    const odd = ["", "://", "https://[", "https://\uD800", "http://\u0000"];
    for (const message of [...odd, ...LINKED.map(([m]) => m), ...PLAIN]) {
      let ranges: LinkRange[] = [];
      expect(() => {
        ranges = findLinks(message);
      }, JSON.stringify(message)).not.toThrow();
      let end = 0;
      for (const r of ranges) {
        const text = message.slice(r.from, r.to);
        expect(r.from >= end && r.from < r.to, JSON.stringify(message)).toBe(true);
        expect(text, JSON.stringify(message)).toMatch(/^https?:\/\//i);
        expect(text, JSON.stringify(message)).not.toMatch(/[\s"'`<>\\\p{Cc}]/u);
        end = r.to;
      }
    }
  });
});
