import { describe, expect, it } from "vitest";

import { FIXTURE_LINKS } from "@/lib/api/sreFake";

import { draftText, evidenceKind, footer, pauseText, rejectionText, routeBadge, safeAppPath } from "./present";

describe("the chat's link guard and words", () => {
  // T4 (AC5; D13) — the guard every SRE href passes: a single-slash path whose resolved origin is the
  // page's own. The refused rows are its negative control: each starts with "/" or parses to another
  // origin under the WHATWG parser browsers apply to <a href> (§7 G14).
  it("T4 — safeAppPath keeps in-app paths and refuses everything that leaves the origin", () => {
    for (const kept of [FIXTURE_LINKS.e1, FIXTURE_LINKS.e2, "/", "/hosts/host_01"]) expect(safeAppPath(kept), kept).toBe(kept);
    expect(safeAppPath("/hosts/a b")).toBe("/hosts/a%20b");
    for (const refused of ["//evil.example/x", "/\\evil.example", "\\\\evil.example", "/\t/evil.example", "/\n/evil.example", "https://evil.example/", "javascript:alert(1)", "data:text/html,x", "hosts/x", ""]) {
      expect(safeAppPath(refused), JSON.stringify(refused)).toBeNull();
    }
  });

  // T5 (AC3; D12) — the draft hides the agent's markers, complete or still streaming, and leaves
  // other brackets alone; unknown enum numbers read as the proto says (unlabelled, finished,
  // unexplained) rather than as a blank.
  it("T5 — draft text drops markers, and unknown numbers have words", () => {
    expect(draftText("A [e1]. B [e2, e3] C [general].")).toBe("A. B C.");
    expect(draftText("X [e")).toBe("X");
    expect(draftText("see [note] y")).toBe("see [note] y");
    expect(routeBadge(9, false)?.word).toBe("Unlabelled route");
    expect(footer({ state: 42, pause: null, failure: null })?.word).toBe("Finished");
    expect(pauseText({ reason: 7, detail: "d" })).toBe("Paused: d");
    expect(rejectionText(9)).toBe("failed verification");
    expect([FIXTURE_LINKS.e1, FIXTURE_LINKS.e2, "/hosts/host_01", "/"].map((link) => evidenceKind(link).word)).toEqual(["Logs", "Metrics", "Host", "Record"]);
  });
});
