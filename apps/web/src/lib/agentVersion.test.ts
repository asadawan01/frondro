import { describe, expect, it } from "vitest";

import { agentVersionBadgeText, compareAgentVersion, type AgentVersionState } from "./agentVersion";

const CENTRAL = "v0.1.0-49-g626e1bf";

describe("compareAgentVersion", () => {
  // W20-V1 (AC1, AC2; D2–D5) — spec §6.1's state table. Older and newer give identical results (no
  // ordering), both-`dev` is unknown (not equal), and a `dev` or missing central claims nothing.
  it("W20-V1 — the comparison's states and words, by exact string", () => {
    const differs: AgentVersionState = { kind: "differs", central: CENTRAL };
    const differsText = `Differs from central (${CENTRAL})`;
    const rows: { name: string; agent: string | null | undefined; central: string | null | undefined; state: AgentVersionState; text: string | null }[] = [
      { name: "equal", agent: CENTRAL, central: CENTRAL, state: { kind: "none" }, text: null },
      { name: "older", agent: "v0.1.0", central: CENTRAL, state: differs, text: differsText },
      { name: "newer", agent: "v0.2.0", central: CENTRAL, state: differs, text: differsText },
      { name: "dirty", agent: `${CENTRAL}-dirty`, central: CENTRAL, state: differs, text: differsText },
      { name: "agent dev", agent: "dev", central: CENTRAL, state: { kind: "unknown" }, text: "Version unknown" },
      { name: "agent empty", agent: "", central: CENTRAL, state: { kind: "unknown" }, text: "Version unknown" },
      { name: "agent null", agent: null, central: CENTRAL, state: { kind: "unknown" }, text: "Version unknown" },
      { name: "agent absent", agent: undefined, central: CENTRAL, state: { kind: "unknown" }, text: "Version unknown" },
      { name: "both dev", agent: "dev", central: "dev", state: { kind: "unknown" }, text: "Version unknown" },
      { name: "central dev", agent: "v0.1.0", central: "dev", state: { kind: "none" }, text: null },
      { name: "central absent", agent: "v0.1.0", central: undefined, state: { kind: "none" }, text: null },
      { name: "no case-folding", agent: "DEV", central: "v0.1.0", state: { kind: "differs", central: "v0.1.0" }, text: "Differs from central (v0.1.0)" },
    ];

    for (const row of rows) {
      const state = compareAgentVersion(row.agent, row.central);
      expect([state, agentVersionBadgeText(state)], row.name).toEqual([row.state, row.text]);
    }
    expect(compareAgentVersion("v0.1.0", CENTRAL), "older and newer are the same state").toEqual(compareAgentVersion("v0.2.0", CENTRAL));
  });
});
