import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { backfillFloorLines, renderUpgradeSteps, UPGRADE_STEPS, type UpgradeSteps } from "./upgradeSteps";

// D-374's single source; the web's copy is a mirror this test holds to it (L2-M4-W21 D3).
const STEPS_FILE = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "..", "scripts", "hostctl", "upgrade_steps.txt");

/** I06's format rules: strip `\r`, skip blank lines, split on the first ": ", exactly one note. */
function parseStepsFile(): UpgradeSteps {
  const central: string[] = [];
  const remote: string[] = [];
  const notes: string[] = [];
  for (const raw of readFileSync(STEPS_FILE, "utf8").replace(/\r/g, "").split("\n")) {
    if (raw.trim() === "") continue;
    const at = raw.indexOf(": ");
    const [key, value] = [raw.slice(0, at), raw.slice(at + 2)];
    const group = ({ central, remote, note: notes } as Record<string, string[]>)[key];
    if (group === undefined) expect.fail(`unknown key in ${raw}`);
    group.push(value);
  }
  expect(notes, "exactly one note").toHaveLength(1);
  return { central, remote, note: notes[0] as string };
}

describe("the upgrade steps mirror (L2-M4-W21)", () => {
  // W21-U1 (AC1, AC3; D3, D8) — the mirror equals the pinned file, and every line the panel offers is paste-safe.
  it("W21-U1 — UPGRADE_STEPS equals scripts/hostctl/upgrade_steps.txt; every line is short and has no '#'", () => {
    expect(UPGRADE_STEPS).toEqual(parseStepsFile());
    for (const line of [...UPGRADE_STEPS.central, ...UPGRADE_STEPS.remote, ...backfillFloorLines("host_03")]) {
      expect([line.length <= 79, line.includes("#")], line).toEqual([true, false]);
    }
    expect(backfillFloorLines("host_03")).toEqual(["cd ~/host_03", "cp -p agent.env ~/agent.env.bak", "printf '\\nLOG_ARCHIVE_BACKFILL_MAX_AGE=720h\\n' >> agent.env"]);
  });

  // W21-U2 (AC1, AC3; D4) — only <host_id> and <version> are filled, in one pass; <state> and <remote> stay.
  it.each([
    ["host_03", "v0.1.0"],
    ["host_01", "v0.1.0-51-gcfbb9c3-dirty"],
    ["a_b", "cfbb9c3"],
  ])("W21-U2 — renderUpgradeSteps(%s, %s) fills the host id and the version only", (hostId, version) => {
    const file = parseStepsFile();
    const fill = (line: string): string => line.split("<host_id>").join(hostId).split("<version>").join(version);
    const rendered = renderUpgradeSteps(hostId, version);
    expect(rendered).toEqual({ central: file.central.map(fill), remote: file.remote.map(fill), note: file.note });
    const all = [...rendered.central, ...rendered.remote].join("\n");
    expect([all.includes("<state>"), all.includes("<remote>"), all.includes("<host_id>"), all.includes("<version>")]).toEqual([true, true, false, false]);
  });
});
