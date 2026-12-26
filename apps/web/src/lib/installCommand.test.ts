import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { INSTALL_COMMAND } from "./installCommand";

// D-415's single source; the web's copy is a mirror this test holds to it (L2-M5-W23 D5).
const COMMAND_FILE = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "backend", "internal", "install", "command.txt");

describe("the install command mirror (L2-M5-W23)", () => {
  // W23-U1 (AC1; D5, D35) — the mirror equals the pinned file, all three uses, in order; every line is paste-safe.
  it("W23-U1 — INSTALL_COMMAND equals command.txt; every line is short and has no '#'", () => {
    const uses: Record<string, string[]> = {};
    for (const raw of readFileSync(COMMAND_FILE, "utf8").replace(/\r/g, "").split("\n")) {
      if (raw === "") continue;
      const at = raw.indexOf(": ");
      (uses[raw.slice(0, at)] ??= []).push(raw.slice(at + 2));
    }
    expect(INSTALL_COMMAND).toEqual(uses);
    for (const line of Object.values(INSTALL_COMMAND).flat()) expect([line.length <= 79, line.includes("#")], line).toEqual([true, false]);
  });
});
