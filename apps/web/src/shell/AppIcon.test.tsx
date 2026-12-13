import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { AppIcon } from "./AppIcon";

// L2-M3-W15: the drawing is compared with the kit file itself, so a retyping slip or a reordered path fails (R1). The
// file is the public copy under test-fixtures/, which release/corpus keeps byte-equal to the kit (L2-M4-X07 D8, D9).

const kit = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "test-fixtures", "frondro-mark.svg");

/** The kit's geometry: its viewBox and its eight path `d`s in file order (D2). */
function reference(): { viewBox: string; paths: string[] } {
  const svg = readFileSync(kit, "utf8");
  const viewBox = /<svg\b[^>]*\sviewBox="([^"]+)"/.exec(svg)?.[1] ?? fail("kit: no viewBox");
  const paths = [...svg.matchAll(/<path\b[^>]*\sd="([^"]+)"/g)].map((m) => m[1] ?? "");
  if (paths.length !== 8) fail(`kit: ${String(paths.length)} paths, want 8`);
  return { viewBox, paths };
}

describe("the brand mark (L2-M3-W15)", () => {
  // W15-T1 (AC2; D2, D3, D4, D7) — the tab's smallest, the sidebar's and the card's sizes all draw the same kit paths.
  it("W15-T1 — AppIcon draws frondro-mark.svg's eight paths at every size, filled by class, named \"frondro icon\"", () => {
    const want = reference();
    for (const size of [16, 28, 72]) {
      const view = render(<AppIcon size={size} />);
      const icon = view.getByRole("img", { name: "frondro icon" });
      const label = `${String(size)} px`;
      expect([icon.className, icon.style.width, icon.style.height], label).toEqual(["app-icon", `${String(size)}px`, `${String(size)}px`]);

      const svgs = icon.querySelectorAll("svg");
      expect(svgs, label).toHaveLength(1);
      const svg = svgs[0] ?? fail("no svg");
      expect(["aria-hidden", "width", "height", "viewBox"].map((a) => svg.getAttribute(a)), label).toEqual(["true", String(size), String(size), want.viewBox]);
      const paths = [...svg.querySelectorAll("path")];
      expect(paths.map((p) => p.getAttribute("d")), label).toEqual(want.paths);
      expect(paths.map((p) => p.getAttribute("class")), label).toEqual(want.paths.map(() => "app-icon__mark"));

      expect([svg.querySelectorAll("g, rect, circle").length, icon.querySelectorAll("[fill], [stroke], [style]").length, icon.querySelector("title"), icon.textContent], label).toEqual([0, 0, null, ""]);
      view.unmount();
    }
  });
});

function fail(message: string): never {
  throw new Error(message);
}
