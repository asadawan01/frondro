import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

// L2-M3-W15 (D8–D12, D14): the tab icon and title through Next's file conventions. Live serving through the VPS proxy
// is the owner's manual M2; this checks what must hold for Next to serve them on every route.

const here = dirname(fileURLToPath(import.meta.url));
const web = join(here, "..");
// The kit's mark, as the public copy under test-fixtures/ (L2-M4-X07 D8). The byte comparison of the three icons with
// the kit is release/corpus TestPublicCopiesMatchPrivateSources rows 2-4 (L2-M4-X07 D9).
const kit = join(web, "test-fixtures", "frondro-mark.svg");

const ICONS = ["icon.svg", "favicon.ico", "apple-icon.png"];

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? walk(path) : [path];
  });
}

describe("the browser and home-screen icons (L2-M3-W15)", () => {
  // W15-T5 (AC3; D8–D11, D14) — the generated assets, copied byte for byte, are the only icons and nothing overrides them.
  it("W15-T5 — app/ holds exactly the three generated icons: 16/32/48 favicon, 180 px RGBA Apple icon, frondro's paths in one fill, no proxy, middleware or metadata icons", () => {
    const found = walk(here).filter((p) => /^(?:favicon|icon|apple-icon)\./.test(p.split(/[\\/]/).at(-1) ?? "")).map((p) => relative(here, p).split("\\").join("/"));
    expect(found.sort()).toEqual([...ICONS].sort());

    const interceptors = [web, join(web, "src")].flatMap((dir) => ["proxy", "middleware"].flatMap((name) => ["ts", "js"].map((ext) => join(dir, `${name}.${ext}`)))).filter((p) => existsSync(p));
    expect(interceptors).toEqual([]);
    expect(readFileSync(join(here, "layout.tsx"), "utf8")).not.toMatch(/\bicons\s*:/);

    const ico = readFileSync(join(here, "favicon.ico"));
    const frames = Array.from({ length: ico.readUInt16LE(4) }, (_, i) => [ico[6 + 16 * i] || 256, ico[7 + 16 * i] || 256]);
    expect([ico.readUInt16LE(2), frames.sort((a, b) => (a[0] ?? 0) - (b[0] ?? 0))]).toEqual([1, [[16, 16], [32, 32], [48, 48]]]);

    const png = readFileSync(join(here, "apple-icon.png"));
    expect([png.subarray(0, 8).toString("hex"), png.readUInt32BE(16), png.readUInt32BE(20), png[25]]).toEqual(["89504e470d0a1a0a", 180, 180, 6]);

    const text = readFileSync(join(here, "icon.svg"), "utf8");
    const mark = readFileSync(kit, "utf8");
    const svg = new DOMParser().parseFromString(text, "image/svg+xml").documentElement;
    const paths = [...svg.querySelectorAll("path")];
    const kitPaths = [...mark.matchAll(/<path\b[^>]*\sfill="([^"]+)"[^>]*\sd="([^"]+)"/g)];
    expect(kitPaths).toHaveLength(8);
    expect([...svg.children].map((e) => e.localName)).toEqual(["title", ...kitPaths.map(() => "path")]);
    expect([svg.querySelector("title")?.textContent, svg.getAttribute("aria-label")]).toEqual(["frondro", "frondro"]);
    expect(paths.map((p) => p.getAttribute("d"))).toEqual(kitPaths.map((m) => m[2]));
    expect([...new Set(paths.map((p) => p.getAttribute("fill")))]).toEqual([...new Set(kitPaths.map((m) => m[1]))]);
    expect([svg.querySelectorAll("g, rect, circle").length, /porthole/i.test(text)]).toEqual([0, false]);
  });

  // W15-T6 (AC3; D12, D14) — layout.tsx is read as text: importing it throws (next/font/local, fonts.test.ts).
  it("W15-T6 — the root metadata titles the tab frondro, templates child titles and uses the kit's tagline", () => {
    const layout = readFileSync(join(here, "layout.tsx"), "utf8").replace(/\r\n/g, "\n");
    const block = /export const metadata: Metadata = \{([\s\S]*?)\n\};/.exec(layout)?.[1] ?? "";
    expect(block).toMatch(/title:\s*\{\s*default:\s*"frondro",\s*template:\s*"%s · frondro",?\s*\}/);
    expect(block).toMatch(/description:\s*"logs of docker containers"/);
    expect(block).not.toMatch(/porthole/i);

    const others = [here, join(web, "src")]
      .flatMap(walk)
      .filter((p) => /\.tsx?$/.test(p) && !/\.test\.tsx?$/.test(p) && p !== join(here, "layout.tsx"))
      .filter((p) => /export\s+(?:const\s+metadata\b|(?:async\s+)?function\s+generateMetadata\b|const\s+generateMetadata\b)/.test(readFileSync(p, "utf8")))
      .map((p) => relative(web, p).split("\\").join("/"));
    expect(others).toEqual([]);
  });
});
