import { createHash } from "node:crypto";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

// L2-M3-W08 (D11, D13, D19): the bundled IBM Plex faces and how the root layout loads them. The layout
// is read as text: `next/font/local` is a build-time transform, so importing it from a test throws.

const here = dirname(fileURLToPath(import.meta.url));
const web = join(here, "..");
const read = (path: string): string => readFileSync(path, "utf8").replace(/\r\n/g, "\n");
const sha256 = (bytes: Buffer): string => createHash("sha256").update(bytes).digest("base64");
const layout = read(join(here, "layout.tsx"));

// IBM's own files: @ibm/plex-sans@2.0.0 and @ibm/plex-mono@2.5.0, package/fonts/split/woff2/ (spec §7 R12).
const PINS: Record<string, string> = {
  "IBMPlexSans-Regular-Latin1.woff2": "vbU/KvhLFeCnQkKPXhmdrMPm/WB3bwrr2fcA4sl8lg8=",
  "IBMPlexSans-Medium-Latin1.woff2": "ZooNnqu/rAkl9DGYj1YiK4uYmtZqCnjpG8WIn3P+J0o=",
  "IBMPlexSans-SemiBold-Latin1.woff2": "glG3/GG1gML1JVD6abPEn7lPwzOBWtMBymsfbRVCD4U=",
  "IBMPlexSans-Bold-Latin1.woff2": "CYJ38ozP+LYSgGjtw1fVnLnLPU49Fdd+d1fIW6EWLHM=",
  "IBMPlexMono-Regular-Latin1.woff2": "6Jk9lGZJudAaux7QbVdLGdjqPma1w5SGAtszXETBjlY=",
  "IBMPlexMono-Medium-Latin1.woff2": "QSAbZYoyi50ANoIVwvEQJ3D4CxWVKrgmMeQAYlXmNl0=",
  "IBMPlexMono-SemiBold-Latin1.woff2": "t6zQUEGrZfO3A54hjd2JMGXhGgfoXqhQGUcxUqUba30=",
  "OFL.txt": "kcJcNQ08rDnaJzbXT3ujfvZI9SN6TjMKJAYVvI2MQ2A=",
};

/** Each module-scope `localFont({ … })` call in the layout, by the const it is assigned to. */
const calls = new Map([...layout.matchAll(/const (\w+) = localFont\(\{([\s\S]*?)\n\}\);/g)].map((m) => [m[1] ?? "", m[2] ?? ""]));

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? walk(path) : [path];
  });
}

describe("the bundled fonts (L2-M3-W08)", () => {
  // W08-F1 (AC3) — the faces the layout loads are exactly IBM's seven Latin1 files, byte for byte, with the licence.
  it("W08-F1 — the seven bundled faces are IBM's files, with their licence", () => {
    const faces = [...calls].map(([name, body]) => [name, [...body.matchAll(/\{\s*path:\s*"\.\/fonts\/([^"]+)",\s*weight:\s*"(\d+)",\s*style:\s*"(\w+)"\s*\}/g)].map((m) => `${m[1] ?? ""} ${m[2] ?? ""} ${m[3] ?? ""}`)]);
    expect(faces).toEqual([
      ["plexSans", ["IBMPlexSans-Regular-Latin1.woff2 400 normal", "IBMPlexSans-Medium-Latin1.woff2 500 normal", "IBMPlexSans-SemiBold-Latin1.woff2 600 normal", "IBMPlexSans-Bold-Latin1.woff2 700 normal"]],
      ["plexMono", ["IBMPlexMono-Regular-Latin1.woff2 400 normal", "IBMPlexMono-Medium-Latin1.woff2 500 normal", "IBMPlexMono-SemiBold-Latin1.woff2 600 normal"]],
    ]);

    const fonts = join(here, "fonts");
    expect(readdirSync(fonts).sort()).toEqual(Object.keys(PINS).sort());
    const wrong = Object.entries(PINS).flatMap(([name, pin]) => {
      const bytes = readFileSync(join(fonts, name));
      const body = name.endsWith(".woff2") ? bytes : Buffer.from(bytes.toString("utf8").replace(/\r\n/g, "\n"), "utf8");
      const magic = name.endsWith(".woff2") && bytes.subarray(0, 4).toString("latin1") !== "wOF2";
      return sha256(body) !== pin || magic ? [name] : [];
    });
    expect(wrong).toEqual([]);
    expect(read(join(fonts, "OFL.txt"))).toContain('Reserved Font Name "Plex"');
  });

  // W08-F2 (AC3) — the loader stays local, its variables reach :root, and the stacks fall back to the system.
  it("W08-F2 — the loader stays local and the stacks fall back to the system", () => {
    for (const [name, variable] of [["plexSans", "--font-plex-sans"], ["plexMono", "--font-plex-mono"]] as const) {
      const body = calls.get(name) ?? "";
      expect([/adjustFontFallback:\s*false,/.test(body), /display:\s*"swap",/.test(body), body.includes(`variable: "${variable}",`)], name).toEqual([true, true, true]);
    }
    const html = /<html\s[^>]*>/.exec(layout)?.[0] ?? "";
    expect(html).toContain("className={`${plexSans.variable} ${plexMono.variable}`}");
    expect(/<body\b[^>]*>/.exec(layout)?.[0] ?? "").not.toMatch(/variable/);

    const tokens = read(join(web, "src", "styles", "tokens.css"));
    const stack = (token: string): string[] => (new RegExp(`${token}:([^;]+);`).exec(tokens)?.[1] ?? "").split(",").map((s) => s.trim());
    const [ui, mono] = [stack("--font-ui"), stack("--font-mono")];
    expect([ui[0], ui.at(-1), mono[0], mono.at(-1)]).toEqual(["var(--font-plex-sans)", "sans-serif", "var(--font-plex-mono)", "monospace"]);
    expect([...ui, ...mono].filter((f) => /Inter|JetBrains/i.test(f))).toEqual([]);

    const sources = [join(web, "package.json"), ...walk(here), ...walk(join(web, "src"))].filter((f) => /\.(tsx?|mts|css|json)$/.test(f) && !/\.test\.tsx?$/.test(f));
    expect(sources.filter((f) => read(f).includes("@fontsource"))).toEqual([]);
    const sheets = readdirSync(join(web, "src", "styles")).filter((f) => f.endsWith(".css"));
    const remote = sheets.filter((f) => /@import|url\(\s*["']?(?:https?:|\/\/)/i.test(read(join(web, "src", "styles", f))));
    expect(remote).toEqual([]);
  });
});
