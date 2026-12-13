import type { Metadata } from "next";
import localFont from "next/font/local";

import "@/styles/tokens.css";
import "@/styles/base.css";
import "@/styles/components.css";
import "@/styles/shell.css";
import "@/styles/screens.css";
import "@/styles/insights.css";
import "@/styles/admin.css";

import { SIDEBAR_WIDTH_PREPAINT } from "@/lib/sidebarWidth";

export const metadata: Metadata = {
  title: { default: "frondro", template: "%s · frondro" },
  description: "logs of docker containers",
};

/**
 * The root layout. `MVP-M4-W03` replaced the M2 scaffold with the design prototype's shell: the
 * seven stylesheets in the prototype's order, and the appearance script its `index.html:12-18`
 * ran before first paint.
 *
 * The fonts are IBM Plex Sans (400/500/600/700) and IBM Plex Mono (400/500/600), replacing Inter
 * and JetBrains Mono under 🔶11 and `L2_DESIGN.md` §6.8 (`L2-M3-W08`). They are IBM's own Latin1
 * woff2 files from `@ibm/plex-sans@2.0.0` and `@ibm/plex-mono@2.5.0`, copied unmodified into
 * `./fonts/` beside their SIL Open Font License (`OFL.txt`, spec D13); provenance is pinned by
 * SHA-256 in `app/fonts.test.ts`. `next/font/local` bundles them, so no font is fetched at build
 * or run time. `adjustFontFallback: false` (D11) keeps every `@font-face` on a bundled file and
 * leaves the fallback order to `--font-ui`/`--font-mono` in `tokens.css`. Both `.variable`
 * classes sit on `<html>`, because `:root` reads them (D19).
 *
 * The script is inline and synchronous on purpose. It sets `data-theme` on `<html>` before the
 * first paint, so a viewer who chose dark never sees a flash of light. It has to run before
 * React, which is why it is `dangerouslySetInnerHTML` rather than an effect — and it reads two
 * `localStorage` keys and writes one dataset property and one custom property, nothing else:
 * `porthole.appearance` → `data-theme`, and `porthole.sidebar` → `--sidebar-w`
 * (`SIDEBAR_WIDTH_PREPAINT`, `L1-M5-W07` D11), each in its own `try`.
 *
 * `suppressHydrationWarning` on `<html>` (D11): both attributes the script writes are on this one
 * element and absent from the server HTML. It reaches one level deep only (spec §7 F3).
 */
// Module scope, literal options, one face per weight (spec §7 R5). Files and licence: ./fonts/ (D13).
const plexSans = localFont({
  src: [
    { path: "./fonts/IBMPlexSans-Regular-Latin1.woff2", weight: "400", style: "normal" },
    { path: "./fonts/IBMPlexSans-Medium-Latin1.woff2", weight: "500", style: "normal" },
    { path: "./fonts/IBMPlexSans-SemiBold-Latin1.woff2", weight: "600", style: "normal" },
    { path: "./fonts/IBMPlexSans-Bold-Latin1.woff2", weight: "700", style: "normal" },
  ],
  variable: "--font-plex-sans",
  display: "swap",
  adjustFontFallback: false,
});
const plexMono = localFont({
  src: [
    { path: "./fonts/IBMPlexMono-Regular-Latin1.woff2", weight: "400", style: "normal" },
    { path: "./fonts/IBMPlexMono-Medium-Latin1.woff2", weight: "500", style: "normal" },
    { path: "./fonts/IBMPlexMono-SemiBold-Latin1.woff2", weight: "600", style: "normal" },
  ],
  variable: "--font-plex-mono",
  display: "swap",
  adjustFontFallback: false,
});

const NO_FLASH_SCRIPT = `try {
  var t = localStorage.getItem("porthole.appearance");
  if (t === "light" || t === "dark") document.documentElement.dataset.theme = t;
} catch (e) {}`;

export default function RootLayout({ children }: { children: React.ReactNode }): React.JSX.Element {
  return (
    <html lang="en" suppressHydrationWarning className={`${plexSans.variable} ${plexMono.variable}`}>
      <head>
        <meta name="color-scheme" content="light dark" />
        <script dangerouslySetInnerHTML={{ __html: `${NO_FLASH_SCRIPT}\n${SIDEBAR_WIDTH_PREPAINT}` }} />
      </head>
      <body>{children}</body>
    </html>
  );
}
