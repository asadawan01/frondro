import type { NextConfig } from "next";

// MVP-M2-W01: the shell is deliberately minimal (D14). No rewrite, no CORS header and no
// browser-visible env key: every browser call goes to a same-origin app/api/** relay (D11),
// and BACKEND_ORIGIN is read server-side only, in src/lib/api/backend.ts (D6).
const nextConfig: NextConfig = {
  reactStrictMode: true,

  // MVP-M4-W12 D9: `next build` also writes .next/standalone, and the `web` compose image runs
  // its .next/standalone/server.js with no pnpm and no dev dependencies. Packaging, not
  // behaviour: `next dev` and the frontend gates are unaffected.
  output: "standalone",

  // Next 16 initializes the dev server on `localhost` and treats every other host as a
  // different origin, blocking its own /_next/hmr dev resources. This repository addresses
  // the loopback as 127.0.0.1 everywhere (BACKEND_ORIGIN, PROVISION_NATS_ADDR, both M2
  // exit-gate drills), and without this the dev client never initializes: HMR reconnects
  // forever, nothing hydrates, and the login form silently degrades to a native GET submit.
  // Development only — Next ignores it in a production build, so it is not a CORS grant and
  // does not weaken the 🔶6 same-origin posture.
  allowedDevOrigins: ["127.0.0.1"],
};

export default nextConfig;
