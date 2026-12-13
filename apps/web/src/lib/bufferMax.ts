/**
 * The configured browser buffer ceiling, read on the server.
 *
 * `BROWSER_LOG_BUFFER_MAX` (`.env.example:31`, `MVP_SCOPE.md:453`) is **server-only and has no
 * browser-exposed twin** (`MVP-M4-W05` D1): Next inlines only `NEXT_PUBLIC_*` into the client
 * bundle, so reading `process.env` from client code would yield `undefined` while *looking*
 * configurable — and a second entry in the exposed-key allowlist would widen invariant 2 for a
 * value that is not a credential. It is read here, in a module no `"use client"` file imports,
 * and rendered into the page as a plain number prop, exactly as `CENTRIFUGO_BROWSER_URL` is
 * (`app/(app)/hosts/[hostId]/containers/[containerId]/page.tsx:29-31`, `api/backend.ts:28`).
 *
 * The value passes through `clampBufferMax`, so an operator cannot configure the buffer above
 * the contracted 50,000 or below a usable bound (D2, invariant 5).
 */

import { clampBufferMax } from "@/features/logs/logStore";

export function configuredBufferMax(): number {
  return clampBufferMax(Number(process.env.BROWSER_LOG_BUFFER_MAX));
}
