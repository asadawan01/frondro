/**
 * The Centrifugo browser URL, read on the server (`MVP-M4-W11` D17: moved here from the container
 * route so the host layout can read it too — the `bufferMax.ts` pattern). No `"use client"` module
 * imports this file.
 */

/**
 * The compiled default, matching `.env.example` and the `127.0.0.1:8000` compose publishes
 * Centrifugo on, so a checkout runs with no `.env` at all (W01 D6's shape).
 */
export const DEFAULT_CENTRIFUGO_BROWSER_URL = "ws://127.0.0.1:8000/connection/websocket";

/**
 * `CENTRIFUGO_BROWSER_URL` is **server-only and has no browser-exposed twin**: Next inlines only
 * that one prefix into the client bundle, so reading `process.env` from client code would yield
 * `undefined` while *looking* configurable. It is read here, on the server, and rendered into
 * the page as a plain prop (`MVP-M2-W02` D4). The URL is a public WebSocket endpoint, not a
 * credential — the only secret in this flow is the connection token, which still comes from the
 * same-origin relay.
 */
export function centrifugoBrowserUrl(): string {
  const configured = process.env.CENTRIFUGO_BROWSER_URL;
  return configured !== undefined && configured !== "" ? configured : DEFAULT_CENTRIFUGO_BROWSER_URL;
}
