/**
 * The connection vocabulary the pane, its banner and the shell's pill share (`MVP-M4-W10` D1).
 *
 * **This module deliberately carries no `"use client"` directive** — the `view.ts:8-19` rule:
 * a pure decision function lives in a directive-free module so either side of the boundary
 * may call it, and so it is table-driven testable without rendering anything.
 *
 * `MVP_SCOPE.md:301` asks for **connected · reconnecting · recovering · degraded**; none but
 * `connected` is a `centrifuge@5.7.4` state. The client's `State` is `disconnected |
 * connecting | connected` and the subscription's `unsubscribed | subscribing | subscribed`, so
 * each stream tracks five facts from those events and this maps them onto seven labels: the
 * scope's four, plus three bookends — `connecting` (before the first join), `disconnected` (the
 * SDK gave up) and `idle` (no stream mounted, which only the store in `@/lib/connection` uses).
 *
 * Live requires a **joined subscription**, not merely an open socket. `degraded` means the
 * socket is up but the latest subscribe attempt failed temporarily — the browser cannot tell an
 * unreachable agent from a stopped container, NATS or the backend (D2), so the word names the
 * symptom, not a cause.
 *
 * The **raw** SDK client state is still rendered alongside the label (`data-state`), so what
 * the gate sees by eye is never only a derived value (`MVP-M2-W02` D11).
 */

/** Every word the connection surfaces may show. `idle` is never produced by `connectionLabel`. */
export type ConnectionLabel = "idle" | "connecting" | "connected" | "reconnecting" | "recovering" | "degraded" | "disconnected";

/** What one stream knows about itself, tracked from SDK events in `createLogStream`. */
export type ConnectionFacts = {
  /** Raw SDK client state. */
  client: string;
  /** Raw subscription state: `unsubscribed | subscribing | subscribed`. */
  subscription: string;
  /** This stream's client reached `connected` before. */
  hasConnectedOnce: boolean;
  /** This stream's subscription reached `subscribed` before. */
  hasSubscribedOnce: boolean;
  /** The latest subscribe attempt failed temporarily while the socket was up (D2). */
  subscribeFailing: boolean;
};

/**
 * Map one stream's facts onto its label.
 *
 * Total by construction — an unknown client or subscription value (a future SDK state) falls
 * back to `"disconnected"` rather than throwing, because the result is rendered.
 */
export function connectionLabel(f: ConnectionFacts): ConnectionLabel {
  if (f.client === "connecting") return f.hasConnectedOnce ? "reconnecting" : "connecting";
  if (f.client !== "connected") return "disconnected";
  if (f.subscription === "subscribed") return "connected";
  if (f.subscription !== "subscribing") return "disconnected";
  if (f.subscribeFailing) return "degraded";
  return f.hasSubscribedOnce ? "recovering" : "connecting";
}

/** The one set of words the pane, its banner lead and the pill share. */
export const CONNECTION_TEXT: Record<ConnectionLabel, string> = {
  idle: "Not connected",
  connecting: "Connecting…",
  connected: "Connected",
  reconnecting: "Reconnecting…",
  recovering: "Recovering…",
  degraded: "Degraded",
  disconnected: "Not connected",
};
