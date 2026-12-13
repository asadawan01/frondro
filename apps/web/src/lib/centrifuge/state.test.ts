import { describe, expect, it } from "vitest";

import { connectionLabel, type ConnectionFacts } from "./state";

describe("connectionLabel", () => {
  // T2 (MVP-M4-W10 AC2, D1, D2; rewritten from MVP-M2-W02's four-label table) — none of the
  // scope's reconnecting / recovering / degraded is a centrifuge@5.7.4 state, so each is derived
  // from the stream's facts, and Live needs a joined subscription, not just an open socket. The
  // unknown rows are what keep a future SDK value from throwing inside a render.
  it("T2 — maps every row of the spec §6.1 table, deriving the scope's words from client and subscription facts", () => {
    const base: ConnectionFacts = { client: "connecting", subscription: "subscribing", hasConnectedOnce: false, hasSubscribedOnce: false, subscribeFailing: false };
    const rows: { facts: Partial<ConnectionFacts>; expected: string }[] = [
      { facts: { client: "connecting", hasConnectedOnce: true, subscription: "subscribed" }, expected: "reconnecting" },
      { facts: { client: "connecting", subscribeFailing: true }, expected: "connecting" },
      { facts: { client: "connected", subscription: "subscribed", subscribeFailing: true }, expected: "connected" },
      { facts: { client: "connected", subscription: "subscribing", subscribeFailing: true, hasSubscribedOnce: true }, expected: "degraded" },
      { facts: { client: "connected", subscription: "subscribing", subscribeFailing: true }, expected: "degraded" },
      { facts: { client: "connected", subscription: "subscribing", hasSubscribedOnce: true }, expected: "recovering" },
      { facts: { client: "connected", subscription: "subscribing", hasConnectedOnce: true }, expected: "connecting" },
      { facts: { client: "connected", subscription: "unsubscribed", hasSubscribedOnce: true }, expected: "disconnected" },
      { facts: { client: "connected", subscription: "closed" }, expected: "disconnected" },
      { facts: { client: "disconnected", subscription: "subscribed", hasConnectedOnce: true }, expected: "disconnected" },
      { facts: { client: "closed", hasConnectedOnce: true }, expected: "disconnected" },
    ];

    for (const row of rows) {
      expect(connectionLabel({ ...base, ...row.facts }), JSON.stringify(row.facts)).toBe(row.expected);
    }
  });
});
