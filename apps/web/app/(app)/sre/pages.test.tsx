import { Suspense } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

// `connection()` throws outside a request scope (§7 G8) and `notFound()` throws to unwind the
// render (G9); both are recorded in order, so "the switch is read after connection()" is a claim.
const order = vi.hoisted(() => [] as string[]);
vi.mock("next/server", async (importOriginal) => ({
  ...(await importOriginal<typeof import("next/server")>()),
  connection: async () => {
    order.push("connection");
  },
}));
vi.mock("next/navigation", () => ({
  notFound: () => {
    order.push("notFound");
    throw new Error("notFound");
  },
  useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }),
  useSearchParams: () => new URLSearchParams(),
  usePathname: () => "/sre",
}));

import { ChatPage } from "@/features/sre/ChatPage";
import { SrePage } from "@/features/sre/SrePage";

import ChatRoute from "./[conversationId]/page";
import SreRoute from "./page";

afterEach(() => {
  vi.unstubAllEnvs();
  order.length = 0;
});

describe("the SRE pages", () => {
  // T21 (AC1 leg 5, AC2; D11) — with SRE_AGENT_ADDR blank both pages answer the shell's not-found,
  // exactly what the URLs answered before they existed, and only after connection(), so the switch
  // is read per request; with it set they render their screens.
  it("T21 — both pages are not found while the address is blank, and render their screens when set", async () => {
    for (const blank of ["", "  "]) {
      vi.stubEnv("SRE_AGENT_ADDR", blank);
      await expect(SreRoute()).rejects.toThrow("notFound");
      await expect(ChatRoute({ params: Promise.resolve({ conversationId: "x" }) })).rejects.toThrow("notFound");
      expect(order, JSON.stringify(blank)).toEqual(["connection", "notFound", "connection", "notFound"]);
      order.length = 0;
    }

    vi.stubEnv("SRE_AGENT_ADDR", "sre-agent:50051");
    const list = await SreRoute();
    expect([list.type, (list.props as { children: React.JSX.Element }).children.type]).toEqual([Suspense, SrePage]);
    const chat = await ChatRoute({ params: Promise.resolve({ conversationId: "x" }) });
    expect([chat.type, (chat.props as { conversationId: string }).conversationId]).toEqual([ChatPage, "x"]);
    expect(order).toEqual(["connection", "connection"]);
  });
});
