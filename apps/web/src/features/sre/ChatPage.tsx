"use client";

/**
 * `/sre/[conversationId]`, the chat (`L2-M3-W05` §6.4; scope §3.5.9 :249-250). The toolbar has the
 * crumbs, **New chat** and **Delete**; the body below it is `ChatBody`'s (`L2-M3-W14` D2, 🔶13), which
 * Investigate's side panel shares, so this is the frame: the provider read, the toolbar and the
 * router. **New chat** and a completed **Delete** return to `/sre`; a conversation that is gone
 * offers "Back to SRE agent". The body is keyed by the id, so a new conversation is a fresh body (D3).
 *
 * `L2-M3-W06` D7: the provider chip leads the toolbar's actions in the main render (the "deleted"
 * render keeps its toolbar as is), and its notes are the first rows of the page body, never in the
 * case view. Its one read starts with the page, before the body's "deleted" return (hook order, G6).
 * `createEventSource` and `fetchHistory` are the body's test seams, passed through (D16; W07 D28).
 */

import Link from "next/link";
import { useRouter } from "next/navigation";

import type { FetchStatsHistory } from "@/features/stats/StatsHistory";
import { Toolbar } from "@/shell/AppShell";

import { ChatBody } from "./ChatBody";
import { ProviderChip, useProviderStatus } from "./ProviderChip";
import type { CreateEventSource } from "./useConversation";

export function ChatPage({ conversationId, createEventSource, fetchHistory }: { conversationId: string; createEventSource?: CreateEventSource; fetchHistory?: FetchStatsHistory }): React.JSX.Element {
  const router = useRouter();
  const provider = useProviderStatus();
  return (
    <ChatBody
      key={conversationId}
      conversationId={conversationId}
      createEventSource={createEventSource}
      fetchHistory={fetchHistory}
      provider={provider}
      chrome={(c) => (
        <Toolbar crumbs={[{ label: "SRE agent", to: "/sre" }, { label: c.title }]}>
          {!c.gone && <ProviderChip view={provider} />}
          {c.newChat}
          {c.remove}
        </Toolbar>
      )}
      onNewChat={() => router.push("/sre")}
      onDeleted={() => router.push("/sre")}
      goneAction={
        <Link className="btn" href="/sre" prefetch={false}>
          Back to SRE agent
        </Link>
      }
    />
  );
}
