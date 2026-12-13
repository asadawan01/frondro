import "@/styles/sre.css";

import { notFound } from "next/navigation";
import { connection } from "next/server";

import { ChatPage } from "@/features/sre/ChatPage";
import { sreEnabled } from "@/lib/sre/agent";

/**
 * `/sre/[conversationId]`, the chat (`L2-M3-W05`; scope §3.5.9 :249). D11: the shell's not-found
 * while `SRE_AGENT_ADDR` is blank, decided after `connection()` (§7 G8) and before the params are
 * read. The id is passed verbatim, as W04's routes do: the agent answers `NOT_FOUND` for any
 * unknown shape, which the chat shows as deleted. D32: the stylesheet is imported here, not in the
 * root layout, so no other page gains it.
 */
export default async function ChatRoute({ params }: { params: Promise<{ conversationId: string }> }): Promise<React.JSX.Element> {
  await connection();
  if (!sreEnabled()) notFound();
  const { conversationId } = await params;
  return <ChatPage conversationId={conversationId} />;
}
