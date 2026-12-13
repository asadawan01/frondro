"use client";

/**
 * `/sre` (`L2-M3-W05` D31; scope §3.5.9 :248): the shared conversation list, **New chat** and the
 * global composer. Conversations are shared, so the list is everyone's, most recently updated first
 * (proto :40-42), a page at a time on demand (invariant 5).
 *
 * The conversation is created at the first send, never on **Investigate** (D5): `?hostId`,
 * `?containerId` and `?range` show as a removable draft chip, and the send creates the conversation
 * with that context (or free, once the chip is removed), sends the message and opens the chat. If
 * the create succeeded and the send did not, the composer keeps the text and the created id —
 * whose context is now fixed, so the chip loses its remove button — and a retry sends to that id.
 *
 * `L2-M3-W06` D7: the provider chip leads the toolbar's actions, before **New chat**, since the
 * global composer starts turns the provider's state affects; its notes open the page body.
 *
 * `L2-M3-W14` D2 (🔶13): this is the frame — the draft from the URL, the provider read, the toolbar
 * and the router; the state and content are `DraftBody`'s, which Investigate's side panel shares.
 */

import { useRouter, useSearchParams } from "next/navigation";

import { Toolbar } from "@/shell/AppShell";

import { draftContext } from "./context";
import { DraftBody } from "./DraftBody";
import { ProviderChip, useProviderStatus } from "./ProviderChip";

export function SrePage(): React.JSX.Element {
  const router = useRouter();
  const params = useSearchParams();
  const draft = draftContext(params);
  const provider = useProviderStatus();
  return (
    <DraftBody
      draft={draft}
      provider={provider}
      list={{ kind: "all" }}
      chrome={(c) => (
        <Toolbar title="SRE agent" subtitle="Conversations are shared">
          <ProviderChip view={provider} />
          {c.newChat}
        </Toolbar>
      )}
      onOpened={(id) => router.push(`/sre/${encodeURIComponent(id)}`)}
      onNewChat={() => router.replace("/sre")}
      onRemoveDraft={() => router.replace("/sre")}
    />
  );
}
