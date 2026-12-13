"use client";

/**
 * Investigate's side panel body (`L2-M3-W14`, 🔶13 rulings 1–3; scope §3.5.9 **Entry** :251): the
 * frame for the draft and the chat inside `SidePanel`, over the container page. It is the one
 * `next/dynamic` target of `InvestigateButton` and loads on the first open, never while the SRE
 * switch is off (D14); it is also `sre.css`'s third importer, beside the two `/sre` page files.
 *
 * - **Header** (D1, D6): the container's name; the chat's title, or "SRE agent" on the draft; the
 *   provider chip (scope :253, "in the chat header"), after this frame's one provider read; **Open
 *   full page** while a chat shows; **New chat**; **Delete** in a chat, hidden while a turn runs; Close.
 * - **The draft** carries the range resolved at this click, above at most five of this container's
 *   recent conversations; a send or a row opens the chat in place (D6). **New chat** and **Delete**
 *   give a fresh draft, which is a fresh body (D3); a conversation that is gone offers **New chat** (D7).
 * - **Memory** (D4, D5): every change the next open must see is handed to `remember`, which the
 *   container page holds — the conversation last shown, or the draft's text and a created id; a fresh
 *   draft or **Open full page** clears it. Removing the chip lasts for this open only.
 *
 * No `useSearchParams` and no navigation, except the bodies' 401 → `/login` and the link out.
 */

import "@/styles/sre.css";

import { Bot, Maximize2, SquarePen, X } from "lucide-react";
import Link from "next/link";
import { useState, type ReactNode } from "react";

import { IconButton } from "@/ui/controls";

import { ChatBody } from "./ChatBody";
import type { DraftContext, PanelView } from "./context";
import { DraftBody } from "./DraftBody";
import { ProviderChip, useProviderStatus } from "./ProviderChip";

export type SrePanelProps = {
  hostId: string;
  containerId: string;
  containerName: string;
  /** The context resolved at this click (W05 D6). */
  draft: DraftContext;
  /** What the container page remembered at the click; null = a fresh draft. */
  memory: PanelView | null;
  /** Every change the next open must see; null = a fresh draft next time (D4). */
  remember: (next: PanelView | null) => void;
  onClose: () => void;
};

const FRESH: PanelView = { kind: "draft", text: "", created: null };

export function SrePanel({ hostId, containerId, containerName, draft, memory, remember, onClose }: SrePanelProps): React.JSX.Element {
  const provider = useProviderStatus();
  const [view, setView] = useState<PanelView>(memory ?? FRESH);
  const [chip, setChip] = useState<DraftContext | null>(draft);
  // D3: New chat and Delete bump it, so the next draft is a fresh body.
  const [fresh, setFresh] = useState(0);

  const openChat = (conversationId: string): void => {
    const next: PanelView = { kind: "chat", conversationId };
    remember(next);
    setView(next);
  };
  const freshDraft = (): void => {
    remember(null);
    setChip(draft);
    setView(FRESH);
    setFresh((n) => n + 1);
  };

  const header = (subtitle: string, actions: ReactNode): React.JSX.Element => (
    <header className="sre-sidepanel__head">
      <span className="sre-sidepanel__tile">
        <Bot />
      </span>
      <div className="sre-sidepanel__name">
        <h2 className="sre-sidepanel__title">{containerName}</h2>
        <p className="sre-sidepanel__sub">{subtitle}</p>
      </div>
      <span className="spacer" />
      {actions}
      <IconButton label="Close" onClick={onClose}>
        <X />
      </IconButton>
    </header>
  );

  if (view.kind === "chat") {
    const id = view.conversationId;
    return (
      <ChatBody
        key={id}
        conversationId={id}
        provider={provider}
        onNewChat={freshDraft}
        onDeleted={freshDraft}
        goneAction={
          <button type="button" className="btn" onClick={freshDraft}>
            <SquarePen />
            New chat
          </button>
        }
        chrome={(c) =>
          header(
            c.title,
            <>
              {!c.gone && <ProviderChip view={provider} />}
              {!c.gone && (
                <Link className="btn" href={`/sre/${encodeURIComponent(id)}`} prefetch={false} onClick={() => remember(null)}>
                  <Maximize2 />
                  Open full page
                </Link>
              )}
              {c.newChat}
              {c.remove}
            </>,
          )
        }
      />
    );
  }

  return (
    <DraftBody
      key={`draft-${String(fresh)}`}
      draft={chip}
      provider={provider}
      list={{ kind: "recent", hostId, containerId, onOpen: openChat }}
      initial={{ text: view.text, created: view.created }}
      onDraftChange={(d) => remember({ kind: "draft", ...d })}
      onOpened={openChat}
      onNewChat={freshDraft}
      onRemoveDraft={() => setChip(null)}
      chrome={(c) =>
        header(
          "SRE agent",
          <>
            <ProviderChip view={provider} />
            {c.newChat}
          </>,
        )
      }
    />
  );
}
