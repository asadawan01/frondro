"use client";

/**
 * The draft body (`L2-M3-W14` D2; 🔶13): the global composer and a conversation list, the state and
 * content `/sre` had, for every frame that shows a draft — `SrePage` and Investigate's `SrePanel`. The
 * frame owns the header, drawn through `chrome` with the body's live **New chat**; the provider read;
 * and every navigation, passed in as callbacks (`onOpened`, `onNewChat`, `onRemoveDraft`).
 *
 * The conversation is created at the first send, never before (`L2-M3-W05` D5): the draft context
 * shows as a removable chip, and the send creates the conversation with that context (or free, once
 * the chip is removed), sends the message and opens the chat. If the create succeeded and the send
 * did not, the composer keeps the text and the created id — whose context is now fixed, so the chip
 * loses its remove button — and a retry sends to that id. The panel remembers both across a close
 * (W14 D5), through `initial` and `onDraftChange`; the text it reports is the user's edits only (G6).
 *
 * The list is `/sre`'s whole shared list a page at a time ("all"), or — in the panel — at most
 * `RECENT_SHOWN` of one container's conversations from one read of `RECENT_READ` rows, most recently
 * updated first (proto :41-43), as buttons that open the chat in place ("recent", W14 D6).
 */

import { Bot, CirclePause, LoaderCircle, SquarePen } from "lucide-react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useEffectEvent, useRef, useState, type ReactNode } from "react";

import { TurnState, type Conversation } from "@/gen/observability/sre/v1/investigator_pb";
import { createConversation, isSignedOut, listConversations, sendMessage, type SreError } from "@/lib/api/sre";
import { formatRelative } from "@/lib/format";
import { Badge, Banner, Empty, SkeletonRows } from "@/ui/feedback";

import { ContextChip, useContainerName, useHostName } from "./chips";
import { Composer } from "./Composer";
import type { CreatedDraft, DraftContext } from "./context";
import { errorText, nsToIso } from "./present";
import { ProviderNotes, type ProviderView } from "./ProviderChip";

/** One page at the agent's cap (`apps/sre-agent/config/agent.yaml:75`). */
export const RECENT_READ = 200;
/** 🔶13 ruling 2 (issue :61). */
export const RECENT_SHOWN = 5;

export type DraftChrome = { newChat: React.JSX.Element };
export type DraftList =
  /** `/sre`: today's list, Load more, Empty, `Link` rows. */
  | { kind: "all" }
  /** The panel: one container's recent conversations as buttons. */
  | { kind: "recent"; hostId: string; containerId: string; onOpen: (conversationId: string) => void };

function ContextLabel({ conversation }: { conversation: Conversation }): React.JSX.Element {
  const ref = conversation.context?.container;
  const hostName = useHostName(ref?.hostId ?? "");
  const containerName = useContainerName(ref?.hostId ?? "", ref?.containerId ?? "");
  return <span className="sre-row__context t-secondary">{ref === undefined ? "No container" : `${hostName} · ${containerName}`}</span>;
}

function OpenTurnBadge({ state }: { state: number }): React.JSX.Element | null {
  if (state === TurnState.RUNNING) {
    return (
      <Badge tone="blue" icon={LoaderCircle}>
        Running
      </Badge>
    );
  }
  if (state === TurnState.PAUSED) {
    return (
      <Badge tone="yellow" icon={CirclePause}>
        Paused
      </Badge>
    );
  }
  return null;
}

/** D36: a row's four children, the same in a `Link` row and a button row. */
function RowContent({ conversation }: { conversation: Conversation }): React.JSX.Element {
  return (
    <>
      <span className="sre-row__title t-body-strong t-truncate">{conversation.title || "New conversation"}</span>
      <ContextLabel conversation={conversation} />
      <span className="sre-row__time t-secondary">{formatRelative(conversation.updatedUnixNano > 0n ? nsToIso(conversation.updatedUnixNano) : null)}</span>
      <OpenTurnBadge state={conversation.openTurnState} />
    </>
  );
}

export function DraftBody({
  draft,
  provider,
  list,
  chrome,
  onOpened,
  onNewChat,
  onRemoveDraft,
  initial,
  onDraftChange,
}: {
  /** The chip's context while nothing is created; null = a free chat. */
  draft: DraftContext | null;
  provider: ProviderView;
  list: DraftList;
  chrome: (c: DraftChrome) => ReactNode;
  /** After the first successful send (page: `router.push("/sre/<id>")`; panel: the chat in place). */
  onOpened: (conversationId: string) => void;
  /** After the body cleared its created id (page: `router.replace("/sre")`; panel: a fresh draft). */
  onNewChat: () => void;
  /** The chip's remove button, offered only while nothing is created (page: `router.replace("/sre")`). */
  onRemoveDraft: () => void;
  /** The panel's memory (D5); the page passes neither. Read at mount only. */
  initial?: { text: string; created: CreatedDraft | null };
  onDraftChange?: (d: { text: string; created: CreatedDraft | null }) => void;
}): React.JSX.Element {
  const router = useRouter();
  const recent = list.kind === "recent";
  const [rows, setRows] = useState<Conversation[] | null>(null);
  const [next, setNext] = useState("");
  const [error, setError] = useState<SreError | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [more, setMore] = useState(false);
  // D5: the conversation a failed send left behind; a retry sends to it, never creates again.
  const [created, setCreated] = useState<CreatedDraft | null>(initial?.created ?? null);
  const textarea = useRef<HTMLTextAreaElement | null>(null);
  const signedOut = useEffectEvent(() => {
    router.replace("/login");
    router.refresh();
  });

  useEffect(() => {
    let live = true;
    void (recent ? listConversations(undefined, RECENT_READ) : listConversations()).then((outcome) => {
      if (!live) return;
      if (outcome.ok) {
        setRows(outcome.value.conversations);
        setNext(outcome.value.nextPageToken);
        setError(null);
      } else if (isSignedOut(outcome)) {
        signedOut();
      } else {
        setError(outcome);
      }
    });
    return () => {
      live = false;
    };
  }, [attempt, recent]);

  const loadMore = async (): Promise<void> => {
    setMore(true);
    const outcome = await listConversations(next);
    setMore(false);
    if (outcome.ok) {
      setRows((current) => [...(current ?? []), ...outcome.value.conversations]);
      setNext(outcome.value.nextPageToken);
    } else if (isSignedOut(outcome)) {
      router.replace("/login");
      router.refresh();
    } else {
      setError(outcome);
    }
  };

  const send = async (text: string): Promise<SreError | null> => {
    let id = created?.conversationId ?? null;
    if (id === null) {
      const made = await createConversation(draft);
      if (!made.ok) return made;
      id = made.value.conversationId;
      const now: CreatedDraft = { conversationId: id, context: draft };
      setCreated(now);
      onDraftChange?.({ text, created: now });
    }
    const sent = await sendMessage(id, text);
    if (!sent.ok) return sent;
    onOpened(id);
    return null;
  };

  const newChat = (): void => {
    setCreated(null);
    onNewChat();
    textarea.current?.focus();
  };

  // W14 D5: a created conversation's context is fixed — shown, never removable.
  const shown = created !== null ? created.context : draft;
  const chip =
    shown === null ? null : (
      <div className="sre-composer__context">
        <ContextChip hostId={shown.hostId} containerId={shown.containerId} fromMs={shown.fromMs} toMs={shown.toMs} onRemove={created === null ? onRemoveDraft : undefined} />
      </div>
    );

  const matches =
    list.kind === "recent" && rows !== null ? rows.filter((c) => c.context?.container?.hostId === list.hostId && c.context.container.containerId === list.containerId).slice(0, RECENT_SHOWN) : [];

  return (
    <>
      {chrome({
        newChat: (
          <button type="button" className="btn" onClick={newChat}>
            <SquarePen />
            New chat
          </button>
        ),
      })}
      <div className="sre-frame">
        <div className="sre-page">
          <div className="sre-page__inner">
            <ProviderNotes view={provider} />
            <Composer
              mode={{ kind: "idle" }}
              onSend={send}
              context={chip}
              textareaRef={textarea}
              autoFocus
              initialText={initial?.text}
              onTextChange={(text) => onDraftChange?.({ text, created })}
            />
            {error !== null && (
              <Banner
                tone="error"
                action={{
                  label: "Retry",
                  onClick: () => {
                    setError(null);
                    if (rows === null) setAttempt((n) => n + 1);
                    else void loadMore();
                  },
                }}
              >
                {errorText(error)}
              </Banner>
            )}
            {rows === null && error === null && <SkeletonRows rows={recent ? 2 : 4} />}
            {list.kind === "all" && rows !== null && rows.length === 0 && (
              <Empty icon={Bot} title="No conversations yet">
                Ask a question above, or press Investigate on a container.
              </Empty>
            )}
            {list.kind === "all" && rows !== null && rows.length > 0 && (
              <ul className="sre-list" aria-label="Conversations">
                {rows.map((conversation) => (
                  <li key={conversation.conversationId}>
                    <Link prefetch={false} className="sre-row" href={`/sre/${encodeURIComponent(conversation.conversationId)}`}>
                      <RowContent conversation={conversation} />
                    </Link>
                  </li>
                ))}
              </ul>
            )}
            {list.kind === "all" && rows !== null && next !== "" && (
              <button type="button" className="btn sre-list__more" disabled={more} onClick={() => void loadMore()}>
                Load more
              </button>
            )}
            {list.kind === "recent" && matches.length > 0 && (
              <section className="sre-recent" aria-labelledby="sre-recent-title">
                <h3 id="sre-recent-title" className="sre-recent__title">
                  Recent conversations
                </h3>
                <ul className="sre-list" aria-label="Recent conversations">
                  {matches.map((conversation) => (
                    <li key={conversation.conversationId}>
                      <button type="button" className="sre-row" onClick={() => list.onOpen(conversation.conversationId)}>
                        <RowContent conversation={conversation} />
                      </button>
                    </li>
                  ))}
                </ul>
              </section>
            )}
          </div>
        </div>
      </div>
    </>
  );
}
