"use client";

/**
 * The chat body (`L2-M3-W14` D2; 🔶13): one conversation's state and content, for every frame that
 * shows a chat — `/sre/[conversationId]`'s `ChatPage` and Investigate's `SrePanel`. The frame owns
 * the header, drawn through `chrome` with the body's title, **New chat** and **Delete**; the provider
 * read; and every navigation, passed in as callbacks. Every frame keys this body by the conversation
 * id (W14 D3), since `useConversation` keeps its state across an id change.
 *
 * From `L2-M3-W05` §6.4 (scope §3.5.9 :249-250): the notes and banners above both columns; then the
 * case-first body (`L2-M3-W09` §6.1, 🔶11 choice 3, D21): the case column — the "Case" kicker with the
 * conversation's context chip (never removable, D4) and the selected turn's case view — then the
 * `aside` "Thread" with the thread and the composer docked below it, off the same event stream and
 * the same fold (one source per chat, D14; D-313). With no turn the case column shows a skeleton
 * while the replay catches up, else "No turns yet" (D19).
 *
 * The case follows the latest turn by default; **Show the work** on a turn or the case's stepper pins
 * one, and **Show the latest turn** or a successful Send returns to following (W07 D11(a), W09 D19).
 * Selection is derived from the pin and the turns alone, so a live render and a replay select the
 * same turn (D11(f)); selecting moves neither focus nor scroll (W09 D32).
 *
 * Owner change 2026-11-29 (HOTFIX: sre-thread-scroll-on-send, D-340): a successful Send scrolls to the
 * thread's end once its turn renders — the thread column in the two-column layout (a chat at least
 * 724 px wide, which is a 1024 px window at the default sidebar; W14 D19), the page below it, where
 * the thread is not its own scroller. Opening a conversation and selecting a turn still scroll nothing.
 *
 * **Delete** (D4; scope §3.8 :343) confirms, deletes, toasts and hands back to the frame. It is
 * hidden, not disabled, while a turn runs (the agent refuses with 409), and a 409 that races another
 * tab shows the agent's detail. Every control is the same for every role (D-309). `createEventSource`
 * is the test seam (D16), and `fetchHistory` the panel's history-read seam (W07 D28): both must be
 * referentially stable, and both run only inside effects.
 *
 * `L2-M3-W06` D7: the provider's notes are the first rows of the body, never in the case view; the
 * chip is the frame's (W14 D1).
 */

import { MessageSquare, Microscope, RefreshCw, SquarePen, Trash2 } from "lucide-react";
import { useRouter } from "next/navigation";
import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import type { FetchStatsHistory } from "@/features/stats/StatsHistory";
import { cancelTurn, deleteConversation, isSignedOut, resumeTurn, sendMessage, type SreError } from "@/lib/api/sre";
import { fetchStatsHistory } from "@/lib/api/statsHistory";
import { Banner, Empty, SkeletonRows, toast } from "@/ui/feedback";
import { Confirm } from "@/ui/overlay";

import { CaseView } from "./CaseView";
import { ContextChip } from "./chips";
import { Composer, composerMode, type Pending } from "./Composer";
import { CASE_KICKER, errorText, INVESTIGATOR_UNAVAILABLE, NO_TURNS_BODY, NO_TURNS_TITLE, nsToMs, THREAD_TITLE, turnsCount } from "./present";
import { ProviderNotes, type ProviderView } from "./ProviderChip";
import { Thread } from "./Thread";
import { ThreadResizer } from "./ThreadResizer";
import { useConversation, type CreateEventSource } from "./useConversation";

const browserEventSource: CreateEventSource = (url) => new EventSource(url);

/** D36: the title, else the first line of the first message, else "New conversation". */
const firstLine = (text: string | undefined): string => (text ?? "").split("\n")[0]?.trim() ?? "";

export type ChatChrome = {
  /** D36: the title, else the first line of the first message, else "New conversation". */
  title: string;
  /** `stream === "deleted"`: the body renders the Empty, not the chat. */
  gone: boolean;
  /** Calls `onNewChat`. */
  newChat: React.JSX.Element;
  /** Delete; null while a turn runs or when gone. */
  remove: React.JSX.Element | null;
};

export function ChatBody({
  conversationId,
  createEventSource = browserEventSource,
  fetchHistory = fetchStatsHistory,
  provider,
  chrome,
  onNewChat,
  onDeleted,
  goneAction,
}: {
  conversationId: string;
  createEventSource?: CreateEventSource;
  fetchHistory?: FetchStatsHistory;
  provider: ProviderView;
  chrome: (c: ChatChrome) => ReactNode;
  onNewChat: () => void;
  /** After a successful DELETE (the body has already toasted). */
  onDeleted: () => void;
  /** The action under "This conversation doesn't exist". */
  goneAction: ReactNode;
}): React.JSX.Element {
  const router = useRouter();
  const { chat, conversation, loadError, stream, caughtUp, retry } = useConversation(conversationId, createEventSource);
  const [pending, setPending] = useState<Pending | null>(null);
  const [confirming, setConfirming] = useState(false);
  const [deleteError, setDeleteError] = useState<SreError | null>(null);
  // W07 D11(a): the turn "Show the work" pinned; null follows the latest.
  const [pinned, setPinned] = useState<string | null>(null);
  // D-340: the turn the last successful Send started; once it renders, scroll to the thread's end.
  // Keyed on the id as well, so a turn the stream delivered before Send's 202 still scrolls.
  const [sent, setSent] = useState<string | null>(null);
  const sentRendered = sent !== null && chat.turns.some((t) => t.turnId === sent);
  const pageRef = useRef<HTMLDivElement>(null);
  const threadRef = useRef<HTMLElement>(null);
  useEffect(() => {
    if (!sentRendered) return;
    for (const scroller of [threadRef.current, pageRef.current]) {
      if (scroller !== null) scroller.scrollTop = scroller.scrollHeight;
    }
  }, [sent, sentRendered]);
  const panelContext = useMemo(() => {
    const container = conversation?.context?.container;
    const span = conversation?.context?.range;
    return container === undefined || span === undefined ? null : { hostId: container.hostId, containerId: container.containerId, fromMs: nsToMs(span.startUnixNano), toMs: nsToMs(span.endUnixNano) };
  }, [conversation]);

  const mode = composerMode(chat, caughtUp, pending);
  const title = conversation?.title || firstLine(chat.turns[0]?.userText) || "New conversation";
  const newChat = (
    <button type="button" className="btn" onClick={onNewChat}>
      <SquarePen />
      New chat
    </button>
  );

  if (stream === "deleted") {
    return (
      <>
        {chrome({ title, gone: true, newChat, remove: null })}
        <Empty icon={MessageSquare} title="This conversation doesn’t exist" actions={goneAction}>
          It may have been deleted, or it expired after 30 days.
        </Empty>
      </>
    );
  }

  const send = async (text: string): Promise<SreError | null> => {
    const outcome = await sendMessage(conversationId, text);
    if (!outcome.ok) return outcome;
    const event = outcome.value;
    setPending({ kind: "send", turnId: event.turnId, number: event.kind.case === "turnStarted" ? event.kind.value.number : 0 });
    setPinned(null);
    setSent(event.turnId);
    return null;
  };
  const cancel = async (turnId: string): Promise<SreError | null> => {
    const outcome = await cancelTurn(conversationId, turnId);
    return outcome.ok ? null : outcome;
  };
  const resume = async (turnId: string): Promise<SreError | null> => {
    const atSeq = chat.lastSeq;
    const outcome = await resumeTurn(conversationId, turnId);
    if (!outcome.ok) return outcome;
    setPending({ kind: "resume", turnId, atSeq });
    return null;
  };
  const remove = async (): Promise<void> => {
    setDeleteError(null);
    const outcome = await deleteConversation(conversationId);
    if (outcome.ok) {
      toast("Conversation deleted");
      onDeleted();
    } else if (isSignedOut(outcome)) {
      router.replace("/login");
      router.refresh();
    } else {
      setDeleteError(outcome);
    }
  };

  // One banner and one Retry: the stream's state first, then a failed read (§6.4).
  let banner: React.JSX.Element | null = null;
  if (stream === "unavailable") {
    banner = (
      <Banner tone="error" action={{ label: "Retry", onClick: retry }}>
        {INVESTIGATOR_UNAVAILABLE}
      </Banner>
    );
  } else if (loadError !== null) {
    banner = (
      <Banner tone="error" action={{ label: "Retry", onClick: retry }}>
        {errorText(loadError)}
      </Banner>
    );
  } else if (stream === "stopped") {
    banner = (
      <Banner tone="warn" action={{ label: "Retry", onClick: retry }}>
        The live view stopped.
      </Banner>
    );
  }

  const context = conversation?.context;
  const range = context?.range;
  const ref = context?.container;
  const latest = chat.turns.at(-1)?.turnId ?? null;
  const selected = pinned !== null && chat.turns.some((t) => t.turnId === pinned) ? pinned : latest;
  const removeButton =
    mode.kind !== "running" ? (
      <button type="button" className="btn btn--danger" onClick={() => setConfirming(true)}>
        <Trash2 />
        Delete
      </button>
    ) : null;

  return (
    <>
      {chrome({ title, gone: false, newChat, remove: removeButton })}
      <div className="sre-frame">
        <div ref={pageRef} className="sre-page sre-page--chat">
          <ProviderNotes view={provider} />
          {banner}
          {deleteError !== null && <Banner tone="error">{errorText(deleteError)}</Banner>}
          {stream === "reconnecting" && (
            <p className="sre-reconnecting" role="status">
              <RefreshCw className="spin" />
              Reconnecting…
            </p>
          )}
          <div className="sre-chat">
            <div className="sre-chat__case" data-testid="sre-case-column">
              <div className="sre-case__kicker">
                <span className="sre-case__label">{CASE_KICKER}</span>
                {ref !== undefined && range !== undefined && <ContextChip hostId={ref.hostId} containerId={ref.containerId} fromMs={nsToMs(range.startUnixNano)} toMs={nsToMs(range.endUnixNano)} />}
              </div>
              {selected !== null ? (
                <CaseView chat={chat} turnId={selected} pinned={selected !== latest} onFollow={() => setPinned(null)} onSelect={setPinned} conversationId={conversationId} context={panelContext} fetchHistory={fetchHistory} />
              ) : mode.kind === "loading" ? (
                <SkeletonRows rows={3} />
              ) : (
                <Empty icon={Microscope} title={NO_TURNS_TITLE}>
                  {NO_TURNS_BODY}
                </Empty>
              )}
            </div>
            <ThreadResizer controls="sre-thread-column" />
            <aside id="sre-thread-column" className="sre-chat__side" aria-labelledby="sre-thread-title">
              <div className="sre-chat__sidehead">
                <h2 id="sre-thread-title" className="sre-chat__title">
                  {THREAD_TITLE}
                </h2>
                <span className="sre-chat__count">{turnsCount(chat.turns.length)}</span>
              </div>
              <Thread ref={threadRef} chat={chat} selectedTurnId={selected} onSelect={setPinned} />
              <Composer mode={mode} onSend={send} onCancel={cancel} onResume={resume} />
            </aside>
          </div>
        </div>
      </div>
      <Confirm
        open={confirming}
        onClose={() => setConfirming(false)}
        onConfirm={() => void remove()}
        icon={<Trash2 />}
        title="Delete this conversation?"
        body="Its turns, answers and evidence are removed for everyone, since conversations are shared."
        confirmLabel="Delete conversation"
        destructive
      />
    </>
  );
}
