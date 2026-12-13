"use client";

/**
 * One open chat's data (`L2-M3-W05` §6.4): the conversation from `GET …/[id]`, and its event log
 * from **one** `EventSource` on `…/events` (D14, W04 H1), folded by `applyEvent`.
 *
 * The first open replays from seq 0 — `GetConversation` carries no events — and the same source
 * then follows live, so a turn started in another tab shows here too (conversations are shared).
 * The browser's own reconnects (`retry: 2000`, `Last-Event-ID`) need nothing from this hook; it
 * only says "reconnecting". It closes the source on unmount, on an `end` frame and when the browser
 * gives up, and opens a new one only on **Retry**, after the last applied seq. The `error` event
 * has no status (§7 G1), so a source that failed for good is diagnosed by one `GET` (D15): 401 →
 * `/login`, 404 → deleted, 503 (or the feature's empty 404) → unavailable, anything else → stopped.
 * Invariant 5: one source per chat, no timer, no polling (D17, D28).
 */

import { useCallback, useEffect, useEffectEvent, useReducer, useRef, useState } from "react";
import { useRouter } from "next/navigation";

import type { Conversation } from "@/gen/observability/sre/v1/investigator_pb";
import { eventsUrl, getConversation, isSignedOut, parseEnd, parseEvent, SRE_NOT_FOUND, SRE_UNAVAILABLE, type SreError } from "@/lib/api/sre";

import { applyEvent, initialChatState, type ChatState } from "./chatState";

/** The slice of `EventSource` the hook uses. Compare `readyState` with numbers: jsdom has no `EventSource` (gotcha 2). */
export type EventSourceLike = {
  readonly readyState: number;
  addEventListener(type: "open" | "error" | "message" | "end", listener: (event: Event) => void): void;
  close(): void;
};
export type CreateEventSource = (url: string) => EventSourceLike;
export type StreamStatus = "connecting" | "live" | "reconnecting" | "deleted" | "unavailable" | "stopped";

const CONNECTING = 0;
const CLOSED = 2;

const dataOf = (event: Event): string => {
  const data: unknown = (event as MessageEvent).data;
  return typeof data === "string" ? data : "";
};

export function useConversation(
  conversationId: string,
  createEventSource: CreateEventSource,
): { chat: ChatState; conversation: Conversation | null; loadError: SreError | null; stream: StreamStatus; caughtUp: boolean; retry: () => void } {
  const router = useRouter();
  const [chat, dispatch] = useReducer(applyEvent, initialChatState);
  const [conversation, setConversation] = useState<Conversation | null>(null);
  const [loadError, setLoadError] = useState<SreError | null>(null);
  const [stream, setStream] = useState<StreamStatus>("connecting");
  // A Retry bumps these; the source's carries the seq to resume after (D14).
  const [load, setLoad] = useState(0);
  const [source, setSource] = useState<{ n: number; after: bigint | undefined }>({ n: 0, after: undefined });
  const current = useRef<EventSourceLike | null>(null);

  const signedOut = useEffectEvent(() => {
    router.replace("/login");
    router.refresh();
  });

  useEffect(() => {
    let live = true;
    void getConversation(conversationId).then((outcome) => {
      if (!live) return;
      if (outcome.ok) {
        setConversation(outcome.value.conversation);
        return;
      }
      if (isSignedOut(outcome)) {
        signedOut();
        return;
      }
      setLoadError(outcome);
      if (outcome.status === 404 && outcome.code === SRE_NOT_FOUND) {
        current.current?.close();
        setStream("deleted");
      }
    });
    return () => {
      live = false;
    };
  }, [conversationId, load]);

  useEffect(() => {
    let live = true;
    const es = createEventSource(eventsUrl(conversationId, source.after));
    current.current = es;
    es.addEventListener("open", () => {
      if (live) setStream("live");
    });
    es.addEventListener("message", (event) => {
      const parsed = parseEvent(dataOf(event));
      if (live && parsed !== null) dispatch(parsed);
    });
    es.addEventListener("end", (event) => {
      es.close();
      if (!live) return;
      const { code } = parseEnd(dataOf(event));
      setStream(code === SRE_NOT_FOUND ? "deleted" : code === SRE_UNAVAILABLE ? "unavailable" : "stopped");
    });
    es.addEventListener("error", () => {
      if (!live) return;
      if (es.readyState === CONNECTING) {
        setStream("reconnecting");
        return;
      }
      if (es.readyState !== CLOSED) return;
      es.close();
      void getConversation(conversationId).then((probe) => {
        if (!live) return;
        if (probe.ok) setStream("stopped");
        else if (isSignedOut(probe)) signedOut();
        else if (probe.status === 404 && probe.code === SRE_NOT_FOUND) setStream("deleted");
        else if (probe.status === 503 || (probe.status === 404 && probe.code === null)) setStream("unavailable");
        else setStream("stopped");
      });
    });
    return () => {
      live = false;
      es.close();
      if (current.current === es) current.current = null;
    };
  }, [conversationId, createEventSource, source]);

  const retry = useCallback(() => {
    if (conversation === null) {
      setLoadError(null);
      setLoad((n) => n + 1);
    }
    if (stream === "unavailable" || stream === "stopped") {
      setStream("connecting");
      setSource((s) => ({ n: s.n + 1, after: chat.lastSeq }));
    }
  }, [conversation, stream, chat.lastSeq]);

  const caughtUp = conversation !== null && chat.lastSeq >= conversation.lastSeq;
  return { chat, conversation, loadError, stream, caughtUp, retry };
}
